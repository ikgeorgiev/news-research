"""Preferreds on articles: linking, filters, alerts and matching saved articles again."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select
from sqlalchemy.orm import sessionmaker

from app import article_enrichment, preferred_links, push_alerts
from app.article_maintenance import refresh_preferred_links
from app.article_maintenance._common import _apply_revalidation
from app.article_maintenance.dedupe import dedupe_businesswire_url_variants
from app.config import Settings
from app.financialcontent.structured_body import save_reader_document
from app.ingestion import run_preferred_refresh
from app.models import (
    Article,
    ArticleBody,
    ArticlePreferred,
    ArticleTicker,
    PreferredScan,
    PushReceipt,
    PushSubscription,
)
from app.preferred_links import link_preferreds
from app.push_scopes import build_push_payload, configure_push_scopes, normalize_scopes
from app.routes.news import get_news_item, list_news, list_news_ids, list_preferreds, list_tickers
from app.utils import sha256_str
from tests.helpers import call_ingest, seed_article, seed_source, seed_ticker

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
SERIES_K = "The Fund declared a distribution for its 5.00% Series K Cumulative Preferred Stock."
GENERAL = "Fund Announces Preferred Dividends"
FIXTURE_LIST = Path(__file__).with_name("fixtures") / "fund_preferreds.csv"


@pytest.fixture
def funds(db_session):
    return {symbol: seed_ticker(db_session, symbol=symbol) for symbol in ("GAB", "GDV", "UTF")}


@pytest.fixture
def own_list(tmp_path, monkeypatch):
    """A list this test can edit."""
    path = tmp_path / "fund_preferreds.csv"
    monkeypatch.setattr(
        "app.preferreds.get_settings", lambda: SimpleNamespace(tickers_csv_path=str(tmp_path / "cef_tickers.csv")),
    )
    seconds = iter(range(1, 100))

    def keep(*symbols: str):
        header, *rows = FIXTURE_LIST.read_text(encoding="utf-8").splitlines()
        path.write_text("\n".join([header, *(row for row in rows if row.split(",")[0] in symbols)]), encoding="utf-8")
        os.utime(path, (0, next(seconds)))

    keep.remove = path.unlink
    return keep


def add_article(db, *tickers, slug, title=None, summary="", age_hours=0, body=None):
    article = seed_article(db, slug=slug, title=title, summary=summary, published_at=NOW - timedelta(hours=age_hours))
    db.add_all(ArticleTicker(article_id=article.id, ticker_id=ticker.id) for ticker in tickers)
    if body is not None:
        db.add(ArticleBody(article_id=article.id, wire_key=slug, body_json=json.dumps(
            {"blocks": [{"type": "paragraph", "text": body}]}
        )))
    db.commit()
    return article


def links(db) -> set[tuple[int, str]]:
    return set(db.execute(select(ArticlePreferred.article_id, ArticlePreferred.symbol)).tuples())


def news_ids(db, **filters) -> list[int]:
    ids = list_news_ids(db=db, **filters).ids
    assert [item.id for item in list_news(db=db, **filters).items] == ids
    return ids


def test_ingested_release_carries_its_series(db_session, funds, stub_feed_io):
    source = seed_source(db_session)
    stub_feed_io([{
        "title": "The Gabelli Equity Trust Declares Distribution (NYSE: GAB)",
        "link": "https://www.businesswire.com/news/home/20261201000001/en/Gabelli",
        "id": "gab-1", "published": NOW.isoformat(), "summary": SERIES_K,
    }])
    call_ingest(
        db_session, source, "https://feed.example/rss",
        known_symbols={"GAB"}, symbol_to_id={"GAB": funds["GAB"].id}, postcommit_enrichment_enabled=False,
    )

    item, = list_news(db=db_session).items
    assert (item.tickers, item.preferreds) == (["GAB"], ["GAB-K"])
    assert get_news_item(item.id, db=db_session).preferreds == ["GAB-K"]


def test_symbol_filters_mix_funds_and_series(db_session, funds):
    db = db_session
    series = add_article(db, funds["GAB"], slug="series", summary=SERIES_K, age_hours=1)
    fund = add_article(db, funds["GAB"], slug="fund", age_hours=2)
    other = add_article(db, funds["UTF"], slug="other", age_hours=3)
    for article in (series, fund, other):
        link_preferreds(db, article)
    db.commit()

    assert news_ids(db) == [series.id, fund.id, other.id]
    assert news_ids(db, ticker="gab-k") == [series.id]
    assert news_ids(db, ticker="GAB") == [series.id, fund.id]
    assert news_ids(db, ticker="GAB-K,UTF") == [series.id, other.id]
    assert news_ids(db, ticker="GAB-G") == []
    assert news_ids(db, preferreds=True) == [series.id]
    assert news_ids(db, preferreds=True, ticker="GAB") == [series.id]
    assert news_ids(db, preferreds=True, ticker="UTF") == []
    assert news_ids(db, q="gab-k") == [series.id]
    assert news_ids(db, q="title fund") == [fund.id]


def test_a_headline_about_preferreds_is_enough_for_the_view(db_session, funds):
    db = db_session
    general = add_article(db, funds["GAB"], slug="general", title=GENERAL)
    series = add_article(db, funds["GAB"], slug="series", title="Fund Prices 5.00% Series K Preferred", age_hours=1)
    fund = add_article(db, funds["GAB"], slug="fund", age_hours=2)
    unlisted = add_article(db, funds["UTF"], slug="unlisted", title=GENERAL, age_hours=3)
    for article in (general, series, fund, unlisted):
        link_preferreds(db, article)
    db.commit()

    assert news_ids(db, preferreds=True) == news_ids(db, preferreds=True, ticker="GAB") == [general.id, series.id]
    assert news_ids(db, ticker="GAB-K") == [series.id]
    assert [(item.tickers, item.preferreds, item.about_preferreds) for item in list_news(db=db).items] == [
        (["GAB"], [], True), (["GAB"], ["GAB-K"], True), (["GAB"], [], False), (["UTF"], [], False),
    ]
    assert {item.symbol for item in list_preferreds(db=db).items if item.article_count} == {"GAB-K"}

    funds["GAB"].active = False
    db.commit()
    assert news_ids(db, preferreds=True) == []


def test_series_filter_and_labels_add_no_queries(db_session, funds):
    db = db_session
    link_preferreds(db, add_article(db, funds["GAB"], slug="series", summary=SERIES_K))
    db.commit()
    statements = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda *args: statements.append(args[2]))
    for ticker in ("GAB", "GAB-K", "GAB-K,UTF"):
        statements.clear()
        assert list_news(db=db, ticker=ticker).items[0].preferreds == ["GAB-K"]
        assert len(statements) == 1


def test_series_follow_their_fund(db_session, funds):
    db = db_session
    article = add_article(db, funds["GAB"], funds["UTF"], slug="two-funds", summary=SERIES_K)
    assert link_preferreds(db, article)
    assert not link_preferreds(db, article)
    db.commit()
    assert next(item for item in list_preferreds(db=db).items if item.symbol == "GAB-K").article_count == 1

    db.delete(db.scalar(select(ArticleTicker).where(ArticleTicker.ticker_id == funds["GAB"].id)))
    db.commit()
    assert get_news_item(article.id, db=db).preferreds == []
    assert news_ids(db, ticker="GAB-K") == news_ids(db, preferreds=True) == []
    assert all(item.article_count == 0 for item in list_preferreds(db=db).items)


def test_preferred_list_gives_terms_and_leaves_the_fund_list_alone(db_session, funds):
    items = {item.symbol: item for item in list_preferreds(db=db_session).items}
    assert len(items) == 45
    series_k = items["GAB-K"].model_dump(mode="json")
    assert series_k == {
        "symbol": "GAB-K", "fund": "GAB", "kind": "preferred", "series": "K", "coupon": 5.0, "par": 25.0,
        "call": "2024-12-16", "maturity": "perpetual", "terms_as_of": "2026-09-02", "article_count": 0,
    }
    assert (items["HFRO-B"].call, items["OPP-C"].call, items["OXLCZ"].kind) == ("anytime", "none", "note")
    assert [item.symbol for item in list_tickers(q=None, limit=5000, offset=0, db=db_session).items] == ["GAB", "GDV", "UTF"]


def test_saved_full_text_adds_series_and_refreshes_open_pages(db_session, funds, monkeypatch):
    db = db_session
    article = add_article(db, funds["GAB"], slug="release")
    notified = []
    monkeypatch.setattr(preferred_links, "notify_new_articles", lambda _db, count: notified.append(count))
    document = {"wire_key": "bw:1:en", "blocks": [
        {"type": "heading", "level": 2, "text": "Distributions"},
        {"type": "table", "caption": "", "rows": [[{"text": "GAB PrH"}, {"text": "$0.3125"}]]},
        {"type": "list", "ordered": False, "items": ["Series K Preferred"]},
    ]}
    assert save_reader_document(db, article.id, document) == "archived"
    assert links(db) == {(article.id, "GAB-H"), (article.id, "GAB-K")}
    assert save_reader_document(db, article.id, document) == "already_archived"
    assert notified == [0]


def test_page_check_that_only_finds_a_series_still_notifies(db_session, funds, monkeypatch):
    db = db_session
    source = seed_source(db)
    article = add_article(db, funds["GAB"], slug="page")
    url = "https://www.businesswire.com/news/home/20261201000001/en/Gabelli"
    db.add(article_enrichment.ArticleEnrichment(
        article_id=article.id, source_id=source.id, page_url=url, feed_url="https://feed.example/rss",
    ))
    db.commit()
    delivered = []
    monkeypatch.setattr(
        article_enrichment, "_fetch_source_page_html",
        lambda *args: f"<html><body><article><p>{SERIES_K}</p><p>{'More text. ' * 20}</p></article></body></html>",
    )
    monkeypatch.setattr(article_enrichment, "get_page_outcome", lambda: None)
    monkeypatch.setattr(article_enrichment, "_deliver_notification", lambda *args: delivered.append(args[1].article_id) or True)
    result = article_enrichment.process_one(sessionmaker(bind=db.get_bind(), autoflush=False))
    assert result["status"] == "notify" and delivered == [article.id]
    assert links(db) == {(article.id, "GAB-K")}


def test_article_that_gains_a_fund_gains_its_series(db_session, funds):
    db = db_session
    article = add_article(db, funds["UTF"], slug="gains", body=SERIES_K)
    hits = {"GAB": ("exchange", 0.9)}
    _apply_revalidation(db, article, hits, False, {"GAB": funds["GAB"].id}, prune_verified_hits=False)
    db.commit()
    assert links(db) == {(article.id, "GAB-K")}


def test_deleting_and_merging_articles_keeps_links_consistent(db_session, funds):
    db = db_session
    gone = add_article(db, funds["GAB"], slug="gone", summary=SERIES_K)
    link_preferreds(db, gone)
    _apply_revalidation(db, gone, {}, False, {})
    db.commit()
    assert links(db) == set()

    base = "https://www.businesswire.com/news/home/20261201000009/en/Release"
    copies = [
        seed_article(db, canonical_url=url, title="Same release", summary=summary, published_at=NOW)
        for url, summary in ((base, SERIES_K), (f"{base}?feedref=abc", "Series K Preferred and Series H Preferred"))
    ]
    for copy in copies:
        db.add(ArticleTicker(article_id=copy.id, ticker_id=funds["GAB"].id))
        db.flush()
        link_preferreds(db, copy)
    db.commit()
    assert dedupe_businesswire_url_variants(db)["merged_articles"] == 1
    kept = db.scalar(select(Article.id))
    assert links(db) == {(kept, "GAB-H"), (kept, "GAB-K")}


def test_saved_articles_are_matched_again_only_when_the_list_changes(db_session, funds, own_list):
    db = db_session
    both = "Series H Preferred and Series K Preferred"
    summary_only = add_article(db, funds["GAB"], slug="summary-only", summary=both)
    full_text = add_article(db, funds["GAB"], slug="full-text", body=both)
    add_article(db, funds["UTF"], slug="unrelated", summary=both)

    own_list("GAB-K")
    assert refresh_preferred_links(db) == 2
    assert links(db) == {(summary_only.id, "GAB-K"), (full_text.id, "GAB-K")}
    assert refresh_preferred_links(db) == 0

    own_list("GAB-H", "GAB-K")
    assert refresh_preferred_links(db) == 2
    assert {symbol for _, symbol in links(db)} == {"GAB-H", "GAB-K"}

    own_list("GAB-H")
    assert refresh_preferred_links(db) == 2
    assert links(db) == {(summary_only.id, "GAB-H"), (full_text.id, "GAB-H")}

    own_list("GDV-K")
    assert refresh_preferred_links(db) == 2
    assert links(db) == set()
    assert refresh_preferred_links(db) == 0


def test_a_link_from_an_unsaved_page_is_kept_but_a_disproved_one_is_not(db_session, funds):
    db = db_session
    page_only = add_article(db, funds["GAB"], slug="page-only", summary="Declares distribution")
    disproved = add_article(db, funds["GAB"], slug="disproved", body="Declares a common distribution")
    for article in (page_only, disproved):
        db.add(ArticlePreferred(article_id=article.id, symbol="GAB-K", ticker_id=funds["GAB"].id))
    db.commit()
    assert refresh_preferred_links(db) == 1
    assert links(db) == {(page_only.id, "GAB-K")}


def test_an_assumed_link_to_a_matured_preferred_is_removed(db_session):
    """The first rules took "Preferred Distributions" for EICA two weeks after EICA had matured."""
    db = db_session
    fund = seed_ticker(db, symbol="EIC")
    title = "Eagle Point Income Company Announces Common and Preferred Distributions"
    before = add_article(db, fund, slug="before", title=title, age_hours=24 * 40)
    after = add_article(db, fund, slug="after", title=title, age_hours=24 * 18)
    named = add_article(db, fund, slug="named", summary="It redeemed its 5.00% Series A Term Preferred Shares.")
    db.add_all(
        ArticlePreferred(article_id=article.id, symbol="EICA", ticker_id=fund.id) for article in (before, after, named)
    )
    db.commit()
    assert refresh_preferred_links(db) == 2
    assert links(db) == {(before.id, "EIC"), (before.id, "EICA"), (after.id, "EIC"), (named.id, "EICA")}


def test_missing_list_and_early_stop_change_nothing(db_session, funds, own_list):
    db = db_session
    article = add_article(db, funds["GAB"], slug="kept", summary=SERIES_K)
    own_list("GAB-K")
    assert refresh_preferred_links(db, should_stop=lambda: True) == 0
    assert db.scalars(select(PreferredScan)).all() == []

    assert refresh_preferred_links(db) == 1
    own_list.remove()
    assert refresh_preferred_links(db) == 0
    assert links(db) == {(article.id, "GAB-K")}


def test_damaged_saved_text_does_not_block_a_refresh(db_session, funds):
    db = db_session
    article = add_article(db, funds["GAB"], slug="damaged", summary=SERIES_K, body="x")
    db.get(ArticleBody, article.id).body_json = "{"
    db.commit()
    assert refresh_preferred_links(db) == 1


def test_refresh_failure_leaves_the_rest_of_maintenance_running(db_session, monkeypatch, caplog):
    monkeypatch.setattr("app.ingestion.refresh_preferred_links", lambda *args: 1 / 0)
    run_preferred_refresh(db_session)
    assert "Preferred refresh failed" in caplog.text


def subscribe(db, scopes) -> PushSubscription:
    subscription = PushSubscription(
        endpoint="https://example.invalid/mock", key_p256dh="mock", key_auth="mock",
        manage_token_hash=sha256_str("test"), alert_scopes_json={}, last_notified_json={}, active=True,
    )
    db.add(subscription)
    configure_push_scopes(db, subscription, normalize_scopes(scopes))
    db.commit()
    return subscription


@pytest.fixture
def send(db_session, monkeypatch):
    sent = []

    def record(_settings, *, subscription, payload):
        sent.append(payload)
        return "success", None

    monkeypatch.setattr(push_alerts, "push_runtime_enabled", lambda _: True)
    monkeypatch.setattr(push_alerts, "_send_push_notification", record)

    def dispatch():
        sent.clear()
        push_alerts.check_and_send_alerts_locked(db_session, Settings(_env_file=None))
        return list(sent)

    return dispatch


@pytest.mark.parametrize("scopes", [
    {"include_all_news": False, "include_preferreds": True},
    {"include_all_news": False, "watchlists": [{"id": "mine", "tickers": ["GAB-K"]}]},
])
def test_alerts_follow_preferreds(db_session, funds, send, scopes):
    db = db_session
    subscribe(db, scopes)
    link_preferreds(db, add_article(db, funds["GAB"], slug="named", summary=SERIES_K))
    add_article(db, funds["GAB"], slug="fund-only")
    db.commit()

    payload, = send()
    assert len(payload["article_ids"]) == 1
    assert payload["body"].startswith("GAB, GAB-K\n")
    assert send() == []


def test_alert_for_a_general_headline_names_the_fund_once(db_session, funds, send):
    db = db_session
    subscribe(db, {"include_all_news": False, "include_preferreds": True})
    link_preferreds(db, add_article(db, funds["GAB"], slug="general", title=GENERAL))
    db.commit()
    payload, = send()
    assert payload["body"] == f"GAB\n{GENERAL}"


def test_updating_the_list_never_announces_old_releases(db_session, funds, send, own_list):
    db = db_session
    old = add_article(db, funds["GAB"], slug="old", summary=SERIES_K, age_hours=500)
    general = add_article(db, funds["GAB"], slug="general", title=GENERAL, age_hours=400)
    own_list("GDV-K")
    refresh_preferred_links(db)
    subscription = subscribe(db, {
        "include_all_news": False, "include_preferreds": True, "watchlists": [{"id": "gdv", "tickers": ["GDV"]}],
    })
    pending = add_article(db, funds["GAB"], funds["GDV"], slug="pending", summary="5.00% Series K Preferred")

    own_list("GAB-K", "GDV-K")
    assert refresh_preferred_links(db) == 3
    receipts = db.scalars(select(PushReceipt.article_id).where(PushReceipt.subscription_id == subscription.id)).all()
    assert set(receipts) == {old.id, general.id}
    payload, = send()
    assert payload["article_ids"] == [pending.id]


def test_text_saved_for_an_open_article_sends_no_alert(db_session, funds, send):
    db = db_session
    subscribe(db, {"include_all_news": False, "include_preferreds": True})
    opened, live = (add_article(db, funds["GAB"], slug=slug, age_hours=500) for slug in ("opened", "live"))
    document = {"wire_key": "prn:1", "blocks": [{"type": "paragraph", "text": SERIES_K}]}
    assert save_reader_document(db, opened.id, document, alert=False) == "archived"
    assert save_reader_document(db, live.id, document) == "archived"
    assert [get_news_item(article.id, db=db).preferreds for article in (opened, live)] == [["GAB-K"], ["GAB-K"]]
    payload, = send()
    assert payload["article_ids"] == [live.id]


def test_notification_names_funds_before_their_series(db_session, funds):
    db = db_session
    article = add_article(
        db, funds["GAB"], funds["GDV"], slug="both", summary=f"{SERIES_K} 4.25% Series K Preferred Shares",
    )
    link_preferreds(db, article)
    db.commit()
    payload = build_push_payload(db, article_ids=[article.id], scope_keys=["all"])
    assert payload["body"].splitlines()[0] == "GAB, GDV, GAB-K, GDV-K"

