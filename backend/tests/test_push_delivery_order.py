"""Regression checks for commits and ticker matches arriving out of order."""

from datetime import datetime, timezone

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app import push_alerts
from app.article_matching import upsert_article
from app.article_maintenance.dedupe import dedupe_articles_by_title
from app.config import Settings
from app.financialcontent.structured_body import save_reader_document
from app.models import Article, ArticleEnrichment, ArticleTicker, PushReceipt, PushSubscription, RawFeedItem, Source, Ticker
from app.push_scopes import configure_push_scopes
from app.reader_archive import load_reader_archive
from app.utils import sha256_str


def insert_article(db, slug, ticker_id):
    article, created, _ = upsert_article(
        db,
        source_code="yahoo",
        canonical_url=f"https://example.invalid/{slug}",
        title=f"Fund {slug} announces a distribution",
        summary=None,
        published_at=datetime.now(timezone.utc),
        source_name="Yahoo Finance",
        provider_name="Yahoo Finance",
    )
    assert created
    db.add(ArticleTicker(article_id=article.id, ticker_id=ticker_id))
    db.flush()
    return article.id


@pytest.mark.parametrize("scenario", ["in_order", "reversed_commits", "late_ticker_match"])
def test_each_newly_eligible_article_is_sent_once(disposable_postgres_engine, monkeypatch, scenario):
    engine = disposable_postgres_engine
    settings = Settings(_env_file=None)
    watchlist = scenario == "late_ticker_match"
    sent = []

    def record_send(_settings, *, subscription, payload):
        sent.extend(payload["article_ids"])
        return "success", None

    monkeypatch.setattr(push_alerts, "push_runtime_enabled", lambda _: True)
    monkeypatch.setattr(push_alerts, "_send_push_notification", record_send)

    def dispatch():
        with Session(engine) as db:
            result = push_alerts.check_and_send_alerts_locked(db, settings)
            assert result is not None and result["scanned"] == 1 and result["failed"] == 0

    with Session(engine) as db:
        db.add_all([Ticker(symbol="ABC"), Ticker(symbol="XYZ")])
        db.add(PushSubscription(
            endpoint="https://example.invalid/mock",
            key_p256dh="mock",
            key_auth="mock",
            manage_token_hash=sha256_str("test"),
            alert_scopes_json={
                "include_all_news": not watchlist,
                "watchlists": [{"id": "fund", "tickers": ["ABC"]}] if watchlist else [],
            },
            last_notified_json={"watchlist:fund": 0} if watchlist else {"all": 0},
        ))
        db.commit()
        symbols = dict(db.execute(select(Ticker.symbol, Ticker.id)).tuples().all())

    with Session(engine) as first, Session(engine) as second:
        low = insert_article(first, "North", symbols["XYZ" if watchlist else "ABC"])
        if scenario != "reversed_commits":
            first.commit()
        high = insert_article(second, "South", symbols["ABC"])
        assert low < high
        second.commit()
        dispatch()
        if scenario != "in_order":
            assert sent == [high]
        if watchlist:
            # Full-page enrichment has now found the watched ticker.
            first.add(ArticleTicker(article_id=low, ticker_id=symbols["ABC"]))
        first.commit()

    # A follow-up scan must pick up the newly visible match. A further scan
    # must leave both already delivered articles alone.
    dispatch()
    dispatch()
    assert sorted(sent) == [low, high], f"{scenario} delivered article IDs {sent}"
    with Session(engine) as db:
        assert db.scalar(select(PushSubscription.last_notified_json)) == {
            "watchlist:fund" if watchlist else "all": high,
        }
        assert set(db.scalars(select(PushReceipt.article_id).where(PushReceipt.sent_at.is_not(None)))) == {low, high}


def test_watchlist_edit_preserves_pending_and_avoids_replays(db_session, monkeypatch):
    db = db_session
    abc, xyz = Ticker(symbol="ABC"), Ticker(symbol="XYZ")
    db.add_all([abc, xyz])
    db.flush()
    old = insert_article(db, "Old", abc.id)
    other = insert_article(db, "Other", xyz.id)
    sub = PushSubscription(endpoint="https://example.invalid", key_p256dh="mock", key_auth="mock",
                           manage_token_hash=sha256_str("test"), active=True)
    original = {"include_all_news": False, "watchlists": [{"id": "test", "tickers": ["ABC"]}]}
    configure_push_scopes(db, sub, original)
    db.add(sub)
    db.commit()
    pending = insert_article(db, "Pending", abc.id)
    db.commit()
    both = {"include_all_news": True, "watchlists": [{"id": "test", "tickers": ["ABC", "XYZ"]}]}
    configure_push_scopes(db, sub, both)
    db.commit()
    assert set(db.scalars(select(PushReceipt.article_id))) == {old, other}
    settings = Settings(_env_file=None, push_max_per_cycle=1)
    monkeypatch.setattr(push_alerts, "push_runtime_enabled", lambda _: True)
    sent = []

    def record_send(_settings, *, subscription, payload):
        sent.extend(payload["article_ids"])
        return "success", None

    monkeypatch.setattr(push_alerts, "_send_push_notification", record_send)
    later = insert_article(db, "Later", xyz.id)
    db.commit()
    for _ in range(3):
        push_alerts.check_and_send_alerts(db, settings)
    assert sent == [pending, later]
    # Remove and restore the watchlist. A repeat sync or a rename cannot re-alert.
    configure_push_scopes(db, sub, original)
    db.commit()
    assert push_alerts.check_and_send_alerts(db, settings)["sent"] == 0


def test_batch_limit_applies_across_watchlists_and_failed_send_is_retried(db_session, monkeypatch):
    db = db_session
    abc, xyz = Ticker(symbol="ABC"), Ticker(symbol="XYZ")
    db.add_all([abc, xyz])
    db.flush()
    sub = PushSubscription(endpoint="https://example.invalid", key_p256dh="mock", key_auth="mock",
                           manage_token_hash=sha256_str("test"), active=True)
    configure_push_scopes(db, sub, {"include_all_news": False, "watchlists": [
        {"id": "a", "tickers": ["ABC"]}, {"id": "b", "tickers": ["XYZ"]},
    ]})
    db.add(sub)
    db.commit()
    first = insert_article(db, "First", xyz.id)
    second = insert_article(db, "Second", abc.id)
    db.commit()
    settings = Settings(_env_file=None, push_max_per_cycle=1)
    monkeypatch.setattr(push_alerts, "push_runtime_enabled", lambda _: True)
    sent = []

    def record_send(_settings, *, subscription, payload):
        sent.append((payload["article_ids"], payload["scope_keys"]))
        return ("failed", "timeout") if len(sent) == 1 else ("success", None)

    monkeypatch.setattr(push_alerts, "_send_push_notification", record_send)
    assert push_alerts.check_and_send_alerts(db, settings)["failed"] == 1
    assert db.scalar(select(PushReceipt)) is None
    for _ in range(3):
        push_alerts.check_and_send_alerts(db, settings)
    assert sent == [([first], ["watchlist:b"]), ([first], ["watchlist:b"]), ([second], ["watchlist:a"])]


def test_legacy_baseline_and_merge_preserve_subscription_history(db_session, monkeypatch):
    db = db_session
    ticker = Ticker(symbol="ABC")
    db.add(ticker)
    db.flush()
    old = insert_article(db, "Earlier", ticker.id)
    pending = insert_article(db, "Later", ticker.id)
    sub = PushSubscription(endpoint="https://example.invalid", key_p256dh="mock", key_auth="mock",
                           manage_token_hash=sha256_str("test"), alert_scopes_json={"include_all_news": True},
                           last_notified_json={"all": old})
    db.add(sub)
    db.commit()
    monkeypatch.setattr(push_alerts, "push_runtime_enabled", lambda _: True)
    monkeypatch.setattr(push_alerts, "_send_push_notification", lambda *args, **kwargs: ("success", None))
    settings = Settings(_env_file=None)
    assert push_alerts.check_and_send_alerts(db, settings)["sent"] == 1
    assert db.get(PushReceipt, (sub.id, old)).sent_at is None
    assert db.get(PushReceipt, (sub.id, pending)).sent_at is not None
    source = Source(code="yahoo", name="Yahoo Finance", base_url="https://example.invalid")
    db.add(source)
    db.flush()
    for article_id in (old, pending):
        db.add(RawFeedItem(article_id=article_id, source_id=source.id, feed_url="https://example.invalid/feed",
                           raw_guid=str(article_id)))
    earlier = db.get(Article, old)
    duplicate = db.get(Article, pending)
    duplicate.title = earlier.title
    duplicate.title_normalized_hash = earlier.title_normalized_hash
    url = "https://www.businesswire.com/news/home/20261211123456/en"
    db.add(ArticleEnrichment(article_id=old, source_id=source.id, page_url=url, feed_url=url, status="held"))
    db.commit()
    save_reader_document(db, old, {
        "version": 1, "wire_key": "bw:20261211123456:en", "title": earlier.title,
        "source_url": url, "original_url": url, "published_at": datetime.now(timezone.utc).isoformat(),
        "blocks": [{"type": "paragraph", "text": "Verified release."}],
    })
    assert dedupe_articles_by_title(db)["merged_articles"] == 1
    assert load_reader_archive(db, pending)["blocks"][0]["text"] == "Verified release."
    assert load_reader_archive(db, old) is None
    assert db.get(ArticleEnrichment, pending).status == "held"
    assert db.scalars(select(PushReceipt)).one().sent_at is not None
    assert push_alerts.check_and_send_alerts(db, settings)["sent"] == 0
