from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import event

from app.models import ArticleBody, ArticleEnrichment
from app.reader_links import _reviewed_link, release_links
from app.routes.news import get_news_item, list_news
from app.source_health import page_coverage
from tests.helpers import build_raw_feed_item, seed_article, seed_source

NOW = datetime(2026, 12, 21, 21, 30, tzinfo=timezone.utc)
ORIGINAL = "https://www.businesswire.com/news/home/20261221111111/en"
YAHOO = "https://finance.yahoo.com/markets/stocks/articles/distribution-213000123.html"
MIRROR = "https://mtrustcompany.marketminute.com/article/bizwire-2026-12-21-distribution"


@pytest.fixture
def stopped(db_session):
    db = db_session
    bw = seed_source(db)
    item = seed_article(db, canonical_url=ORIGINAL, published_at=NOW, title="Distribution")
    job = ArticleEnrichment(article_id=item.id, source_id=bw.id, page_url=ORIGINAL, feed_url=ORIGINAL,
                            status="held")
    db.add(job)
    yahoo = seed_source(db, code="yahoo", name="Yahoo Finance")
    raw = build_raw_feed_item(source=yahoo, article=item, feed_url="https://example.invalid/rss",
                              raw_guid="yahoo-id", raw_link=YAHOO + "?.tsrc=rss", raw_pub_date=NOW,
                              raw_title=item.title)
    db.add(raw)
    db.commit()
    return item, job, raw


def test_stopped_article_offers_validated_source_then_prefers_local_archive(db_session, stopped):
    db = db_session
    item, job, _ = stopped
    before = get_news_item(item.id, db)
    assert before.reader_status == "held"
    assert before.release_links.original_url == before.url == ORIGINAL
    assert before.release_links.alternate_url == YAHOO
    assert page_coverage(db)[0].linked == 1

    job.status = "expired"
    db.commit()
    only = list_news(db=db, include_unmapped=True).items[0]
    assert only.reader_status == "expired"
    assert only.release_links == before.release_links
    counts = page_coverage(db)[0]
    assert (counts.held, counts.linked, counts.expired, counts.expired_linked) == (0, 0, 1, 1)

    db.add(ArticleBody(article_id=item.id, wire_key="bw:20261221111111:en", body_json="{}"))
    db.commit()
    saved = get_news_item(item.id, db)
    assert saved.reader_status == "archived" and saved.release_links is None
    counts = page_coverage(db)[0]
    assert (counts.expired, counts.expired_archived, counts.expired_linked) == (1, 1, 0)


@pytest.mark.parametrize(("field", "value"), [
    ("raw_title", "Other distribution"), ("raw_pub_date", NOW + timedelta(seconds=1)),
    ("article_id", None), ("raw_link", "javascript:void(0)"),
    ("raw_link", YAHOO.replace(".com", ".com.attacker.invalid")),
    ("raw_link", YAHOO.replace(".com", ".com@attacker.invalid")),
    ("raw_link", YAHOO.replace("https:", "http:")),
    ("raw_link", "https://finance.yahoo.com/redirect?url=https://example.invalid"),
])
def test_unrelated_or_unsafe_syndicated_link_is_not_shown(db_session, stopped, field, value):
    item, _, raw = stopped
    setattr(raw, field, value)
    db_session.commit()
    assert get_news_item(item.id, db_session).release_links is None


def test_explicit_wire_id_beats_yahoo_but_conflicts_never_override(db_session, stopped):
    db = db_session
    item, job, _ = stopped
    source = seed_source(db, code="marketminute", name="MarketMinute")
    raw = build_raw_feed_item(source=source, article=item, feed_url="https://example.invalid/rss",
                              raw_guid="bw:20261221111111:en", raw_link=MIRROR,
                              raw_pub_date=NOW, raw_title=item.title)
    db.add(raw)
    db.commit()
    assert get_news_item(item.id, db).release_links.alternate_url == MIRROR
    raw.raw_guid = "bw:20261221111112:en"
    db.commit()
    assert get_news_item(item.id, db).release_links.alternate_url == YAHOO
    job.page_url = ORIGINAL.replace("111111", "222222")
    db.commit()
    assert get_news_item(item.id, db).release_links is None


def test_reviewed_issuer_copy_uses_its_public_wire_id_only():
    name, url = _reviewed_link("bw:20261124266656:en")
    assert name == "C1 Fund" and url.startswith("https://www.c1fund.com/news-events/press-releases/")
    assert _reviewed_link("bw:20261124266656:fr") is None


def test_no_query_for_empty_feed_and_one_batch_for_many_ids(db_session, stopped):
    db = db_session
    aid = stopped[0].id
    statements = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda *args: statements.append(args[2]))
    assert release_links(db, []) == {}
    assert statements == []
    assert release_links(db, range(aid, aid + 50))[aid].alternate_url == YAHOO
    assert len(statements) == 1
