"""Repeat polls skip unchanged items without hiding anything that needs a new check."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import feedparser
import pytest
from sqlalchemy import event, func, select

from app import article_ingest
from app.models import Article, RawFeedItem
from app.settled_entries import RECHECK_INTERVAL, SettledEntry, entry_fingerprint, split_settled_entries
from tests.helpers import FakeRssResponse, call_ingest, seed_article, seed_source, seed_ticker

FEED = "https://example.com/feed-a.xml"
OTHER_FEED = "https://example.com/feed-b.xml"
UNMAPPED = "Acme Robotics opens a new plant"
MAPPED = "Gabelli Equity Trust (NYSE: GAB) declares distribution"


def rss(*titles: str, base: str = "https://example.com/story") -> bytes:
    items = "".join(
        f"<item><title>{title}</title><link>{base}/{i}</link><guid>guid-{i}</guid>"
        f"<pubDate>Mon, 21 Dec 2026 10:{i:02d}:00 GMT</pubDate><description>Details {i}.</description></item>"
        for i, title in enumerate(titles)
    )
    return f"<rss version='2.0'><channel><title>Feed</title>{items}</channel></rss>".encode()


class Poller:
    """Poll a feed and report which items were checked and how many rows were rewritten."""

    def __init__(self, db, source, monkeypatch):
        self.db, self.source = db, source
        self.content = b""
        self.checked: list[str] = []
        self.raw_updates = 0
        process = article_ingest._process_single_entry

        def fetch(**_kwargs):
            response = FakeRssResponse()
            response.content = self.content
            return response

        def spy(*args, **kwargs):
            self.checked.append(kwargs["prepared"].title)
            return process(*args, **kwargs)

        monkeypatch.setattr(article_ingest, "_fetch_feed_with_retries", fetch)
        monkeypatch.setattr(article_ingest, "_process_single_entry", spy)

    def __call__(self, content: bytes, *, feed_url: str = FEED, **kwargs) -> dict:
        self.content, self.checked, self.raw_updates = content, [], 0

        def count(_conn, _cursor, sql, *_args):
            self.raw_updates += sql.startswith("UPDATE raw_feed_items")

        event.listen(self.db.get_bind(), "before_cursor_execute", count)
        try:
            result = call_ingest(self.db, self.source, feed_url, **kwargs)
        finally:
            event.remove(self.db.get_bind(), "before_cursor_execute", count)
        assert result["status"] == "success", result
        return result


@pytest.fixture
def poll(db_session, monkeypatch):
    return Poller(db_session, seed_source(db_session, code="yahoo", name="Yahoo Finance"), monkeypatch)


def gab(db) -> dict:
    ticker = seed_ticker(db, symbol="GAB")
    db.commit()
    return {"known_symbols": {"GAB"}, "symbol_to_id": {"GAB": ticker.id}}


def test_unchanged_items_are_not_checked_or_rewritten(db_session, poll):
    registry = gab(db_session)
    feed = rss(UNMAPPED, MAPPED)
    first = poll(feed, **registry)
    assert (first["items_inserted"], len(poll.checked)) == (1, 2)

    second = poll(feed, **registry)
    assert (second["items_seen"], second["items_inserted"]) == (2, 0)
    assert (poll.checked, poll.raw_updates) == ([], 0)


def test_only_new_or_edited_items_are_checked(db_session, poll):
    poll(rss(UNMAPPED, "Second story"))
    poll(rss(UNMAPPED, "Second story, corrected", "Third story"))
    assert poll.checked == ["Second story, corrected", "Third story"]


def test_ticker_registry_change_rechecks_unmapped_items(db_session, poll):
    feed = rss(MAPPED)
    assert poll(feed)["items_inserted"] == 0
    assert poll(feed, **gab(db_session))["items_inserted"] == 1


def test_policy_change_rechecks_unmapped_items(poll):
    feed = rss(UNMAPPED)
    poll(feed)
    poll(feed, persistence_policy_override="general_allowed")
    assert poll.checked == [UNMAPPED]


def test_item_joins_an_article_published_later_by_another_source(db_session, poll):
    feed = rss(UNMAPPED)
    poll(feed)
    article = seed_article(db_session, canonical_url="https://example.com/story/0", title=UNMAPPED)
    db_session.commit()

    poll(feed)
    assert poll.checked == [UNMAPPED]
    assert db_session.scalar(select(RawFeedItem.article_id)) == article.id


def test_item_is_restored_after_its_article_is_removed(db_session, poll):
    registry, feed = gab(db_session), rss(MAPPED)
    poll(feed, **registry)
    poll(feed, **registry)
    assert poll.checked == []

    db_session.query(RawFeedItem).update({"article_id": None})
    db_session.query(Article).delete()
    db_session.commit()
    assert poll(feed, **registry)["items_inserted"] == 1


def test_item_that_failed_is_checked_again(db_session, poll, monkeypatch):
    process, failures = article_ingest._process_single_entry, [ValueError("malformed")]

    def fail_once(*args, **kwargs):
        if failures:
            raise failures.pop()
        return process(*args, **kwargs)

    monkeypatch.setattr(article_ingest, "_process_single_entry", fail_once)
    poll(rss(UNMAPPED))
    assert db_session.scalar(select(func.count()).select_from(RawFeedItem)) == 0
    poll(rss(UNMAPPED))
    assert db_session.scalar(select(func.count()).select_from(RawFeedItem)) == 1


def test_pending_page_work_runs_when_due_and_not_before(db_session, monkeypatch):
    poll = Poller(db_session, seed_source(db_session, code="globenewswire", name="GlobeNewswire"), monkeypatch)
    registry = gab(db_session)
    feed = rss("Fund update", base="https://www.globenewswire.com/news-release/2026/12/21/1234567/0/en")
    pages = [None, {"GAB": ("gnw_table", 0.95)}]
    monkeypatch.setattr(article_ingest, "_extract_source_fallback_tickers", lambda *a, **k: pages.pop(0))
    monkeypatch.setattr(article_ingest, "_source_page_fetch_requires_network", lambda *a, **k: True)

    poll(feed, **registry)
    assert len(pages) == 1
    poll(feed, **registry)
    assert (poll.checked, len(pages)) == ([], 1)

    row = db_session.scalar(select(RawFeedItem))
    payload = dict(row.raw_payload_json)
    due = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    payload["_page_enrichment"] = {**payload["_page_enrichment"], "next_retry_at": due}
    row.raw_payload_json = payload
    db_session.commit()
    assert poll(feed, **registry)["items_inserted"] == 1
    assert pages == []


def test_page_without_a_fund_is_not_read_again_on_the_next_poll(db_session, monkeypatch):
    poll = Poller(db_session, seed_source(db_session, code="globenewswire", name="GlobeNewswire"), monkeypatch)
    registry, reads = gab(db_session), []
    feed = rss("Fund update", base="https://www.globenewswire.com/news-release/2026/12/21/1234567/0/en")
    monkeypatch.setattr(
        article_ingest, "_extract_source_fallback_tickers", lambda *a, **k: reads.append(a) or {},
    )
    poll(feed, **registry)
    poll(feed, **registry)
    assert (poll.checked, len(reads)) == ([], 1)


def test_known_item_in_a_second_feed_is_recorded_once(db_session, poll):
    registry, feed = gab(db_session), rss(MAPPED)
    poll(feed, **registry)
    poll(feed, feed_url=OTHER_FEED, **registry)
    row = db_session.scalar(select(RawFeedItem))
    assert row.raw_payload_json["_alt_feed_urls"] == [OTHER_FEED]
    seen_at = row.fetched_at

    # Forget the feed's memory, as a restart would: the row itself is still current.
    article_ingest.remember_settled_entries(
        db_session, source_id=poll.source.id, feed_url=OTHER_FEED, context=(), entries={},
    )
    poll(feed, feed_url=OTHER_FEED, **registry)
    assert (poll.checked, poll.raw_updates) == ([MAPPED], 0)
    assert db_session.scalar(select(RawFeedItem.fetched_at)) == seen_at


@pytest.mark.filterwarnings("error::DeprecationWarning")
def test_fingerprint_distinguishes_an_explicit_update_from_an_rss_publication():
    entry = feedparser.parse(rss(MAPPED)).entries[0]
    [item] = article_ingest.prepare_feed_entries([entry], datetime.now(timezone.utc))
    before = entry_fingerprint(item)
    entry["updated"] = entry["published"]
    assert entry_fingerprint(item) != before


@pytest.mark.parametrize(("age", "expected"), [(timedelta(minutes=59), 0), (RECHECK_INTERVAL, 1)])
def test_every_item_is_rechecked_after_the_interval(db_session, age, expected):
    settled_at = datetime(2026, 12, 21, 12, tzinfo=timezone.utc)
    [item] = article_ingest.prepare_feed_entries(
        [{"title": UNMAPPED, "link": "https://example.com/a", "id": "a"}], settled_at,
    )
    pending, carried = split_settled_entries(
        db_session,
        prepared_entries=[item],
        settled={entry_fingerprint(item): SettledEntry(attached=False, recheck_at=settled_at + RECHECK_INTERVAL)},
        recorded_guids=set(),
        recorded_pairs=set(),
        now=settled_at + age,
    )
    assert (len(pending), len(carried)) == (expected, 1 - expected)
