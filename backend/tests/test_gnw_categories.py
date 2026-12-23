from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import httpx
import pytest
from sqlalchemy import func, select, update

from app import article_ingest
from app.config import Settings
from app.ingestion import run_feed_ingestion
from app.models import Article, FeedPollState, RawFeedItem
from app.sources import GLOBENEWSWIRE_FEEDS, GNW_CATEGORY_FEEDS, build_source_feeds, seed_sources
from scripts.gnw_category_timing import build_report
from tests.helpers import seed_ticker

PUBLISHED = datetime(2026, 12, 11, 21, 0, tzinfo=timezone.utc)
START = PUBLISHED - timedelta(minutes=5)
TITLE = "Herzfeld Credit Income Fund Announces a November NAV Update"
WIRE = "https://www.globenewswire.com/news-release/2026/12/11/3420244/0/en/herzfeld.html"
YAHOO = "https://finance.yahoo.com/news/herzfeld-210000.html"


def settings(**overrides):
    return Settings(
        _env_file=None,
        source_enable_bw=False,
        source_enable_prn=False,
        postcommit_enrichment_enabled=False,
        **overrides,
    )


def test_activation_is_explicit_and_continuous_across_weekends(db_session):
    def urls(config, when):
        return [
            f.url
            for source in build_source_feeds(config, db_session, now=when)
            if source.code == "globenewswire"
            for f in source.feeds
        ]

    active = settings(globenewswire_category_start=START)
    assert urls(settings(), START) == GLOBENEWSWIRE_FEEDS
    assert urls(active, START - timedelta(seconds=1)) == GLOBENEWSWIRE_FEEDS
    assert urls(active, START + timedelta(days=1)) == [*GLOBENEWSWIRE_FEEDS, *GNW_CATEGORY_FEEDS]
    assert not urls(settings(source_enable_gn=False, globenewswire_category_start=START), PUBLISHED)


def response(url, link, published):
    items = []
    for i, stamp in enumerate(published):
        address = link + (f"?copy={i}" if i else "")
        date = f"<pubDate>{format_datetime(stamp)}</pubDate>" if stamp else ""
        items.append(f"""<item><title>{TITLE}</title><guid>{address}</guid><link>{address}</link>
            <description>Herzfeld Credit Income Fund (NASDAQ: HERZ) shared its latest monthly update.</description>
            {date}</item>""")
    xml = '<rss version="2.0"><channel><title>Press releases</title>' + "".join(items) + "</channel></rss>"
    return httpx.Response(200, content=xml.encode(), headers={"ETag": '"abc"'}, request=httpx.Request("GET", url))


@pytest.mark.parametrize("yahoo_first", [False, True])
def test_categories_share_one_article_and_keep_first_receipts(db_session, monkeypatch, yahoo_first):
    class Clock(datetime):
        instant = PUBLISHED + timedelta(seconds=10)

        @classmethod
        def now(cls, tz=None):
            cls.instant += timedelta(milliseconds=10)
            return cls.instant.astimezone(tz) if tz else cls.instant.replace(tzinfo=None)

    monkeypatch.setattr(article_ingest, "datetime", Clock)
    db = db_session
    seed_ticker(db, symbol="HERZ", fund_name="Herzfeld Credit Income Fund")
    config = settings(globenewswire_category_start=START)
    feeds = build_source_feeds(config, db, now=PUBLISHED)
    seed_sources(db, feeds)
    gnw = next(s for s in feeds if s.code == "globenewswire")
    gnw.feeds = [f for f in gnw.feeds if f.url in GNW_CATEGORY_FEEDS]
    yahoo = next(s for s in feeds if s.code == "yahoo")
    calls = []
    notifications = []
    dates = [START, START - timedelta(days=2), None]

    def fetch(url, timeout, headers):
        calls.append((url, headers))
        return response(url, WIRE, dates)

    monkeypatch.setattr(article_ingest, "_fetch_issuer_feed", fetch)
    monkeypatch.setattr(
        article_ingest, "_fetch_feed_with_retries", lambda **opts: response(opts["feed_url"], YAHOO, [PUBLISHED])
    )
    monkeypatch.setattr(article_ingest, "notify_new_articles", lambda db, count: notifications.append(count))

    def poll(sources):
        details, _, added, errors, _ = run_feed_ingestion(db, config, source_feeds=sources)
        assert errors == 0, details
        return added

    assert poll([gnw]) == 0
    assert len(calls) == 3 and not notifications
    assert db.scalar(select(func.count()).select_from(RawFeedItem)) == 0
    assert poll([gnw]) == 0 and len(calls) == 3
    db.execute(update(FeedPollState).values(backoff_until=None))
    db.commit()
    dates.insert(0, PUBLISHED)
    assert poll([yahoo, gnw] if yahoo_first else [gnw, yahoo]) == 1
    assert len(calls) == 6 and all(h["If-None-Match"] == '"abc"' for _, h in calls[3:])
    assert db.scalar(select(func.count()).select_from(Article)) == 1
    assert db.scalar(select(func.count()).select_from(RawFeedItem)) == 2
    wire = db.scalar(select(RawFeedItem).where(RawFeedItem.raw_link == WIRE))
    assert {wire.feed_url, *wire.raw_payload_json["_alt_feed_urls"]} == set(GNW_CATEGORY_FEEDS)
    assert notifications == [1]
    report = build_report(db, START)
    assert report["also_seen_on_yahoo"] == report["category_releases"] == 1
    release = report["releases"][0]
    assert release["wire_id"] == "3420244" and release["tickers"] == ["HERZ"]
    assert set(release["first_received_utc"]) == {*GNW_CATEGORY_FEEDS.values(), "Yahoo Finance"}
    assert all((lead < 0) == yahoo_first for lead in release["yahoo_minus_category_seconds"].values())

    db.execute(update(FeedPollState).values(backoff_until=None))
    db.commit()
    assert poll([gnw, yahoo]) == 0 and notifications == [1]
    assert build_report(db, START)["releases"] == [release]
    yahoo_row = db.scalar(select(RawFeedItem).where(RawFeedItem.raw_link == YAHOO))
    yahoo_row.raw_pub_date = PUBLISHED + timedelta(minutes=1)
    db.commit()
    assert build_report(db, START)["also_seen_on_yahoo"] == 0
