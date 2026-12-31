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
from app.utils import to_utc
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
        source_enable_finanznachrichten=False,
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


def test_each_minute_asks_the_other_spelling_so_no_copy_is_a_minute_old(db_session):
    rss, atom = next(s for s in build_source_feeds(settings(), db_session) if s.code == "globenewswire").feeds
    assert rss.seconds != atom.seconds and atom.url == rss.url.replace("/RssFeed/", "/AtomFeed/")
    for feed, other in ((rss, rss.url.replace("/RssFeed/", "/rssfeed/")), (atom, atom.url.replace("/AtomFeed/", "/atomfeed/"))):
        asked = [feed.address(PUBLISHED + timedelta(minutes=minute)) for minute in range(3)]
        assert asked == [feed.url, other, feed.url] and other != feed.url


def test_both_forms_of_a_feed_save_the_same_release_once(db_session, monkeypatch):
    seed_ticker(db_session, symbol="HERZ", fund_name="Herzfeld Credit Income Fund")
    text = "Herzfeld Credit Income Fund (NASDAQ: HERZ) shared its latest monthly update."
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    forms = {
        "rss": f"""<rss version="2.0"><channel><title>Press releases</title><item><title>{TITLE}</title><guid>{WIRE}</guid>
            <link>{WIRE}</link><description>{text}</description><pubDate>{minute:%a, %d %b %Y %H:%M} GMT</pubDate></item></channel></rss>""",
        "atom": f"""<feed xmlns="http://www.w3.org/2005/Atom"><title type="text">Press releases</title><entry><id>{WIRE}</id>
            <title type="text">{TITLE}</title><summary type="html">{text}</summary><published>{minute:%Y-%m-%dT%H:%M}:12Z</published>
            <updated>TIME OF THE REQUEST</updated><link rel="alternate" href="{WIRE}" /></entry></feed>""",
    }
    requests, processed = [], []

    def fetch(*, feed_url, **_):
        requests.append(feed_url)
        form = forms["atom" if "/atomfeed/" in feed_url.lower() else "rss"]
        form = form.replace("TIME OF THE REQUEST", f"{minute + timedelta(seconds=len(requests)):%Y-%m-%dT%H:%M:%S}Z")
        return httpx.Response(200, content=form.encode(), request=httpx.Request("GET", feed_url))

    process = article_ingest._process_single_entry
    monkeypatch.setattr(article_ingest, "_fetch_feed_with_retries", fetch)
    monkeypatch.setattr(article_ingest, "_process_single_entry", lambda *args, **options: (
        processed.append(options["feed_url"]), process(*args, **options))[1])
    config = settings(source_enable_yahoo=False)
    feeds = build_source_feeds(config, db_session)
    seed_sources(db_session, feeds)
    for expected in (1, 0, 0):
        details, _, added, errors, _ = run_feed_ingestion(db_session, config, source_feeds=feeds)
        assert (added, errors, [d["items_seen"] for d in details]) == (expected, 0, [1, 1])
    assert len(requests) == 6 and processed == GLOBENEWSWIRE_FEEDS  # Later looks see nothing new.
    assert db_session.scalar(select(func.count()).select_from(Article)) == 1
    row = db_session.scalar(select(RawFeedItem))
    assert [row.feed_url, *row.raw_payload_json["_alt_feed_urls"]] == GLOBENEWSWIRE_FEEDS
    assert to_utc(row.raw_pub_date) == to_utc(db_session.scalar(select(Article.published_at))) == minute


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
    assert len(calls) == 4 and not notifications
    assert db.scalar(select(func.count()).select_from(RawFeedItem)) == 0
    assert poll([gnw]) == 0 and len(calls) == 4
    db.execute(update(FeedPollState).values(backoff_until=None))
    db.commit()
    dates.insert(0, PUBLISHED)
    assert poll([yahoo, gnw] if yahoo_first else [gnw, yahoo]) == 1
    assert len(calls) == 8 and all(h["If-None-Match"] == '"abc"' for _, h in calls[4:])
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
