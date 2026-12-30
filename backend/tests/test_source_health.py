from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.config import Settings
from app.database import get_db
from app.financialcontent.health import listing_health
from app.financialcontent.store import Store
from app.models import ArticleBody, ArticleEnrichment, FeedPollState, Source, SourcePageControl
from app.page_access import control_keys
from app.routes import status
from app.routes.news import list_news
from app.source_health import feed_problems, listing_problem, page_coverage, polling_problems, source_activity, source_problems
from app.sources import BUSINESSWIRE_FEEDS, PRNEWSWIRE_FEEDS, build_source_feeds, seed_sources
from tests.helpers import seed_article

NOW = datetime(2026, 12, 28, 14, tzinfo=timezone.utc)
ROUTES = {"first": "https://example.invalid/1", "second": "https://example.invalid/2"}


@pytest.fixture
def config(db_session):
    config = Settings(_env_file=None, source_enable_yahoo=False, source_enable_gn=False)
    seed_sources(db_session, build_source_feeds(config, db_session))
    return config


def fail(db, url, count, backoff_until=None):
    db.add(FeedPollState(feed_url=url, failure_count=count, backoff_until=backoff_until))
    db.commit()


def test_single_failures_are_not_reported(db_session, config):
    for feed in BUSINESSWIRE_FEEDS:
        fail(db_session, feed.url, 2, NOW + timedelta(seconds=40))
    assert feed_problems(db_session, config, NOW) == {}


def test_repeated_failures_and_lasting_refusals_are_reported(db_session, config):
    for feed in BUSINESSWIRE_FEEDS:
        fail(db_session, feed.url, 3)
    fail(db_session, PRNEWSWIRE_FEEDS[0], 1, datetime.max.replace(tzinfo=timezone.utc))
    fail(db_session, "https://example.invalid/feed-no-longer-polled", 9)
    assert feed_problems(db_session, config, NOW) == {
        "Business Wire": "not answering",
        "PR Newswire": f"1 of {len(PRNEWSWIRE_FEEDS) + 1} feeds not answering",  # Its own list counts too.
    }
    db_session.scalars(select(Source).where(Source.code == "businesswire")).one().enabled = False
    db_session.commit()
    assert "Business Wire" not in feed_problems(db_session, config, NOW)


@pytest.fixture
def listing(tmp_path):
    store = Store(tmp_path / "listing.sqlite")
    start = NOW.timestamp()

    def poll(route, status, at=0):
        assert store.begin_listing(route, now=start + at, interval=0) is not None
        store.finish_listing(route, status=status, now=start + at, items=[] if status == 200 else None)

    def problem(at=0, *, active=True, failing_since=None):
        health = listing_health(store.inspect(), ROUTES, active=active, now=start + at)
        since = {route: start + began for route, began in (failing_since or {}).items()}
        snapshot = {"status": "running", "listing_health": health, "failing_since": since}
        return listing_problem(snapshot, NOW + timedelta(seconds=at))

    return poll, problem, store


def test_listing_warns_only_after_five_minutes_of_failures(listing):
    poll, problem, _ = listing
    poll("second", 304, at=290)
    poll("first", 500, at=300)
    assert problem(301, failing_since={"first": 300}) is None
    assert problem(301, failing_since={"first": 10}) is None
    assert problem(311, failing_since={"first": 10}) == "1 of 2 pages not answering"
    assert problem(311, failing_since={"first": 10}, active=False) is None
    assert problem(700, failing_since={"first": 300}) == "2 of 2 pages not answering"  # No request has finished for minutes.


def test_refused_listing_is_reported_even_outside_its_hours(listing):
    poll, problem, _ = listing
    poll("first", 200)
    poll("second", 410)
    assert problem(10) == "1 of 2 pages stopped after a refusal (410)"
    assert problem(10, active=False) == "1 of 2 pages stopped after a refusal (410)"
    poll("first", 403, at=60)  # Refusing access applies to the whole site.
    assert problem(70) == "2 of 2 pages stopped after a refusal (403, 410)"


def test_long_wait_requested_by_the_site_is_reported(listing):
    poll, problem, store = listing
    poll("first", 200)
    assert store.begin_listing("second", now=NOW.timestamp(), interval=0) is not None
    store.finish_listing("second", status=429, now=NOW.timestamp(), retry_until=NOW.timestamp() + 3600)
    assert problem(10) == "asked us to wait"
    assert problem(3400) != "asked us to wait"


def test_worker_and_scheduler_states(db_session, config):
    assert listing_problem({"status": "failed"}, NOW) == "stopped by an error, restarting"
    assert listing_problem({"status": "disabled"}, NOW) is None
    listings = {"MarketMinute": {"status": "failed"}}
    assert source_problems(db_session, config, scheduler={"status": "running"}, listings=listings) == {
        "MarketMinute": "stopped by an error, restarting",
    }
    for stopped in (None, {"status": "stopped"}):
        assert source_problems(db_session, config, scheduler=stopped, listings={}) == {"News polling": "stopped"}


def test_status_route(db_session, config, monkeypatch):
    app = FastAPI()
    app.include_router(status.status_router)
    app.dependency_overrides[get_db] = lambda: db_session
    monkeypatch.setattr(status, "get_settings", lambda: config)
    monkeypatch.setattr(status, "get_scheduler", lambda: SimpleNamespace(snapshot=lambda: {"status": "running"}))
    # The route runs in a worker thread, which an in-memory SQLite session cannot join.
    monkeypatch.setattr("app.source_health.feed_problems", lambda *_: {})
    monkeypatch.setattr(status, "page_coverage", lambda _: [])
    client = TestClient(app)
    assert client.get("/sources/status").json() == {"problems": [], "sources": [], "coverage": []}
    app.state.marketminute_worker = SimpleNamespace(snapshot=lambda: {"status": "failed"})
    assert client.get("/sources/status").json() == {
        "problems": [{"source": "MarketMinute", "problem": "stopped by an error, restarting"}],
        "sources": [{"source": "MarketMinute", "status": "failed", "last_success_at": None}],
        "coverage": [],
    }


@pytest.mark.parametrize("state,field", [
    ("polling", "started_at"), ("waiting", "finished_at"), ("queued", "queued_at"), ("error", "started_at"),
])
def test_stalled_job_is_not_hidden_by_healthy_workers(state, field, config, db_session):
    now = datetime.now(timezone.utc)
    row = {"source": "businesswire", "name": "Business Wire", "status": state,
           field: (now - timedelta(minutes=10)).isoformat()}
    snapshot = {"status": "running", "sources": {
        "bw": row,
        "prn": {"source": "prnewswire", "status": "waiting", "finished_at": now.isoformat()},
    }}
    assert set(source_problems(db_session, config, scheduler=snapshot, listings={})) == {"Business Wire"}
    row[field] = now.isoformat()
    assert polling_problems(snapshot, now) == {}
    row.update(status="inactive", consecutive_failures=12)
    assert polling_problems(snapshot, now) == {}


def test_monitoring_respects_cooldown_and_flags_partial_yahoo_failures():
    old = (NOW - timedelta(seconds=310)).isoformat()
    good = {"source": "yahoo", "name": "Yahoo Finance", "status": "waiting", "finished_at": old, "last_success_at": old}
    bad = {**good, "consecutive_failures": 3}
    scheduler = {"status": "running", "cooldown_seconds": 60, "sources": {"a": good, "b": bad}}
    assert polling_problems(scheduler, NOW) == {"yahoo": "polls repeatedly failing"}
    assert len(source_activity(scheduler, {})) == 1
    bad["consecutive_failures"] = 0
    assert polling_problems(scheduler, NOW) == {}
    assert listing_problem({"status": "running", "updated_at": old}, NOW) is not None
    assert listing_problem({"status": "outside_hours", "updated_at": old}, NOW) is None


def test_metrics_age_frozen_workers_at_scrape_time_and_clear_on_recovery(monkeypatch):
    from app import main

    old = (datetime.now(timezone.utc) - timedelta(minutes=8)).isoformat()
    job = {"source": "yahoo", "status": "polling", "started_at": old}
    listing = {"status": "running", "updated_at": old}
    monkeypatch.setattr(main, "get_scheduler", lambda: SimpleNamespace(
        snapshot=lambda: {"status": "running", "sources": {"yahoo/1": job}},
    ))
    monkeypatch.setattr(main.app.state, "marketminute_worker", SimpleNamespace(snapshot=lambda: listing), raising=False)
    report = main.metrics().body.decode()
    assert 'source_poll_unhealthy{source="yahoo"} 1.0' in report
    assert 'source_poll_unhealthy{source="marketminute"} 1.0' in report
    assert 'source_poll_unhealthy{source="businesswire"} 0.0' in report
    assert "yahoo/1" not in report
    job["started_at"] = listing["updated_at"] = datetime.now(timezone.utc).isoformat()
    report = main.metrics().body.decode()
    assert 'source_poll_unhealthy{source="yahoo"} 0.0' in report
    assert 'source_poll_unhealthy{source="marketminute"} 0.0' in report


def test_normal_provider_pause_is_visible_but_does_not_count_as_a_stall():
    job = {"source": "businesswire", "name": "Business Wire", "status": "waiting",
           "finished_at": NOW.isoformat(), "feed_outcomes": {"skipped_backoff": 2}, "consecutive_failures": 1}
    scheduler = {"status": "running", "sources": {"businesswire": job}}
    assert polling_problems(scheduler, NOW) == {}
    assert source_activity(scheduler, {})[0].status == "backoff"
    scheduler["status"] = "stopped"
    assert source_activity(scheduler, {}) == []


def test_held_checks_are_separate_from_poll_failures_and_count_archives(config, db_session):
    db = db_session
    source_id = db.scalar(select(Source.id).where(Source.code == "businesswire"))
    for n, code in enumerate([403, 307, 404]):
        item = seed_article(db, slug=f"held-{n}", published_at=NOW)
        url = f"http://www.businesswire.com/news/home/1000{n}/en/Report"
        _, key = control_keys(url, "businesswire", "businesswire.com")
        db.add(SourcePageControl(key=key, refusal_status=code))
        db.add(ArticleEnrichment(article_id=item.id, source_id=source_id, page_url=url, feed_url=url, status="held"))
        if n == 1:
            db.add(ArticleBody(article_id=item.id, wire_key="bw:10001:en", body_json="{}"))
    db.commit()
    assert page_coverage(db)[0].model_dump() == {
        "source": "Business Wire", "held": 3, "archived": 1, "forbidden": 1, "redirected": 1,
        "linked": 0, "expired": 0, "expired_archived": 0, "expired_linked": 0,
    }
    news = list_news(db=db, include_unmapped=True)
    assert [row.reader_status for row in news.items] == ["held", "archived", "held"]
    assert source_problems(db, config, scheduler={"status": "running"}, listings={}) == {}
