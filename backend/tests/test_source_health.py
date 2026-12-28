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
from app.models import FeedPollState, Source
from app.routes import status
from app.source_health import feed_problems, listing_problem, source_problems
from app.sources import BUSINESSWIRE_FEEDS, PRNEWSWIRE_FEEDS, build_source_feeds, seed_sources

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
        "PR Newswire": f"1 of {len(PRNEWSWIRE_FEEDS)} feeds not answering",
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
    client = TestClient(app)
    assert client.get("/sources/status").json() == {"problems": []}
    app.state.marketminute_worker = SimpleNamespace(snapshot=lambda: {"status": "failed"})
    assert client.get("/sources/status").json() == {
        "problems": [{"source": "MarketMinute", "problem": "stopped by an error, restarting"}],
    }
