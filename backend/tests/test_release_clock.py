import asyncio
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from itertools import pairwise
import threading
import time
from types import SimpleNamespace

import pytest

from app.config import Settings
from app.financialcontent import runtime
from app.release_clock import next_look
from app.source_scheduler import EMPTY_SYNC, SourceCoordinator, next_due, source_plan
from app.sources import FeedDef, SourceFeed, build_source_feeds
from tests.helpers import seed_ticker

MINUTE = datetime(2026, 12, 30, 21, 5, tzinfo=timezone.utc).timestamp()


@pytest.mark.parametrize("now, expected", [
    (0, 4), (4, 4), (4.01, 8), (8.5, 64), (59.99, 64), (60, 64),
])
def test_next_look_is_the_first_of_the_seconds_that_is_still_to_come(now, expected):
    assert next_look(MINUTE + now, (8, 4)) == MINUTE + expected


@pytest.mark.parametrize("now, expected", [(0, 190), (190, 190), (190.1, 2410), (2411, 3790), (3599.9, 3790)])
def test_a_look_can_be_limited_to_certain_minutes_of_an_hour(now, expected):
    hour = MINUTE - 5 * 60
    assert next_look(hour + now, (10,), (40, 3)) == hour + expected


def feeds(*seconds):
    return [FeedDef(f"https://example.invalid/{i}", seconds=(s,) if s else ()) for i, s in enumerate(seconds)]


def test_feeds_asked_at_different_seconds_are_separate_jobs():
    wire = SourceFeed("prnewswire", "PR Newswire", "", feeds(6, 30, 30))
    plan = source_plan([wire, SourceFeed("businesswire", "Business Wire", "", feeds(12, 12))], False)
    assert [[feed.url[-1] for feed in getattr(job, "source", job).feeds] for job in plan.values()] == [
        ["0"], ["1", "2"], ["0", "1"],
    ]
    assert list(plan)[-1] == "businesswire" and all(key.startswith("prnewswire/") for key in list(plan)[:2])
    assert len(wire.feeds) == 3
    hourly = [FeedDef("https://example.invalid/hourly", seconds=(6,), minutes=(3,)), *feeds(6)]
    assert len(source_plan([SourceFeed("prnewswire", "PR Newswire", "", hourly)], False)) == 2
    yahoo = SourceFeed("yahoo", "Yahoo Finance", "", feeds(0, 7, 14))
    assert list(source_plan([yahoo], False)) == ["yahoo"] and len(source_plan([yahoo], True)) == 3


def test_no_address_is_asked_again_while_the_site_still_keeps_its_old_copy(db_session):
    start = datetime(2026, 12, 30, 21, tzinfo=timezone.utc)
    config = Settings(_env_file=None, source_enable_yahoo=False, globenewswire_category_start=start - timedelta(days=1),
                      guggenheim_issuer_feed_start=start - timedelta(days=1))
    asked = defaultdict(list)
    sources = build_source_feeds(config, db_session, now=start)
    for minute in range(30):
        for source in sources:
            for feed in source.feeds:
                for second in feed.seconds:
                    moment = start + timedelta(minutes=minute, seconds=second)
                    if feed.address:
                        asked[source.code, feed.address(moment)].append(moment)
    pauses = {code: min(later - earlier for (source, _), times in asked.items() if source == code
                        for earlier, later in pairwise(times)) for code in ("prnewswire", "globenewswire")}
    assert pauses["prnewswire"] >= timedelta(minutes=10) and pauses["globenewswire"] >= timedelta(seconds=61)
    assert all(feed.seconds for source in sources for feed in source.feeds)


def test_yahoo_requests_are_spread_evenly(db_session):
    for number in range(23):
        seed_ticker(db_session, symbol=f"AA{chr(65 + number)}", fund_name=f"Example Fund {number}")
    config = Settings(_env_file=None, yahoo_chunk_size=5)
    [yahoo] = [source for source in build_source_feeds(config, db_session) if source.code == "yahoo"]
    seconds = sorted(second for feed in yahoo.feeds for second in feed.seconds)
    assert len(yahoo.feeds) == 5 and seconds == [4 * look for look in range(15)]


def test_next_due_waits_for_the_feed_second_but_never_less_than_the_pause(monkeypatch):
    monkeypatch.setattr("app.source_scheduler.time", SimpleNamespace(
        time=lambda: MINUTE + 6.4, monotonic=lambda: 1000.4))
    job = SourceFeed("prnewswire", "PR Newswire", "", [FeedDef("https://example.invalid/", seconds=(6, 9, 40))])
    assert next_due(job, 1000.4) == pytest.approx(1003)
    assert next_due(job, 1005.4) == pytest.approx(1034)
    assert next_due(SourceFeed("yahoo", "Yahoo", "", feeds(None)), 1005.4) == 1005.4
    assert next_due(None, 1005.4) == 1005.4


def test_scheduler_asks_again_at_the_planned_second():
    second = (time.time() + 0.6) % 60
    config = Settings(_env_file=None, ingest_cooldown_seconds=0.1, ingestion_max_workers=1)
    stop, asked = threading.Event(), []
    coordinator = SourceCoordinator(config, None, stop)
    wire = SourceFeed("prnewswire", "PR Newswire", "", [FeedDef("https://example.invalid/", seconds=(second,))])
    coordinator._plan = lambda: {"source_feeds": [wire], "ticker_sync": dict(EMPTY_SYNC)}
    coordinator._maintenance = lambda _: None

    def poll(_job):
        asked.append(time.time() % 60)
        if len(asked) == 2:
            stop.set()
        return time.monotonic()

    coordinator._poll = poll
    timer = threading.Timer(5, stop.set)
    timer.start()
    coordinator.run()
    timer.cancel()
    assert len(asked) == 2  # Once at the start, to catch up, and then at its second.
    assert 0 <= (asked[1] - second) % 60 < 0.3


@pytest.mark.parametrize("worker_type, wire, looks", [
    (runtime.FinancialContentWorker, "financialcontent-bw-index", [0, 4, 8, 64, 68, 124]),
    (runtime.MarketMinuteWorker, "marketminute-bw-index", [0, 22, 45, 82, 105]),
])
def test_business_wire_is_read_right_after_the_minute_and_the_other_lists_later(monkeypatch, worker_type, wire, looks):
    clock, asked = [MINUTE + 0.2], []
    monkeypatch.setattr(runtime.time, "time", lambda: clock[0])
    monkeypatch.setattr(runtime, "session_window", lambda now: (True, "2026-12-30", now))
    worker = worker_type(SimpleNamespace(
        source_enable_financialcontent_gnw=True, source_enable_marketminute_gnw=True), None)
    due = {}
    worker.store = SimpleNamespace(inspect=lambda: {"controls": {}, "routes": [], "counts": {}})
    worker._enabled_source, worker.selection_context = lambda: True, lambda: object()

    async def poll(client, route, url, interval, context):
        if clock[0] >= due.get(route, 0):
            asked.append((route, round(clock[0] - MINUTE)))
            due[route] = clock[0] + interval

    async def sleep(seconds):
        clock[0] += seconds
        if clock[0] > MINUTE + 125:
            worker.stop_event.set()

    monkeypatch.setattr(worker, "poll_listing", poll)
    monkeypatch.setattr(runtime.asyncio, "sleep", sleep)
    asyncio.run(worker._discovery_loop(object()))
    assert [second for route, second in asked if route == wire] == looks
    others = [route for route in worker.enabled_routes() if route != wire]
    assert [(route, second) for route, second in asked if route != wire] == [
        (route, second) for second in (0, 20, 80) for route in others]
