from datetime import datetime, timedelta, timezone
from threading import Event

import pytest
from alembic import command
from sqlalchemy import create_engine, event, func, insert, inspect, select, text
from sqlalchemy.orm import Session, sessionmaker

import migrate
from app import article_ingest
from app.config import Settings
from app.ingestion_history import RoutinePolls, daily_ingestion_activity
from app.models import IngestionPollDaily, IngestionRun, Source
from app.source_scheduler import SourceCoordinator
from app.sources import BUSINESSWIRE_FEEDS, SourceFeed
from tests.helpers import FakeRssResponse, call_ingest


NOW = datetime(2026, 11, 21, 18, tzinfo=timezone.utc)
OLD = datetime(2026, 11, 19, tzinfo=timezone.utc) - timedelta(microseconds=1)
BACKOFF = "Feed is in backoff until 2026-11-19T00:00:01.123456+00:00"


@pytest.fixture(params=["sqlite", "postgres"])
def history_db(request):
    if request.param == "sqlite":
        yield request.getfixturevalue("db_session")
    else:
        with Session(request.getfixturevalue("disposable_postgres_engine")) as session:
            yield session


def source(db, code):
    row = Source(code=code, name=code, base_url="https://example.invalid")
    db.add(row)
    db.flush()
    return row.id


def poll(source_id, label, started_at=OLD, **changes):
    row = dict(source_id=source_id, feed_url=label, started_at=started_at, finished_at=started_at,
               status="success", items_seen=0, items_inserted=0, error_text=None)
    return {**row, **changes}


def result(code, **changes):
    return {"source": code, "feed_url": "https://example.invalid/feed", "status": "success", "items_seen": 0,
            "items_inserted": 0, "notify_failed": False, "error": None, **changes}


def daily(db):
    return [dict(row) for row in daily_ingestion_activity(db, days=7, now=NOW)]


def test_only_polls_that_found_nothing_are_counted(history_db):
    db = history_db
    wire, yahoo = source(db, "businesswire"), source(db, "yahoo")
    db.execute(insert(IngestionRun.__table__), [
        poll(wire, "insert", NOW, items_seen=2, items_inserted=1), poll(wire, "failure", NOW, status="failed"),
    ])
    db.commit()
    polls = RoutinePolls()
    polls.add([
        result("businesswire", items_seen=20), result("businesswire"), result("yahoo", items_seen=5),
        result("businesswire", items_seen=2, items_inserted=1), result("businesswire", status="failed", error="timeout"),
        result("yahoo", error="Skipped 1 malformed entry"), result("yahoo", status="skipped_backoff"),
    ], now=NOW)
    polls.add([result("yahoo", items_seen=5)], now=OLD)
    polls.save(db)
    polls.save(db)  # Nothing new, so nothing is added twice.
    polls.add([result("businesswire", items_seen=1)], now=NOW)
    polls.save(db)

    counted = {(row.day, row.source_id): (row.runs, row.items_seen) for row in db.scalars(select(IngestionPollDaily))}
    assert counted == {(NOW.date(), wire): (3, 21), (NOW.date(), yahoo): (1, 5), (OLD.date(), yahoo): (1, 5)}
    assert daily(db)[0] == dict(day=NOW.date(), source="businesswire", runs=5, items_seen=23, items_inserted=1,
                                failed_runs=1, backoff_skips=0)


def test_a_failed_save_keeps_the_counts_for_the_next_one(history_db):
    db = history_db
    source(db, "globenewswire")
    db.commit()
    polls = RoutinePolls()
    polls.add([result("globenewswire", items_seen=7)], now=NOW)

    def fail(_conn, _cursor, statement, *_args):
        if statement.startswith("INSERT INTO ingestion_poll_daily"):
            raise RuntimeError("injected failure")

    event.listen(db.get_bind(), "before_cursor_execute", fail)
    try:
        with pytest.raises(RuntimeError, match="injected failure"):
            polls.save(db)
    finally:
        event.remove(db.get_bind(), "before_cursor_execute", fail)
    polls.add([result("globenewswire", items_seen=1)], now=NOW)
    polls.save(db)
    assert db.execute(select(IngestionPollDaily.runs, IngestionPollDaily.items_seen)).one() == (2, 8)


def test_an_unchanged_feed_leaves_no_row_and_holds_no_transaction_while_waiting(history_db, monkeypatch):
    db = history_db
    source(db, "prnewswire")
    db.commit()
    feed_source = db.scalars(select(Source)).one()
    waiting = []

    def fetch(**_kwargs):
        waiting.append(db.in_transaction())
        return FakeRssResponse()

    monkeypatch.setattr(article_ingest, "_fetch_feed_with_retries", fetch)
    for _ in range(2):
        assert call_ingest(db, feed_source, "https://example.invalid/feed")["status"] == "success"
    assert waiting == [False, False]
    assert db.scalar(select(func.count()).select_from(IngestionRun)) == 0


def test_the_scheduler_saves_its_counts_when_it_stops(db_session, monkeypatch):
    source(db_session, "businesswire")
    db_session.commit()
    stop = Event()
    settings = Settings(_env_file=None, ingestion_max_workers=1, ingest_cooldown_seconds=0)
    coordinator = SourceCoordinator(settings, sessionmaker(db_session.get_bind()), stop)
    monkeypatch.setattr(coordinator, "_plan", lambda: {
        "source_feeds": [SourceFeed("businesswire", "Business Wire", "", BUSINESSWIRE_FEEDS)],
        "ticker_sync": dict(loaded=0, created=0, updated=0, unchanged=0),
    })
    monkeypatch.setattr(coordinator, "_maintenance", lambda _: None)

    def poll_feeds(*_args, **_kwargs):
        stop.set()
        return [result("businesswire", items_seen=9)], 9, 0, 0, False

    monkeypatch.setattr("app.source_scheduler.run_feed_ingestion", poll_feeds)
    coordinator.run()
    assert db_session.execute(select(IngestionPollDaily.runs, IngestionPollDaily.items_seen)).one() == (1, 9)


def migration_rows(wire, delivery):
    return [
        poll(wire, "empty"), poll(wire, "repeat", items_seen=12, error_text=""),
        poll(wire, "wait", status="skipped_backoff", error_text=BACKOFF),
        poll(wire, "other-day", OLD - timedelta(days=1), items_seen=3),
        poll(wire, "in-progress", status="running", finished_at=None),
        poll(wire, "failure", status="failed"), poll(wire, "baseline", status="issuer_baseline"),
        poll(wire, "insert", items_seen=2, items_inserted=1),
        poll(wire, "warning", error_text="Skipped malformed entry."),
        poll(wire, "annotated-wait", status="skipped_backoff", error_text=BACKOFF + " (manual hold)"),
        poll(delivery, "delivery"),
    ]


@pytest.mark.parametrize("backend", ["sqlite", "postgres"])
def test_migration_counts_routine_rows_and_keeps_the_rest(backend, request, tmp_path):
    if backend == "sqlite":
        url = f"sqlite:///{(tmp_path / 'history.db').as_posix()}"
    else:
        url = request.getfixturevalue("disposable_postgres_schema_url")
    config = migrate._build_alembic_config(url)
    engine = create_engine(url)
    try:
        command.upgrade(config, "20261227_0008")
        with Session(engine) as db:
            wire, delivery = source(db, "businesswire"), source(db, "financialcontent")
            rows = migration_rows(wire, delivery)
            db.execute(insert(IngestionRun.__table__), rows)
            db.add(IngestionPollDaily(day=OLD.date(), source_id=wire, runs=100, items_seen=50, backoff_skips=1))
            db.commit()
            if backend == "postgres":
                db.execute(text("SET LOCAL timezone='Asia/Tokyo'"))
            before = {(r["day"], r["source"]): (r["runs"], r["items_seen"], r["backoff_skips"]) for r in daily(db)}
        command.upgrade(config, "head")
        with Session(engine) as db:
            after = {(r["day"], r["source"]): (r["runs"], r["items_seen"], r["backoff_skips"]) for r in daily(db)}
            assert after == before
            counted = db.get(IngestionPollDaily, (OLD.date(), wire))
            assert (counted.runs, counted.items_seen, counted.backoff_skips) == (103, 62, 2)
            kept = dict(db.execute(select(IngestionRun.feed_url, IngestionRun.status)).tuples().all())
            assert kept == {
                "in-progress": "failed", "failure": "failed", "baseline": "issuer_baseline", "insert": "success",
                "warning": "success", "annotated-wait": "skipped_backoff", "delivery": "success",
            }
            assert db.scalar(select(IngestionRun.finished_at).where(IngestionRun.feed_url == "in-progress")) is not None
        names = {index["name"] for index in inspect(engine).get_indexes("ingestion_runs")}
        assert "ix_ingestion_runs_routine" not in names
        command.downgrade(config, "20261227_0008")
        assert "ix_ingestion_runs_routine" in {i["name"] for i in inspect(engine).get_indexes("ingestion_runs")}
    finally:
        engine.dispose()
