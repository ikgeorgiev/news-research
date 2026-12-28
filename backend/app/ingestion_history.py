"""Which polls get a saved row, and daily reporting over all of them."""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
import threading
from typing import TYPE_CHECKING

from sqlalchemy import Date, cast, func, literal, select, type_coerce, union_all
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from app.models import IngestionPollDaily, IngestionRun, Source
from app.utils import to_utc

if TYPE_CHECKING:
    from app.article_ingest import IngestFeedResult

MAX_RECENT_RUNS = 300


def is_routine_poll(*, status: str, items_inserted: int, error: str | None) -> bool:
    """Almost every poll succeeds and finds nothing new. Those are only counted."""
    return status == "success" and not items_inserted and not error


class RoutinePolls:
    """Counts routine polls in memory between saves. A crash loses at most the last minute."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._runs: Counter = Counter()
        self._items_seen: Counter = Counter()

    def add(self, results: Iterable[IngestFeedResult], *, now: datetime | None = None) -> None:
        day = to_utc(now or datetime.now(timezone.utc)).date()
        with self._lock:
            for result in results:
                if is_routine_poll(
                    status=result["status"], items_inserted=result["items_inserted"], error=result["error"],
                ):
                    self._runs[day, result["source"]] += 1
                    self._items_seen[day, result["source"]] += result["items_seen"]

    def save(self, db: Session) -> None:
        with self._lock:
            runs, items_seen = self._runs, self._items_seen
            self._runs, self._items_seen = Counter(), Counter()
        if not runs:
            return
        try:
            source_ids = dict(db.execute(select(Source.code, Source.id)).tuples().all())
            rows = [
                dict(day=day, source_id=source_ids[code], runs=count, items_seen=items_seen[day, code], backoff_skips=0)
                for (day, code), count in sorted(runs.items())
                if code in source_ids
            ]
            if not rows:
                return
            daily = IngestionPollDaily.__table__
            insert = (pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert)(daily)
            db.execute(
                insert.on_conflict_do_update(
                    index_elements=[daily.c.day, daily.c.source_id],
                    set_={key: daily.c[key] + insert.excluded[key] for key in ("runs", "items_seen")},
                ),
                rows,
            )
            db.commit()
        except Exception:
            db.rollback()
            with self._lock:
                self._runs.update(runs)
                self._items_seen.update(items_seen)
            raise


def daily_ingestion_activity(db: Session, *, days: int, now: datetime | None = None):
    """Add up saved runs and the counts of routine polls."""
    today = to_utc(now or datetime.now(timezone.utc)).date()
    since = today - timedelta(days=days - 1)
    until = today + timedelta(days=1)
    run = IngestionRun.__table__.c
    summary = IngestionPollDaily.__table__.c
    if db.get_bind().dialect.name == "postgresql":
        day = cast(func.timezone("UTC", run.started_at), Date)
    else:
        # SQLite stores application timestamps as UTC text. Preserve the day even
        # for the final microsecond before midnight.
        day = type_coerce(func.substr(run.started_at, 1, 10), Date)
    detail = select(
        day.label("day"), run.source_id, func.count().label("runs"),
        func.sum(run.items_seen).label("items_seen"), func.sum(run.items_inserted).label("items_inserted"),
        func.count().filter(run.status == "failed").label("failed_runs"),
        func.count().filter(run.status == "skipped_backoff").label("backoff_skips"),
    ).where(
        run.started_at >= datetime.combine(since, datetime.min.time(), tzinfo=timezone.utc),
        run.started_at < datetime.combine(until, datetime.min.time(), tzinfo=timezone.utc),
    ).group_by(day, run.source_id)
    routine = select(summary.day, summary.source_id, summary.runs, summary.items_seen,
                    literal(0), literal(0), summary.backoff_skips).where(summary.day.between(since, today))
    totals = union_all(detail, routine).subquery()
    query = select(
        totals.c.day, Source.code.label("source"),
        *(func.sum(totals.c[key]).label(key)
          for key in ("runs", "items_seen", "items_inserted", "failed_runs", "backoff_skips")),
    ).join_from(totals, Source, Source.id == totals.c.source_id).group_by(
        totals.c.day, Source.code,
    ).order_by(totals.c.day.desc(), Source.code)
    return db.execute(query).mappings().all()
