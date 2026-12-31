"""Independent source schedules under the application's existing leader lock."""
from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
import copy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import logging
import math
import threading
import time
from typing import Any, Callable

from sqlalchemy.orm import Session

from app.config import Settings
from app.feed_runtime import _load_tickers_from_csv_if_changed
from app.ingestion import (
    prune_feed_history,
    run_feed_ingestion,
    run_post_ingestion_remaps,
    run_preferred_refresh,
    run_push_alerts,
    run_stale_revalidation,
    sync_runtime_state,
)
from app.ingestion_history import RoutinePolls
from app.monitoring import record_ingestion_failure, record_ingestion_success
from app.release_clock import next_look
from app.sources import FeedDef, SourceFeed

logger = logging.getLogger(__name__)
EMPTY_SYNC: dict[str, int] = {"loaded": 0, "created": 0, "updated": 0, "unchanged": 0}


@dataclass(frozen=True)
class ScheduledChunk:
    key: str
    source: SourceFeed


ScheduledSource = SourceFeed | ScheduledChunk


def source_plan(sources: list[SourceFeed], parallel_yahoo: bool) -> dict[str, ScheduledSource]:
    """One job per source, split where its feeds are asked at different times."""
    plan: dict[str, ScheduledSource] = {}
    for source in sources:
        yahoo = source.code == "yahoo"
        jobs: dict[object, list[FeedDef]] = {}
        for feed in source.feeds:
            group = (feed.url if parallel_yahoo else None) if yahoo else (feed.seconds, feed.minutes)
            jobs.setdefault(group, []).append(feed)
        if len(jobs) == 1 and not (yahoo and parallel_yahoo):
            plan[source.code] = source
            continue
        for feeds in jobs.values():
            key = f"{source.code}/{hashlib.sha256(feeds[0].url.encode()).hexdigest()[:16]}"
            chunk = copy.copy(source)
            chunk.feeds = feeds
            plan[key] = ScheduledChunk(key, chunk)
    return plan


def first_feed(job: ScheduledSource) -> FeedDef:
    """All feeds of a job have the same times."""
    return (job.source if isinstance(job, ScheduledChunk) else job).feeds[0]


def next_due(job: ScheduledSource | None, earliest: float) -> float:
    """When to ask again, in monotonic time: at the job's next second, or as soon as the pause is over."""
    if job is None or not first_feed(job).seconds:
        return earliest
    clock = time.time() - time.monotonic()
    return next_look(earliest + clock, first_feed(job).seconds, first_feed(job).minutes) - clock


class SourceCoordinator:
    def __init__(
        self,
        settings: Settings,
        session_factory: Callable[[], Session],
        stop: threading.Event,
    ) -> None:
        self.settings = settings
        self.factory = session_factory
        self.stop = stop
        self._routine_polls = RoutinePolls()
        self._state_lock = threading.Lock()
        self._state: dict[str, Any] = {
            "status": "starting",
            "sources": {},
        }

    def snapshot(self) -> dict[str, Any]:
        with self._state_lock:
            return copy.deepcopy(self._state)

    def _update(self, code: str | None = None, **values: Any) -> None:
        with self._state_lock:
            target = self._state if code is None else self._state["sources"].setdefault(code, {})
            target.update(values)

    def _plan(self) -> dict[str, Any]:
        with self.factory() as db:
            return sync_runtime_state(db, self.settings, ticker_loader=_load_tickers_from_csv_if_changed)

    def _track_plan(self, plan: dict[str, ScheduledSource]) -> None:
        # A queued job can starve before _poll ever runs. Retain its initial
        # timestamp across plan refreshes, and discard obsolete Yahoo chunks.
        now = datetime.now(timezone.utc).isoformat()
        with self._state_lock:
            sources = self._state["sources"]
            for key in sources.keys() - plan.keys():
                del sources[key]
            for key, job in plan.items():
                source = job.source if isinstance(job, ScheduledChunk) else job
                sources.setdefault(key, {
                    "source": source.code, "name": getattr(source, "name", source.code),
                    "status": "queued", "queued_at": now,
                })

    def _next_due(self, key: str, job: ScheduledSource | None, earliest: float) -> float:
        due = next_due(job, earliest)
        if job is not None and first_feed(job).minutes:
            # Its looks are up to an hour apart, which is not a delay.
            wait = timedelta(seconds=due - time.monotonic())
            self._update(key, next_look_at=(datetime.now(timezone.utc) + wait).isoformat())
        return due

    def _finish_poll(self, key: str, *, success: bool, **values: Any) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._state_lock:
            state = self._state["sources"].get(key)
            if state is None:
                return  # The source was removed during its last request.
            state.update(values, finished_at=now)
            if success:
                state.update(last_success_at=now, consecutive_failures=0)
            elif values.get("error") or values.get("failed_feeds"):
                state["consecutive_failures"] = state.get("consecutive_failures", 0) + 1

    def _poll(self, scheduled: ScheduledSource) -> float:
        key = scheduled.key if isinstance(scheduled, ScheduledChunk) else scheduled.code
        source = scheduled.source if isinstance(scheduled, ScheduledChunk) else scheduled
        started = time.perf_counter()
        self._update(
            key,
            source=source.code,
            status="polling",
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        try:
            with self.factory() as db:
                feeds, seen, inserted, failed, notify_failed = run_feed_ingestion(
                    db,
                    self.settings,
                    source_feeds=[source],
                    should_stop=self.stop.is_set,
                )
                run_push_alerts(
                    db,
                    self.settings,
                    total_inserted=inserted,
                    notify_failed=notify_failed,
                )
            self._routine_polls.add(feeds)
            record_ingestion_success(
                {"total_items_seen": seen, "total_items_inserted": inserted, "failed_feeds": failed},
                time.perf_counter() - started,
            )
            statuses: dict[str, int] = {}
            for feed in feeds:
                status = str(feed.get("status", "unknown"))
                statuses[status] = statuses.get(status, 0) + 1
            self._finish_poll(
                key,
                success=bool(statuses.keys() & {"success", "issuer_baseline"}),
                status="waiting" if statuses else "inactive",
                last_duration_seconds=round(time.perf_counter() - started, 3),
                failed_feeds=failed,
                inserted=inserted,
                error=None,
                feed_outcomes=statuses,
            )
        except Exception as exc:
            record_ingestion_failure(time.perf_counter() - started)
            self._finish_poll(
                key,
                success=False,
                status="error",
                error=type(exc).__name__,
            )
            logger.exception("Source cycle failed: %s", source.code)
        return time.monotonic()

    def _maintenance(self, ticker_sync: dict[str, int]) -> None:
        with self.factory() as db:
            run_preferred_refresh(db, self.stop.is_set)
            run_post_ingestion_remaps(db, self.settings, ticker_sync=ticker_sync)
            if not self.stop.is_set():
                run_stale_revalidation(db, self.settings)
            if not self.stop.is_set():
                prune_feed_history(db, self.settings)
            self._routine_polls.save(db)

    def run(self, heartbeat: Callable[[], None] = lambda: None) -> None:
        workers = max(1, self.settings.ingestion_max_workers)
        cooldown = max(0.0, self.settings.ingest_cooldown_seconds)
        refresh_interval = max(1.0, self.settings.source_plan_refresh_seconds)
        maintenance_interval = max(1.0, self.settings.ingestion_maintenance_seconds)
        active: dict[str, Future[float]] = {}
        due: dict[str, float] = {}
        plan: dict[str, ScheduledSource] = {}
        next_refresh = next_heartbeat = next_maintenance = 0.0
        pending_sync = dict(EMPTY_SYNC)
        maintenance_sync: dict[str, int] = {}
        maintenance: Future[None] | None = None
        self._update(status="running", worker_limit=workers, cooldown_seconds=cooldown)
        try:
            with (
                ThreadPoolExecutor(max_workers=workers, thread_name_prefix="news-source") as pool,
                ThreadPoolExecutor(max_workers=1, thread_name_prefix="news-maintenance") as maintenance_pool,
            ):
                try:
                    while not self.stop.is_set():
                        now = time.monotonic()
                        if now >= next_heartbeat:
                            heartbeat()  # Loss of the leader connection stops all new work.
                            next_heartbeat = now + 2.0
                        for code, future in list(active.items()):
                            if future.done():
                                due[code] = self._next_due(code, plan.get(code), future.result() + cooldown)
                                del active[code]
                        if now >= next_refresh:
                            sync = self._plan()
                            plan = source_plan(
                                sync["source_feeds"],
                                self.settings.ingestion_parallel_yahoo,
                            )
                            self._track_plan(plan)
                            for key in pending_sync:
                                pending_sync[key] += sync["ticker_sync"][key]
                            next_refresh = now + refresh_interval
                            for code in set(due) - set(plan) - set(active):
                                due.pop(code)
                            for code, job in plan.items():
                                # Waits for its minute at the start, and by the clock again after the computer slept.
                                if first_feed(job).minutes and code not in active and due.get(code, math.inf) > now + 1:
                                    due[code] = self._next_due(code, job, now)
                        if maintenance is not None and maintenance.done():
                            try:
                                maintenance.result()
                                self._update(maintenance_status="waiting", maintenance_error=None)
                            except Exception as exc:
                                for key, count in maintenance_sync.items():
                                    pending_sync[key] += count
                                self._update(maintenance_status="error", maintenance_error=type(exc).__name__)
                                logger.exception("News maintenance failed")
                            maintenance = None
                        if maintenance is None and now >= next_maintenance and not self.stop.is_set():
                            maintenance_sync = pending_sync
                            pending_sync = dict(EMPTY_SYNC)
                            maintenance = maintenance_pool.submit(self._maintenance, maintenance_sync)
                            next_maintenance = now + maintenance_interval
                            self._update(maintenance_status="running")
                        # Oldest due source gets the next free slot; never fill an
                        # unbounded queue with work waiting behind a slow source.
                        for code in sorted(plan, key=lambda c: (due.get(c, 0.0), c.startswith("yahoo/"), c)):
                            if self.stop.is_set() or len(active) >= workers:
                                break
                            if code not in active and due.get(code, 0.0) <= time.monotonic():
                                active[code] = pool.submit(self._poll, plan[code])
                        self.stop.wait(0.05)
                finally:
                    # Wait for bounded in-flight calls before releasing leadership.
                    # The ingestion function checks this flag between feed requests.
                    self.stop.set()
                    self._update(status="draining")
        finally:
            self._update(status="stopped")
            self._save_remaining_polls()

    def _save_remaining_polls(self) -> None:
        try:
            with self.factory() as db:
                self._routine_polls.save(db)
        except Exception:
            logger.exception("Could not save the last routine poll counts")
