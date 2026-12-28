from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable

from sqlalchemy import Connection, func, select
from sqlalchemy.orm import Session

from app.config import Settings
from app.database import get_engine
from app.monitoring import INGESTION_SCHEDULER_ENABLED, INGESTION_SCHEDULER_STARTED_AT, record_ingestion_skip
from app.source_scheduler import SourceCoordinator

logger = logging.getLogger(__name__)
_scheduler: "IngestionScheduler | None" = None


def _backend_pid(connection: Connection) -> int:
    pid = connection.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
    connection.commit()
    return pid


class IngestionScheduler:
    def __init__(self, settings: Settings, session_factory: Callable[[], Session]):
        self.settings = settings
        self.session_factory = session_factory
        self._shutdown = threading.Event()
        self._thread: threading.Thread | None = None
        self._coordinator: SourceCoordinator | None = None

    def snapshot(self) -> dict:
        if self._coordinator is not None:
            return self._coordinator.snapshot()
        return {"status": "waiting" if self._thread and self._thread.is_alive() else "stopped"}

    def start(self) -> None:
        if not self.settings.scheduler_enabled:
            logger.info("Scheduler disabled by configuration")
            return

        if self._thread is not None and self._thread.is_alive():
            return

        self._shutdown.clear()
        self._thread = threading.Thread(
            target=self._loop,
            daemon=True,
            name="ingestion-scheduler",
        )
        self._thread.start()
        INGESTION_SCHEDULER_ENABLED.set(1)
        INGESTION_SCHEDULER_STARTED_AT.set(time.time())
        logger.info(
            "Ingestion scheduler started (cooldown=%ss)",
            self.settings.ingest_cooldown_seconds,
        )

    def shutdown(self) -> None:
        self._shutdown.set()
        if self._thread is not None:
            self._thread.join(timeout=35)
            if self._thread.is_alive():
                logger.error("Scheduler still draining; retain its identity and leader lock")
                return
            self._thread = None
        INGESTION_SCHEDULER_ENABLED.set(0)
        logger.info("Ingestion scheduler stopped")

    def _loop(self) -> None:
        while not self._shutdown.is_set():
            try:
                self._run_with_global_lock(self._coordinate)
            except Exception:
                logger.exception("Ingestion ownership ended; pending work drained")
            self._shutdown.wait(max(0.1, self.settings.ingest_cooldown_seconds))

    def _coordinate(self, lock_conn: Connection | None) -> None:
        settings = self.settings
        backend_pid = None
        if lock_conn is None:  # SQLite allows one writer at a time.
            settings = settings.model_copy(update={"ingestion_max_workers": 1})
        else:
            backend_pid = _backend_pid(lock_conn)
        stop = threading.Event()

        def heartbeat() -> None:
            if self._shutdown.is_set():
                stop.set()
            elif lock_conn is not None:
                if lock_conn.invalidated:
                    raise RuntimeError("Ingestion leader connection lost")
                if _backend_pid(lock_conn) != backend_pid:
                    raise RuntimeError("Ingestion leader connection changed")

        self._coordinator = SourceCoordinator(settings, self.session_factory, stop)
        self._coordinator.run(heartbeat)

    def _run_with_global_lock(self, operation: Callable[[Connection | None], None]) -> None:
        """Run the operation unless another copy of the app is already ingesting."""
        engine = get_engine()
        if engine.dialect.name != "postgresql":
            operation(None)
            return

        # The lock belongs to this connection, not to a Session, whose commits can
        # hand its connection back to the pool. Keep it checked out until the end.
        with engine.connect() as lock_conn:
            lock_key = self.settings.ingestion_advisory_lock_key
            acquired = lock_conn.execute(select(func.pg_try_advisory_lock(lock_key))).scalar()
            # Avoid leaving the lock connection "idle in transaction".
            lock_conn.commit()
            if not acquired:
                logger.info("Ingestion job skipped: advisory lock is held by another instance")
                record_ingestion_skip("advisory_lock")
                return
            try:
                operation(lock_conn)
            finally:
                try:
                    unlocked = lock_conn.execute(select(func.pg_advisory_unlock(lock_key))).scalar()
                    lock_conn.commit()
                    if not unlocked:
                        logger.warning("Ingestion advisory unlock returned false (key=%s)", lock_key)
                except Exception:
                    logger.exception("Failed to release ingestion advisory lock")
                    # Never return a possibly lock-owning connection to the pool.
                    lock_conn.invalidate()


def get_scheduler() -> IngestionScheduler | None:
    return _scheduler


def set_scheduler(scheduler: IngestionScheduler | None) -> None:
    global _scheduler
    _scheduler = scheduler
