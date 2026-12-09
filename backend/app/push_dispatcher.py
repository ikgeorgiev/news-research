"""PostgreSQL LISTEN/NOTIFY background dispatcher for Web Push alerts."""
from __future__ import annotations

from collections.abc import Callable
import logging
import threading
import time

import psycopg
from sqlalchemy.orm import Session

from app.config import Settings
from app.pg_utils import is_postgresql_url, to_psycopg_conninfo

logger = logging.getLogger(__name__)
_active_dispatcher_lock = threading.Lock()
_active_dispatcher_count = 0
_PUSH_RECONCILE_SECONDS = 60


def push_dispatcher_is_active() -> bool:
    with _active_dispatcher_lock:
        return _active_dispatcher_count > 0


class PushAlertDispatcher:
    def __init__(
        self,
        database_url: str,
        settings: Settings,
        session_factory: Callable[[], Session],
    ) -> None:
        self._enabled = is_postgresql_url(database_url)
        self._conninfo = to_psycopg_conninfo(database_url)
        self._settings = settings
        self._session_factory = session_factory
        self._shutdown = threading.Event()
        self._wake = threading.Event()
        self._state_lock = threading.Lock()
        self._dispatch_pending = False
        self._listener_thread: threading.Thread | None = None
        self._worker_thread: threading.Thread | None = None
        self._is_listening = False

    def start(self) -> None:
        if not self._enabled:
            logger.info("Push alert dispatcher disabled: database is not PostgreSQL")
            return
        if self._listener_thread is not None and self._listener_thread.is_alive():
            return

        self._shutdown.clear()
        self._worker_thread = threading.Thread(
            target=self._worker_loop,
            daemon=True,
            name="push-alert-worker",
        )
        self._listener_thread = threading.Thread(
            target=self._listen_loop,
            daemon=True,
            name="push-alert-listener",
        )
        self._worker_thread.start()
        self._listener_thread.start()

    def stop(self) -> None:
        self._shutdown.set()
        self._wake.set()
        if self._listener_thread is not None:
            self._listener_thread.join(timeout=5)
        if self._worker_thread is not None:
            self._worker_thread.join(timeout=5)
        self._set_listening(False)
        self._listener_thread = None
        self._worker_thread = None

    def _request_dispatch(self) -> None:
        with self._state_lock:
            self._dispatch_pending = True
        self._wake.set()

    def _listen_loop(self) -> None:
        while not self._shutdown.is_set():
            try:
                with psycopg.connect(self._conninfo, autocommit=True) as conn:
                    with conn.cursor() as cursor:
                        cursor.execute("LISTEN new_articles")
                    self._set_listening(True)
                    # Catch up on articles that arrived while the listener was
                    # disconnected or before LISTEN completed.
                    self._request_dispatch()
                    logger.info("Push alert dispatcher listening on channel new_articles")
                    while not self._shutdown.is_set():
                        for _notify in conn.notifies(timeout=1.0):
                            self._request_dispatch()
                    self._set_listening(False)
            except Exception:
                self._set_listening(False)
                if self._shutdown.is_set():
                    break
                logger.exception("Push alert listener failed; retrying in 5 seconds")
                time.sleep(5)

    def _set_listening(self, listening: bool) -> None:
        if not self._enabled:
            return
        with _active_dispatcher_lock:
            global _active_dispatcher_count
            if listening and not self._is_listening:
                _active_dispatcher_count += 1
                self._is_listening = True
            elif not listening and self._is_listening:
                _active_dispatcher_count = max(0, _active_dispatcher_count - 1)
                self._is_listening = False

    def _worker_loop(self) -> None:
        from app import push_alerts

        while not self._shutdown.is_set():
            signaled = self._wake.wait(timeout=_PUSH_RECONCILE_SECONDS)
            self._wake.clear()
            if not signaled and push_alerts.push_runtime_enabled(self._settings):
                # A bounded batch or failed send may leave work after the last
                # NOTIFY. Recheck even when no new article arrives to wake us.
                with self._state_lock:
                    self._dispatch_pending = True
            self._run_pending_dispatches()

    def _run_pending_dispatches(self) -> None:
        from app import push_alerts

        while not self._shutdown.is_set():
            with self._state_lock:
                if not self._dispatch_pending:
                    return
                self._dispatch_pending = False

            try:
                with self._session_factory() as db:
                    stats = push_alerts.check_and_send_alerts_locked(db, self._settings)
            except Exception:
                logger.exception("Push alert dispatch failed")
                if self._shutdown.wait(timeout=1.0):
                    return
                self._request_dispatch()
                continue

            if stats is None:
                # Another process (or the ingestion-cycle fallback) is already
                # handling delivery. Retry once shortly after the lock is free
                # in case more articles arrived during that run.
                if self._shutdown.wait(timeout=1.0):
                    return
                self._request_dispatch()
