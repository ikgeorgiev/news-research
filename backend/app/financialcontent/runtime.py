"""Application-owned FC discovery and body tasks with explicit opt-in and controls."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from io import BufferedRandom
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.config import Settings
from app.financialcontent.catchup import is_second_page
from app.financialcontent.delivery import IdentityConflict, deliver
from app.financialcontent.financialcontent_adapter import (
    ArticleUnavailable,
    InvalidArticle,
    fetch_article,
    parse_article,
)
from app.financialcontent.health import listing_health
from app.financialcontent.listings import REPUBLISHER_ROUTES, parse_republisher_index
from app.financialcontent.store import Store
from app.financialcontent.structured_body import build_reader_document, write_reader_archive
from app.financialcontent.title_names import load_selection_context
from app.models import Source
from app.page_access import retry_deadline

logger = logging.getLogger(__name__)
MAX_LISTING_BYTES = 4 * 1024 * 1024
REQUEST_SECONDS = 15


def session_window(now: datetime) -> tuple[bool, str, datetime]:
    """Production default: weekdays 10:00-24:00 Kyiv."""
    local = now.astimezone(ZoneInfo("Europe/Kyiv"))
    cutoff = (
        local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    ).astimezone(timezone.utc)
    active = local.weekday() < 5 and local.hour >= 10 and now < cutoff - timedelta(seconds=30)
    return active, local.date().isoformat(), cutoff


def singleton_lock(path: str | Path) -> BufferedRandom | None:
    lock_path = Path(path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    stream = lock_path.open("a+b")
    if stream.tell() == 0:
        stream.write(b"0")
        stream.flush()
    stream.seek(0)
    try:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        stream.close()
        return None
    return stream


async def fetch_listing(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    *,
    catchup: bool = False,
) -> tuple[int, dict[str, str], bytes]:
    if not (is_second_page(url) if catchup else url in REPUBLISHER_ROUTES.values()):
        raise ValueError("Only the reviewed published listings are allowed")

    async def read() -> tuple[int, dict[str, str], bytes]:
        async with client.stream("GET", url, headers=headers, follow_redirects=False) as response:
            status = response.status_code
            metadata = {
                key: value
                for key, value in response.headers.items()
                if key in {"etag", "last-modified", "retry-after", "content-type", "cache-control"}
            }
            if status != 200:
                return status, metadata, b""
            content = bytearray()
            async for chunk in response.aiter_bytes(chunk_size=65_536):
                content.extend(chunk)
                if len(content) > MAX_LISTING_BYTES:
                    raise ValueError("Listing exceeds four MiB")
            return status, metadata, bytes(content)

    return await asyncio.wait_for(read(), timeout=REQUEST_SECONDS)


def validate_recent(entry: dict[str, Any], now: float) -> None:
    published = datetime.fromisoformat(entry["published"])
    if published.tzinfo is None or not now - 86_400 <= published.timestamp() <= now + 300:
        raise InvalidArticle("Publication metadata outside the recent-release window")


class FinancialContentWorker:
    def __init__(
        self,
        settings: Settings,
        factory: Callable[[], Session] | None,
    ) -> None:
        self.settings = settings
        self.factory = factory
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.store: Store | None = None
        self.source_enabled = False
        self.state: dict[str, Any] = {"status": "disabled", "production": True}

    def start(self) -> None:
        if not (self.settings.scheduler_enabled and self.settings.source_enable_financialcontent):
            return
        if self.thread and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.thread = threading.Thread(target=self._thread_main, name="financialcontent", daemon=True)
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=35)
            if self.thread.is_alive():
                logger.error("FinancialContent worker did not finish its bounded shutdown")

    def snapshot(self) -> dict[str, Any]:
        return dict(self.state)

    def enabled_routes(self, now: datetime | None = None) -> dict[str, str]:
        return dict(REPUBLISHER_ROUTES)

    def _thread_main(self) -> None:
        lock = singleton_lock(str(self.settings.financialcontent_state_path) + ".lock")
        if lock is None:
            self.state = {"status": "already_owned", "production": True}
            return
        try:
            self.store = Store(self.settings.financialcontent_state_path)
            if not self.store.inspect()["seed_reviewed"]:
                self.state = {"status": "needs_control_import", "production": True}
                return
            self.store.recover_owned_work()
            asyncio.run(self._run())
        except Exception as exc:
            self.state = {"status": "failed", "error": type(exc).__name__, "production": True}
            logger.exception("FinancialContent worker failed; retained state needs review")
        finally:
            lock.close()

    def _enabled_source(self) -> bool:
        assert self.factory is not None
        with self.factory() as db:
            if db.get_bind().dialect.name == "postgresql":
                db.execute(text("SET LOCAL statement_timeout='5s'"))
            row = db.scalar(select(Source).where(Source.code == "financialcontent"))
            return row is not None and row.enabled

    async def _run(self) -> None:
        self.source_enabled = False
        async with httpx.AsyncClient(
            timeout=15,
            follow_redirects=False,
            headers={"User-Agent": "cef-news/1.0 (local research reader)", "Accept": "text/html"},
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=2),
        ) as client:
            await asyncio.gather(self._discovery_loop(client), self._delivery_loop(client))
        self.state = {**self.state, "status": "stopped"}

    async def _discovery_loop(self, client: httpx.AsyncClient | None) -> None:
        refreshed = 0.0
        context: Any = None
        assert self.store is not None
        while not self.stop_event.is_set():
            now = datetime.now(timezone.utc)
            active, day, cutoff = session_window(now)
            if active and time.time() - refreshed >= 30:
                self.source_enabled = self._enabled_source()
                assert self.factory is not None
                with self.factory() as db:
                    if db.get_bind().dialect.name == "postgresql":
                        db.execute(text("SET LOCAL statement_timeout='5s'"))
                    context = load_selection_context(db)
                refreshed = time.time()
            if active and self.source_enabled and context is not None and client is not None:
                for route, url in self.enabled_routes(now).items():
                    if self.stop_event.is_set() or not session_window(datetime.now(timezone.utc))[0]:
                        break
                    interval = 30 if route == "financialcontent-bw-index" else 60
                    await self.poll_listing(client, route, url, day, interval, context)
            status = (
                "running"
                if active and self.source_enabled
                else "outside_hours"
                if not active
                else "source_disabled"
            )
            controls = self.store.inspect()
            if controls["controls"].get("disabled"):
                status = "access_refused"
            elif any(route_row["request_pending"] for route_row in controls["routes"]):
                status = "listing_needs_review"
            self.state = {
                "status": status,
                "production": True,
                "day": day,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "next_cutoff": cutoff.isoformat(),
                "queue": controls["counts"],
                "catchup": controls["catchup"],
                "listing_health": listing_health(
                    controls,
                    self.enabled_routes(now),
                    active=active and self.source_enabled,
                    now=time.time(),
                ),
            }
            await asyncio.sleep(0.5)

    async def poll_listing(
        self,
        client: httpx.AsyncClient,
        route: str,
        url: str,
        day: str,
        interval: int,
        context: Any,
    ) -> None:
        assert self.store is not None
        now = time.time()
        headers = self.store.begin_listing(route, now=now, day=day, interval=interval)
        if headers is None:
            return
        status: int | None = None
        metadata: dict[str, str] = {}
        items: list[dict[str, Any]] | None = None
        error: str | None = None
        content = b""
        try:
            status, metadata, content = await fetch_listing(client, url, headers)
            if status == 200:
                items = parse_republisher_index(content, route, lambda value: value)
        except Exception as exc:
            error = type(exc).__name__
        received = time.time()
        retry_until = (
            retry_deadline(metadata.get("retry-after"), datetime.fromtimestamp(received, timezone.utc)).timestamp()
            if status == 429 or metadata.get("retry-after")
            else 0.0
        )
        self.store.finish_listing(
            route,
            status=status,
            now=received,
            day=day,
            items=items,
            context=context,
            headers=metadata,
            retry_until=retry_until,
            error=error,
            html=content.decode("utf-8", errors="replace") if content else None,
        )
        if not self.stop_event.is_set() and session_window(datetime.now(timezone.utc))[0]:
            job = self.store.claim_catchup(received, time.time())
            if job:
                await self.poll_catchup(client, job)
        else:
            self.store.cancel_unstarted_catchup(received)

    async def poll_catchup(self, client: httpx.AsyncClient, job: dict[str, Any]) -> None:
        assert self.store is not None
        status: int | None = None
        metadata: dict[str, str] = {}
        items: list[dict[str, Any]] | None = None
        error: str | None = None
        try:
            status, metadata, content = await fetch_listing(client, job["url"], {}, catchup=True)
            if status == 200:
                items = parse_republisher_index(content, "financialcontent-bw-index", lambda value: value)
        except Exception as exc:
            error = type(exc).__name__
        received = time.time()
        retry_until = (
            retry_deadline(metadata.get("retry-after"), datetime.fromtimestamp(received, timezone.utc)).timestamp()
            if status == 429 or metadata.get("retry-after")
            else 0.0
        )
        self.store.finish_catchup(
            job,
            now=received,
            status=status,
            items=items,
            retry_until=retry_until,
            error=error,
        )

    async def _delivery_loop(self, client: httpx.AsyncClient) -> None:
        assert self.store is not None
        while not self.stop_event.is_set():
            active, _, _ = session_window(datetime.now(timezone.utc))
            if active and self.source_enabled:
                item = self.store.claim_body(time.time(), allowed_routes=self.enabled_routes())
                if item:
                    await self.process_body(client, item)
            await asyncio.sleep(0.5)

    async def process_body(self, client: httpx.AsyncClient, item: dict[str, Any]) -> None:
        assert self.store is not None
        try:
            if item["entry"]:
                entry = json.loads(item["entry"])
                received = float(item["body_received"])
            else:
                if not self.store.begin_body(item, time.time()):
                    return
                body = await fetch_article(client, item["url"])
                received = time.time()
                entry = parse_article(body, article_url=item["url"], expected_title=item["title"])
                validate_recent(entry, received)
                try:
                    entry["_reader_document"] = build_reader_document(body, entry)
                except Exception as exc:
                    entry["_reader_error"] = type(exc).__name__
                if not self.store.save_body(item, entry, received):
                    raise RuntimeError("Body lease changed")
            validate_recent(entry, time.time())
            # Stop requests early enough to finish one bounded DB transaction by cutoff.
            result = deliver(
                self.factory,
                entry,
                listing_seen_at=datetime.fromtimestamp(item["observed"], timezone.utc).isoformat(),
                body_received_at=datetime.fromtimestamp(received, timezone.utc).isoformat(),
            )
            # A display archive failure must never replay a committed delivery.
            self.store.finish_body(item, "done" if result["article_id"] else "unmapped", result=result)
            if result["article_id"]:
                try:
                    archive_status = write_reader_archive(
                        self.settings.article_body_archive_dir,
                        result["article_id"],
                        entry,
                    )
                except Exception as exc:
                    archive_status = "error:" + type(exc).__name__
                with self.store.connect() as db:
                    db.execute(
                        "UPDATE fc_candidate SET archive_status=? WHERE url=?",
                        (archive_status, item["url"]),
                    )
            logger.info("financialcontent_delivery %s", json.dumps(result, sort_keys=True))
        except ArticleUnavailable as exc:
            now = datetime.now(timezone.utc)
            retry_until = (
                retry_deadline(exc.retry_after, now).timestamp()
                if exc.status == 429 or exc.retry_after
                else 0.0
            )
            self.store.fail_body(
                item,
                now.timestamp(),
                status=exc.status,
                retry_until=retry_until,
                error=str(exc),
            )
        except (InvalidArticle, UnicodeError) as exc:
            self.store.finish_body(item, "invalid", error=str(exc))
        except IdentityConflict as exc:
            self.store.finish_body(item, "identity_review", error=str(exc))
        except Exception as exc:
            self.store.fail_body(item, time.time(), error=type(exc).__name__)
