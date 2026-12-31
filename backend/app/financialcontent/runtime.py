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
from app.financialcontent.delivery import IdentityConflict, deliver
from app.financialcontent.financialcontent_adapter import (
    ArticleUnavailable,
    InvalidArticle,
    fetch_article,
    fetch_body,
    parse_article,
)
from app.financialcontent.health import listing_health
from app.financialcontent import (
    accessnewswire,
    financialcontent_gnw,
    globenewswire,
    marketminute,
    marketminute_gnw,
    missed,
)
from app.financialcontent.listings import (
    ACN_LISTING,
    ACN_ROUTE,
    GNW_LISTING,
    GNW_ROUTE,
    MAX_RELEASE_AGE,
    REPUBLISHER_ROUTES,
    parse_republisher_index,
)
from app.financialcontent.store import Store
from app.financialcontent.structured_body import build_reader_document, write_reader_archive
from app.financialcontent.title_names import load_selection_context
from app.models import Source
from app.page_access import retry_deadline
from app.release_clock import next_look
from app.sse import notify_new_articles

logger = logging.getLogger(__name__)
MAX_LISTING_BYTES = 4 * 1024 * 1024
REQUEST_SECONDS = 15
RESTART_SECONDS = 30
# FinancialContent routes read by financialcontent_gnw instead of the Business Wire parser.
COPIED_LISTINGS = {GNW_ROUTE: GNW_LISTING, ACN_ROUTE: ACN_LISTING}
# Seconds after each whole minute when a listing is read. FinancialContent shows a Business Wire
# release 2 to 5 seconds after its minute, MarketMinute 10 to 60. The other listings wait, so
# that a slow answer cannot hold those up.
LOOKS: dict[str, tuple[float, ...]] = {
    "financialcontent-bw-index": (4, 8),
    marketminute.ROUTE: (22, 45),
}
QUIET_LOOK = (20.0,)
# The copy of one earlier release is read in the half of a minute when no listing is due.
MISSED_LOOK = (35.0,)
MISSED_IDLE_SECONDS = 600

# 02:00 Kyiv is normally 7 PM in New York. Fund releases continue well past 5 PM there.
LISTING_CLOSE_HOUR = 26


def session_window(now: datetime) -> tuple[bool, str, datetime]:
    """Weekday sessions from 10:00 Kyiv. After midnight a session keeps its opening date."""
    local = now.astimezone(ZoneInfo("Europe/Kyiv"))
    opening_day = local.replace(hour=0, minute=0, second=0, microsecond=0)
    after_midnight = local.hour < LISTING_CLOSE_HOUR - 24
    if after_midnight:
        opening_day -= timedelta(days=1)
    cutoff = (opening_day + timedelta(hours=LISTING_CLOSE_HOUR)).astimezone(timezone.utc)
    active = (
        opening_day.weekday() < 5
        and (after_midnight or local.hour >= 10)
        and now < cutoff - timedelta(seconds=30)
    )
    return active, opening_day.date().isoformat(), cutoff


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
) -> tuple[int, dict[str, str], bytes]:
    if url not in (*REPUBLISHER_ROUTES.values(), GNW_LISTING, ACN_LISTING, *marketminute.LISTINGS.values()):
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
    if published.tzinfo is None or not now - MAX_RELEASE_AGE <= published.timestamp() <= now + 300:
        raise InvalidArticle("Publication metadata outside the recent-release window")


class FinancialContentWorker:
    source_code = "financialcontent"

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
        self.failing_since: dict[str, float] = {}
        self.state: dict[str, Any] = {"status": "disabled", "production": True}

    def start(self) -> None:
        if not (self.settings.scheduler_enabled and getattr(self.settings, f"source_enable_{self.source_code}")):
            return
        if self.thread and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.state = {"status": "starting", "production": True, "updated_at": datetime.now(timezone.utc).isoformat()}
        self.thread = threading.Thread(target=self._thread_main, name=self.source_code, daemon=True)
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=35)
            if self.thread.is_alive():
                logger.error("%s worker did not finish its bounded shutdown", self.source_code)

    def snapshot(self) -> dict[str, Any]:
        return dict(self.state)

    def enabled_routes(self, now: datetime | None = None) -> dict[str, str]:
        routes = {**REPUBLISHER_ROUTES, ACN_ROUTE: ACN_LISTING}
        if self.settings.source_enable_financialcontent_gnw:
            routes[GNW_ROUTE] = GNW_LISTING
        return routes

    def session(self, now: datetime) -> tuple[bool, str, datetime | None]:
        return session_window(now)

    def _thread_main(self) -> None:
        path = getattr(self.settings, f"{self.source_code}_state_path")
        while (lock := singleton_lock(str(path) + ".lock")) is None:
            # Another copy of the app, or one still closing, owns this route.
            self.state = {"status": "already_owned", "production": True}
            if self.stop_event.wait(RESTART_SECONDS):
                return
        try:
            while not self.stop_event.is_set():
                try:
                    self.store = Store(path, source_code=self.source_code)
                    self.store.recover_owned_work()
                    asyncio.run(self._run())
                except Exception as exc:
                    # A database restart must not end discovery until the app is restarted.
                    self.state = {"status": "failed", "error": type(exc).__name__, "production": True}
                    logger.exception("%s worker failed; restarting in %ss", self.source_code, RESTART_SECONDS)
                    self.stop_event.wait(RESTART_SECONDS)
        finally:
            lock.close()

    def _enabled_source(self) -> bool:
        assert self.factory is not None
        with self.factory() as db:
            if db.get_bind().dialect.name == "postgresql":
                db.execute(text("SET LOCAL statement_timeout='5s'"))
            row = db.scalar(select(Source).where(Source.code == self.source_code))
            return row is not None and row.enabled

    def selection_context(self):
        assert self.factory is not None
        with self.factory() as db:
            if db.get_bind().dialect.name == "postgresql":
                db.execute(text("SET LOCAL statement_timeout='5s'"))
            return load_selection_context(db)

    async def _run(self) -> None:
        self.source_enabled = False
        async with httpx.AsyncClient(
            timeout=15,
            follow_redirects=False,
            headers={"User-Agent": "cef-news/1.0 (local research reader)", "Accept": "text/html"},
            limits=httpx.Limits(max_connections=3, max_keepalive_connections=2),
        ) as client:
            loops = [self._discovery_loop(client), self._delivery_loop(client)]
            if self.source_code == "financialcontent":
                loops.append(self._missed_loop(client))
            await asyncio.gather(*loops)
        self.state = {**self.state, "status": "stopped"}

    async def _discovery_loop(self, client: httpx.AsyncClient | None) -> None:
        refreshed = 0.0
        context: Any = None
        assert self.store is not None
        while not self.stop_event.is_set():
            now = datetime.now(timezone.utc)
            active, day, cutoff = self.session(now)
            if active and time.time() - refreshed >= 30:
                self.source_enabled = self._enabled_source()
                context = self.selection_context()
                refreshed = time.time()
            if active and self.source_enabled and context is not None and client is not None:
                for route, url in self.enabled_routes(now).items():
                    if self.stop_event.is_set() or not self.session(datetime.now(timezone.utc))[0]:
                        break
                    moment = time.time()
                    interval = next_look(moment + 1, LOOKS.get(route, QUIET_LOOK)) - moment
                    await self.poll_listing(client, route, url, interval, context)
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
            self.state = {
                "status": status,
                "production": True,
                "day": day,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "next_cutoff": cutoff.isoformat() if cutoff else None,
                "queue": controls["counts"],
                "failing_since": dict(self.failing_since),
                "listing_health": listing_health(
                    controls,
                    self.enabled_routes(now),
                    active=active and self.source_enabled,
                    now=time.time(),
                ),
            }
            moment = time.time()
            seconds = {second for route in self.enabled_routes(now) for second in LOOKS.get(route, QUIET_LOOK)}
            await asyncio.sleep(min(0.5, max(0.01, next_look(moment, seconds) - moment)))

    async def poll_listing(
        self,
        client: httpx.AsyncClient,
        route: str,
        url: str,
        interval: float,
        context: Any,
    ) -> None:
        assert self.store is not None
        now = time.time()
        headers = self.store.begin_listing(route, now=now, interval=interval)
        if headers is None:
            return
        status: int | None = None
        metadata: dict[str, str] = {}
        items: list[dict[str, Any]] | None = None
        error: str | None = None
        try:
            status, metadata, content = await fetch_listing(client, url, headers)
            if status == 200:
                items = self.parse_index(content, route)
        except Exception as exc:
            error = type(exc).__name__
        received = time.time()
        retry_until = (
            retry_deadline(metadata.get("retry-after"), datetime.fromtimestamp(received, timezone.utc)).timestamp()
            if status == 429 or metadata.get("retry-after")
            else 0.0
        )
        if status in (200, 304) and error is None:
            self.failing_since.pop(route, None)
        else:
            self.failing_since.setdefault(route, received)
        self.store.finish_listing(
            route,
            status=status,
            now=received,
            items=items,
            context=context,
            headers=metadata,
            retry_until=retry_until,
            error=error,
        )

    def parse_index(self, content: bytes, route: str) -> list[dict]:
        if route in COPIED_LISTINGS:
            return financialcontent_gnw.parse_index(content, COPIED_LISTINGS[route])
        return parse_republisher_index(content, route, lambda value: value)

    async def _delivery_loop(self, client: httpx.AsyncClient) -> None:
        assert self.store is not None
        while not self.stop_event.is_set():
            active, _, _ = self.session(datetime.now(timezone.utc))
            item = None
            if active and self.source_enabled:
                item = self.store.claim_body(time.time(), allowed_routes=self.enabled_routes())
            if item:
                await self.process_body(client, item)
            # Releases often come out several at a time, so the next one follows at once.
            await asyncio.sleep(0 if item else 0.2)

    async def _missed_loop(self, client: httpx.AsyncClient) -> None:
        """Give earlier releases their text, one a minute. No failure here may end the live readers."""
        due = next_look(time.time(), MISSED_LOOK)
        while not self.stop_event.is_set():
            await asyncio.sleep(0.5)
            if time.time() < due:
                continue
            due = next_look(time.time() + 1, MISSED_LOOK)
            if not (self.source_enabled and self.session(datetime.now(timezone.utc))[0]):
                continue
            try:
                if not await self.read_missed(client):
                    due += MISSED_IDLE_SECONDS
            except Exception:
                logger.warning("The copy of an earlier release was not read", exc_info=True)

    async def read_missed(self, client: httpx.AsyncClient) -> bool:
        """Read one copy. Return whether there was one to read."""
        assert self.store is not None
        settled = self.store.settled_missed(time.time())
        url = None if settled is None else await asyncio.to_thread(missed.next_copy, self.factory, settled)
        if url is None:
            return False
        self.store.ask_missed(url, time.time())
        outcome = None  # Without one the store allows another try later.
        try:
            content = await fetch_article(client, url)
            outcome = await asyncio.to_thread(missed.fill_in, self.factory, url, content)
        except (InvalidArticle, UnicodeError) as exc:
            outcome = f"invalid: {exc}"
        except ArticleUnavailable as exc:
            now = datetime.now(timezone.utc)
            if exc.status in {401, 403}:
                outcome = str(exc.status)  # Ends these requests, not the live ones.
            elif exc.status == 429 or exc.retry_after:
                self.store.pause(exc.status, now.timestamp(), retry_deadline(exc.retry_after, now).timestamp())
        if outcome:
            self.store.finish_missed(url, outcome)
        logger.info("financialcontent_missed %s %s", outcome or "not available", url)
        return True

    async def process_body(self, client: httpx.AsyncClient, item: dict[str, Any]) -> None:
        assert self.store is not None
        reader = None
        try:
            if item["entry"]:
                entry = json.loads(item["entry"])
                received = float(item["body_received"])
            else:
                if not self.store.begin_body(item, time.time()):
                    return
                entry, received = await self.fetch_entry(client, item)
                validate_recent(entry, received)
                if self.source_code == "marketminute":
                    # Keep MarketMinute's restart queue and raw provenance metadata-only.
                    reader = entry.pop("_reader_document", None)
                if not self.store.save_body(item, entry, received):
                    raise RuntimeError("Body lease changed")
            validate_recent(entry, time.time())
            if item["route"] in {GNW_ROUTE, marketminute.GNW_ROUTE} and not entry.get("_gnw_confirmation"):
                if "_gnw_evidence" not in entry:
                    raise InvalidArticle("GlobeNewswire release evidence is missing")
                if not entry["_page_ticker_hits"]:
                    self.store.finish_body(item, "unmapped")
                    return
                verified = await asyncio.to_thread(globenewswire.resolve, entry, self.factory)
                if verified is None:
                    now = time.time()
                    delay = min(300, max(15, (now - item["observed"]) / 6))
                    self.store.finish_body(item, "ready", due=now + delay, error="Waiting for corroborating GlobeNewswire original")
                    return
                entry = verified
                if not self.store.save_body(item, entry, received):
                    raise RuntimeError("Body lease changed before GlobeNewswire delivery")
            # Stop requests early enough to finish one bounded DB transaction by cutoff.
            result = deliver(
                self.factory,
                entry,
                source_code=self.source_code,
                listing_seen_at=datetime.fromtimestamp(item["observed"], timezone.utc).isoformat(),
                body_received_at=datetime.fromtimestamp(received, timezone.utc).isoformat(),
            )
            # A display archive failure must never replay a committed delivery.
            self.store.finish_body(item, "done" if result["article_id"] else "unmapped", result=result)
            if result["article_id"] and (self.source_code == "financialcontent" or reader is not None):
                try:
                    archive_status = write_reader_archive(
                        self.factory,
                        result["article_id"],
                        entry if reader is None else {**entry, "_reader_document": reader},
                    )
                    if archive_status == "archived" and not result["created"]:
                        # Its headline was here before. An open reader can now show the text.
                        with self.factory() as db:
                            notify_new_articles(db, 0)
                except Exception as exc:
                    archive_status = "error:" + type(exc).__name__
                with self.store.connect() as db:
                    db.execute(
                        "UPDATE fc_candidate SET archive_status=? WHERE url=?",
                        (archive_status, item["url"]),
                    )
            logger.info("%s_delivery %s", self.source_code, json.dumps(result, sort_keys=True))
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

    async def fetch_entry(self, client: httpx.AsyncClient, item: dict) -> tuple[dict, float]:
        if listing := COPIED_LISTINGS.get(item["route"]):
            url = item["url"]
            if financialcontent_gnw.article_url(url, listing) != url:
                raise InvalidArticle("Unexpected FinancialContent article URL")
            body = await fetch_body(client, url)
            received = time.time()
            reader = financialcontent_gnw if listing == GNW_LISTING else accessnewswire
            return reader.prepare(body, item, self.selection_context()), received
        body = await fetch_article(client, item["url"])
        received = time.time()
        entry = parse_article(
            body, article_url=item["url"], expected_title=item["title"], context=self.selection_context()
        )
        try:
            entry["_reader_document"] = build_reader_document(body, entry)
        except Exception as exc:
            entry["_reader_error"] = type(exc).__name__
        return entry, received


class MarketMinuteWorker(FinancialContentWorker):
    source_code = "marketminute"

    def enabled_routes(self, now: datetime | None = None) -> dict[str, str]:
        routes = {marketminute.ROUTE: marketminute.LISTING, marketminute.ACN_ROUTE: marketminute.ACN_LISTING}
        if self.settings.source_enable_marketminute_gnw:
            routes[marketminute.GNW_ROUTE] = marketminute.GNW_LISTING
        return routes

    def session(self, now: datetime) -> tuple[bool, str, None]:
        return True, now.astimezone(ZoneInfo("Europe/Kyiv")).date().isoformat(), None

    def parse_index(self, content: bytes, route: str) -> list[dict]:
        return marketminute.parse_index(content, route)

    async def fetch_entry(self, client: httpx.AsyncClient, item: dict) -> tuple[dict, float]:
        url = item["url"]
        if marketminute.article_url(url, item["route"]) != url:
            raise InvalidArticle("Unexpected MarketMinute article URL")
        body = await fetch_body(client, url)
        received = time.time()
        if item["route"] == marketminute.GNW_ROUTE:
            return marketminute_gnw.prepare(body, item, self.selection_context()), received
        if item["route"] == marketminute.ACN_ROUTE:
            return accessnewswire.prepare(body, item, self.selection_context()), received
        return marketminute.parse_entry(body, url, item["title"], self.selection_context(), include_reader=True), received
