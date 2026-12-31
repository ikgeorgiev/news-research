"""Durable production discovery and delivery state for FinancialContent."""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from typing import Any
import uuid

from app.financialcontent.health import diagnostic_error, diagnostic_headers
from app.financialcontent.listings import GNW_ROUTE as FC_GNW_ROUTE, MAX_RELEASE_AGE
from app.financialcontent.marketminute import GNW_ROUTE
from app.financialcontent.selection import listing_candidate_reason

_TERMINAL_HTTP_STATUSES = frozenset({301, 302, 303, 307, 308, 400, 401, 403, 404, 410})
# These listings sometimes return one 404 and then recover. Retry at the next planned
# look, then after 1, 2, 4 and 8 minutes, and hold the route only if the page is still missing.
_LISTING_404_LIMIT = 6
# The copy of an earlier release is asked for up to three times, an hour apart.
_MISSED_ATTEMPTS = 3
_MISSED_PAUSE = 3600


class Store:
    def __init__(self, path: str | Path, *, source_code: str = "financialcontent") -> None:
        self.path = Path(path).resolve()
        self.source_code = source_code
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect() as db:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if tables and "fc_meta" not in tables:
                raise ValueError("Refusing a database that is not the production FC store")
            db.executescript(
                """
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS fc_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS fc_control(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS fc_route(
                    name TEXT PRIMARY KEY,
                    last_success REAL,
                    last_keys TEXT,
                    next_due REAL NOT NULL DEFAULT 0,
                    request_pending INTEGER NOT NULL DEFAULT 0,
                    disabled TEXT,
                    etag TEXT,
                    modified TEXT,
                    not_found INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS fc_listing_diagnostic(
                    route TEXT PRIMARY KEY,
                    started_at REAL NOT NULL,
                    finished_at REAL,
                    http_status INTEGER,
                    error_kind TEXT,
                    conditional_headers TEXT NOT NULL,
                    response_headers TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS fc_seen(
                    route TEXT NOT NULL,
                    url TEXT NOT NULL,
                    title TEXT NOT NULL,
                    first_seen REAL NOT NULL,
                    initial INTEGER NOT NULL,
                    PRIMARY KEY(route, url)
                );
                CREATE TABLE IF NOT EXISTS fc_candidate(
                    url TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    route TEXT NOT NULL,
                    observed REAL NOT NULL,
                    last_absent REAL,
                    reason TEXT,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    due REAL NOT NULL,
                    lease TEXT,
                    request_pending INTEGER NOT NULL DEFAULT 0,
                    entry TEXT,
                    body_received REAL,
                    result TEXT,
                    error TEXT,
                    archive_status TEXT
                );
                CREATE INDEX IF NOT EXISTS fc_candidate_due ON fc_candidate(status, due);
                """
            )
            old = db.execute("SELECT value FROM fc_meta WHERE key='schema'").fetchone()
            if old and old[0] != "1":
                raise ValueError("Unknown FC store schema")
            db.execute("INSERT OR IGNORE INTO fc_meta VALUES('schema', '1')")
            if "not_found" not in {row["name"] for row in db.execute("PRAGMA table_info(fc_route)")}:
                db.execute("ALTER TABLE fc_route ADD COLUMN not_found INTEGER NOT NULL DEFAULT 0")
            if self.source_code == "marketminute":
                db.execute("CREATE TABLE IF NOT EXISTS mm_gnw_listing "
                           "(url TEXT PRIMARY KEY, issuer TEXT NOT NULL, excerpt TEXT NOT NULL, last_absent REAL)")
                if "last_absent" not in {row["name"] for row in db.execute("PRAGMA table_info(mm_gnw_listing)")}:
                    db.execute("ALTER TABLE mm_gnw_listing ADD COLUMN last_absent REAL")
            elif self.source_code == "financialcontent":
                db.execute("CREATE TABLE IF NOT EXISTS fc_gnw_observation (url TEXT PRIMARY KEY, last_absent REAL)")
                db.execute("CREATE TABLE IF NOT EXISTS fc_missed "
                           "(url TEXT PRIMARY KEY, asked REAL NOT NULL, attempts INTEGER NOT NULL, outcome TEXT)")

    @contextmanager
    def connect(self) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(str(self.path), timeout=5)
        db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
        finally:
            db.close()

    @staticmethod
    def _controls(db: sqlite3.Connection) -> dict[str, str]:
        return {row["key"]: row["value"] for row in db.execute("SELECT * FROM fc_control")}

    @staticmethod
    def _gate(db: sqlite3.Connection, now: float) -> str | None:
        controls = Store._controls(db)
        if controls.get("disabled"):
            return "disabled"
        if float(controls.get("backoff_until", 0)) > now:
            return "backoff"
        return None

    def inspect(self) -> dict[str, Any]:
        with self.connect() as db:
            return {
                "controls": self._controls(db),
                "routes": [dict(row) for row in db.execute("SELECT * FROM fc_route")],
                "listing_diagnostics": [
                    dict(row)
                    | {
                        "conditional_headers": json.loads(row["conditional_headers"]),
                        "response_headers": json.loads(row["response_headers"]),
                    }
                    for row in db.execute("SELECT * FROM fc_listing_diagnostic ORDER BY route")
                ],
                "counts": {
                    row[0]: row[1]
                    for row in db.execute("SELECT status, count(*) FROM fc_candidate GROUP BY status")
                },
            }

    def recover_owned_work(self) -> None:
        """Call only while holding the application singleton lock."""
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            # Reading a page twice is harmless, so an interrupted request is simply repeated.
            db.execute(
                "UPDATE fc_candidate SET status=CASE WHEN entry IS NULL THEN 'pending' ELSE 'ready' END, "
                "lease=NULL, request_pending=0 WHERE status IN ('working', 'held_inflight')"
            )
            db.execute("UPDATE fc_route SET request_pending=0 WHERE request_pending=1")
            # Keep seen keys and original observations, but obtain a fresh full
            # response before using a route's absence bound after any restart.
            db.execute("UPDATE fc_route SET last_success=NULL WHERE last_success IS NOT NULL")

    def begin_listing(
        self,
        route: str,
        *,
        now: float,
        interval: float,
    ) -> dict[str, str] | None:
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._gate(db, now):
                return None
            db.execute("INSERT OR IGNORE INTO fc_route(name) VALUES(?)", (route,))
            row = db.execute("SELECT * FROM fc_route WHERE name=?", (route,)).fetchone()
            if row["disabled"] or row["request_pending"] or row["next_due"] > now:
                return None
            # The first poll after a start needs a full response, not a 304.
            headers: dict[str, str] = {}
            if row["last_success"] is not None:
                if row["etag"]:
                    headers["If-None-Match"] = row["etag"]
                if row["modified"]:
                    headers["If-Modified-Since"] = row["modified"]
            db.execute(
                "UPDATE fc_route SET request_pending=1, next_due=? WHERE name=?",
                (now + interval, route),
            )
            db.execute(
                "INSERT INTO fc_listing_diagnostic VALUES(?, ?, NULL, NULL, NULL, ?, '{}') "
                "ON CONFLICT(route) DO UPDATE SET started_at=excluded.started_at, finished_at=NULL, "
                "http_status=NULL, error_kind=NULL, conditional_headers=excluded.conditional_headers, "
                "response_headers='{}'",
                (route, now, json.dumps(sorted(headers))),
            )
            return headers

    def finish_listing(
        self,
        route: str,
        *,
        status: int | None,
        now: float,
        items: list[dict[str, Any]] | None = None,
        context: Any = None,
        headers: Mapping[str, Any] | None = None,
        retry_until: float = 0,
        error: str | None = None,
    ) -> int:
        response_headers = headers or {}
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM fc_route WHERE name=?", (route,)).fetchone()
            if row is None or not row["request_pending"]:
                raise ValueError("Listing was not claimed")
            not_found = 0 if status in (200, 304) else row["not_found"] + (status == 404)
            db.execute("UPDATE fc_route SET request_pending=0, not_found=? WHERE name=?", (not_found, route))
            db.execute(
                "UPDATE fc_listing_diagnostic "
                "SET finished_at=?, http_status=?, error_kind=?, response_headers=? "
                "WHERE route=?",
                (
                    now,
                    status,
                    diagnostic_error(error),
                    json.dumps(diagnostic_headers(response_headers)),
                    route,
                ),
            )
            self._record_response(db, status, now, retry_until)
            retry_404 = status == 404 and not_found < _LISTING_404_LIMIT
            if status in _TERMINAL_HTTP_STATUSES and not retry_404:
                db.execute("UPDATE fc_route SET disabled=? WHERE name=?", (str(status), route))
                return 0
            if status == 304:
                # Retain validators, but never advance a negative availability bound.
                return 0
            if status != 200 or error or not items:
                # One failure after a good answer costs nothing but that look.
                wait = 0 if row["last_success"] else 60 * 2 ** max(0, not_found - 2)
                db.execute(
                    "UPDATE fc_route SET last_success=NULL, next_due=MAX(next_due, ?) WHERE name=?",
                    (max(now + wait, retry_until), route),
                )
                return 0
            baseline = row["last_keys"] is None
            previous = set(json.loads(row["last_keys"] or "[]"))
            last_absent = (
                row["last_success"]
                if not baseline and row["last_success"] and 0 <= now - row["last_success"] <= 120
                else None
            )
            added = 0
            if route == FC_GNW_ROUTE and baseline:
                db.execute("INSERT OR IGNORE INTO fc_meta VALUES('gnw_live_started', ?)", (str(now),))
            for item in items:
                unseen = db.execute(
                    "INSERT OR IGNORE INTO fc_seen VALUES(?, ?, ?, ?, ?)",
                    (route, item["url"], item["title"], now, int(baseline)),
                ).rowcount
                if unseen and self.source_code == "marketminute" and route == GNW_ROUTE:
                    db.execute("INSERT INTO mm_gnw_listing(url,issuer,excerpt,last_absent) VALUES(?,?,?,?)",
                               (item["url"], item.get("issuer") or "", item.get("excerpt") or "",
                                last_absent if item["url"] not in previous else None))
                if baseline or not unseen:
                    continue
                if route == FC_GNW_ROUTE:
                    db.execute("INSERT INTO fc_gnw_observation VALUES(?, ?)",
                               (item["url"], last_absent if item["url"] not in previous else None))
                reason = listing_candidate_reason(item, context)
                if not reason:
                    continue
                # Exact publication time is unavailable until the body is validated.
                inserted = db.execute(
                    "INSERT OR IGNORE INTO fc_candidate "
                    "(url, title, route, observed, last_absent, reason, status, due) "
                    "VALUES(?, ?, ?, ?, ?, ?, 'pending', ?)",
                    (
                        item["url"],
                        item["title"],
                        route,
                        now,
                        last_absent if item["url"] not in previous else None,
                        reason,
                        now,
                    ),
                )
                added += inserted.rowcount
            db.execute(
                "UPDATE fc_route SET last_success=?, last_keys=?, etag=?, modified=? WHERE name=?",
                (
                    now,
                    json.dumps([item["url"] for item in items]),
                    response_headers.get("etag"),
                    response_headers.get("last-modified"),
                    route,
                ),
            )
            return added

    @staticmethod
    def _record_response(
        db: sqlite3.Connection,
        status: int | None,
        now: float,
        retry_until: float,
    ) -> None:
        if status in {401, 403}:
            db.execute("INSERT OR IGNORE INTO fc_control VALUES('disabled', ?)", (str(status),))
        if status == 429 or (status == 503 and retry_until):
            existing = float(Store._controls(db).get("backoff_until", 0))
            value = max(existing, now + 60, retry_until)
            db.execute(
                "INSERT INTO fc_control VALUES('backoff_until', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(value),),
            )

    def claim_body(
        self,
        now: float,
        *,
        allowed_routes: Iterable[str] | None = None,
    ) -> dict[str, Any] | None:
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            gate = self._gate(db, now)
            routes = tuple(allowed_routes) if allowed_routes is not None else None
            if routes == ():
                return None
            route_clause = (" AND route IN (" + ",".join("?" for _ in routes) + ")") if routes else ""
            # Validated saved bodies may still commit without issuing another request.
            row = db.execute(
                "SELECT * FROM fc_candidate "
                "WHERE status IN ('pending', 'ready') AND request_pending=0 AND due<=? "
                "AND (? IS NULL OR entry IS NOT NULL)"
                + route_clause
                + " ORDER BY observed LIMIT 1",
                (now, gate, *(routes or ())),
            ).fetchone()
            if row is None:
                return None
            if row["entry"] is None and now - row["observed"] > MAX_RELEASE_AGE:
                db.execute("UPDATE fc_candidate SET status='held_age' WHERE url=?", (row["url"],))
                return None
            token = uuid.uuid4().hex
            db.execute(
                "UPDATE fc_candidate SET status='working', lease=? WHERE url=?",
                (token, row["url"]),
            )
            result = {**dict(row), "lease": token}
            if self.source_code == "marketminute" and row["route"] == GNW_ROUTE:
                listing = db.execute("SELECT issuer,excerpt FROM mm_gnw_listing WHERE url=?", (row["url"],)).fetchone()
                if listing:
                    result.update(dict(listing))
            return result

    def begin_body(self, item: Mapping[str, Any], now: float) -> bool:
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._gate(db, now):
                db.execute(
                    "UPDATE fc_candidate SET status='pending', lease=NULL "
                    "WHERE url=? AND lease=? AND request_pending=0",
                    (item["url"], item["lease"]),
                )
                return False
            return (
                db.execute(
                    "UPDATE fc_candidate SET request_pending=1, attempts=attempts+1 "
                    "WHERE url=? AND lease=? AND status='working' AND entry IS NULL AND request_pending=0",
                    (item["url"], item["lease"]),
                ).rowcount
                == 1
            )

    def save_body(self, item: Mapping[str, Any], entry: dict[str, Any], received: float) -> bool:
        with self.connect() as db:
            return (
                db.execute(
                    "UPDATE fc_candidate SET entry=?, body_received=?, request_pending=0 "
                    "WHERE url=? AND lease=? AND status='working'",
                    (json.dumps(entry), received, item["url"], item["lease"]),
                ).rowcount
                == 1
            )

    def finish_body(
        self,
        item: Mapping[str, Any],
        state: str,
        *,
        result: dict[str, Any] | None = None,
        error: str | None = None,
        due: float = 0,
        archive_status: str | None = None,
    ) -> bool:
        with self.connect() as db:
            return (
                db.execute(
                    "UPDATE fc_candidate "
                    "SET status=?, result=?, error=?, due=?, archive_status=?, lease=NULL, request_pending=0 "
                    "WHERE url=? AND lease=? AND status='working'",
                    (
                        state,
                        json.dumps(result) if result is not None else None,
                        error,
                        due,
                        archive_status,
                        item["url"],
                        item["lease"],
                    ),
                ).rowcount
                == 1
            )

    def fail_body(
        self,
        item: Mapping[str, Any],
        now: float,
        *,
        status: int | None = None,
        retry_until: float = 0,
        error: str | None = None,
    ) -> bool:
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM fc_candidate WHERE url=? AND lease=? AND status='working'",
                (item["url"], item["lease"]),
            ).fetchone()
            if row is None:
                return False
            self._record_response(db, status, now, retry_until)
            state = "ready" if row["entry"] else "pending"
            if status in _TERMINAL_HTTP_STATUSES:
                state = "refused"
            elif not row["entry"] and row["attempts"] >= 4:
                state = "held_attempts"
            delay = 60 * 2 ** min(max(row["attempts"] - 1, 0), 5)
            db.execute(
                "UPDATE fc_candidate SET status=?, error=?, due=?, lease=NULL, request_pending=0 WHERE url=?",
                (state, error, max(now + delay, retry_until), item["url"]),
            )
            return True

    def settled_missed(self, now: float) -> set[str] | None:
        """Copies of earlier releases not to ask for now. None: the site wants no such requests."""
        with self.connect() as db:
            if self._gate(db, now):
                return None
            rows = db.execute("SELECT * FROM fc_missed").fetchall()
        if any(row["outcome"] in {"401", "403"} for row in rows):
            return None
        return {
            row["url"]
            for row in rows
            if row["outcome"] or row["attempts"] >= _MISSED_ATTEMPTS or now - row["asked"] < _MISSED_PAUSE
        }

    def ask_missed(self, url: str, now: float) -> None:
        with self.connect() as db:
            db.execute(
                "INSERT INTO fc_missed VALUES(?, ?, 1, NULL) "
                "ON CONFLICT(url) DO UPDATE SET asked=excluded.asked, attempts=attempts+1",
                (url, now),
            )

    def finish_missed(self, url: str, outcome: str) -> None:
        with self.connect() as db:
            db.execute("UPDATE fc_missed SET outcome=? WHERE url=?", (outcome, url))

    def pause(self, status: int, now: float, retry_until: float) -> None:
        """The site asked for a pause, which also covers the listings."""
        with self.connect() as db:
            self._record_response(db, status, now, retry_until)
