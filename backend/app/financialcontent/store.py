"""Durable production discovery and delivery state for FinancialContent."""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
from typing import Any
import uuid

from app.financialcontent.catchup import published_next_page
from app.financialcontent.health import diagnostic_error, diagnostic_headers
from app.financialcontent.listings import GNW_ROUTE as FC_GNW_ROUTE
from app.financialcontent.marketminute import GNW_ROUTE
from app.financialcontent.selection import listing_candidate_reason

_TERMINAL_HTTP_STATUSES = frozenset({301, 302, 303, 307, 308, 400, 401, 403, 404, 410})
# These listings sometimes return one 404 and then recover. Retry after 1, 2, 4 and
# 8 minutes, and hold the route only if the page is still missing.
_LISTING_404_LIMIT = 5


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
                    day TEXT,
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
                CREATE TABLE IF NOT EXISTS fc_review_body(
                    url TEXT PRIMARY KEY,
                    received REAL NOT NULL,
                    html_sha256 TEXT NOT NULL,
                    body_sha256 TEXT NOT NULL,
                    html BLOB NOT NULL,
                    review_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS fc_catchup(
                    id TEXT PRIMARY KEY,
                    day TEXT NOT NULL,
                    url TEXT NOT NULL,
                    front_received REAL NOT NULL,
                    status TEXT NOT NULL,
                    finished REAL,
                    http_status INTEGER,
                    error TEXT,
                    items TEXT
                );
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
                "catchup": {
                    row[0]: row[1]
                    for row in db.execute("SELECT status, count(*) FROM fc_catchup GROUP BY status")
                },
                "seed_reviewed": db.execute(
                    "SELECT value FROM fc_meta WHERE key='seed_reviewed'"
                ).fetchone()
                is not None,
            }

    def import_controls(
        self,
        *,
        disabled: str | None = None,
        backoff_until: float | None = None,
        refused_urls: Iterable[str] = (),
        blocked_routes: Iterable[str] = (),
        historical_urls: Iterable[str] = (),
        catchup_disabled: str | None = None,
        evidence: str,
    ) -> None:
        """Explicit maintenance import; never clears newer controls or imports old work."""
        if not evidence:
            raise ValueError("Reviewed evidence is required")
        refused_set, historical_set = set(refused_urls), set(historical_urls)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if catchup_disabled:
                db.execute(
                    "INSERT OR IGNORE INTO fc_control VALUES('catchup_disabled', ?)",
                    (str(catchup_disabled),),
                )
            if disabled:
                db.execute(
                    "INSERT OR IGNORE INTO fc_control VALUES('disabled', ?)",
                    (str(disabled),),
                )
            if backoff_until:
                existing = float(self._controls(db).get("backoff_until", 0))
                db.execute(
                    "INSERT INTO fc_control VALUES('backoff_until', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(max(existing, backoff_until)),),
                )
            for route in blocked_routes:
                db.execute(
                    "INSERT OR IGNORE INTO fc_route(name, disabled) VALUES(?, ?)",
                    (route, "prior_refusal"),
                )
                db.execute(
                    "UPDATE fc_route SET disabled=COALESCE(disabled, 'prior_refusal') WHERE name=?",
                    (route,),
                )
            for url in refused_set | historical_set:
                state = "prior_refusal" if url in refused_set else "prior_history"
                db.execute(
                    "INSERT OR IGNORE INTO fc_candidate "
                    "(url, title, route, observed, status, due, error) VALUES(?, ?, ?, ?, ?, ?, ?)",
                    (url, "", "imported-evidence", 0, state, 0, evidence),
                )
            db.execute(
                "INSERT INTO fc_meta VALUES('seed_reviewed', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (evidence,),
            )

    def recover_owned_work(self) -> None:
        """Call only while holding the application singleton lock."""
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "UPDATE fc_candidate "
                "SET status='held_inflight', lease=NULL, error='Process ended with an unknown body request' "
                "WHERE status='working' AND request_pending=1"
            )
            db.execute(
                "UPDATE fc_candidate "
                "SET status=CASE WHEN entry IS NULL THEN 'pending' ELSE 'ready' END, lease=NULL "
                "WHERE status='working' AND request_pending=0"
            )
            # A reservation belongs to the caller that read the front page.
            # Only 'fetching' can represent a request with an unknown outcome.
            db.execute("UPDATE fc_catchup SET status='cancelled' WHERE status='reserved'")
            # Keep seen keys and original observations, but obtain a fresh full
            # response before using a route's absence bound after any restart.
            db.execute("UPDATE fc_route SET last_success=NULL WHERE last_success IS NOT NULL")

    def begin_listing(
        self,
        route: str,
        *,
        now: float,
        day: str,
        interval: float,
    ) -> dict[str, str] | None:
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if self.source_code == "financialcontent" and not db.execute("SELECT 1 FROM fc_meta WHERE key='seed_reviewed'").fetchone():
                return None
            if self._gate(db, now):
                return None
            db.execute("INSERT OR IGNORE INTO fc_route(name) VALUES(?)", (route,))
            row = db.execute("SELECT * FROM fc_route WHERE name=?", (route,)).fetchone()
            if row["disabled"] or row["request_pending"] or row["next_due"] > now:
                return None
            # A fresh daily baseline requires a full response, not a 304.
            headers: dict[str, str] = {}
            if row["day"] == day and row["last_success"] is not None:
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
        day: str,
        items: list[dict[str, Any]] | None = None,
        context: Any = None,
        headers: Mapping[str, Any] | None = None,
        retry_until: float = 0,
        error: str | None = None,
        html: str | None = None,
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
                db.execute(
                    "UPDATE fc_route SET last_success=NULL, next_due=MAX(next_due, ?) WHERE name=?",
                    (max(now + (60 * 2 ** (not_found - 1) if retry_404 else 60), retry_until), route),
                )
                return 0
            baseline = row["last_keys"] is None or (self.source_code == "financialcontent" and row["day"] != day)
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
                if (self.source_code == "marketminute" or route == FC_GNW_ROUTE) and not reason:
                    continue
                state = "pending" if reason else "review"
                # Exact publication time is unavailable until the body is validated.
                inserted = db.execute(
                    "INSERT OR IGNORE INTO fc_candidate "
                    "(url, title, route, observed, last_absent, reason, status, due) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        item["url"],
                        item["title"],
                        route,
                        now,
                        last_absent if item["url"] not in previous else None,
                        reason,
                        state,
                        now,
                    ),
                )
                added += inserted.rowcount
            db.execute(
                "UPDATE fc_route SET day=?, last_success=?, last_keys=?, etag=?, modified=? WHERE name=?",
                (
                    day,
                    now,
                    json.dumps([item["url"] for item in items]),
                    response_headers.get("etag"),
                    response_headers.get("last-modified"),
                    route,
                ),
            )
            if route == "financialcontent-bw-index" and not baseline and html:
                next_url = published_next_page(previous, [item["url"] for item in items], html)
                controls = self._controls(db)
                unknown = (
                    db.execute("SELECT 1 FROM fc_route WHERE request_pending=1 LIMIT 1").fetchone()
                    or db.execute("SELECT 1 FROM fc_candidate WHERE request_pending=1 LIMIT 1").fetchone()
                    or db.execute(
                        "SELECT 1 FROM fc_catchup WHERE status IN ('reserved', 'fetching') LIMIT 1"
                    ).fetchone()
                )
                if (
                    next_url
                    and not unknown
                    and not self._gate(db, now)
                    and not controls.get("catchup_disabled")
                    and float(controls.get("catchup_next", 0)) <= now
                ):
                    db.execute(
                        "INSERT INTO fc_catchup(id, day, url, front_received, status) VALUES(?, ?, ?, ?, ?)",
                        (uuid.uuid4().hex, day, next_url, now, "reserved"),
                    )
                    db.execute(
                        "INSERT INTO fc_control VALUES('catchup_next', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (str(now + 60),),
                    )
            return added

    def claim_catchup(self, front_received: float, now: float) -> dict[str, Any] | None:
        """Only the caller that just committed this front response may fetch its page."""
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM fc_catchup WHERE front_received=? AND status='reserved'",
                (front_received,),
            ).fetchone()
            if row is None:
                return None
            unknown = (
                db.execute("SELECT 1 FROM fc_route WHERE request_pending=1 LIMIT 1").fetchone()
                or db.execute("SELECT 1 FROM fc_candidate WHERE request_pending=1 LIMIT 1").fetchone()
            )
            if self._gate(db, now) or unknown or now - front_received > 30:
                db.execute("UPDATE fc_catchup SET status='blocked' WHERE id=?", (row["id"],))
                return None
            db.execute("UPDATE fc_catchup SET status='fetching' WHERE id=?", (row["id"],))
            return dict(row)

    def cancel_unstarted_catchup(self, front_received: float) -> None:
        with self.connect() as db:
            db.execute(
                "UPDATE fc_catchup SET status='cutoff' WHERE front_received=? AND status='reserved'",
                (front_received,),
            )

    def finish_catchup(
        self,
        job: Mapping[str, Any],
        *,
        now: float,
        status: int | None,
        items: list[dict[str, Any]] | None = None,
        retry_until: float = 0,
        error: str | None = None,
    ) -> bool:
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM fc_catchup WHERE id=? AND status='fetching'",
                (job["id"],),
            ).fetchone()
            if row is None:
                return False
            self._record_response(db, status, now, retry_until)
            if status in _TERMINAL_HTTP_STATUSES:
                db.execute(
                    "INSERT OR IGNORE INTO fc_control VALUES('catchup_disabled', ?)",
                    (str(status),),
                )
            for item in items or []:
                # Unknown page-two history is retained for review, never fetched or delivered.
                if db.execute("SELECT 1 FROM fc_seen WHERE url=? LIMIT 1", (item["url"],)).fetchone():
                    continue
                db.execute(
                    "INSERT OR IGNORE INTO fc_seen VALUES(?, ?, ?, ?, ?)",
                    ("financialcontent-bw-index:page2", item["url"], item["title"], now, 0),
                )
                db.execute(
                    "INSERT OR IGNORE INTO fc_candidate "
                    "(url, title, route, observed, reason, status, due) VALUES(?, ?, ?, ?, ?, ?, ?)",
                    (
                        item["url"],
                        item["title"],
                        "financialcontent-bw-index:page2",
                        now,
                        "unknown_history",
                        "review_history",
                        now,
                    ),
                )
            db.execute(
                "UPDATE fc_catchup SET status=?, finished=?, http_status=?, error=?, items=? WHERE id=?",
                (
                    "done" if status == 200 and not error else "failed",
                    now,
                    status,
                    error,
                    json.dumps(items or []),
                    job["id"],
                ),
            )
            return True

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
            if row["entry"] is None and now - row["observed"] > 900:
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
