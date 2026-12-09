"""Read-only report and config validator for free-discovery candidates.

Opens the SQLite state store in read-only query mode and never performs HTTP requests.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any


def build_report(store_path: str | Path, limit: int = 100) -> dict[str, Any]:
    resolved = Path(store_path).resolve(strict=True)
    if not 1 <= limit <= 500:
        raise ValueError("Limit must be between 1 and 500")

    with sqlite3.connect(resolved.as_uri() + "?mode=ro", uri=True, timeout=5) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        deadline = time.monotonic() + 5.0
        db.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)

        controls = [dict(row) for row in db.execute("SELECT * FROM control LIMIT 20")]
        hosts = [dict(row) for row in db.execute("SELECT * FROM host_control LIMIT 20")]
        responses = [
            dict(row)
            for row in db.execute(
                "SELECT id, route, started, received, status, error, item_count, session "
                "FROM response ORDER BY id DESC LIMIT ?",
                (min(limit, 100),),
            )
        ]
        counts = [
            dict(row)
            for row in db.execute(
                "SELECT route, kind, count(*) AS count FROM observation GROUP BY route, kind"
            )
        ]
        rows = [
            dict(row)
            for row in db.execute(
                "SELECT o.*, r.received, r.started, r.session "
                "FROM observation o JOIN response r ON r.id = o.response_id "
                "ORDER BY o.id DESC LIMIT ?",
                (limit,),
            )
        ]
        for row in rows:
            row["data"] = json.loads(row["data"])

        return {
            "review_only": True,
            "scope": "Finite selected feeds, not full CEF coverage",
            "controls": controls,
            "host_controls": hosts,
            "counts": counts,
            "recent_responses": responses,
            "latest": rows,
            "warning": "Metadata identity matches are not primary-body ticker validation or latency measurements.",
        }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    view = commands.add_parser("report")
    view.add_argument("--store", required=True)
    view.add_argument("--limit", type=int, default=100)

    check = commands.add_parser("check-config")
    check.add_argument("path")

    args = parser.parse_args(argv)
    if args.command == "report":
        result: dict[str, Any] = build_report(args.store, args.limit)
    else:
        backend_dir = str(Path(__file__).resolve().parents[1])
        if backend_dir not in sys.path:
            sys.path.insert(0, backend_dir)
        from app.free_news import load_routes

        routes = load_routes(args.path)
        result = {
            "valid": True,
            "route_count": len(routes),
            "source_requests": 0,
            "custom_feed_count": len(routes) - 2,
        }
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
