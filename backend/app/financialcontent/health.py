"""Summarize saved listing state without fetching, scheduling or clearing holds."""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

RESPONSE_HEADER_NAMES: tuple[str, ...] = (
    "content-type",
    "cache-control",
    "last-modified",
    "retry-after",
)


def diagnostic_headers(headers: Mapping[str, Any]) -> dict[str, str]:
    """Keep bounded response metadata; never cookies, locations or credentials."""
    return {name: str(headers[name])[:512] for name in RESPONSE_HEADER_NAMES if name in headers}


def diagnostic_error(error: object) -> str | None:
    if not error:
        return None
    value = str(error)
    return value if value.isascii() and value.isidentifier() and len(value) <= 128 else "OtherError"


def utc(value: float | None) -> str | None:
    return datetime.fromtimestamp(value, timezone.utc).isoformat() if value is not None else None


def _aggregate(rows: list[dict[str, Any]], active: bool) -> str:
    if not active or not rows:
        return "inactive"
    statuses = {row["status"] for row in rows}
    if statuses == {"ok"}:
        return "ok"
    if statuses <= {"ok", "starting"}:
        return "starting"
    if statuses == {"backoff"}:
        return "backoff"
    if statuses <= {"held", "host_held", "request_outcome_unknown"}:
        return "unavailable"
    return "degraded"


def listing_health(
    inspection: Mapping[str, Any],
    enabled_routes: Mapping[str, str],
    *,
    active: bool,
    now: float,
) -> dict[str, Any]:
    """Summarize worker listing availability from persisted state."""
    controls = inspection["controls"]
    persisted = {row["name"]: row for row in inspection["routes"]}
    diagnostics = {row["route"]: row for row in inspection.get("listing_diagnostics", [])}
    backoff = float(controls.get("backoff_until", 0))
    rows: list[dict[str, Any]] = []
    for name in sorted(set(persisted) | set(enabled_routes)):
        row = persisted.get(name, {})
        evidence = diagnostics.get(name)
        enabled = name in enabled_routes
        last_success = row.get("last_success")
        last_finished = evidence.get("finished_at") if evidence else None
        last_status = evidence.get("http_status") if evidence else None
        error = evidence.get("error_kind") if evidence else None
        pending = bool(row.get("request_pending"))
        recent = last_finished if last_finished is not None else last_success
        if row.get("disabled"):
            status = "held"
        elif controls.get("disabled"):
            status = "host_held"
        elif pending:
            status = "request_outcome_unknown"
        elif not enabled or not active:
            status = "inactive"
        elif backoff > now:
            status = "backoff"
        elif error or (last_status is not None and last_status not in (200, 304)):
            status = "failed"
        elif recent is None:
            status = "starting"
        elif now - recent > 180:
            status = "stale"
        elif last_success is None:
            status = "starting"
        else:
            status = "ok"
        hold_time = last_finished if row.get("disabled") == str(last_status) else None
        rows.append(
            {
                "name": name,
                "enabled": enabled,
                "status": status,
                "hold_reason": row.get("disabled"),
                "host_hold_reason": controls.get("disabled"),
                "request_pending": pending,
                "last_success_at_utc": utc(last_success),
                "last_attempt": evidence,
                "hold_response_recorded_at_utc": utc(hold_time),
                "legacy_hold_without_response_time": bool(row.get("disabled") and hold_time is None),
            }
        )
    enabled_rows = [row for row in rows if row["enabled"]]
    aggregate_status = _aggregate(enabled_rows, active)
    return {
        "status": aggregate_status,
        "production_listing_status": aggregate_status,
        "attention_required": any(
            row["status"] in {"held", "host_held", "request_outcome_unknown", "failed", "stale"}
            for row in enabled_rows
        ),
        "checked_at_utc": utc(now),
        "backoff_until_utc": utc(backoff) if backoff > now else None,
        "enabled_route_count": len(enabled_rows),
        "held_route_count": sum(row["status"] in {"held", "host_held"} for row in enabled_rows),
        "fresh_route_count": sum(row["status"] == "ok" for row in enabled_rows),
        "routes": rows,
        "freshness_is_not_complete_coverage": True,
    }
