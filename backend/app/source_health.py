"""Which news sources have stopped delivering, in words for the site."""
from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.config import Settings
from app.models import FeedPollState, Source
from app.sources import build_source_feeds

# Single timeouts happen every day and recover on the next poll.
FAILURES_BEFORE_WARNING = 3
LISTING_GRACE = timedelta(minutes=5)


def feed_problems(db: Session, settings: Settings, now: datetime) -> dict[str, str]:
    """Feeds that fail repeatedly, or that stopped for good after a refusal."""
    failing = set(db.scalars(select(FeedPollState.feed_url).where(or_(
        FeedPollState.failure_count >= FAILURES_BEFORE_WARNING,
        FeedPollState.backoff_until > now + timedelta(days=1),
    ))))
    if not failing:
        return {}
    enabled = set(db.scalars(select(Source.code).where(Source.enabled.is_(True))))
    problems = {}
    for source in build_source_feeds(settings, db, now=now):
        count = sum(feed.url in failing for feed in source.feeds)
        if source.code in enabled and count:
            total = len(source.feeds)
            problems[source.name] = "not answering" if count == total else f"{count} of {total} feeds not answering"
    return problems


def listing_problem(snapshot: Mapping[str, Any], now: datetime) -> str | None:
    """Summarize one listing worker's snapshot. None means nothing needs attention."""
    if snapshot["status"] == "failed":
        return "stopped by an error, restarting"
    health = snapshot.get("listing_health")
    if not health:
        return None
    routes = [route for route in health["routes"] if route["enabled"]]
    held = [route for route in routes if route["status"] in {"held", "host_held"}]
    if held:
        reasons = {str(route["hold_reason"] or route["host_hold_reason"]) for route in held}
        return f"{len(held)} of {len(routes)} pages stopped after a refusal ({', '.join(sorted(reasons))})"
    if (until := health["backoff_until_utc"]) and datetime.fromisoformat(until) > now + LISTING_GRACE:
        return "asked us to wait"

    failing_since = snapshot.get("failing_since", {})
    long_ago = (now - LISTING_GRACE).timestamp()
    count = sum(
        route["status"] == "stale"
        or (route["status"] == "failed" and failing_since.get(route["name"], now.timestamp()) <= long_ago)
        for route in routes
    )
    return f"{count} of {len(routes)} pages not answering" if count else None


def source_problems(
    db: Session,
    settings: Settings,
    *,
    scheduler: Mapping[str, Any] | None,
    listings: Mapping[str, Mapping[str, Any]],
) -> dict[str, str]:
    now = datetime.now(timezone.utc)
    if settings.scheduler_enabled and (scheduler is None or scheduler["status"] == "stopped"):
        return {"News polling": "stopped"}
    problems = feed_problems(db, settings, now)
    for name, snapshot in listings.items():
        if problem := listing_problem(snapshot, now):
            problems[name] = problem
    return problems
