"""Which news sources have stopped delivering, in words for the site."""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.config import Settings
from app.models import ArticleBody, ArticleEnrichment, FeedPollState, Source, SourcePageControl
from app.page_access import control_keys
from app.query_utils import iter_chunks
from app.reader_links import release_links
from app.schemas import PageCoverage, SourceActivity
from app.sources import PAGE_FETCH_CONFIGS, build_source_feeds
from app.utils import to_utc

# Single timeouts happen every day and recover on the next poll.
FAILURES_BEFORE_WARNING = 3
LISTING_GRACE = timedelta(minutes=5)
POLL_GRACE = timedelta(minutes=5)


def listing_snapshots(state) -> dict[str, dict[str, Any]]:
    return {
        name: worker.snapshot()
        for name in ("FinancialContent", "MarketMinute")
        if (worker := getattr(state, name.lower() + "_worker", None)) is not None
    }


def _poll_warning(row: Mapping[str, Any], now: datetime, cooldown: float) -> str | None:
    status = row.get("status")
    if status in {"inactive", "disabled"}:
        return None

    def age(field: str) -> float:
        value = row.get(field)
        return (now - to_utc(datetime.fromisoformat(value))).total_seconds() if value else 0

    grace = POLL_GRACE.total_seconds()
    if status == "polling" and age("started_at") >= grace:
        return "poll stuck for over 5 min"
    if row.get("consecutive_failures", 0) >= FAILURES_BEFORE_WARNING:
        return "polls repeatedly failing"
    if row.get("next_look_at") and age("next_look_at") < grace:
        return None  # It is asked only in certain minutes.
    if status == "queued" and age("queued_at") >= grace:
        return "waiting for a worker for over 5 min"
    if status == "error" and age("started_at") >= cooldown + grace:
        return "poll failed and has not recovered"
    if status in {"waiting", "error"} and age("finished_at") >= cooldown + grace:
        return "poll overdue by over 5 min"
    return None


def polling_problems(scheduler: Mapping[str, Any] | None, now: datetime) -> dict[str, str]:
    """Assess each scheduled job independently, including parallel Yahoo chunks."""
    if not scheduler or scheduler.get("status") != "running":
        return {}
    failures: dict[str, list[str]] = defaultdict(list)
    for row in scheduler.get("sources", {}).values():
        if warning := _poll_warning(row, now, scheduler.get("cooldown_seconds", 0)):
            failures[row["source"]].append(warning)
    return {
        code: reasons[0] if len(reasons) == 1 else f"{len(reasons)} polling jobs need attention"
        for code, reasons in failures.items()
    }


def source_activity(scheduler, listings) -> list[SourceActivity]:
    groups: dict[str, list] = defaultdict(list)
    active = scheduler.get("sources", {}) if scheduler and scheduler["status"] == "running" else {}
    for row in active.values():
        if row.get("status") not in {"inactive", "disabled"}:
            groups[row.get("name", row["source"])].append(row)
    activity = []
    for name, rows in groups.items():
        success = max((r["last_success_at"] for r in rows if r.get("last_success_at")), default=None)
        status = "running" if success else "waiting" if any(r.get("next_look_at") for r in rows) else "starting"
        if all(r.get("status") == "waiting" and set(r.get("feed_outcomes", {})) == {"skipped_backoff"} for r in rows):
            status = "backoff"
        activity.append(SourceActivity(source=name, status=status, last_success_at=success))
    for name, worker in listings.items():
        routes = (worker.get("listing_health") or {}).get("routes", [])
        success = max((r["last_success_at_utc"] for r in routes if r["enabled"] and r.get("last_success_at_utc")), default=None)
        if worker["status"] not in {"disabled", "source_disabled"}:
            activity.append(SourceActivity(source=name, status=worker["status"], last_success_at=success))
    return sorted(activity, key=lambda a: a.source)


def page_coverage(db: Session) -> list[PageCoverage]:
    """Keep publisher holds and expired attempts separate from feed outages."""
    coverage: dict[str, PageCoverage] = {}
    pages = {}
    unarchived = {}
    for source, code, url, aid, state, archived in db.execute(
        select(Source.name, Source.code, ArticleEnrichment.page_url, ArticleEnrichment.article_id,
               ArticleEnrichment.status, ArticleBody.article_id)
        .join_from(ArticleEnrichment, Source, Source.id == ArticleEnrichment.source_id)
        .outerjoin(ArticleBody, ArticleBody.article_id == ArticleEnrichment.article_id)
        .where(ArticleEnrichment.status.in_(("held", "expired")))
    ):
        stats = coverage.setdefault(source, PageCoverage(source=source))
        if archived is None:
            unarchived[aid] = stats, state
        if state == "expired":
            stats.expired += 1
            stats.expired_archived += int(archived is not None)
            continue
        stats.held += 1
        stats.archived += int(archived is not None)
        if config := PAGE_FETCH_CONFIGS.get(code):
            try:
                _, page = control_keys(url, code, config.hostname_suffix)
            except ValueError:
                continue
            pages.setdefault(page, []).append(stats)
    for aid in release_links(db, unarchived):
        stats, state = unarchived[aid]
        if state == "expired":
            stats.expired_linked += 1
        else:
            stats.linked += 1
    for keys in iter_chunks(pages):
        for key, status in db.execute(select(SourcePageControl.key, SourcePageControl.refusal_status)
                                      .where(SourcePageControl.key.in_(keys))):
            for stats in pages[key]:
                stats.forbidden += int(status == 403)
                stats.redirected += int(status in {301, 302, 303, 307, 308})
    return [coverage[name] for name in sorted(coverage)]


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
    if snapshot["status"] == "stopped":
        return "listing worker stopped"
    if snapshot["status"] in {"running", "starting"} and snapshot.get("updated_at"):
        if now - to_utc(datetime.fromisoformat(snapshot["updated_at"])) >= LISTING_GRACE:
            return "listing worker has not updated for 5 min"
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
    if not settings.scheduler_enabled:
        return {}
    problems = feed_problems(db, settings, now)
    if scheduler is None or scheduler["status"] == "stopped":
        problems["News polling"] = "stopped"
    by_code = polling_problems(scheduler, now)
    if by_code:
        for code, name in db.execute(select(Source.code, Source.name).where(Source.enabled.is_(True), Source.code.in_(by_code))):
            problems.setdefault(name, by_code[code])
    for name, snapshot in listings.items():
        if problem := listing_problem(snapshot, now):
            problems[name] = problem
    return problems
