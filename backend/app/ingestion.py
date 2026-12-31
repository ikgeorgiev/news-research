from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any, Callable, TypedDict

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.article_maintenance import (
    refresh_preferred_links,
    remap_source_articles,
    revalidate_stale_article_tickers,
)
from app.article_ingest import (
    IngestFeedResult,
    ingest_feed,
)
from app.config import Settings
from app.feed_runtime import (
    _mark_raw_feed_prune_done,
    _should_run_raw_feed_prune,
    prune_raw_feed_items,
)
from app.models import Source
from app.push_alerts import check_and_send_alerts_locked, push_dispatcher_is_active
from app.sources import (
    GNW_CATEGORY_FEEDS,
    PAGE_FETCH_CONFIGS,
    FeedDef,
    SourceFeed,
    build_source_feeds,
    seed_sources,
)
from app.sse import notify_new_articles
from app.ticker_context import TickerContext, load_ticker_context

logger = logging.getLogger(__name__)


class TickerSyncStats(TypedDict):
    loaded: int
    created: int
    updated: int
    unchanged: int


class RuntimeSyncResult(TypedDict):
    source_feeds: list[SourceFeed]
    ticker_sync: TickerSyncStats


def _normalize_ticker_sync_stats(raw_stats: dict[str, int]) -> TickerSyncStats:
    return {
        "loaded": int(raw_stats.get("loaded", 0) or 0),
        "created": int(raw_stats.get("created", 0) or 0),
        "updated": int(raw_stats.get("updated", 0) or 0),
        "unchanged": int(raw_stats.get("unchanged", 0) or 0),
    }


def _failed_feed_result(
    source_code: str,
    feed_url: str,
    error: str,
) -> IngestFeedResult:
    return {
        "source": source_code,
        "feed_url": feed_url,
        "status": "failed",
        "items_seen": 0,
        "items_inserted": 0,
        "notify_failed": False,
        "error": error,
    }


def sync_runtime_state(
    db: Session,
    settings: Settings,
    *,
    ticker_loader: Callable[[Session, str], dict[str, int]],
) -> RuntimeSyncResult:
    ticker_sync = _normalize_ticker_sync_stats(
        ticker_loader(db, settings.tickers_csv_path)
    )
    source_feeds = build_source_feeds(settings, db)
    return {"source_feeds": seed_sources(db, source_feeds), "ticker_sync": ticker_sync}


def _poll_feed(
    db: Session,
    settings: Settings,
    source: Source,
    feed: FeedDef,
    tickers: TickerContext,
) -> IngestFeedResult:
    options: dict[str, Any] = {}
    category = GNW_CATEGORY_FEEDS.get(feed.url)
    if feed.published_after is not None:
        options["issuer_feed_start"] = feed.published_after
        # Category subscriptions run continuously from their activation
        # time. The issuer subscription opens with a new weekday baseline.
        options["issuer_baseline_required"] = category is None
    if category:
        options["receipt_label"] = category
    elif source.code == "yahoo" and settings.globenewswire_category_start:
        options["receipt_label"] = "Yahoo Finance"
    if feed.address is not None:
        options["address"] = feed.address(datetime.now(timezone.utc))
    if feed.read_entries is not None:
        options["read_entries"] = feed.read_entries
    if feed.pause is not None:
        options["pause"] = feed.pause
    return ingest_feed(
        db,
        source=source,
        feed_url=feed.url,
        persistence_policy_override=feed.persistence_policy_override,
        article_source_name=feed.article_source_name,
        known_symbols=tickers.known_symbols,
        symbol_to_id=tickers.symbol_to_id,
        symbol_keywords=tickers.symbol_keywords,
        archive_reader_bodies=True,
        postcommit_enrichment_enabled=settings.postcommit_enrichment_enabled,
        timeout_seconds=settings.request_timeout_seconds,
        feed_poll_timeout_seconds=settings.feed_poll_timeout_seconds,
        ingest_source_page_timeout_seconds=settings.ingest_source_page_timeout_seconds,
        globenewswire_source_page_timeout_seconds=settings.globenewswire_source_page_timeout_seconds,
        globenewswire_source_page_max_fetches_per_feed=settings.globenewswire_source_page_max_fetches_per_feed,
        fetch_max_attempts=settings.feed_fetch_max_attempts,
        fetch_backoff_seconds=settings.feed_fetch_backoff_seconds,
        fetch_backoff_jitter_seconds=settings.feed_fetch_backoff_jitter_seconds,
        enable_conditional_get=settings.ingestion_enable_conditional_get,
        failure_backoff_base_seconds=settings.feed_failure_backoff_base_seconds,
        failure_backoff_max_seconds=settings.feed_failure_backoff_max_seconds,
        **options,
    )


def run_feed_ingestion(
    db: Session,
    settings: Settings,
    *,
    source_feeds: list[SourceFeed],
    should_stop: Callable[[], bool] = lambda: False,
) -> tuple[list[IngestFeedResult], int, int, int, bool]:
    """Poll the feeds one after another. SourceCoordinator runs sources side by side."""
    enabled = {
        source.code: source
        for source in db.scalars(
            select(Source).where(
                Source.code.in_([item.code for item in source_feeds]),
                Source.enabled.is_(True),
            )
        )
    }
    tickers = load_ticker_context(db)
    results: list[IngestFeedResult] = []
    for code, feed in [(item.code, feed) for item in source_feeds for feed in item.feeds]:
        if code not in enabled:
            continue
        if should_stop():
            break
        try:
            results.append(_poll_feed(db, settings, enabled[code], feed, tickers))
        except Exception as exc:  # One broken feed must not starve the feeds after it.
            db.rollback()
            logger.exception("Feed poll failed: %s", feed.url)
            results.append(_failed_feed_result(code, feed.url, str(exc)))

    return (
        results,
        sum(result["items_seen"] for result in results),
        sum(result["items_inserted"] for result in results),
        sum(result["status"] == "failed" for result in results),
        any(result["notify_failed"] for result in results),
    )


def run_post_ingestion_remaps(db: Session, settings: Settings, *, ticker_sync: TickerSyncStats) -> None:
    if not (ticker_sync["created"] or ticker_sync["updated"]):
        return
    for code in PAGE_FETCH_CONFIGS:
        remap_source_articles(
            db,
            settings,
            source_code=code,
            limit=500,
            only_unmapped=True,
            timeout_seconds=settings.request_timeout_seconds,
            globenewswire_source_page_timeout_seconds=settings.globenewswire_source_page_timeout_seconds,
        )


def run_preferred_refresh(db: Session, should_stop: Callable[[], bool] = lambda: False) -> None:
    try:
        changed = refresh_preferred_links(db, should_stop)
        if changed:
            logger.info("Matched preferreds again in %s saved articles", changed)
            notify_new_articles(db, 0)
    except Exception:  # fault-isolation: broad catch intentional
        logger.exception("Preferred refresh failed, continuing maintenance")
        db.rollback()


def run_stale_revalidation(db: Session, settings: Settings) -> None:
    try:
        revalidation_stats = revalidate_stale_article_tickers(
            db,
            limit=100,
            timeout_seconds=settings.request_timeout_seconds,
            globenewswire_source_page_timeout_seconds=settings.globenewswire_source_page_timeout_seconds,
        )
        if revalidation_stats["scanned"]:
            logger.info(
                "Revalidated %s stale article mappings (%s changed, %s purged, %s unchanged)",
                revalidation_stats["scanned"],
                revalidation_stats["revalidated"],
                revalidation_stats["purged"],
                revalidation_stats["unchanged"],
            )
    except Exception:  # fault-isolation: broad catch intentional
        logger.exception("Revalidation failed, continuing maintenance")
        db.rollback()


def prune_feed_history(db: Session, settings: Settings) -> None:
    if not _should_run_raw_feed_prune(settings.raw_feed_prune_interval_seconds):
        return
    pruned_raw_items = prune_raw_feed_items(
        db,
        retention_days=settings.raw_feed_retention_days,
        batch_size=settings.raw_feed_prune_batch_size,
        max_batches=settings.raw_feed_prune_max_batches,
    )
    _mark_raw_feed_prune_done()
    if pruned_raw_items:
        logger.info(
            "Pruned %s raw feed items older than %s days",
            pruned_raw_items,
            settings.raw_feed_retention_days,
        )


def run_push_alerts(
    db: Session,
    settings: Settings,
    *,
    total_inserted: int,
    notify_failed: bool,
) -> dict[str, int]:
    push_alerts = {
        "scanned": 0,
        "sent": 0,
        "failed": 0,
        "deactivated": 0,
    }
    # A ticker change on an existing row can also wake a watchlist.
    if total_inserted > 0 or notify_failed:
        if push_dispatcher_is_active() and not notify_failed:
            return push_alerts
        try:
            locked_stats = check_and_send_alerts_locked(db, settings)
            if locked_stats is not None:
                return locked_stats
        except Exception:  # Broad catch: push failures must not abort ingestion
            db.rollback()
            logger.exception("Push alert processing failed after ingestion cycle")
    return push_alerts
