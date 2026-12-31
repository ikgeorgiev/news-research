"""Use existing ticker and dedupe logic; send PG notification atomically on commit."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import re
import time
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.article_ingest import process_single_entry
from app.article_matching import find_matching_article
from app.constants import TITLE_DEDUP_WINDOW_HOURS
from app.feed_entries import PreparedFeedEntry, prepare_feed_entries
from app.financialcontent.listings import MAX_RELEASE_AGE
from app.models import IngestionRun, RawFeedItem, Source
from app.pg_utils import acquire_article_dedupe_locks
from app.push_scopes import skip_alerts
from app.raw_feed_items import _acquire_raw_item_locks
from app.release_matching import businesswire_original_url, release_identity
from app.sources import MARKETMINUTE_BASE, MARKETMINUTE_NAME
from app.ticker_context import load_ticker_context
from app.utils import normalize_title, sha256_str


class IdentityConflict(ValueError):
    pass


def guard_wire_identity(db: Session, prepared: PreparedFeedEntry, source_id: int) -> None:
    """Hold ambiguous same-title matches rather than merging different wire IDs."""
    match = re.fullmatch(r"bw:(\d+):en", prepared.raw_guid or "")
    if not match:
        raise IdentityConflict("Missing original wire identity")
    expected = match[1]
    _acquire_raw_item_locks(
        db,
        source_id=source_id,
        raw_guid=prepared.raw_guid,
        raw_link=prepared.raw_link,
        published_at=prepared.raw_pub_date,
    )
    url_hash = sha256_str(prepared.article_url)
    title_hash = sha256_str(normalize_title(prepared.title))
    original = businesswire_original_url(release_identity(prepared.raw_link, prepared.raw_guid, "financialcontent"))
    acquire_article_dedupe_locks(db, url_hash, title_hash, sha256_str(original) if original else url_hash)
    existing = find_matching_article(
        db,
        url_hash=url_hash,
        title_hash=title_hash,
        window_start=prepared.published_at - timedelta(hours=TITLE_DEDUP_WINDOW_HOURS),
        window_end=prepared.published_at + timedelta(hours=TITLE_DEDUP_WINDOW_HOURS),
        source_code="financialcontent",
    ).article
    if existing is None:
        return
    values = [existing.canonical_url]
    for raw in db.scalars(select(RawFeedItem).where(RawFeedItem.article_id == existing.id).limit(100)):
        values.extend([raw.raw_guid or "", raw.raw_link or ""])
    found: set[str] = set()
    for value in values:
        key = re.fullmatch(r"bw:(\d+):en", value)
        url = re.search(r"businesswire\.com/news/home/(\d+)/en(?:/|$)", value)
        if key or url:
            found.add((key or url)[1])
    if found and found != {expected}:
        raise IdentityConflict("Conflicting original wire identity for same headline; retained for review")


def deliver(
    factory: Callable[[], Session] | None,
    entry: dict[str, Any],
    *,
    listing_seen_at: str,
    body_received_at: str,
    source_code: str = "financialcontent",
) -> dict[str, Any]:
    assert factory is not None
    started = time.perf_counter()
    with factory() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SET LOCAL statement_timeout='5s'"))
            db.execute(text("SET LOCAL lock_timeout='4s'"))
        providers = {
            "financialcontent": ("FinancialContent", "https://markets.chroniclejournal.com"),
            "marketminute": (MARKETMINUTE_NAME, MARKETMINUTE_BASE),
        }
        name, base_url = providers[source_code]
        source = db.scalar(select(Source).where(Source.code == source_code))
        if source is None:
            source = Source(
                code=source_code,
                name=name,
                base_url=base_url,
                enabled=True,
            )
            db.add(source)
            db.flush()
        if not source.enabled:
            raise RuntimeError(f"{name} source was disabled; refusing delivery")
        context = load_ticker_context(db)
        prepared = prepare_feed_entries([entry], datetime.now(timezone.utc), source_code=source.code)
        if len(prepared) != 1:
            raise ValueError("Expected one validated article")
        item = prepared[0]
        wire_name = "Business Wire"
        copied = release_identity(None, item.raw_guid, source_code)
        if source_code == "marketminute" or (copied and copied[0] != "businesswire"):
            # Keep the actual discovery URL in raw provenance, and open the
            # validated original publisher URL from the feed and notifications.
            original = entry["source"]["href"]
            identity = release_identity(original)
            if not identity or identity != copied:
                raise IdentityConflict(f"{name} original URL and wire identifier disagree")
            if identity[0] == "globenewswire" and not entry.get("_gnw_confirmation"):
                raise IdentityConflict("Missing GlobeNewswire original confirmation")
            wire_name = {
                "businesswire": "Business Wire",
                "globenewswire": "GlobeNewswire",
                "accessnewswire": "ACCESS Newswire",
            }[identity[0]]
            item = replace(item, article_url=original, is_exact_source_url=False)
            page_hits = entry["_page_ticker_hits"]
        else:
            guard_wire_identity(db, item, source.id)
            # A page that was saved before an update of the app can lack them.
            page_hits = entry.get("_page_ticker_hits")
        if page_hits is not None:
            page_hits = {
                symbol: (match_type, confidence)
                for symbol, (match_type, confidence) in page_hits.items()
                if symbol in context.known_symbols
            }
        source_id = source.id
        run = IngestionRun(source_id=source_id, feed_url=entry["link"], status="running", items_seen=1)
        db.add(run)
        result = process_single_entry(
            db,
            prepared=item,
            source=source,
            source_name=wire_name,
            provider_name=name,
            feed_url=entry["link"],
            known_symbols=context.known_symbols,
            symbol_to_id=context.symbol_to_id,
            symbol_keywords=context.symbol_keywords,
            timeout_seconds=4,
            page_config=None,
            validated_page_hits=page_hits,
            persistence_policy_override="validated_mapping_required",
            recorded_guids=set(),
            recorded_pairs=set(),
            postcommit_enrichment_enabled=False,
        )
        db.flush()
        raw = db.scalar(
            select(RawFeedItem).where(
                RawFeedItem.source_id == source_id,
                RawFeedItem.raw_guid == entry["id"],
            )
        )
        article_id = raw.article_id if raw else None
        changed = result.created_article or result.tickers_changed
        if changed and time.time() - item.published_at.timestamp() > MAX_RELEASE_AGE:
            skip_alerts(db, article_id)
        notification_started = time.perf_counter()
        if changed and db.get_bind().dialect.name == "postgresql":
            # PG delivers this only if the article transaction commits. A failure rolls both back.
            db.execute(text("SELECT pg_notify('new_articles', :count)"), {"count": str(int(result.created_article))})
        notification_ms = (time.perf_counter() - notification_started) * 1000
        run.status = "success"
        run.items_inserted = int(result.created_article)
        run.finished_at = datetime.now(timezone.utc)
        commit_started = time.perf_counter()
        db.commit()
        committed = datetime.now(timezone.utc)
        return {
            "article_id": article_id,
            "created": result.created_article,
            "committed_at": committed.isoformat(),
            "listing_seen_at": listing_seen_at,
            "body_received_at": body_received_at,
            "processing_ms": (commit_started - started) * 1000,
            "commit_ms": (time.perf_counter() - commit_started) * 1000,
            "notification_enqueue_ms": notification_ms,
            "notification_atomic_with_commit": True,
            "screen_delivery": "unmeasured",
        }
