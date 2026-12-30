from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

import sqlalchemy as sa
from sqlalchemy import func, select, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy.sql.dml import Insert

from app.models import Article, RawFeedItem
from app.pg_utils import hash_hex_to_signed_bigint
from app.prnewswire_list import LISTING as PRNEWSWIRE_LISTING
from app.release_matching import release_identity
from app.utils import article_content_hash, clean_summary_text, sha256_str, to_json_safe, to_utc

if TYPE_CHECKING:
    from app.feed_entries import PreparedFeedEntry

try:
    from sqlalchemy.dialects.postgresql import insert as pg_insert
except ImportError:  # pragma: no cover - unavailable in some stripped environments
    pg_insert = None

try:
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert
except ImportError:  # pragma: no cover - unavailable in some stripped environments
    sqlite_insert = None


# Pruning works in days, so an unchanged row needs only an occasional new timestamp.
SEEN_REFRESH_INTERVAL = timedelta(days=1)


# ---------------------------------------------------------------------------
# Advisory locks for raw feed item deduplication (PostgreSQL only)
# ---------------------------------------------------------------------------


def _acquire_raw_item_locks(
    db: Session,
    *,
    source_id: int,
    raw_guid: str | None,
    raw_link: str,
    published_at: datetime | None,
) -> None:
    bind = db.get_bind()
    if bind is None or bind.dialect.name != "postgresql":
        return

    lock_hashes = {
        sha256_str(
            f"raw-pair:{source_id}:{raw_link}:{published_at.isoformat() if published_at is not None else '<none>'}"
        )
    }
    if raw_guid:
        lock_hashes.add(sha256_str(f"raw-guid:{source_id}:{raw_guid}"))

    for key in sorted(hash_hex_to_signed_bigint(value) for value in lock_hashes):
        db.execute(select(func.pg_advisory_xact_lock(key)))


def _find_existing_raw_feed_item(
    db: Session,
    *,
    source_id: int,
    prepared: PreparedFeedEntry,
    require_attached: bool | None = None,
) -> RawFeedItem | None:
    query = select(RawFeedItem).where(RawFeedItem.source_id == source_id)
    if require_attached is True:
        query = query.where(RawFeedItem.article_id.is_not(None))
    elif require_attached is False:
        query = query.where(RawFeedItem.article_id.is_(None))
    else:
        query = query.order_by(RawFeedItem.article_id.is_not(None).desc())
    query = query.order_by(RawFeedItem.id.desc()).limit(1)

    if prepared.raw_guid:
        row = db.scalar(query.where(RawFeedItem.raw_guid == prepared.raw_guid))
        if row is not None:
            return row

    by_link = query.where(RawFeedItem.raw_link == prepared.raw_link)
    row = db.scalar(by_link.where(RawFeedItem.raw_pub_date == prepared.raw_pub_date))
    if row is not None:
        return row

    guidless = by_link.where(RawFeedItem.raw_guid.is_(None))
    if prepared.raw_pub_date is None and prepared.raw_guid is None:
        # Older rows sometimes stored the poll time for an undated entry.
        return db.scalar(guidless)
    if prepared.raw_pub_date is not None and require_attached is not True:
        # A dated entry can supply metadata missing from an older copy.
        return db.scalar(guidless.where(RawFeedItem.raw_pub_date.is_(None)))

    return None


def _prefetch_recorded_raw_keys(
    db: Session,
    *,
    source_id: int,
    prepared_entries: list[PreparedFeedEntry],
) -> tuple[set[str], set[tuple[str, datetime | None]]]:
    if not prepared_entries:
        return set(), set()

    guids = {item.raw_guid for item in prepared_entries if item.raw_guid}
    pairs_with_pub = {
        (item.raw_link, item.raw_pub_date)
        for item in prepared_entries
        if item.raw_pub_date is not None
    }
    links_without_pub = {
        item.raw_link
        for item in prepared_entries
        if item.raw_pub_date is None and item.raw_guid is None
    }

    attached = (RawFeedItem.source_id == source_id, RawFeedItem.article_id.is_not(None))
    existing_guids: set[str] = set()
    if guids:
        query = select(RawFeedItem.raw_guid).where(*attached, RawFeedItem.raw_guid.in_(guids))
        existing_guids = {guid for guid in db.scalars(query) if guid}

    existing_pairs: set[tuple[str, datetime | None]] = set()
    if pairs_with_pub:
        dated_links = select(RawFeedItem.raw_link, RawFeedItem.raw_pub_date).where(
            *attached, tuple_(RawFeedItem.raw_link, RawFeedItem.raw_pub_date).in_(pairs_with_pub)
        )
        existing_pairs = {(str(link), date) for link, date in db.execute(dated_links) if link and date}
    if links_without_pub:
        guidless_links = select(RawFeedItem.raw_link).where(
            *attached, RawFeedItem.raw_guid.is_(None), RawFeedItem.raw_link.in_(links_without_pub)
        )
        existing_pairs.update((str(link), None) for link in db.scalars(guidless_links) if link)

    return existing_guids, existing_pairs


# ---------------------------------------------------------------------------
# Insert / upsert
# ---------------------------------------------------------------------------


def _build_raw_feed_item_insert(
    db: Session,
    values: dict[str, object],
) -> Insert | None:
    bind = db.get_bind()
    dialect_name = getattr(getattr(bind, "dialect", None), "name", None)
    table = RawFeedItem.__table__
    if dialect_name == "postgresql" and pg_insert is not None:
        return pg_insert(table).values(**values)
    if dialect_name == "sqlite" and sqlite_insert is not None:
        return sqlite_insert(table).values(**values)
    return None


def _raw_feed_item_conflict_target(
    values: dict[str, object],
) -> tuple[list[sa.ColumnElement[object]], sa.ColumnElement[bool]]:
    table = RawFeedItem.__table__
    if values.get("raw_guid"):
        return (
            [table.c.source_id, table.c.raw_guid],
            table.c.raw_guid.is_not(None),
        )
    if values.get("raw_pub_date") is not None:
        return (
            [table.c.source_id, table.c.raw_link, table.c.raw_pub_date],
            sa.and_(
                table.c.raw_link.is_not(None),
                table.c.raw_pub_date.is_not(None),
            ),
        )
    return (
        [table.c.source_id, table.c.raw_link],
        sa.and_(
            table.c.raw_link.is_not(None),
            table.c.raw_guid.is_(None),
            table.c.raw_pub_date.is_(None),
        ),
    )


def _upsert_raw_feed_item(
    db: Session,
    values: dict[str, object],
) -> bool:
    statement = _build_raw_feed_item_insert(db, values)
    if statement is None:
        candidate = RawFeedItem(**values)
        try:
            with db.begin_nested():
                db.add(candidate)
                db.flush()
            return True
        except IntegrityError:
            return False

    bind = db.get_bind()
    dialect_name = getattr(getattr(bind, "dialect", None), "name", None)

    table = RawFeedItem.__table__
    index_elements, index_where = _raw_feed_item_conflict_target(values)
    excluded = statement.excluded

    if dialect_name == "postgresql":
        payload_expr: sa.ColumnElement[object] = sa.case(
            (
                table.c.feed_url.is_distinct_from(excluded.feed_url),
                sa.literal_column(
                    "(EXCLUDED.raw_payload_json::jsonb"
                    " || jsonb_build_object("
                    "     '_alt_feed_urls',"
                    "     COALESCE(raw_feed_items.raw_payload_json::jsonb->'_alt_feed_urls', '[]'::jsonb)"
                    "     || COALESCE(EXCLUDED.raw_payload_json::jsonb->'_alt_feed_urls', '[]'::jsonb)"
                    "     || jsonb_build_array(raw_feed_items.feed_url)"
                    " ))::json"
                ),
            ),
            else_=excluded.raw_payload_json,
        )
    elif dialect_name == "sqlite":
        payload_expr = sa.case(
            (
                table.c.feed_url.is_distinct_from(excluded.feed_url),
                sa.literal_column(
                    "json_patch("
                    "  COALESCE(excluded.raw_payload_json, '{}'),"
                    "  json_object("
                    "    '_alt_feed_urls',"
                    "    json(COALESCE(("
                    "      SELECT json_group_array(value)"
                    "      FROM ("
                    "        SELECT DISTINCT value"
                    "        FROM ("
                    "          SELECT raw_feed_items.feed_url AS value"
                    "          UNION ALL"
                    "          SELECT value"
                    "          FROM json_each(COALESCE(raw_feed_items.raw_payload_json, '{}'), '$._alt_feed_urls')"
                    "          UNION ALL"
                    "          SELECT value"
                    "          FROM json_each(COALESCE(excluded.raw_payload_json, '{}'), '$._alt_feed_urls')"
                    "        )"
                    "        WHERE value IS NOT NULL"
                    "      )"
                    "    ), '[]'))"
                    "  )"
                    ")"
                ),
            ),
            else_=excluded.raw_payload_json,
        )
    else:
        payload_expr = excluded.raw_payload_json

    set_values = {
        "article_id": sa.func.coalesce(excluded.article_id, table.c.article_id),
        "feed_url": excluded.feed_url,
        "raw_guid": sa.func.coalesce(excluded.raw_guid, table.c.raw_guid),
        "raw_title": excluded.raw_title,
        "raw_link": excluded.raw_link,
        "raw_pub_date": sa.func.coalesce(excluded.raw_pub_date, table.c.raw_pub_date),
        "raw_payload_json": payload_expr,
        "fetched_at": sa.func.now(),
    }
    try:
        with db.begin_nested():
            db.execute(
                statement.on_conflict_do_update(
                    index_elements=index_elements,
                    index_where=index_where,
                    set_=set_values,
                )
            )
        return True
    except IntegrityError:
        return False


# ---------------------------------------------------------------------------
# Persist / update helpers
# ---------------------------------------------------------------------------


def _first_rss_receipts(payload: dict, prepared: PreparedFeedEntry) -> dict[str, str]:
    # fetched_at also advances on revalidation and alternate-feed discovery.
    # Preserve the earliest actual HTTP receipt for each monitored feed.
    receipts = dict(payload.get("_rss_first_seen_utc") or {})
    if receipt := getattr(prepared, "rss_receipt", None):
        label, received = receipt
        stamp = received.astimezone(timezone.utc).isoformat(timespec="microseconds")
        receipts[label] = min(receipts.get(label, stamp), stamp)
    return receipts


def _persist_raw_feed_item(
    db: Session,
    *,
    source_id: int,
    article: Article | None,
    prepared: PreparedFeedEntry,
    feed_url: str,
    raw_summary: str | None,
    entry_source_name: str,
    existing_row: RawFeedItem | None = None,
    enrichment_retry: dict | None = None,
) -> None:
    payload = {
        "title": prepared.raw_title,
        "link": prepared.raw_link,
        "published": prepared.entry.get("published")
        or prepared.entry.get("updated"),
        "summary": raw_summary,
        "source": entry_source_name,
        "language": prepared.language,
    }
    contributors = prepared.entry.get("contributors")
    if contributors and (original := release_identity(prepared.raw_link)) and original[0] == "globenewswire":
        names = [c["name"] for c in contributors
                 if isinstance(c, dict) and isinstance(c.get("name"), str) and c["name"]]
        if names:
            payload["gnw_contributors"] = names
    elif prepared.raw_guid and prepared.raw_guid.startswith("gnw:"):
        source = prepared.entry.get("source")
        href = source.get("href") if isinstance(source, dict) else None
        identity = release_identity(href)
        if identity and identity[0] == "globenewswire" and prepared.raw_guid == f"gnw:{identity[1]}:{identity[2]}":
            payload["gnw_original_url"] = href
    if enrichment_retry is not None and article is None:
        payload["_page_enrichment"] = enrichment_retry
    row = existing_row or _find_existing_raw_feed_item(
        db, source_id=source_id, prepared=prepared,
    )
    existing_payload = (row.raw_payload_json or {}) if row else {}
    receipts = _first_rss_receipts(existing_payload, prepared)
    if receipts:
        payload["_rss_first_seen_utc"] = receipts
    if row is None:
        candidate_values = {
            "source_id": source_id,
            "article_id": article.id if article is not None else None,
            "feed_url": feed_url,
            "raw_guid": prepared.raw_guid,
            "raw_title": prepared.raw_title,
            "raw_link": prepared.raw_link,
            "raw_pub_date": prepared.raw_pub_date,
            "raw_payload_json": to_json_safe(payload),
        }
        if _upsert_raw_feed_item(db, candidate_values):
            return
        row = _find_existing_raw_feed_item(
            db, source_id=source_id, prepared=prepared,
        )
        if row is None:
            raise RuntimeError("raw feed item upsert failed to resolve target row")

    existing_alt: list[str] = list(existing_payload.get("_alt_feed_urls") or [])
    if row.feed_url and row.feed_url != feed_url:
        if row.feed_url not in existing_alt:
            existing_alt.append(row.feed_url)
    if existing_alt:
        payload["_alt_feed_urls"] = sorted(set(existing_alt))
    if prepared.raw_pub_date is None and existing_payload.get("published"):
        payload["published"] = existing_payload["published"]

    if article is not None or row.article_id is None:
        row.article_id = article.id if article is not None else None
    row.feed_url = feed_url
    if prepared.raw_guid is not None:
        row.raw_guid = prepared.raw_guid
    row.raw_title = prepared.raw_title
    row.raw_link = prepared.raw_link
    # Legacy guidless rows can contain the poll time without any publisher
    # timestamp in the payload. An undated replay clears that synthetic key.
    if prepared.raw_pub_date is not None or (row.raw_guid is None and not payload["published"]):
        row.raw_pub_date = prepared.raw_pub_date
    row.raw_payload_json = to_json_safe(payload)
    row.fetched_at = datetime.now(timezone.utc)


def _complete_summary(db: Session, row: RawFeedItem, payload: dict, prepared: PreparedFeedEntry) -> None:
    """PR Newswire's list has only the first words of a release. Its feeds bring more a little later."""
    raw_summary = str(prepared.entry.get("summary") or "").strip()
    article = db.get(Article, row.article_id) if row.article_id is not None else None
    if article is None or len(raw_summary) <= len(payload.get("summary") or ""):
        return
    payload["summary"] = raw_summary
    summary = clean_summary_text(raw_summary)
    if summary and len(summary) > len(article.summary or ""):
        article.summary = summary
        article.content_hash = article_content_hash(article.title_normalized_hash, summary)


def _preserve_alt_feed_url(
    db: Session,
    *,
    source_id: int,
    prepared: PreparedFeedEntry,
    feed_url: str,
    existing_row: RawFeedItem | None = None,
) -> None:
    row = existing_row or _find_existing_raw_feed_item(
        db, source_id=source_id, prepared=prepared,
    )
    if row is None or not row.feed_url:
        return

    payload = dict(row.raw_payload_json or {})
    if getattr(prepared, "rss_receipt", None):
        receipts = _first_rss_receipts(payload, prepared)
        changed = receipts != payload.get("_rss_first_seen_utc")
        new_feed = row.feed_url != feed_url and feed_url not in payload.get("_alt_feed_urls", [])
        if changed or new_feed:
            # Parallel Yahoo chunks can finish in a different order than they arrived.
            db.refresh(row, with_for_update=True)
            payload = dict(row.raw_payload_json or {})
            payload["_rss_first_seen_utc"] = _first_rss_receipts(payload, prepared)
            row.raw_payload_json = payload
    if row.feed_url == feed_url:
        return
    alt: list[str] = list(payload.get("_alt_feed_urls") or [])
    if feed_url not in alt:
        if row.feed_url == PRNEWSWIRE_LISTING:
            _complete_summary(db, row, payload, prepared)
        alt.append(feed_url)
        payload["_alt_feed_urls"] = sorted(set(alt))
        row.raw_payload_json = payload
        row.fetched_at = datetime.now(timezone.utc)
    elif to_utc(row.fetched_at) <= datetime.now(timezone.utc) - SEEN_REFRESH_INTERVAL:
        row.fetched_at = datetime.now(timezone.utc)
