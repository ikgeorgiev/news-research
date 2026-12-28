"""Skip feed items whose previous check still holds.

Most polls return the same items as the poll before. Checking an item again only
matters when its feed text, the ticker registry, its attachment to an article or
its pending page work has changed. This process remembers the items it finished,
per feed, and forgets them after RECHECK_INTERVAL so every item is still revisited.
A restart starts empty, so new extraction code always sees every current item.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import threading
from typing import Any
from weakref import WeakKeyDictionary

from sqlalchemy import select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from app.feed_entries import EntryResult, PreparedFeedEntry
from app.models import Article
from app.utils import sha256_str

RECHECK_INTERVAL = timedelta(hours=1)
# Every entry field that decides how an item is matched or stored.
_ENTRY_FIELDS = ("summary", "description", "published", "updated", "source", "contributors")


@dataclass(frozen=True, slots=True)
class SettledEntry:
    attached: bool
    recheck_at: datetime


@dataclass(slots=True)
class _FeedMemory:
    context: tuple[Any, ...] = ()
    entries: dict[str, SettledEntry] = field(default_factory=dict)


# Keyed by engine because the memory describes rows in one particular database.
_memory: WeakKeyDictionary[Engine, dict[tuple[int, str], _FeedMemory]] = WeakKeyDictionary()
_memory_lock = threading.Lock()


def entry_fingerprint(prepared: PreparedFeedEntry) -> str:
    return sha256_str(repr((
        prepared.raw_guid,
        prepared.raw_link,
        prepared.article_url,
        prepared.is_exact_source_url,
        prepared.raw_pub_date,
        prepared.raw_title,
        prepared.language,
        # FeedParserDict.get("updated") can return a synthetic copy of
        # "published". A real update field must remain distinguishable.
        *(prepared.entry[name] if name in prepared.entry else None for name in _ENTRY_FIELDS),
    )))


def recall_settled_entries(
    db: Session, *, source_id: int, feed_url: str, context: tuple[Any, ...],
) -> dict[str, SettledEntry]:
    """Return remembered items, or none when the ticker registry or feed policy changed."""
    with _memory_lock:
        memory = _memory.get(db.get_bind().engine, {}).get((source_id, feed_url))
    if memory is None or memory.context != context:
        return {}
    return memory.entries


def remember_settled_entries(
    db: Session,
    *,
    source_id: int,
    feed_url: str,
    context: tuple[Any, ...],
    entries: dict[str, SettledEntry],
) -> None:
    """Replace the feed's memory, which also drops items that left the feed."""
    with _memory_lock:
        _memory.setdefault(db.get_bind().engine, {})[(source_id, feed_url)] = _FeedMemory(context, entries)


def is_recorded(
    prepared: PreparedFeedEntry,
    recorded_guids: set[str],
    recorded_pairs: set[tuple[str, datetime | None]],
) -> bool:
    return prepared.raw_guid in recorded_guids or (prepared.raw_link, prepared.raw_pub_date) in recorded_pairs


def settle_entry(
    prepared: PreparedFeedEntry, result: EntryResult, *, was_recorded: bool, now: datetime,
) -> SettledEntry | None:
    """Describe a committed item, or None when the next poll must check it again."""
    if prepared.raw_guid is None and prepared.raw_pub_date is None:
        return None  # Without an identity or date, a replay may refresh the article.
    if was_recorded:
        return SettledEntry(attached=True, recheck_at=now + RECHECK_INTERVAL)
    if not result.persisted_raw:
        return None
    recheck_at = now + RECHECK_INTERVAL
    if result.page_retry_at is not None:
        recheck_at = min(recheck_at, result.page_retry_at)
    return SettledEntry(attached=result.has_article, recheck_at=recheck_at)


def split_settled_entries(
    db: Session,
    *,
    prepared_entries: Iterable[PreparedFeedEntry],
    settled: dict[str, SettledEntry],
    recorded_guids: set[str],
    recorded_pairs: set[tuple[str, datetime | None]],
    now: datetime,
) -> tuple[list[PreparedFeedEntry], dict[str, SettledEntry]]:
    """Separate items that need work from items whose last result still holds."""
    pending: list[PreparedFeedEntry] = []
    candidates: list[tuple[PreparedFeedEntry, str, SettledEntry | None]] = []
    for item in prepared_entries:
        key = entry_fingerprint(item)
        known = settled.get(key)
        if (
            known is not None
            and (
                "_enrichment_queued_at" in item.entry  # Page work is due now.
                or known.recheck_at <= now
                # An article was attached, or removed, since the last check.
                or known.attached != is_recorded(item, recorded_guids, recorded_pairs)
            )
        ):
            known = None
        candidates.append((item, key, known))

    # Another source can publish an unmapped item's exact URL later. The item
    # then belongs to that article even though its own text has not changed.
    url_hashes = {
        sha256_str(item.article_url)
        for item, _, known in candidates
        if known is not None and not known.attached and item.is_exact_source_url
    }
    published = (
        set(db.scalars(select(Article.canonical_url_hash).where(Article.canonical_url_hash.in_(url_hashes))))
        if url_hashes
        else set()
    )
    carried: dict[str, SettledEntry] = {}
    for item, key, known in candidates:
        if known is None or (
            not known.attached and item.is_exact_source_url and sha256_str(item.article_url) in published
        ):
            pending.append(item)
        else:
            carried[key] = known
    return pending, carried
