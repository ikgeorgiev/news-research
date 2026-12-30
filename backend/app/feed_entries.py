"""Feed entry normalization, language filtering, and feed-match prioritization."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import re
from urllib.parse import urlparse

from sqlalchemy.orm import Session

from app.constants import MIN_PERSIST_CONFIDENCE
from app.financialcontent.selection import candidate_reason
from app.financialcontent.title_names import load_selection_context
from app.models import RawFeedItem
from app.ticker_context import SymbolKeywordProfile
from app.ticker_extraction import (
    canonical_businesswire_article_url,
    extract_entry_tickers,
    is_businesswire_article_url,
    max_ticker_confidence,
)
from app.utils import canonicalize_url, clean_summary_text, parse_datetime, to_utc

LANGUAGE_SEGMENT_PATTERN = re.compile(
    r"^[a-z]{2}(?:-(?:[a-z]{2}|[a-z]{4}|\d{3}))?$",
    re.IGNORECASE,
)
# Common 2-letter country/section URL prefixes that are not reliable language
# indicators when appearing as the very first path segment without a subtag.
AMBIGUOUS_LEADING_SEGMENTS = frozenset({"us", "gb", "au", "nz", "ir", "pr", "uk", "ca"})
# Law firms advertise each lawsuit again and again. Those notices name a fund but are not its news.
LAW_FIRM_NOTICE = re.compile(
    r"\b(?:law firm|law offices?|LLP|class action|lead plaintiff|(?:shareholder|investor|deadline) alert|"
    r"upcoming deadline|securities (?:fraud|litigation|investigation)|levi & korsinsky|suewallst)\b",
    re.IGNORECASE,
)
BUSINESSWIRE_GUID_LANG_PATTERN = re.compile(
    r"^(?:bw:\d+:|\d+)([a-z]{2}(?:-(?:[a-z]{2}|[a-z]{4}|\d{3}))?)$",
    re.IGNORECASE,
)


@dataclass(slots=True)
class EntryResult:
    created_article: bool = False
    tickers_changed: bool = False
    persisted_raw: bool = False
    has_article: bool = False
    used_page_fetch: bool = False
    page_lookup_seconds: float = 0.0
    raw_guid: str | None = None
    raw_pair: tuple[str, datetime | None] | None = None
    reader_body: dict | None = None
    page_retry_at: datetime | None = None


@dataclass(slots=True)
class PreparedFeedEntry:
    entry: dict
    raw_title: str
    title: str
    raw_link: str
    article_url: str
    is_exact_source_url: bool
    raw_pub_date: datetime | None
    published_at: datetime
    raw_guid: str | None
    language: str | None = None
    rss_receipt: tuple[str, datetime] | None = None


def primary_language(value: object) -> str | None:
    text = str(value or "").strip().lower()
    if not text:
        return None
    primary = re.split(r"[-_]", text, maxsplit=1)[0] or None
    if primary == "eng":
        return "en"
    return primary


def _extract_language_from_url(raw_link: str, *, source_code: str | None = None) -> str | None:
    parsed = urlparse(raw_link)
    host = (parsed.hostname or "").lower()
    path_parts = [part for part in parsed.path.split("/") if part]

    # Business Wire URLs encode language positionally at /news/home/<id>/<lang>[/<slug>].
    if (
        len(path_parts) >= 4
        and path_parts[0].lower() == "news"
        and path_parts[1].lower() == "home"
        and path_parts[2].isdigit()
        and LANGUAGE_SEGMENT_PATTERN.match(path_parts[3])
        and (
            source_code == "businesswire"
            or host == "businesswire.com"
            or host.endswith(".businesswire.com")
        )
    ):
        return primary_language(path_parts[3])

    # GlobeNewswire URLs encode language after /news-release/.../<lang>/<slug>.
    for index, part in enumerate(path_parts):
        if part.lower() != "news-release":
            continue
        for candidate in path_parts[index + 1 :]:
            if LANGUAGE_SEGMENT_PATTERN.match(candidate):
                return primary_language(candidate)
        break

    # Leading locale segment (e.g., /fr/news-releases/... or /zh-cn/...).
    if path_parts and LANGUAGE_SEGMENT_PATTERN.match(path_parts[0]):
        first = path_parts[0].lower()
        if "-" in first or first not in AMBIGUOUS_LEADING_SEGMENTS:
            return primary_language(first)

    return None


def extract_entry_language(
    entry: dict,
    raw_link: str,
    *,
    source_code: str | None = None,
) -> str | None:
    language = primary_language(entry.get("language") or entry.get("dc_language"))
    if language:
        return language

    for detail_key in ("title_detail", "summary_detail"):
        detail = entry.get(detail_key)
        if isinstance(detail, dict):
            language = primary_language(detail.get("language"))
            if language:
                return language

    url_language = _extract_language_from_url(raw_link, source_code=source_code)
    if url_language:
        return url_language

    # Business Wire GUIDs carry the language suffix (e.g., 20261210447498fr, bw:12345:fr).
    if source_code == "businesswire" or is_businesswire_article_url(raw_link):
        raw_guid = str(entry.get("id") or entry.get("guid") or "").strip()
        match = BUSINESSWIRE_GUID_LANG_PATTERN.fullmatch(raw_guid)
        if match:
            return primary_language(match.group(1))

    return None


def should_skip_entry_language(source_code: str | None, language: str | None) -> bool:
    # Wire services (Business Wire, GlobeNewswire, PR Newswire) publish releases
    # in many languages with separate URLs/titles. Keep English when a language
    # signal is present, and keep unknown-language entries so feeds/fixtures
    # without language metadata are not dropped.
    _ = source_code
    return language is not None and language != "en"


def matches_detached_raw_row(
    row: RawFeedItem | None,
    *,
    prepared: PreparedFeedEntry,
    raw_summary: str | None,
    entry_source_name: str,
) -> bool:
    if row is None or row.article_id is not None:
        return False
    payload = row.raw_payload_json or {}
    row_pub_date = to_utc(row.raw_pub_date) if row.raw_pub_date is not None else None
    prepared_pub_date = (
        to_utc(prepared.raw_pub_date)
        if prepared.raw_pub_date is not None
        else None
    )
    return (
        (prepared.raw_guid is None or row.raw_guid == prepared.raw_guid)
        and row.raw_title == prepared.raw_title
        and row.raw_link == prepared.raw_link
        and (prepared_pub_date is None or row_pub_date == prepared_pub_date)
        and payload.get("summary") == raw_summary
        and payload.get("source") == entry_source_name
    )


def prepare_feed_entries(
    entries: list,
    now_utc: datetime,
    *,
    source_code: str | None = None,
) -> list[PreparedFeedEntry]:
    prepared: list[PreparedFeedEntry] = []
    for entry in entries:
        raw_title = str(entry.get("title") or "").strip()
        title = clean_summary_text(raw_title)
        raw_link_input = str(entry.get("link") or "").strip()
        raw_link = canonicalize_url(raw_link_input)
        if not title or not raw_link:
            continue
        language = extract_entry_language(entry, raw_link, source_code=source_code)
        if should_skip_entry_language(source_code, language):
            continue

        parsed_input = urlparse(raw_link_input)
        is_businesswire_link = is_businesswire_article_url(raw_link)
        article_url = raw_link
        if is_businesswire_link:
            article_url = canonical_businesswire_article_url(raw_link)
            is_exact_source_url = (
                not parsed_input.query
                and not parsed_input.fragment
                and raw_link == article_url
            )
        else:
            is_exact_source_url = raw_link == article_url

        if source_code == "globenewswire":
            # In its Atom feeds this is the time of the request, so each look would see changed entries.
            entry.pop("updated", None)
        raw_pub_date = parse_datetime(entry.get("published"))
        if raw_pub_date is None and "updated" in entry:
            raw_pub_date = parse_datetime(entry["updated"])
        if raw_pub_date is not None and source_code == "globenewswire":
            # Its Atom feeds also give the second. Without it, both copies of an entry are equal.
            raw_pub_date = raw_pub_date.replace(second=0)
        published_at = raw_pub_date or now_utc
        raw_guid = str(entry.get("id") or entry.get("guid") or "").strip() or None
        prepared.append(
            PreparedFeedEntry(
                entry=entry,
                raw_title=raw_title,
                title=title,
                raw_link=raw_link,
                article_url=article_url,
                is_exact_source_url=is_exact_source_url,
                raw_pub_date=raw_pub_date,
                published_at=published_at,
                raw_guid=raw_guid,
                language=language,
            )
        )
    return prepared


def _feed_text_matches(
    prepared: PreparedFeedEntry,
    feed_url: str,
    known_symbols: set[str],
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None,
) -> bool:
    try:
        summary = clean_summary_text(
            str(prepared.entry.get("summary") or prepared.entry.get("description") or "").strip()
        )
        hits = extract_entry_tickers(
            prepared.title,
            summary or "",
            prepared.raw_link,
            feed_url,
            known_symbols,
            symbol_keywords=symbol_keywords,
        )
        return max_ticker_confidence(hits) >= MIN_PERSIST_CONFIDENCE
    except Exception:
        # Classification errors must retain the existing per-entry fault
        # isolation instead of failing the whole response during scheduling.
        return False


def prioritize_feed_matches(
    entries: list[PreparedFeedEntry],
    feed_url: str,
    known_symbols: set[str],
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None,
) -> list[PreparedFeedEntry]:
    """Keep page lookups from delaying entries already matched by the feed.

    This only schedules work; the normal persistence checks still validate every
    entry. Preserve feed order within each group, including page-fetch budgets.
    """
    ready: list[PreparedFeedEntry] = []
    remaining: list[PreparedFeedEntry] = []
    for prepared in entries:
        matched = _feed_text_matches(prepared, feed_url, known_symbols, symbol_keywords)
        (ready if matched else remaining).append(prepared)
    return ready + remaining


def split_fund_releases(
    db: Session,
    entries: list[PreparedFeedEntry],
    feed_url: str,
    known_symbols: set[str],
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None,
) -> tuple[list[PreparedFeedEntry], list[PreparedFeedEntry]]:
    """Separate the entries of an all-news list that name a fund from all others.

    Each of the others would cost a page request, only to find no fund on it.
    """
    context = load_selection_context(db) if entries else None
    funds: list[PreparedFeedEntry] = []
    others: list[PreparedFeedEntry] = []
    for prepared in entries:
        named = not LAW_FIRM_NOTICE.search(prepared.title) and (
            _feed_text_matches(prepared, feed_url, known_symbols, symbol_keywords)
            or candidate_reason(prepared.title, context) is not None
        )
        (funds if named else others).append(prepared)
    return funds, others
