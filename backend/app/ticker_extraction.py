"""HTML body extraction and source-page ticker fallback orchestration."""
from __future__ import annotations

from app.body_cache import ArticleBodyCache
from app.constants import CONFIDENCE_TABLE_VALIDATED, MIN_PERSIST_CONFIDENCE
from app.page_body_capture import retain_page_body
from app.reviewed_table_rows import reviewed_aberdeen_table_symbols, reviewed_invesco_table_symbols
from app.source_page_cache import (
    SOURCE_PAGE_CACHE_MAX_ITEMS,
    SOURCE_PAGE_CACHE_TTL_SECONDS,
    SOURCE_PAGE_FAILURE_CACHE_TTL_SECONDS,
    SOURCE_PAGE_HEADERS,
    fetch_source_page_html,
    source_page_cache as _source_page_cache,
    source_page_cache_lock as _source_page_cache_lock,
    source_page_fetch_requires_network,
)
from app.sources import (
    SourcePageConfig,
    _canonical_businesswire_article_url as _canonical_businesswire_article_url_impl,
    _is_businesswire_article_url as _is_businesswire_article_url_impl,
    _is_source_article_url as _is_source_article_url_impl,
)
from app.ticker_context import (
    SymbolKeywordProfile,
    _build_symbol_keywords as _build_symbol_keywords_impl,
    _coerce_symbol_keyword_profile,
)
from app.ticker_scoring import (
    AMBIGUOUS_ACRONYM_SYMBOLS,
    COMMON_NOUN_SYMBOLS,
    EVIDENCE_CHANNEL_BODY_PAREN,
    EVIDENCE_CHANNEL_BODY_TOKEN,
    EVIDENCE_CHANNEL_PAREN,
    EVIDENCE_CHANNEL_SLUG_TOKEN,
    EVIDENCE_CHANNEL_TABLE_SYMBOL,
    EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN,
    EXCHANGE_GROUP_PATTERN,
    EXCHANGE_GROUP_VALUE_PATTERN,
    EXCHANGE_PATTERN,
    FINANCE_INTENT_PATTERNS,
    PAREN_SYMBOL_PATTERN,
    STOPWORDS,
    SYMBOL_CLASS_AMBIGUOUS_ACRONYM,
    SYMBOL_CLASS_COMMON_NOUN,
    SYMBOL_CLASS_NORMAL,
    SYMBOL_CLASS_TIMEZONE_OVERLAP,
    TIME_CONTEXT_AFTER_PATTERN,
    TIME_CONTEXT_BEFORE_PATTERN,
    TIMEZONE_ABBREVIATIONS,
    TOKEN_PATTERN,
    CandidateEvidence,
    accept_candidate,
    collect_segment_hits,
    explicit_exchange_group_symbols,
    extract_entry_tickers,
    extract_table_symbol_contexts_from_html,
    is_timezone_token_in_time_context,
    max_ticker_confidence,
    merge_ticker_hits,
    parse_context_symbols,
    should_persist_entry,
    symbol_class,
    verified_ticker_hits,
)
from app.utils import extract_article_body, html_to_plain_text, strip_noise_elements

_article_body_cache = ArticleBodyCache()


def build_symbol_keywords(ticker_rows: list) -> dict[str, SymbolKeywordProfile]:
    return _build_symbol_keywords_impl(ticker_rows)


def is_source_article_url(url: str, hostname_suffix: str) -> bool:
    return _is_source_article_url_impl(url, hostname_suffix)


def canonical_businesswire_article_url(url: str) -> str:
    return _canonical_businesswire_article_url_impl(url)


def is_businesswire_article_url(url: str) -> bool:
    return _is_businesswire_article_url_impl(url)


def _fetch_source_page_html(
    url: str,
    timeout_seconds: int,
    config: SourcePageConfig,
) -> str | None:
    return fetch_source_page_html(url, timeout_seconds, config)


def _extract_article_body(html_text: str) -> str | None:
    return _article_body_cache.extract(html_text, extract_article_body)


def extract_source_fallback_tickers(
    title: str,
    summary: str,
    link: str,
    feed_url: str,
    known_symbols: set[str],
    timeout_seconds: int,
    config: SourcePageConfig,
    *,
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None = None,
) -> dict[str, tuple[str, float]] | None:
    html_text = _fetch_source_page_html(link, timeout_seconds, config)
    if not html_text:
        return None

    # The ingestion caller may retain this exact response for the reader after
    # its transaction commits. No fetch, ticker decision or cache is added.
    retain_page_body(link, config.source_code, html_text)
    return extract_source_html_tickers(
        title,
        summary,
        link,
        feed_url,
        known_symbols,
        html_text,
        config,
        symbol_keywords=symbol_keywords,
    )


def extract_source_html_tickers(
    title: str,
    summary: str,
    link: str,
    feed_url: str,
    known_symbols: set[str],
    html_text: str,
    config: SourcePageConfig,
    *,
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None = None,
) -> dict[str, tuple[str, float]]:
    """Validate already-fetched HTML with current ticker context; no network I/O."""
    table_html = strip_noise_elements(html_text)
    trafilatura_text = _extract_article_body(html_text)
    plain_text = trafilatura_text if trafilatura_text is not None else html_to_plain_text(table_html)
    title_summary_text = " ".join([part for part in [title, summary] if part]).strip()
    title_summary_text_lower = title_summary_text.lower() if symbol_keywords is not None else ""
    body_text_lower = plain_text.lower() if symbol_keywords is not None else None
    entry_hits = extract_entry_tickers(
        title,
        summary,
        link,
        feed_url,
        known_symbols,
        include_token=True,
        symbol_keywords=symbol_keywords,
    )
    rescued_entry_hits = collect_segment_hits(
        [
            (title, EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN),
            (summary, EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN),
            (link, EVIDENCE_CHANNEL_SLUG_TOKEN),
        ],
        known_symbols,
        symbol_keywords=symbol_keywords,
        title_summary_text_lower=title_summary_text_lower,
        body_text_lower=body_text_lower,
        include_token=True,
    )
    body_hits = collect_segment_hits(
        [(plain_text, EVIDENCE_CHANNEL_BODY_TOKEN)],
        known_symbols,
        symbol_keywords=symbol_keywords,
        title_summary_text_lower=title_summary_text_lower,
        body_text_lower=body_text_lower,
        include_token=True,
    )
    hits = dict(entry_hits)
    merge_ticker_hits(hits, rescued_entry_hits)
    merge_ticker_hits(hits, body_hits)
    hits = {symbol: hit for symbol, hit in hits.items() if hit[1] >= MIN_PERSIST_CONFIDENCE}

    for symbol, table_context_text_lower in extract_table_symbol_contexts_from_html(
        table_html, known_symbols
    ).items():
        profile = _coerce_symbol_keyword_profile(
            symbol_keywords.get(symbol) if symbol_keywords is not None else None
        )
        decision = accept_candidate(
            CandidateEvidence(
                symbol=symbol,
                channel=EVIDENCE_CHANNEL_TABLE_SYMBOL,
                table_context_text_lower=table_context_text_lower,
            ),
            profile=profile,
            title_summary_text_lower=title_summary_text_lower,
            body_text_lower=body_text_lower,
            profiles_available=symbol_keywords is not None,
        )
        if decision is None:
            continue
        _, confidence = decision
        existing = hits.get(symbol)
        if existing is None or confidence > existing[1]:
            hits[symbol] = (config.table_match_type, confidence)

    if config.table_match_type == "prn_table" and symbol_keywords is not None:
        eligible_names = {
            symbol: profile.reviewed_table_names
            for symbol in known_symbols
            if (profile := _coerce_symbol_keyword_profile(symbol_keywords.get(symbol))).reviewed_table_names
        }
        reviewed_symbols = (
            reviewed_invesco_table_symbols(html_text, link, title, eligible_names)
            | reviewed_aberdeen_table_symbols(html_text, link, title, eligible_names)
        )
        for symbol in reviewed_symbols:
            existing = hits.get(symbol)
            if existing is None or existing[1] < CONFIDENCE_TABLE_VALIDATED:
                hits[symbol] = (config.table_match_type, CONFIDENCE_TABLE_VALIDATED)
    return hits


# Legacy private aliases retained for existing unit-test imports/monkeypatches.
_build_symbol_keywords = build_symbol_keywords
_is_source_article_url = is_source_article_url
_canonical_businesswire_article_url = canonical_businesswire_article_url
_is_businesswire_article_url = is_businesswire_article_url
_source_page_fetch_requires_network = source_page_fetch_requires_network
_extract_table_symbol_contexts_from_html = extract_table_symbol_contexts_from_html
_html_to_plain_text = html_to_plain_text
_strip_noise_elements = strip_noise_elements
_is_timezone_token_in_time_context = is_timezone_token_in_time_context
_symbol_class = symbol_class
_accept_candidate = accept_candidate
_explicit_exchange_group_symbols = explicit_exchange_group_symbols
_parse_context_symbols = parse_context_symbols
_collect_segment_hits = collect_segment_hits
_extract_entry_tickers = extract_entry_tickers
_extract_source_fallback_tickers = extract_source_fallback_tickers
_extract_source_html_tickers = extract_source_html_tickers
_max_ticker_confidence = max_ticker_confidence
_merge_ticker_hits = merge_ticker_hits
_verified_ticker_hits = verified_ticker_hits
_should_persist_entry = should_persist_entry

__all__ = [
    "AMBIGUOUS_ACRONYM_SYMBOLS",
    "COMMON_NOUN_SYMBOLS",
    "CandidateEvidence",
    "EVIDENCE_CHANNEL_BODY_PAREN",
    "EVIDENCE_CHANNEL_BODY_TOKEN",
    "EVIDENCE_CHANNEL_PAREN",
    "EVIDENCE_CHANNEL_SLUG_TOKEN",
    "EVIDENCE_CHANNEL_TABLE_SYMBOL",
    "EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN",
    "EXCHANGE_GROUP_PATTERN",
    "EXCHANGE_GROUP_VALUE_PATTERN",
    "EXCHANGE_PATTERN",
    "FINANCE_INTENT_PATTERNS",
    "PAREN_SYMBOL_PATTERN",
    "SOURCE_PAGE_CACHE_MAX_ITEMS",
    "SOURCE_PAGE_CACHE_TTL_SECONDS",
    "SOURCE_PAGE_FAILURE_CACHE_TTL_SECONDS",
    "SOURCE_PAGE_HEADERS",
    "STOPWORDS",
    "SYMBOL_CLASS_AMBIGUOUS_ACRONYM",
    "SYMBOL_CLASS_COMMON_NOUN",
    "SYMBOL_CLASS_NORMAL",
    "SYMBOL_CLASS_TIMEZONE_OVERLAP",
    "TIMEZONE_ABBREVIATIONS",
    "TIME_CONTEXT_AFTER_PATTERN",
    "TIME_CONTEXT_BEFORE_PATTERN",
    "TOKEN_PATTERN",
    "_article_body_cache",
    "_extract_article_body",
    "_fetch_source_page_html",
    "_source_page_cache",
    "_source_page_cache_lock",
    "accept_candidate",
    "build_symbol_keywords",
    "canonical_businesswire_article_url",
    "collect_segment_hits",
    "explicit_exchange_group_symbols",
    "extract_article_body",
    "extract_entry_tickers",
    "extract_source_fallback_tickers",
    "extract_source_html_tickers",
    "extract_table_symbol_contexts_from_html",
    "fetch_source_page_html",
    "is_businesswire_article_url",
    "is_source_article_url",
    "is_timezone_token_in_time_context",
    "max_ticker_confidence",
    "merge_ticker_hits",
    "parse_context_symbols",
    "should_persist_entry",
    "source_page_fetch_requires_network",
    "symbol_class",
    "verified_ticker_hits",
]
