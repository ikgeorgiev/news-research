"""Pure CEF ticker matching, ambiguity classification, keyword validation, and table extraction."""
from __future__ import annotations

from dataclasses import dataclass, field
import re
from urllib.parse import parse_qs, urlparse

from app.constants import (
    CONFIDENCE_CONTEXT,
    CONFIDENCE_EXCHANGE,
    CONFIDENCE_FUND_NAME,
    CONFIDENCE_PAREN,
    CONFIDENCE_TABLE_VALIDATED,
    CONFIDENCE_UNVALIDATED,
    CONFIDENCE_VALIDATED_TOKEN,
    MIN_PERSIST_CONFIDENCE,
    NO_KEYWORDS_CONFIDENCE,
)
from app.sources import (
    POLICY_GENERAL_ALLOWED,
    POLICY_SCOPED_CONTEXT_REQUIRED,
    get_effective_source_policy,
)
from app.ticker_context import (
    FUND_SERIES_NUMBERS,
    SymbolKeywordProfile,
    _coerce_symbol_keyword_profile,
    _matching_validation_keywords,
    _normalize_fund_title_phrase,
)
from app.utils import html_to_plain_text

EXCHANGE_PATTERN = re.compile(
    r"\b(?:NYSE(?:\s+(?:American|Arca|MKT))?|NASDAQ|AMEX|OTC(?:QB|QX)?)\s*[:\-]\s*([A-Z]{1,5})\b"
)
# Only complete, bounded parenthesized lists carry the exchange label to
# subsequent symbols. Ordinary prose, URL slugs and body-only lists do not.
EXCHANGE_GROUP_PATTERN = re.compile(
    r"\((?:NYSE(?:[ \t\u00a0]+(?:American|Arca|MKT))?|NASDAQ|AMEX|OTC(?:QB|QX)?)"
    r"[ \t\u00a0]*[:\-][ \t\u00a0]*([^()\r\n]{1,240})\)"
)
EXCHANGE_GROUP_VALUE_PATTERN = re.compile(
    r"(?!AND\b|OR\b)[A-Z]{1,5}(?:[ \t\u00a0]*,[ \t\u00a0]*(?!AND\b|OR\b)[A-Z]{1,5})*"
    r"(?:[ \t\u00a0]*,?[ \t\u00a0]+(?:and|AND|&)[ \t\u00a0]+(?!AND\b|OR\b)[A-Z]{1,5})?"
)
PAREN_SYMBOL_PATTERN = re.compile(r"\(([A-Z]{1,5})\)")
# A table cell with one symbol and at most a note or a footnote mark: "JRS", "QQQX (FYE 12/31)", "BCX 1".
TABLE_SYMBOL_PATTERN = re.compile(r"([A-Z]{1,5})(?:\s*\([^()]*\))?(?:\s*(?:[*\u2020\u2021\u00a7\u00b9\u00b2\u00b3]+|\d{1,2}))?")
FUND_NAME_CELL_PATTERN = re.compile(r"\b(?:fund|trust|company|inc|corp|corporation|income)\b", re.IGNORECASE)
CLOSED_END_FUND_PATTERN = re.compile(r"\bclosed[-\s\u2010\u2011\u2013]end funds?\b")
TOKEN_PATTERN = re.compile(r"\b[A-Z]{1,5}\b")
TIME_CONTEXT_BEFORE_PATTERN = re.compile(
    r"\b\d{1,2}(?:(?::|\.)\d{2})\s*(?:a\.?m\.?|p\.?m\.?)?\s*(?:\(|\[)?\s*$"
    r"|"
    r"\b\d{1,2}\s*(?:a\.?m\.?|p\.?m\.?)\s*(?:\(|\[)?\s*$"
    r"|"
    r"\b(?:midnight|noon)\s*(?:\(|\[)?\s*$",
    re.IGNORECASE,
)
TIME_CONTEXT_AFTER_PATTERN = re.compile(
    r"(?i)^\s*(?:[|/,;\-]\s*)?\d{1,2}(?:(?::|\.)\d{2})?\s*(?:a\.?m\.?|p\.?m\.?)\b"
)
STOPWORDS = {
    "A",
    "AN",
    "AND",
    "ARE",
    "AS",
    "AT",
    "BY",
    "CEO",
    "ETF",
    "FOR",
    "FROM",
    "IN",
    "INC",
    "IS",
    "IT",
    "NAV",
    "NEW",
    "NOT",
    "OF",
    "ON",
    "OR",
    "Q",
    "THE",
    "TO",
    "US",
    "USA",
    "WITH",
}
SYMBOL_CLASS_NORMAL = "normal"
SYMBOL_CLASS_TIMEZONE_OVERLAP = "timezone_overlap"
SYMBOL_CLASS_AMBIGUOUS_ACRONYM = "ambiguous_acronym"
SYMBOL_CLASS_COMMON_NOUN = "common_noun"

EVIDENCE_CHANNEL_PAREN = "paren"
EVIDENCE_CHANNEL_BODY_PAREN = "body_paren"
EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN = "title_summary_token"
EVIDENCE_CHANNEL_BODY_TOKEN = "body_token"
EVIDENCE_CHANNEL_SLUG_TOKEN = "slug_token"
EVIDENCE_CHANNEL_TABLE_SYMBOL = "table_symbol"

COMMON_NOUN_SYMBOLS = {"FUND"}
AMBIGUOUS_ACRONYM_SYMBOLS = {"EMD", "IDE"}
TIMEZONE_ABBREVIATIONS = {
    "ACDT",
    "ACST",
    "AEDT",
    "AEST",
    "AKDT",
    "AKST",
    "AST",
    "BST",
    "CDT",
    "CEST",
    "CET",
    "CST",
    "EDT",
    "EEST",
    "EET",
    "EST",
    "GMT",
    "HKT",
    "IST",
    "JST",
    "MDT",
    "MST",
    "PDT",
    "PST",
    "SGT",
    "UTC",
}
FINANCE_INTENT_PATTERNS = tuple(
    re.compile(rf"(?<![a-z0-9]){re.escape(term)}(?![a-z0-9])")
    for term in (
        "distribution",
        "dividend",
        "notice to shareholders",
        "nav",
        "tender offer",
        "rights offering",
        "monthly",
        "quarterly",
        "webcast",
        "conference call",
    )
)


@dataclass(frozen=True, slots=True)
class CandidateEvidence:
    symbol: str
    channel: str
    timezone_context: bool = False
    table_context_text_lower: str = ""
    table_rows: tuple[tuple[str, ...], ...] = ()
    local_context_text_lower: str = ""


def explicit_exchange_group_symbols(segment: str) -> list[str]:
    symbols: list[str] = []
    for match in EXCHANGE_GROUP_PATTERN.finditer(segment):
        value = match.group(1).strip(" \t\u00a0")
        if EXCHANGE_GROUP_VALUE_PATTERN.fullmatch(value) is None:
            continue
        tokens = re.split(r"[ \t\u00a0]*(?:,|\band\b|\bAND\b|&)[ \t\u00a0]*", value)
        distinct = list(dict.fromkeys(token for token in tokens if token))
        if len(distinct) >= 2:
            symbols.extend(distinct)
    return list(dict.fromkeys(symbols))


def parse_context_symbols(feed_url: str) -> list[str]:
    parsed = urlparse(feed_url)
    values = parse_qs(parsed.query).get("s", [])
    symbols: list[str] = []
    for value in values:
        symbols.extend(token.strip().upper() for token in value.split(",") if token.strip())
    return list(dict.fromkeys(symbols))


@dataclass(slots=True)
class TableEvidence:
    """The rows that hold a symbol, and their text in lower case with the column headers."""

    contexts: list[str] = field(default_factory=list)
    rows: list[tuple[str, ...]] = field(default_factory=list)


def extract_table_symbols_from_html(
    html_text: str,
    known_symbols: set[str],
) -> dict[str, TableEvidence]:
    table_pattern = re.compile(r"<table\b[^>]*>.*?</table>", flags=re.IGNORECASE | re.DOTALL)
    row_pattern = re.compile(r"<tr\b[^>]*>.*?</tr>", flags=re.IGNORECASE | re.DOTALL)
    cell_pattern = re.compile(
        r"<(td|th)\b[^>]*>(.*?)</\1>",
        flags=re.IGNORECASE | re.DOTALL,
    )
    found: dict[str, TableEvidence] = {}

    for table_match in table_pattern.finditer(html_text):
        table_html = table_match.group(0)
        header_texts: list[str] = []
        for row_html in row_pattern.findall(table_html):
            cells = cell_pattern.findall(row_html)
            if not cells:
                continue
            row_texts: list[str] = []
            row_symbols: set[str] = set()
            for _, cell_html in cells:
                cell_text = html_to_plain_text(cell_html).strip()
                if not cell_text:
                    continue
                row_texts.append(cell_text)
                cell_symbol = TABLE_SYMBOL_PATTERN.fullmatch(cell_text)
                if cell_symbol and cell_symbol[1] in known_symbols and cell_symbol[1] not in STOPWORDS:
                    row_symbols.add(cell_symbol[1])
                # Some distribution tables embed the exchange and ticker in
                # the fund-name cell instead of using a separate symbol cell.
                # Keep these as table candidates so normal fund validation
                # still applies even if readable-body extraction drops tables.
                for exchange_match in EXCHANGE_PATTERN.finditer(cell_text):
                    symbol = exchange_match.group(1)
                    if symbol in known_symbols and symbol not in STOPWORDS:
                        row_symbols.add(symbol)
            if all(tag_name.lower() == "th" for tag_name, _ in cells):
                header_texts.extend(row_texts)
                continue
            if not row_symbols:
                continue
            context_parts = header_texts + row_texts
            context_text_lower = " ".join(context_parts).lower().strip()
            for symbol in row_symbols:
                evidence = found.setdefault(symbol, TableEvidence())
                evidence.contexts.append(context_text_lower)
                evidence.rows.append(tuple(row_texts))

    return found


def is_timezone_token_in_time_context(text: str, start: int, end: int) -> bool:
    symbol = text[start:end].upper()
    if symbol not in TIMEZONE_ABBREVIATIONS:
        return False

    before = text[max(0, start - 24) : start]
    after = text[end : min(len(text), end + 24)]
    return bool(
        TIME_CONTEXT_BEFORE_PATTERN.search(before)
        or TIME_CONTEXT_AFTER_PATTERN.search(after)
    )


def symbol_class(symbol: str) -> str:
    if symbol in COMMON_NOUN_SYMBOLS:
        return SYMBOL_CLASS_COMMON_NOUN
    if symbol in AMBIGUOUS_ACRONYM_SYMBOLS:
        return SYMBOL_CLASS_AMBIGUOUS_ACRONYM
    if symbol in TIMEZONE_ABBREVIATIONS:
        return SYMBOL_CLASS_TIMEZONE_OVERLAP
    return SYMBOL_CLASS_NORMAL


def _is_finance_intent_text(text_lower: str) -> bool:
    return any(pattern.search(text_lower) for pattern in FINANCE_INTENT_PATTERNS)


def _standard_keyword_support(matched_keywords: frozenset[str]) -> bool:
    if not matched_keywords:
        return False
    if any(" " in keyword for keyword in matched_keywords):
        return True
    if any(len(keyword) <= 3 for keyword in matched_keywords):
        return True
    return len(matched_keywords) >= 2


def _table_rows_identify_fund(
    candidate: CandidateEvidence,
    profile: SymbolKeywordProfile,
    title_summary_matches: frozenset[str],
    title_summary_text_lower: str,
) -> bool:
    """Whether the symbol's own rows say which fund it is.

    A name in the row must be the fund's, with both spelled out: the registry has "Inc Opp" for
    "Income Opportunities". A row with only the symbol and figures counts when the headline is
    about closed-end funds and names the fund's sponsor.
    """
    named = [row for row in candidate.table_rows if any(map(FUND_NAME_CELL_PATTERN.search, row))]
    if named:
        return all(any(map(profile.is_fund_name, row)) for row in named)
    return (
        bool(candidate.table_rows)
        and CLOSED_END_FUND_PATTERN.search(title_summary_text_lower) is not None
        and bool(title_summary_matches & (profile.sponsor_terms | profile.sponsor_phrases))
    )


def _has_timezone_title_summary_support(
    profile: SymbolKeywordProfile,
    title_summary_matches: frozenset[str],
) -> bool:
    if not title_summary_matches:
        return False
    has_source_buckets = bool(profile.sponsor_terms or profile.sponsor_phrases)
    if has_source_buckets:
        sponsor_matches = title_summary_matches & (
            profile.sponsor_terms | profile.sponsor_phrases
        )
        if not sponsor_matches:
            return False
    if title_summary_matches & profile.timezone_safe_phrases:
        return True
    if has_source_buckets:
        extra_term_matches = (
            title_summary_matches & profile.timezone_safe_terms
        ) - (title_summary_matches & profile.sponsor_terms)
        return len(extra_term_matches) >= 2
    # Override profile: no sponsor/fund distinction available.
    # Require 3+ distinct term matches (matches old threshold).
    return len(title_summary_matches & profile.timezone_safe_terms) >= 3


def _has_ambiguous_acronym_title_summary_support(
    profile: SymbolKeywordProfile,
    title_summary_matches: frozenset[str],
    title_summary_text_lower: str,
) -> bool:
    if not title_summary_matches or not _is_finance_intent_text(title_summary_text_lower):
        return False
    has_source_buckets = bool(profile.sponsor_terms or profile.sponsor_phrases)
    if has_source_buckets:
        sponsor_matches = title_summary_matches & (
            profile.sponsor_terms | profile.sponsor_phrases
        )
        if not sponsor_matches:
            return False
    phrase_matches = title_summary_matches & profile.all_phrases
    if has_source_buckets:
        extra_terms = (title_summary_matches & profile.all_terms) - (
            title_summary_matches & profile.sponsor_terms
        )
        return bool(phrase_matches or extra_terms)
    # Override profile: no sponsor/fund distinction available.
    # Require phrase match or 2+ distinct term matches.
    return bool(phrase_matches) or len(title_summary_matches & profile.all_terms) >= 2


def _has_ambiguous_acronym_table_support(
    profile: SymbolKeywordProfile,
    title_summary_matches: frozenset[str],
    table_matches: frozenset[str],
) -> bool:
    if not title_summary_matches or not table_matches:
        return False

    has_source_buckets = bool(profile.sponsor_terms or profile.sponsor_phrases)
    if has_source_buckets:
        sponsor_matches = title_summary_matches & (
            profile.sponsor_terms | profile.sponsor_phrases
        )
        if not sponsor_matches:
            return False
        title_phrase_matches = title_summary_matches & profile.all_phrases
        title_extra_terms = (title_summary_matches & profile.all_terms) - (
            title_summary_matches & profile.sponsor_terms
        )
        if not (title_phrase_matches or title_extra_terms):
            return False
        table_phrase_matches = table_matches & profile.all_phrases
        table_extra_terms = (table_matches & profile.all_terms) - (
            table_matches & profile.sponsor_terms
        )
        return bool(table_phrase_matches or table_extra_terms)

    title_phrase_matches = title_summary_matches & profile.all_phrases
    title_term_matches = title_summary_matches & profile.all_terms
    if not (title_phrase_matches or len(title_term_matches) >= 2):
        return False
    table_phrase_matches = table_matches & profile.all_phrases
    table_term_matches = table_matches & profile.all_terms
    return bool(table_phrase_matches or table_term_matches)


def accept_candidate(
    candidate: CandidateEvidence,
    *,
    profile: SymbolKeywordProfile,
    title_summary_text_lower: str,
    body_text_lower: str | None,
    profiles_available: bool,
) -> tuple[str, float] | None:
    sym_class = symbol_class(candidate.symbol)
    title_summary_matches = _matching_validation_keywords(
        title_summary_text_lower, profile
    )
    body_matches = (
        _matching_validation_keywords(body_text_lower, profile)
        if body_text_lower
        else frozenset()
    )
    table_context_matches = (
        _matching_validation_keywords(candidate.table_context_text_lower, profile)
        if candidate.table_context_text_lower
        else frozenset()
    )
    local_context_matches = (
        _matching_validation_keywords(candidate.local_context_text_lower, profile)
        if candidate.local_context_text_lower
        else frozenset()
    )
    combined_matches = title_summary_matches | body_matches

    if candidate.channel == EVIDENCE_CHANNEL_PAREN:
        if candidate.symbol in STOPWORDS and not _standard_keyword_support(combined_matches):
            return None
        if not profiles_available:
            return ("paren", CONFIDENCE_PAREN)
        if not profile:
            return ("paren", NO_KEYWORDS_CONFIDENCE)
        if _standard_keyword_support(combined_matches):
            return ("paren", CONFIDENCE_PAREN)
        return ("paren", CONFIDENCE_UNVALIDATED)
    if candidate.channel == EVIDENCE_CHANNEL_BODY_PAREN:
        if candidate.symbol in STOPWORDS and not _standard_keyword_support(local_context_matches):
            return None
        if not profiles_available or not profile:
            return ("paren", CONFIDENCE_UNVALIDATED)
        if _standard_keyword_support(local_context_matches):
            return ("paren", CONFIDENCE_PAREN)
        return ("paren", CONFIDENCE_UNVALIDATED)

    if candidate.channel == EVIDENCE_CHANNEL_TABLE_SYMBOL:
        if not profiles_available:
            return ("table_symbol", CONFIDENCE_TABLE_VALIDATED)
        if not profile:
            return ("table_symbol", NO_KEYWORDS_CONFIDENCE)
        if sym_class == SYMBOL_CLASS_COMMON_NOUN:
            if _standard_keyword_support(title_summary_matches):
                return ("table_symbol", CONFIDENCE_TABLE_VALIDATED)
            return ("table_symbol", CONFIDENCE_UNVALIDATED)
        if sym_class == SYMBOL_CLASS_AMBIGUOUS_ACRONYM:
            if _has_ambiguous_acronym_title_summary_support(
                profile, title_summary_matches, title_summary_text_lower
            ) or _has_ambiguous_acronym_table_support(
                profile, title_summary_matches, table_context_matches
            ):
                return ("table_symbol", CONFIDENCE_TABLE_VALIDATED)
            return ("table_symbol", CONFIDENCE_UNVALIDATED)
        if sym_class == SYMBOL_CLASS_TIMEZONE_OVERLAP:
            if _has_timezone_title_summary_support(profile, title_summary_matches):
                return ("table_symbol", CONFIDENCE_TABLE_VALIDATED)
            return ("table_symbol", CONFIDENCE_UNVALIDATED)
        if _standard_keyword_support(combined_matches | table_context_matches) or _table_rows_identify_fund(
            candidate, profile, title_summary_matches, title_summary_text_lower
        ):
            return ("table_symbol", CONFIDENCE_TABLE_VALIDATED)
        return ("table_symbol", CONFIDENCE_UNVALIDATED)

    if candidate.symbol in STOPWORDS:
        return None
    if sym_class == SYMBOL_CLASS_COMMON_NOUN:
        return None
    if candidate.channel == EVIDENCE_CHANNEL_SLUG_TOKEN:
        if sym_class != SYMBOL_CLASS_NORMAL or candidate.timezone_context:
            return None
        return ("token", CONFIDENCE_UNVALIDATED)
    if sym_class == SYMBOL_CLASS_AMBIGUOUS_ACRONYM:
        if candidate.channel != EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN:
            return None
        if _has_ambiguous_acronym_title_summary_support(
            profile, title_summary_matches, title_summary_text_lower
        ):
            return ("validated_token", CONFIDENCE_VALIDATED_TOKEN)
        return None
    if sym_class == SYMBOL_CLASS_TIMEZONE_OVERLAP and candidate.timezone_context:
        if _has_timezone_title_summary_support(profile, title_summary_matches):
            return ("validated_token", CONFIDENCE_VALIDATED_TOKEN)
        return None
    if candidate.channel == EVIDENCE_CHANNEL_BODY_TOKEN:
        if title_summary_matches and _standard_keyword_support(combined_matches):
            return ("validated_token", CONFIDENCE_VALIDATED_TOKEN)
        return ("token", CONFIDENCE_UNVALIDATED)
    if body_text_lower and title_summary_matches and _standard_keyword_support(combined_matches):
        return ("validated_token", CONFIDENCE_VALIDATED_TOKEN)
    if _standard_keyword_support(title_summary_matches):
        return ("validated_token", CONFIDENCE_VALIDATED_TOKEN)
    return ("token", CONFIDENCE_UNVALIDATED)


def collect_segment_hits(
    segments: list[tuple[str, str]],
    known_symbols: set[str],
    *,
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None = None,
    title_summary_text_lower: str = "",
    body_text_lower: str | None = None,
    include_token: bool = True,
) -> dict[str, tuple[str, float]]:
    hits: dict[str, tuple[str, float]] = {}

    def local_sentence_context(segment: str, start: int, end: int) -> str:
        left = max(0, start - 100)
        right = min(len(segment), end + 100)
        for marker in ".!?\n":
            left = max(left, segment.rfind(marker, left, start) + 1)
            following = segment.find(marker, end, right)
            if following != -1:
                right = following + 1
        return segment[left:right].lower()

    def add(symbol: str, match_type: str, confidence: float) -> None:
        existing = hits.get(symbol)
        if existing is None or confidence > existing[1]:
            hits[symbol] = (match_type, confidence)

    for segment, token_channel in segments:
        if not segment:
            continue
        exchange_symbols = EXCHANGE_PATTERN.findall(segment)
        if token_channel == EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN:
            exchange_symbols.extend(explicit_exchange_group_symbols(segment))
        for symbol in exchange_symbols:
            upper = symbol.upper()
            if upper in known_symbols:
                add(upper, "exchange", CONFIDENCE_EXCHANGE)

        for match in PAREN_SYMBOL_PATTERN.finditer(segment):
            upper = match.group(1).upper()
            if upper not in known_symbols or is_timezone_token_in_time_context(
                segment, match.start(1), match.end(1)
            ):
                continue
            paren_channel = (
                EVIDENCE_CHANNEL_BODY_PAREN
                if token_channel == EVIDENCE_CHANNEL_BODY_TOKEN
                else EVIDENCE_CHANNEL_PAREN
            )
            decision = accept_candidate(
                CandidateEvidence(
                    symbol=upper,
                    channel=paren_channel,
                    local_context_text_lower=local_sentence_context(segment, match.start(), match.end())
                    if paren_channel == EVIDENCE_CHANNEL_BODY_PAREN
                    else "",
                ),
                profile=_coerce_symbol_keyword_profile(
                    symbol_keywords.get(upper) if symbol_keywords is not None else None
                ),
                title_summary_text_lower=title_summary_text_lower,
                body_text_lower=body_text_lower,
                profiles_available=symbol_keywords is not None,
            )
            if decision is not None:
                add(upper, *decision)

        if not include_token:
            continue

        for match in TOKEN_PATTERN.finditer(segment):
            upper = match.group(0).upper()
            if upper not in known_symbols:
                continue
            decision = accept_candidate(
                CandidateEvidence(
                    symbol=upper,
                    channel=token_channel,
                    timezone_context=is_timezone_token_in_time_context(
                        segment, match.start(), match.end()
                    ),
                ),
                profile=_coerce_symbol_keyword_profile(
                    symbol_keywords.get(upper) if symbol_keywords is not None else None
                ),
                title_summary_text_lower=title_summary_text_lower,
                body_text_lower=body_text_lower,
                profiles_available=symbol_keywords is not None,
            )
            if decision is not None:
                add(upper, *decision)

    return hits


# A name is evidence even when the ticker is an ordinary word ("FUND").
# Acronym and time-zone tickers need stronger evidence than a headline name.
_NAME_MATCH_CLASSES = frozenset({SYMBOL_CLASS_NORMAL, SYMBOL_CLASS_COMMON_NOUN})
_SERIES_SUFFIX = rf"(?:(?:fund|trust|inc) )*(?:{'|'.join(FUND_SERIES_NUMBERS)}) "


def _names_this_fund(phrase: str, normalized_title: str) -> bool:
    """Whether the name appears without a series number: "Income Fund II" is not "Income Fund"."""
    return re.search(rf" {re.escape(phrase)} (?!{_SERIES_SUFFIX})", normalized_title) is not None


def extract_entry_tickers(
    title: str,
    summary: str,
    link: str,
    feed_url: str,
    known_symbols: set[str],
    *,
    include_token: bool = True,
    symbol_keywords: dict[str, SymbolKeywordProfile | frozenset[str]] | None = None,
) -> dict[str, tuple[str, float]]:
    hits: dict[str, tuple[str, float]] = {}

    def add(symbol: str, match_type: str, confidence: float) -> None:
        if symbol not in known_symbols:
            return
        existing = hits.get(symbol)
        if existing is None or confidence > existing[1]:
            hits[symbol] = (match_type, confidence)

    context_symbols = parse_context_symbols(feed_url)
    if len(context_symbols) == 1:
        add(context_symbols[0], "context", CONFIDENCE_CONTEXT)

    title_summary_text_lower = (
        " ".join([part for part in [title, summary] if part]).lower()
        if symbol_keywords is not None
        else ""
    )
    if symbol_keywords is not None:
        title_text_normalized = f" {_normalize_fund_title_phrase(title)} "
        fund_name_matches: list[tuple[str, str]] = []
        for symbol, raw_profile in symbol_keywords.items():
            upper = symbol.upper()
            if upper not in known_symbols or symbol_class(upper) not in _NAME_MATCH_CLASSES:
                continue
            profile = _coerce_symbol_keyword_profile(raw_profile)
            matched_phrases = [
                phrase
                for phrase in profile.fund_title_phrases
                if f" {phrase} " in title_text_normalized
                and _names_this_fund(phrase, title_text_normalized)
            ]
            # A short name must open the headline or follow "The". Anywhere else,
            # the words before it can belong to a different fund's longer name.
            matched_phrases.extend(
                name
                for name in profile.fund_legal_names
                if title_text_normalized.startswith(f" {name} ") or f" the {name} " in title_text_normalized
            )
            if matched_phrases:
                fund_name_matches.append(
                    (upper, max(matched_phrases, key=lambda phrase: (len(phrase.split()), len(phrase))))
                )

        for symbol, phrase in fund_name_matches:
            same_phrase_symbols = {
                matched_symbol
                for matched_symbol, matched_phrase in fund_name_matches
                if matched_phrase == phrase
            }
            if len(same_phrase_symbols) > 1:
                continue
            # Ignore a name that appears only as the start of another fund's longer name.
            remaining = title_text_normalized
            for other_symbol, other_phrase in fund_name_matches:
                if other_symbol != symbol and other_phrase.startswith(f"{phrase} "):
                    remaining = remaining.replace(f" {other_phrase} ", " | ")
            if f" {phrase} " not in remaining:
                continue
            add(symbol, "fund_name", CONFIDENCE_FUND_NAME)

    segment_hits = collect_segment_hits(
        [
            (title, EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN),
            (summary, EVIDENCE_CHANNEL_TITLE_SUMMARY_TOKEN),
            (link, EVIDENCE_CHANNEL_SLUG_TOKEN),
        ],
        known_symbols,
        symbol_keywords=symbol_keywords,
        title_summary_text_lower=title_summary_text_lower,
        body_text_lower=None,
        include_token=include_token,
    )
    merge_ticker_hits(hits, segment_hits)
    return hits


def max_ticker_confidence(hits: dict[str, tuple[str, float]]) -> float:
    if not hits:
        return 0.0
    return max(conf for _, conf in hits.values())


def merge_ticker_hits(
    target: dict[str, tuple[str, float]],
    extra_hits: dict[str, tuple[str, float]],
) -> None:
    for symbol, (match_type, confidence) in extra_hits.items():
        existing = target.get(symbol)
        if existing is None or confidence > existing[1]:
            target[symbol] = (match_type, confidence)


def verified_ticker_hits(
    source_code: str,
    hits: dict[str, tuple[str, float]],
) -> dict[str, tuple[str, float]]:
    policy = get_effective_source_policy(source_code)
    return {
        symbol: hit
        for symbol, hit in hits.items()
        if hit[1] >= MIN_PERSIST_CONFIDENCE
        and (hit[0] != "context" or policy == POLICY_SCOPED_CONTEXT_REQUIRED)
    }


def should_persist_entry(
    source_code: str,
    ticker_hits: dict[str, tuple[str, float]],
    *,
    persistence_policy_override: str | None = None,
) -> bool:
    policy = get_effective_source_policy(
        source_code,
        persistence_policy_override=persistence_policy_override,
    )
    if policy == POLICY_GENERAL_ALLOWED:
        return True
    if not ticker_hits:
        return False
    return bool(verified_ticker_hits(source_code, ticker_hits))
