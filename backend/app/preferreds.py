"""The preferreds and notes issued by followed funds, and how releases name them.

The list is ``fund_preferreds.csv``, next to the fund list. It is read again when
the file changes. Nothing here touches the database.
"""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
import csv
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from functools import cached_property, lru_cache
import logging
from pathlib import Path
import re
import unicodedata

from app.config import get_settings
from app.utils import sha256_str

logger = logging.getLogger(__name__)

FILE_NAME = "fund_preferreds.csv"
COLUMNS = (
    "symbol", "fund", "kind", "series", "coupon", "par", "call_date", "maturity_date", "terms_as_of", "security_name",
)
KINDS = frozenset({"preferred", "convertible", "note"})
SYMBOL = re.compile(r"[A-Z0-9][A-Z0-9.\-]{0,15}")
SERIES = re.compile(r"[A-Z]|20\d\d")
# Raise this when the matching rules change. Saved articles are then matched again.
MATCHER_VERSION = 2


@dataclass(frozen=True, slots=True)
class Preferred:
    symbol: str
    fund: str
    kind: str
    # Blank when the listing name gives no series, or the source gives no value.
    series: str | None
    coupon: Decimal | None
    par: Decimal
    call: str | None  # An ISO date, "anytime" or "none"
    maturity: str | None  # An ISO date or "perpetual"
    terms_as_of: date

    @property
    def maturity_year(self) -> str | None:
        return self.maturity[:4] if self.maturity and self.maturity != "perpetual" else None

    def had_matured(self, day: date) -> bool:
        return self.maturity_year is not None and self.maturity < day.isoformat()

    @property
    def series_key(self) -> str | None:
        """The series a release would use. Exchanges put the letter in the symbol: GAM-B is Series B."""
        return self.series or (self.symbol.partition("-")[2] or None)


@dataclass(frozen=True)
class PreferredList:
    issues: tuple[Preferred, ...] = ()
    by_symbol: Mapping[str, Preferred] = field(init=False, repr=False)
    by_fund: Mapping[str, tuple[Preferred, ...]] = field(init=False, repr=False)

    def __post_init__(self):
        funds: dict[str, list[Preferred]] = defaultdict(list)
        for issue in self.issues:
            funds[issue.fund].append(issue)
        object.__setattr__(self, "by_symbol", {issue.symbol: issue for issue in self.issues})
        object.__setattr__(self, "by_fund", {fund: tuple(issues) for fund, issues in funds.items()})

    @cached_property
    def fingerprints(self) -> dict[str, str]:
        """Changes when saved articles of a fund need matching again. Call dates and par do not matter."""
        return {
            fund: sha256_str(repr((MATCHER_VERSION, [
                (issue.symbol, issue.kind, issue.series_key, issue.coupon, issue.maturity) for issue in issues
            ])))
            for fund, issues in self.by_fund.items()
        }


def _decimal(value: str, label: str, symbol: str) -> Decimal:
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError(f"{symbol}: {label} is not a number") from None
    if not number.is_finite() or number <= 0:
        raise ValueError(f"{symbol}: {label} must be positive")
    return number


def _date_or(value: str, words: Iterable[str], label: str, symbol: str) -> str | None:
    if not value or value in words:
        return value or None
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        raise ValueError(f"{symbol}: {label} is not a date") from None


def parse_preferred(row: Mapping[str, str | None]) -> Preferred:
    value = {name: (row.get(name) or "").strip() for name in COLUMNS}
    symbol, fund = value["symbol"], value["fund"]
    if not SYMBOL.fullmatch(symbol) or not SYMBOL.fullmatch(fund) or symbol == fund:
        raise ValueError(f"Invalid preferred or fund symbol: {symbol!r}, {fund!r}")
    if value["kind"] not in KINDS:
        raise ValueError(f"{symbol}: unknown kind {value['kind']!r}")
    if value["series"] and not SERIES.fullmatch(value["series"]):
        raise ValueError(f"{symbol}: unknown series {value['series']!r}")
    as_of = _date_or(value["terms_as_of"], (), "terms_as_of", symbol)
    if as_of is None:
        raise ValueError(f"{symbol}: terms_as_of is missing")
    return Preferred(
        symbol=symbol,
        fund=fund,
        kind=value["kind"],
        series=value["series"] or None,
        coupon=_decimal(value["coupon"], "coupon", symbol) if value["coupon"] else None,
        par=_decimal(value["par"], "par", symbol),
        call=_date_or(value["call_date"], ("anytime", "none"), "call_date", symbol),
        maturity=_date_or(value["maturity_date"], ("perpetual",), "maturity_date", symbol),
        terms_as_of=date.fromisoformat(as_of),
    )


def read_preferreds(path: Path) -> PreferredList:
    """Read the whole list or raise ValueError. A partly read list would hide securities."""
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if missing := set(COLUMNS) - set(reader.fieldnames or ()):
            raise ValueError(f"{path.name} is missing columns: {', '.join(sorted(missing))}")
        issues = sorted((parse_preferred(row) for row in reader), key=lambda issue: (issue.fund, issue.symbol))
    symbols = [issue.symbol for issue in issues]
    if repeated := {symbol for symbol in symbols if symbols.count(symbol) > 1}:
        raise ValueError(f"{path.name} repeats {', '.join(sorted(repeated))}")
    return PreferredList(tuple(issues))


_loaded: tuple[Path, int, PreferredList] | None = None


def get_preferreds() -> PreferredList:
    """The current list. A missing file means none, a broken one keeps the last good list."""
    global _loaded
    path = Path(get_settings().tickers_csv_path).with_name(FILE_NAME)
    try:
        stamp = path.stat().st_mtime_ns
    except OSError:
        return PreferredList()
    if _loaded is not None and _loaded[:2] == (path, stamp):
        return _loaded[2]
    try:
        current = read_preferreds(path)
    except (OSError, ValueError):
        logger.exception("Cannot read %s; keeping the previous preferreds", path)
        current = _loaded[2] if _loaded is not None and _loaded[0] == path else PreferredList()
    _loaded = (path, stamp, current)
    return current


# --- Matching -----------------------------------------------------------------
#
# A release belongs to a series only when it names it. Many issuers open every
# release with all their symbols, "(NasdaqGS: OXLC, OXLCL, OXLCN)". That roll
# call names the company, so its symbols are ignored.

_DASHES = dict.fromkeys(map(ord, "\u2010\u2011\u2012\u2013\u2014\u2212"), "-")
_SPACE = re.compile(r"[^\S\n]+")
_MAX_LIST_GAP = 120
# Text between two symbols of one list: punctuation, exchange names and other symbols.
_LIST_GAP = re.compile(
    r"(?>[\s,;:()\[\]/&|]+|\band\b|\bor\b|\bNasdaq(?:GS|GM|CM)?\b|\bAmerican\b|\bArca\b"
    r"|\b[A-Z]{2,8}(?:[ .\-/]?(?:PR|Pr)[ .\-/]?[A-Z])?(?![A-Za-z0-9]))*+"
)
_SERIES_WORD = r"(?:Series|SERIES)"
_RATE = r"(?<![\d.])(?P<rate>\d{1,2}(?:\.\d{1,4})?)\s?%"
# Plain words that may stand between a rate and the name it belongs to, on the same line.
_WORDS = rf"(?:[ ,]+(?!{_SERIES_WORD}\b)[A-Za-z][A-Za-z\-]*)"
_SERIES_VALUE = r"(?:[A-Z]|20\d\d)(?![A-Za-z0-9])"
_SERIES = re.compile(
    rf"\b{_SERIES_WORD}\s+(?P<values>{_SERIES_VALUE}"
    rf"(?:\s*(?:,\s*and\b|,|\band\b|\bor\b|&|/)\s*(?:{_SERIES_WORD}\s+)?{_SERIES_VALUE})*)"
)
_RATE_BEFORE = re.compile(rf"{_RATE}{_WORDS}{{0,8}}[ ,]*$")
_RATE_AFTER = re.compile(rf"[ ,(]*{_RATE}(?!{_WORDS}{{0,3}}[ ,]+{_SERIES_WORD}\b)")
_RATED_NAME = re.compile(
    rf"{_RATE}{_WORDS}{{0,8}}?[ ,]+(?P<type>(?i:preferred|notes?))\b"
    rf"(?!(?:\s+(?i:stock|shares?))?[\s,(]*{_SERIES_WORD}\b)"
    r"(?:[^.;\n%]{0,40}?\b(?i:due)\b[^.;\n%]{0,20}?(?P<due>20\d\d))?"
)
_PREFERRED_WORD = re.compile(r"\bpreferreds?\b", re.IGNORECASE)
# Only for a fund with a single preferred, where "the Preferred Stock" can mean nothing else.
# The capitals matter: "dividends on preferred stock" also describes what a fund invests in.
_SHARES = r"(?:[A-Za-z'\u2019]+\s+){0,5}?(?:Preferred\s+(?:Stock|Shares?)|PREFERRED\s+(?:STOCK|SHARES?))\b"
_ONLY_PREFERRED = re.compile(
    rf"\b(?i:per\s+share\s+(?:of|on|for)|dividends?\s+(?:on|for)|distributions?\s+(?:on|for)|holders\s+of|redee?m\w*)\s+{_SHARES}"
    r"|\bPreferred\s+(?:Stock\s+|Shares?\s+)?(?:Dividends?|Distributions?)\b"
    r"|\bPREFERRED\s+(?:STOCK\s+|SHARES?\s+)?(?:DIVIDENDS?|DISTRIBUTIONS?)\b"
)
# "Notes" is also a verb. Then it follows a name: "Pershing Square Holdings, Ltd. Notes Additional ...".
_AFTER_NAME = "".join(
    rf"(?<!\b{end} )" for end in ("Fund", "Trust", "Company", "Corporation", r"Corp\.", r"Inc\.", r"Ltd\.")
)
_HEADLINE = re.compile(rf"\bpreferreds?\b|{_AFTER_NAME}\bnotes\b", re.IGNORECASE)


def _plain(text: str) -> str:
    return _SPACE.sub(" ", unicodedata.normalize("NFKC", text).translate(_DASHES))


@lru_cache(maxsize=512)
def _symbol_pattern(symbol: str) -> re.Pattern[str]:
    root, dash, letter = symbol.partition("-")
    if not dash:
        return re.compile(rf"(?<![A-Za-z0-9\-]){re.escape(symbol)}(?![A-Za-z0-9])")
    mark = r"(?:PR|Pr|PFD|Pfd)"
    if letter:
        # GAB Pr K, GAB PrK, GABPRK, GAB.PRK, GAB-PK and GAB-K are all GAB-K.
        tail = rf"(?:[ .\-/_]?(?:{mark}|P)[ .\-/_]?{re.escape(letter)}|-{re.escape(letter)})"
    else:
        tail = rf"(?:[ .\-/_]?{mark}|-P)"
    return re.compile(rf"(?<![A-Za-z0-9\-]){re.escape(root)}{tail}(?![A-Za-z0-9])")


def _named_by_symbol(text: str, funds: Mapping[str, tuple[Preferred, ...]]) -> set[str]:
    found: set[str] = set()
    for fund, issues in funds.items():
        mentions = [
            (match.start(), match.end(), issue.symbol)
            for issue in issues
            for match in _symbol_pattern(issue.symbol).finditer(text)
        ]
        if not mentions:
            continue
        taken = {start for start, _, _ in mentions}
        mentions += [
            (match.start(), match.end(), "")
            for match in re.finditer(rf"(?<![A-Za-z0-9\-]){re.escape(fund)}(?![A-Za-z0-9])", text)
            if match.start() not in taken
        ]
        mentions.sort()
        run: list[str] = []
        end = None
        for start, stop, symbol in mentions:
            if end is not None and (start - end > _MAX_LIST_GAP or not _LIST_GAP.fullmatch(text, end, start)):
                found.update(run if "" not in run else ())
                run = []
            run.append(symbol)
            end = stop
        found.update(run if "" not in run else ())
    return found


def _only(issues: Iterable[Preferred]) -> set[str]:
    """One possible issue is a match. Several are not, and no guess is made."""
    symbols = {issue.symbol for issue in issues}
    return symbols if len(symbols) == 1 else set()


def _named_by_terms(text: str, issues: list[Preferred], published: date) -> set[str]:
    found: set[str] = set()
    for match in _SERIES.finditer(text):
        line_start = text.rfind("\n", 0, match.start()) + 1
        before = _RATE_BEFORE.search(text, max(line_start, match.start() - 90), match.start())
        after = _RATE_AFTER.match(text, match.end())
        rate = before or after
        nearby = text[max(line_start, match.start() - 90):match.end() + 90]
        if rate is None and not _PREFERRED_WORD.search(nearby):
            continue
        values = re.findall(_SERIES_VALUE, match["values"])
        for position, value in enumerate(values):
            named = [issue for issue in issues if issue.series_key == value]
            # In "5.00% Series G, H and K" the rate is known to belong to the first series only.
            if rate is not None and position == 0:
                named = [issue for issue in named if issue.coupon == Decimal(rate["rate"])]
            found |= _only(named)
    for match in _RATED_NAME.finditer(text):
        is_note = match["type"].lower().startswith("note")
        found |= _only(
            issue for issue in issues
            if issue.coupon == Decimal(match["rate"])
            and (issue.kind == "note") is is_note
            and match["due"] in (None, issue.maturity_year)
        )
    preferreds = [issue for issue in issues if issue.kind != "note"]
    if len(preferreds) == 1 and not found and not preferreds[0].had_matured(published):
        for match in _ONLY_PREFERRED.finditer(text):
            # "holders of its 8.00% Series C Preferred" is about a series that is not listed.
            if not re.search(r"(?i:\bseries\b)|%", text[max(0, match.start() - 30):match.end() + 25]):
                return {preferreds[0].symbol}
    return found


def match_preferreds(text: str, funds: Mapping[str, tuple[Preferred, ...]], published: date) -> set[str]:
    """Symbols of the given funds' preferreds and notes that the text names."""
    text = _plain(text)
    issues = [issue for fund_issues in funds.values() for issue in fund_issues]
    return _named_by_symbol(text, funds) | _named_by_terms(text, issues, published)


def is_about_preferreds(title: str) -> bool:
    """Whether a headline is about preferreds or notes, even if it does not say which."""
    return _HEADLINE.search(_plain(title)) is not None
