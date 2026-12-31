"""Tables whose own rows say which fund a symbol belongs to, in the forms Business Wire releases use."""

import csv
from pathlib import Path

import pytest

from app.financialcontent.selection import candidate_reason
from app.financialcontent.title_names import expanded_candidate_reason
from app.sources import PAGE_FETCH_CONFIGS
from app.ticker_context import _build_symbol_keywords
from app.ticker_extraction import extract_source_html_tickers, verified_ticker_hits

REGISTRY = Path(__file__).parent / "fixtures/correctness/registry-at-start.csv"
NUVEEN = "Four Nuveen Closed-End Funds Announce Availability of 19(a) Notices"


@pytest.fixture(scope="module")
def registry():
    with REGISTRY.open(encoding="utf-8-sig", newline="") as stream:
        rows = [row for row in csv.DictReader(stream) if row["active"].upper() == "TRUE"]
    profiles = _build_symbol_keywords(
        [(i, r["ticker"], r["fund_name"], r["sponsor"], r["validation_keywords"] or None) for i, r in enumerate(rows)]
    )
    return {row["ticker"] for row in rows}, profiles


def read(registry, title, *rows, source="businesswire"):
    known, profiles = registry
    cells = "".join("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>" for row in rows)
    page = f"<div><p>The amounts are listed below.</p><table>{cells}</table></div>"
    hits = extract_source_html_tickers(
        title, "", "https://example.com/release", "", known, page, PAGE_FETCH_CONFIGS[source], symbol_keywords=profiles
    )
    return verified_ticker_hits(source, hits)


def test_symbols_with_a_note_count_when_the_headline_names_the_fund_family(registry):
    rows = [(f"{symbol} (FYE 12/31)", ".7380", "0.0000") for symbol in ("JRS", "QQQX", "SPXX", "JCE")]
    assert read(registry, NUVEEN, ("Data as of 5/29/2026",), *rows) == dict.fromkeys(
        ("JRS", "QQQX", "SPXX", "JCE"), ("bw_table", 0.84)
    )


@pytest.mark.parametrize(
    "symbol, name",
    [
        ("PCQ", "PIMCO California Municipal Income Fund"),  # The registry has "PIMCO CA Municipal Income".
        ("PNI", "PIMCO New York Municipal Income Fund II"),
        ("BCX 1", "BlackRock Resources &amp; Commodities Strategy Trust"),
        ("BHV*", "BlackRock Virginia Municipal Bond Trust"),
        ("TEI", "Templeton Emerging Markets Income Fund"),
        ("NCA", "Nuveen California Municipal Income Fund (f/k/a Nuveen California Municipal Value Fund)"),
        ("RMI", "RiverNorth Opportunistic Municipal Income Fund, Inc.1,2"),
        ("BWG", "BrandywineGLOBAL - Global Income"),  # The name goes on in the next row.
    ],
)
def test_a_name_beside_the_symbol_is_compared_with_the_registry_spelled_out(registry, symbol, name):
    assert set(read(registry, "Monthly distributions", (name, symbol, "$0.08"))) == {symbol.split()[0].strip("*")}


@pytest.mark.parametrize(
    "title, row",
    [
        (NUVEEN, ("Boeing Company", "BOE", "$1.00")),  # Another company beside a fund's symbol.
        ("BlackRock Closed-End Funds Declare Distributions", ("Bank of England Trust", "BOE", "$1.00")),
        (NUVEEN, ("BOE", "$1.00")),  # A fund of another family.
        ("BlackRock Reports Full Year Earnings", ("BOE", "$1.00")),  # Not about closed-end funds.
        (NUVEEN, ("NAV of QQQX", "$1.00")),  # More than a symbol and a note.
        ("Sprott Closed-End Funds Declare Distributions", ("Fund", "$1.00")),  # A column title, not FUND.
    ],
)
def test_a_symbol_without_that_evidence_is_not_a_fund(registry, title, row):
    assert read(registry, title, row) == {}


def test_pr_newswire_keeps_its_own_reviewed_names(registry):
    row = ("PIMCO California Municipal Income Fund", "PCQ", "$0.08")
    assert read(registry, "Monthly distributions", row, source="prnewswire") == {}


@pytest.mark.parametrize(
    "title, reason",
    [
        ("C1 Fund to Hold First Annual Meeting of Stockholders on December 1, 2026", "registry_name_fetch:CFND"),
        ("The Korea Fund, Inc. – Change to Ex-Dividend Date", "registry_name_fetch:KF"),
        ("Investors Leave the Korea Fund", None),  # Not the subject of the headline.
    ],
)
def test_a_headline_that_starts_with_a_fund_of_two_words_is_read(registry, title, reason):
    known, profiles = registry

    class Context:
        known_symbols, symbol_keywords = known, profiles
        fund_names = {"CFND": "C1 Fund Inc.", "KF": "Korea Fund"}
        sponsors = {}

    assert expanded_candidate_reason(title, Context) == reason
    assert (candidate_reason(title, Context) is None) == (reason is None)
