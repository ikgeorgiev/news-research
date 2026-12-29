"""The preferred list, and which series a release names."""
from __future__ import annotations

import csv
from datetime import date
import os
from pathlib import Path
from types import SimpleNamespace

import feedparser
import pytest

from app import preferreds
from app.preferreds import get_preferreds, is_about_preferreds, match_preferreds, read_preferreds
from app.utils import clean_summary_text

DATA = Path(__file__).parents[2] / "data"
FIXTURES = Path(__file__).with_name("fixtures")


def named(text: str, *funds: str, published: str = "2026-09-02") -> set[str]:
    listed = get_preferreds()
    return match_preferreds(text, {fund: listed.by_fund[fund] for fund in funds}, date.fromisoformat(published))


def test_tracked_list_belongs_to_the_followed_funds():
    listed = read_preferreds(DATA / preferreds.FILE_NAME)
    with (DATA / "cef_tickers.csv").open(encoding="utf-8-sig", newline="") as handle:
        names = {row["ticker"]: row["fund_name"] for row in csv.DictReader(handle)}
    assert listed.issues
    assert set(listed.by_fund) <= names.keys()
    assert not set(listed.by_symbol) & names.keys()
    # A fund called "Preferred Income" would put each of its releases in the Preferreds view.
    assert not [fund for fund in listed.by_fund if is_about_preferreds(names[fund])]
    assert len({issue.terms_as_of for issue in listed.issues}) == 1


@pytest.mark.parametrize(("funds", "text", "expected"), [
    # A series is named with its rate, its symbol, or both.
    ("GAB", "a distribution for its 5.00% Series K Cumulative Preferred Stock (NYSE:GAB Pr K)", "GAB-K"),
    ("NCV", "Announces Quarterly Distribution: 5.625% Series A Cumulative Preferred Shares", "NCV-A"),
    ("GGT", "GABELLI MULTIMEDIA TRUST 5.125% SERIES E CUMULATIVE PREFERRED STOCK", "GGT-E"),
    ("GAM", "declared a dividend on the 5.95% Cumulative Preferred Stock, Series B", "GAM-B"),
    ("SPE", "2.75% Convertible Preferred Stock, Series C", "SPE-C"),
    ("OXLC", "8.75% Notes due 2030 and 7.95% Unsecured Notes due 2032", "OXLCG OXLCI"),
    ("OXLC", "6.00% Series 2029 Term Preferred Shares and 7.125% Series 2029 Term Preferred Shares", "OXLCN OXLCO"),
    # Exchanges and publishers write the same symbol in many ways.
    ("GAB", "GAB PrG, GAB PRH, GAB Pr K", "GAB-G GAB-H GAB-K"),
    ("RIV", "RIVPRA", "RIV-A"),
    ("GDV", "GDV\u2011H and GDV.PRK", "GDV-H GDV-K"),
    ("HFRO", "HFRO-PA", "HFRO-A"),
    ("TY", "TY.PR", "TY-"),
    # Lists of series.
    ("GAB", "Series G, Series H and Series K Cumulative Preferred Stock", "GAB-G GAB-H GAB-K"),
    ("GAB", "5.00% Series G, H and K Cumulative Preferred Shares", "GAB-G GAB-H GAB-K"),
    # The same letter is used by more than one fund, so the rate decides.
    ("GAB GDV", "4.25% Series K Cumulative Preferred Shares", "GDV-K"),
    ("GAB GDV", "Series K Cumulative Preferred Shares", ""),
    # Several issues share the rate or the year.
    ("GAB", "redeems part of its 5.00% Preferred Stock", ""),
    ("OXLC", "Series 2029 Term Preferred Shares", ""),
    # A release header names the company by all its symbols.
    ("OXLC", "Oxford Lane Capital Corp. (NasdaqGS: OXLC) (NasdaqGS: OXLCP) (NasdaqGS: OXLCL) (NasdaqGS: OXLCZ)", ""),
    ("ECC", "Eagle Point Credit Company Inc. (NYSE: ECC, ECCC, ECC PRD, ECCU, ECCV, ECCW, ECCX) today announced", ""),
    ("RIV", "RiverNorth Opportunities Fund, Inc. (NYSE: RIV) (NYSE: RIVPRA) announced", ""),
    ("HFRO", "(NYSE: HFRO, HFRO PRA, HFRO PRB)", ""),
    ("ECC", '(NYSE: ECC, ECCC, ECC PRD, ECCU) declared distributions on its 6.50% Series C Term Preferred Stock due 2031 '
            '(the "ECCC Term Preferred") and 6.75% Series D Preferred Stock', "ECC-D ECCC"),
    # Series that are not listed, for example because they were redeemed.
    ("OXLC", "Full Redemption of 6.25% Series 2027 Term Preferred Stock", ""),
    ("EIC", "announces redemption of its 8.00% Series C Term Preferred Stock", ""),
    ("ECF", "5.25% Cumulative Preferred Shares, Series B", ""),
    ("OXLC", "8.75% Notes due 2035", ""),
    # With a single preferred, the plain name is enough. What a fund invests in is not.
    ("TY", "today declared a dividend of $0.6250 per share of Preferred Stock", "TY-"),
    ("TY", "Tri-Continental Corporation Declares Common and Preferred Stock Dividends", "TY-"),
    ("BCV", "The Fund invests in preferred stock. Its income is dividends on preferred stock.", ""),
    ("NCV NCZ", "Announce Preferred Share Dividends", ""),
    ("EARN", "holders of its Preferred Stock", ""),
    # Numbers and words that only look similar.
    ("ACP", "15.25% Preferred", ""),
    ("ACP", "the first in a series A list of preferred names", ""),
    ("OXLC", "$OXLCZX and XOXLCZ", ""),
])
def test_only_the_named_series_match(funds, text, expected):
    assert named(text, *funds.split()) == set(expected.split())


@pytest.mark.parametrize(("published", "assumed"), [("2026-10-30", {"EICA"}), ("2026-10-31", set())])
def test_a_matured_preferred_has_to_be_named(published, assumed):
    assert named("Announces Common and Preferred Distributions", "EIC", published=published) == assumed
    assert named("redeemed its 5.00% Series A Term Preferred Shares", "EIC", published=published) == {"EICA"}


@pytest.mark.parametrize(("title", "expected"), [
    ("RiverNorth Opportunities Fund, Inc. Announces Preferred Dividends", True),
    ("General American Investors CEO Priest Buys Nearly $100k in Preferred Stock", True),
    ("Oxford Lane Capital Corp. Prices Public Offering of 8.00% Notes Due 2032", True),
    ("ELLINGTON CREDIT COMPANY PRICES OFFERING OF UNSECURED NOTES", True),
    ("The Gabelli Equity Trust Declares Distribution", False),
    # Here "Notes" is what the company does.
    ("Pershing Square Holdings, Ltd. Notes Additional Quarterly Communications", False),
    ("CARLYLE CREDIT INCOME FUND NOTES CHANGE OF AUDITOR", False),
])
def test_headlines_about_preferreds_or_notes(title, expected):
    assert is_about_preferreds(title) is expected


def test_names_do_not_join_across_lines():
    assert named("Rate 5.00%\nSeries K Cumulative Preferred", "GAB", "GDV") == set()
    assert named("5.00%\nNotes due 2027", "OXLC") == set()


def test_real_releases_link_to_the_series_they_are_about():
    feed = feedparser.parse((FIXTURES / "issuer_feeds/oxford.xml").read_bytes())
    found = {}
    for entry in feed.entries:
        symbols = named(f"{entry.title}\n{clean_summary_text(entry.summary)}", "OXLC")
        found.setdefault(" ".join(sorted(symbols)), []).append(entry.title)

    assert len(feed.entries) == 20
    assert all("5.00% Notes Due 2027" in title for title in found["OXLCZ"])
    assert all("Preferred" in title for title in found["OXLCM"])
    assert (len(found["OXLCZ"]), len(found["OXLCM"]), len(found[""])) == (2, 4, 14)


def write_list(folder: Path, *rows: str, header: str = ",".join(preferreds.COLUMNS)) -> Path:
    path = folder / preferreds.FILE_NAME
    path.write_text("\n".join((header, *rows)) + "\n", encoding="utf-8")
    return path


GAB_K = "GAB-K,GAB,preferred,K,5,25,2024-12-16,perpetual,2026-09-02,Gabelli Equity Trust 5.00% Series K"


@pytest.mark.parametrize(("row", "message"), [
    (GAB_K.replace("GAB-K", "gab k", 1), "Invalid preferred or fund symbol"),
    (GAB_K.replace("GAB,preferred", "GAB-K,preferred"), "Invalid preferred or fund symbol"),
    (GAB_K.replace("preferred", "stock", 1), "unknown kind"),
    (GAB_K.replace(",K,", ",KK,"), "unknown series"),
    (GAB_K.replace(",5,", ",five,"), "coupon is not a number"),
    (GAB_K.replace(",25,", ",0,"), "par must be positive"),
    (GAB_K.replace("2024-12-16", "12/16/2024"), "call_date is not a date"),
    (GAB_K.replace("perpetual", "never"), "maturity_date is not a date"),
    (GAB_K.replace("2026-09-02", ""), "terms_as_of is missing"),
])
def test_invalid_rows_are_refused(tmp_path, row, message):
    with pytest.raises(ValueError, match=message):
        read_preferreds(write_list(tmp_path, row))


def test_repeated_symbols_and_missing_columns_are_refused(tmp_path):
    with pytest.raises(ValueError, match="repeats GAB-K"):
        read_preferreds(write_list(tmp_path, GAB_K, GAB_K))
    with pytest.raises(ValueError, match="missing columns: coupon"):
        read_preferreds(write_list(tmp_path, header=",".join(set(preferreds.COLUMNS) - {"coupon"})))


def test_unknown_values_stay_unknown(tmp_path):
    issue = read_preferreds(write_list(tmp_path, "X-A,X,preferred,,,25,,,2026-09-02,")).issues[0]
    assert (issue.series, issue.coupon, issue.call, issue.maturity) == (None, None, None, None)


def test_list_is_read_again_when_it_changes_and_survives_a_bad_edit(tmp_path, monkeypatch):
    monkeypatch.setattr(
        preferreds, "get_settings", lambda: SimpleNamespace(tickers_csv_path=str(tmp_path / "cef_tickers.csv")),
    )
    assert get_preferreds().issues == ()

    path = write_list(tmp_path, GAB_K)
    assert list(get_preferreds().by_symbol) == ["GAB-K"]
    assert get_preferreds() is get_preferreds()

    write_list(tmp_path, GAB_K, GAB_K.replace("GAB-K", "GAB-L", 1).replace(",K,", ",L,"))
    os.utime(path, (0, 1))
    assert list(get_preferreds().by_symbol) == ["GAB-K", "GAB-L"]

    write_list(tmp_path, "broken")
    os.utime(path, (0, 2))
    assert list(get_preferreds().by_symbol) == ["GAB-K", "GAB-L"]


def test_only_changes_that_affect_matching_change_a_fingerprint(tmp_path):
    before = read_preferreds(write_list(tmp_path, GAB_K)).fingerprints
    same = read_preferreds(write_list(tmp_path, GAB_K.replace("2024-12-16", "anytime").replace(",25,", ",50,")))
    assert same.fingerprints == before
    assert read_preferreds(write_list(tmp_path, GAB_K.replace(",5,", ",5.1,"))).fingerprints != before
    january, june = (
        read_preferreds(write_list(tmp_path, GAB_K.replace("perpetual", day))).fingerprints
        for day in ("2030-01-31", "2030-06-30")
    )
    assert january != june
