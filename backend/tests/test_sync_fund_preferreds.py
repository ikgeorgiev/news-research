"""Updating the preferred list from pref-project."""
from __future__ import annotations

import csv
from datetime import date
import json
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from app.preferreds import read_preferreds
from scripts import sync_fund_preferreds as sync

AS_OF = "2026-12-20T09:30:00Z"


def issue(symbol: str, fund: str | None, **changes) -> dict:
    return {
        "ticker": symbol, "common_stock_ticker": fund, "listing_status": "Active",
        "security_name": f"{fund} 5.00% Series K Cumulative Preferred", "instrument_family": "Preferred Equity",
        "security_type": "Preferred Stock", "rate_type": "Fix", "coupon_rate": "5.0000", "par_value": "25.00",
        "call_date": "2024-12-16", "call_date_status": None, "maturity_date": None, "is_perpetual": True,
    } | changes


def client_for(*pages: list[dict], **meta) -> httpx.Client:
    def respond(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["page"])
        return httpx.Response(200, json={
            "data": pages[page - 1],
            "meta": {
                "last_import": AS_OF, "page": page, "total_pages": len(pages),
                "total_items": sum(map(len, pages)),
            } | {name: value(page) if callable(value) else value for name, value in meta.items()},
        })

    return httpx.Client(transport=httpx.MockTransport(respond), base_url="http://pref-project.test")


def test_every_page_is_read_and_only_followed_funds_are_kept():
    client = client_for(
        [issue("GAB-K", "GAB"), issue("BAC-L", "BAC")],
        [issue("OXLCZ", "OXLC", instrument_family="Debt", security_name="Oxford Lane Capital 5.00% Notes due 1/31/2027",
               security_type="Note", call_date=None, call_date_status="none", maturity_date="2027-01-31",
               is_perpetual=False), issue("NONE-A", None)],
    )
    items, as_of = sync.read_api(client)
    rows = sync.build_rows(items, as_of, {"GAB", "OXLC"})
    assert as_of == date(2026, 12, 20)
    assert [tuple(row.values())[:9] for row in rows] == [
        ("GAB-K", "GAB", "preferred", "K", "5", "25", "2024-12-16", "perpetual", "2026-12-20"),
        ("OXLCZ", "OXLC", "note", "", "5", "25", "none", "2027-01-31", "2026-12-20"),
    ]


@pytest.mark.parametrize(("client", "message"), [
    (client_for([issue("GAB-K", "GAB")], [issue("GAB-H", "GAB")], last_import=lambda page: f"2026-12-2{page}"), "changed"),
    (client_for([issue("GAB-K", "GAB")], [issue("GAB-H", "GAB")], page=1), "changed"),
    (client_for([issue("GAB-K", "GAB")], []), "Page 2 is empty"),
    (client_for([issue("GAB-K", "GAB", listing_status="Redeemed")]), "inactive"),
    (client_for([issue("GAB-K", "GAB")], total_items=2), "Read 1 of 2"),
    (client_for([issue("GAB-K", "GAB")], last_import=None), "no publication date"),
])
def test_an_incomplete_list_is_refused(client, message):
    with pytest.raises(sync.SyncError, match=message):
        sync.read_api(client)


def item(**changes) -> dict:
    return {
        "symbol": "GAB-K", "fund": "GAB", "security_name": "Gabelli  Equity\nTrust 5.00% Series K", "family": "Preferred Equity",
        "security_type": "Preferred Stock", "rate_type": "Fix", "coupon": "5", "par": "25", "call_date": "", "maturity_date": "",
    } | changes


def test_changing_rates_and_unknown_terms_are_left_blank():
    row = sync.to_row(item(rate_type="Fix-Float"), date(2026, 9, 2))
    assert (row["coupon"], row["call_date"], row["maturity_date"]) == ("", "", "")
    assert row["security_name"] == "Gabelli Equity Trust 5.00% Series K"
    assert sync.to_row(item(coupon="5.6250"), date(2026, 9, 2))["coupon"] == "5.625"
    assert sync.to_row(item(security_type="Convertible Preferred"), date(2026, 9, 2))["kind"] == "convertible"


@pytest.mark.parametrize("changes", [{"family": "Equity"}, {"rate_type": "Step-Up"}])
def test_unknown_categories_are_refused(changes):
    with pytest.raises(sync.SyncError, match="unknown"):
        sync.to_row(item(**changes), date(2026, 9, 2))


@pytest.mark.parametrize(("items", "message"), [
    ([item(fund="BAC")], "No preferred"),
    ([item(), item()], "Repeated symbols"),
    ([item(symbol="GDV")], "also used by a fund"),
])
def test_unusable_lists_are_refused(items, message):
    with pytest.raises(sync.SyncError, match=message):
        sync.build_rows(items, date(2026, 9, 2), {"GAB", "GDV"})


def rows_for(*symbols: str, coupon: str = "5") -> list[dict]:
    return sync.build_rows([item(symbol=symbol, coupon=coupon) for symbol in symbols], date(2026, 9, 2), {"GAB"})


def test_changes_are_described_and_a_large_loss_needs_confirmation(tmp_path):
    path = tmp_path / "fund_preferreds.csv"
    assert len(sync.save(rows_for("GAB-A", "GAB-B", "GAB-C", "GAB-D"), path)) == 4
    assert sync.save(rows_for("GAB-A", "GAB-B", "GAB-C", "GAB-D"), path) == []

    before = path.read_bytes()
    with pytest.raises(sync.SyncError, match="2 of 4 securities would be removed"):
        sync.save(rows_for("GAB-A", "GAB-B"), path)
    assert path.read_bytes() == before and list(tmp_path.iterdir()) == [path]

    changes = sync.save(rows_for("GAB-A", "GAB-B", "GAB-C", coupon="5.1"), path)
    assert [line.split()[:2] for line in changes] == [
        ["removed", "GAB-D"], ["changed", "GAB-A"], ["changed", "GAB-B"], ["changed", "GAB-C"],
    ]
    assert "coupon 5 -> 5.1" in changes[1]
    assert sync.save(rows_for("GAB-A"), path, allow_removals=True)[:2] == [
        "removed  GAB-B  Gabelli Equity Trust 5.00% Series K", "removed  GAB-C  Gabelli Equity Trust 5.00% Series K",
    ]


def save_project(folder: Path, *rows: dict, names: dict[str, str] | None = None) -> Path:
    fields = (
        "cusip", "symbol", "commonstock", "listing_status", "instrument_family", "security_type", "rate_type",
        "coupon", "par", "call_date", "maturity_date",
    )
    (folder / "data").mkdir()
    with (folder / "work_enriched.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fields)
        writer.writeheader()
        writer.writerows(rows)
    with (folder / "data/security_names.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(("cusip", "symbol", "security_name"))
        writer.writerows(
            (row["cusip"], (names or {}).get(row["cusip"], row["symbol"]), "5.00% Series K Preferred") for row in rows
        )
    (folder / "data/securities_snapshot.json").write_text(
        json.dumps({"source": {"committed_at": "2026-09-02T10:00:00-04:00"}}), encoding="utf-8",
    )
    return folder


def saved(symbol: str, **changes) -> dict:
    return {
        "cusip": f"cusip-{symbol}", "symbol": symbol, "commonstock": "GAB", "listing_status": "Active",
        "instrument_family": "Preferred Equity", "security_type": "Preferred Stock", "rate_type": "Fix",
        "coupon": "5", "par": "25", "call_date": "6/30/2026", "maturity_date": "Perpetual",
    } | changes


def run(monkeypatch, folder: Path, *arguments: str) -> int:
    (folder / "cef_tickers.csv").write_text("ticker\nGAB\n", encoding="utf-8")
    monkeypatch.setattr(sync, "get_settings", lambda: SimpleNamespace(tickers_csv_path=str(folder / "cef_tickers.csv")))
    return sync.main(list(arguments))


def test_saved_files_can_be_used_instead_of_the_api(tmp_path, monkeypatch, capsys):
    project = save_project(
        tmp_path, saved("GAB-K"), saved("GAB-H", call_date="Anytime", maturity_date="1/31/2030"),
        saved("GAB-J", listing_status="Redeemed"),
    )
    assert run(monkeypatch, tmp_path, "--files", str(project)) == 0
    listed = read_preferreds(tmp_path / "fund_preferreds.csv").by_symbol
    assert {symbol: (row.call, row.maturity) for symbol, row in listed.items()} == {
        "GAB-H": ("anytime", "2030-01-31"), "GAB-K": ("2026-06-30", "perpetual"),
    }
    assert "2 preferreds and notes of 1 funds, terms as of 2026-09-02" in capsys.readouterr().out


@pytest.mark.parametrize("names", [{"cusip-GAB-K": "GAB-H"}])
def test_a_failed_update_changes_nothing(tmp_path, monkeypatch, capsys, names):
    project = save_project(tmp_path, saved("GAB-K"), names=names)
    assert run(monkeypatch, tmp_path, "--files", str(project)) == 1
    assert "Nothing was changed: The saved files disagree" in capsys.readouterr().err
    assert run(monkeypatch, tmp_path, "--files", str(tmp_path / "missing")) == 1
    assert not (tmp_path / "fund_preferreds.csv").exists()
