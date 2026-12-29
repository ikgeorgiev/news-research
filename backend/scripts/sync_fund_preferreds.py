"""Update data/fund_preferreds.csv from pref-project's list of active preferreds.

Reads the running pref-project API, or its saved files with --files. Only issues of
funds in data/cef_tickers.csv are kept. The file is written only when the whole list
was read and is valid, so an interrupted read cannot remove securities.
"""
from __future__ import annotations

import argparse
import csv
from datetime import date, datetime
import io
import json
from pathlib import Path
import re
import sys
from typing import Any

import httpx

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.config import get_settings  # noqa: E402
from app.preferreds import COLUMNS, FILE_NAME, parse_preferred, read_preferreds  # noqa: E402

PREF_PROJECT_API = "http://127.0.0.1:8002"
SERIES_IN_NAME = re.compile(r"\bSer(?:ies)?\.?\s+([A-Z]|20\d\d)\b")
# A rate that can change would be shown as if it were fixed, so its coupon stays blank.
CHANGING_RATES = {"Fix-Float", "Fix-Reset", "Float", "Index-Linked"}
MAX_REMOVED_SHARE = 0.25


class SyncError(ValueError):
    pass


def read_api(client: httpx.Client) -> tuple[list[dict[str, Any]], date]:
    """Read every page of one published list."""
    rows: list[dict[str, Any]] = []
    first: tuple | None = None
    page = 1
    while True:
        response = client.get("/api/v1/preferreds", params={
            "listing_status": "Active", "sort_by": "ticker", "page": page, "per_page": 1000,
        })
        response.raise_for_status()
        payload = response.json()
        meta, batch = payload["meta"], payload["data"]
        version = (meta["last_import"], meta["total_items"], meta["total_pages"])
        first = first or version
        if version != first or meta["page"] != page:
            raise SyncError("The list changed while it was being read. Run this again.")
        if not batch or any(row["listing_status"] != "Active" for row in batch):
            raise SyncError(f"Page {page} is empty or includes inactive securities")
        rows += batch
        if page >= meta["total_pages"]:
            break
        page += 1
    if len(rows) != meta["total_items"]:
        raise SyncError(f"Read {len(rows)} of {meta['total_items']} securities")
    if not meta["last_import"]:
        raise SyncError("The list has no publication date")
    return [
        {
            "symbol": row["ticker"],
            "fund": row["common_stock_ticker"],
            "security_name": row["security_name"],
            "family": row["instrument_family"],
            "security_type": row["security_type"],
            "rate_type": row["rate_type"],
            "coupon": row["coupon_rate"],
            "par": row["par_value"],
            "call_date": row["call_date"] or row["call_date_status"],
            "maturity_date": "perpetual" if row["is_perpetual"] else row["maturity_date"],
        }
        for row in rows
    ], datetime.fromisoformat(meta["last_import"]).date()


def _saved_date(value: str) -> str:
    """The saved list uses 6/30/2026, Perpetual, Anytime, None, or blank for unknown."""
    value = value.strip()
    return datetime.strptime(value, "%m/%d/%Y").date().isoformat() if "/" in value else value.lower()


def read_files(project: Path) -> tuple[list[dict[str, Any]], date]:
    with (project / "data/security_names.csv").open(encoding="utf-8-sig", newline="") as handle:
        names = {row["cusip"].strip().upper(): row for row in csv.DictReader(handle)}
    rows = []
    with (project / "work_enriched.csv").open(encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            if row["listing_status"] != "Active":
                continue
            name = names[row["cusip"].strip().upper()]
            if name["symbol"] != row["symbol"]:
                raise SyncError(f"The saved files disagree about the CUSIP of {row['symbol']}")
            rows.append({
                "symbol": row["symbol"],
                "fund": row["commonstock"],
                "security_name": name["security_name"],
                "family": row["instrument_family"],
                "security_type": row["security_type"],
                "rate_type": row["rate_type"],
                "coupon": row["coupon"],
                "par": row["par"],
                "call_date": _saved_date(row["call_date"]),
                "maturity_date": _saved_date(row["maturity_date"]),
            })
    snapshot = json.loads((project / "data/securities_snapshot.json").read_text(encoding="utf-8"))
    return rows, datetime.fromisoformat(snapshot["source"]["committed_at"]).date()


def _number(value: Any) -> str:
    text = str(value if value is not None else "").strip()
    return f"{float(text):.4f}".rstrip("0").rstrip(".") if text else ""


def to_row(item: dict[str, Any], as_of: date) -> dict[str, str]:
    if item["family"] == "Debt":
        kind = "note"
    elif "Preferred" in item["family"]:
        kind = "convertible" if "Convertible" in item["security_type"] else "preferred"
    else:
        raise SyncError(f"{item['symbol']}: unknown security family {item['family']!r}")
    if item["rate_type"] != "Fix" and item["rate_type"] not in CHANGING_RATES:
        raise SyncError(f"{item['symbol']}: unknown rate type {item['rate_type']!r}")
    name = " ".join((item["security_name"] or "").split())
    series = SERIES_IN_NAME.search(name)
    return {
        "symbol": item["symbol"].strip().upper(),
        "fund": item["fund"].strip().upper(),
        "kind": kind,
        "series": series[1] if series else "",
        "coupon": _number(item["coupon"]) if item["rate_type"] == "Fix" else "",
        "par": _number(item["par"]),
        "call_date": item["call_date"] or "",
        "maturity_date": item["maturity_date"] or "",
        "terms_as_of": as_of.isoformat(),
        "security_name": name,
    }


def build_rows(items: list[dict[str, Any]], as_of: date, fund_symbols: set[str]) -> list[dict[str, str]]:
    rows = [to_row(item, as_of) for item in items if (item["fund"] or "").strip().upper() in fund_symbols]
    if not rows:
        raise SyncError("No preferred of a followed fund was found")
    symbols = [row["symbol"] for row in rows]
    if clash := {symbol for symbol in symbols if symbol in fund_symbols or symbols.count(symbol) > 1}:
        raise SyncError(f"Repeated symbols, or also used by a fund: {', '.join(sorted(clash))}")
    for row in rows:
        parse_preferred(row)
    return sorted(rows, key=lambda row: (row["fund"], row["symbol"]))


def describe_changes(old: dict[str, dict[str, str]], new: dict[str, dict[str, str]]) -> list[str]:
    lines = [f"added    {symbol}  {new[symbol]['security_name']}" for symbol in sorted(new.keys() - old.keys())]
    lines += [f"removed  {symbol}  {old[symbol]['security_name']}" for symbol in sorted(old.keys() - new.keys())]
    for symbol in sorted(new.keys() & old.keys()):
        changed = [
            f"{name} {old[symbol][name] or 'blank'} -> {new[symbol][name] or 'blank'}"
            for name in COLUMNS
            if name != "terms_as_of" and old[symbol][name] != new[symbol][name]
        ]
        if changed:
            lines.append(f"changed  {symbol}  {'; '.join(changed)}")
    return lines


def _read_rows(path: Path) -> dict[str, dict[str, str]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return {row["symbol"]: row for row in csv.DictReader(handle)}


def save(rows: list[dict[str, str]], path: Path, *, allow_removals: bool = False) -> list[str]:
    old = _read_rows(path) if path.exists() else {}
    new = {row["symbol"]: row for row in rows}
    removed = len(old.keys() - new.keys())
    if removed > len(old) * MAX_REMOVED_SHARE and not allow_removals:
        raise SyncError(f"{removed} of {len(old)} securities would be removed. Use --allow-removals if that is right.")
    output = io.StringIO()
    writer = csv.DictWriter(output, COLUMNS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    draft = path.with_name(path.name + ".tmp")
    try:
        draft.write_text(output.getvalue(), encoding="utf-8", newline="\n")
        read_preferreds(draft)
        draft.replace(path)
    finally:
        draft.unlink(missing_ok=True)
    return describe_changes(old, new)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--api", default=PREF_PROJECT_API, help="pref-project API address (default: %(default)s)")
    source.add_argument("--files", type=Path, metavar="FOLDER", help="read the saved files of a pref-project folder")
    parser.add_argument("--allow-removals", action="store_true", help="accept a list that lost more than a quarter")
    args = parser.parse_args(argv)

    funds_path = Path(get_settings().tickers_csv_path)
    with funds_path.open(encoding="utf-8-sig", newline="") as handle:
        fund_symbols = {row["ticker"].strip().upper() for row in csv.DictReader(handle)}
    try:
        if args.files:
            items, as_of = read_files(args.files)
        else:
            with httpx.Client(base_url=args.api, timeout=30) as client:
                items, as_of = read_api(client)
        rows = build_rows(items, as_of, fund_symbols)
        changes = save(rows, funds_path.with_name(FILE_NAME), allow_removals=args.allow_removals)
    except (OSError, KeyError, ValueError, httpx.HTTPError) as error:
        print(f"Nothing was changed: {error or type(error).__name__}", file=sys.stderr)
        return 1
    print(f"{len(rows)} preferreds and notes of {len({row['fund'] for row in rows})} funds, terms as of {as_of}")
    print("\n".join(changes) or "No changes")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
