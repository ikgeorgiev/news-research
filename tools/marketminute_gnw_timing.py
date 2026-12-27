"""Compare the live MarketMinute worker's first sightings with an existing GlobeNewswire trial."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time

import httpx
from lxml.etree import LxmlError

from gnw_arrival_trial import (
    ArrivalTransport,
    get_session_factory,
    get_settings,
    save,
    utc,
    valid_replica_url,
)
from gnw_arrival_report import has_rss_excerpt, mirror_article, successful
from app.financialcontent import (
    globenewswire as gnw,
    marketminute as mm,
    marketminute_gnw,
)
from app.financialcontent.listings import GNW_ROUTE as FC_GNW_ROUTE
from app.financialcontent.store import Store
from app.financialcontent.structured_body import text_of
from app.financialcontent.title_names import load_selection_context
from app.reader_archive import precise_date
from app.release_matching import release_identity


def snapshot(path, capture):
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    ) as db:
        db.row_factory = sqlite3.Row
        gate = Store._gate(db, time.time())
        initial = db.execute(
            "SELECT MIN(first_seen) FROM fc_seen WHERE route=? AND initial=1",
            (mm.GNW_ROUTE,),
        ).fetchone()[0]
        if initial is None:
            return None, [], gate
        start = max(initial, precise_date(capture["started_utc"]).timestamp())
        end = precise_date(capture["updated_utc"]).timestamp()
        rows = db.execute(
            "SELECT s.title,s.url,s.first_seen,s.initial,e.issuer,e.excerpt,e.last_absent,c.entry "
            "FROM fc_seen s JOIN mm_gnw_listing e ON e.url=s.url LEFT JOIN fc_candidate c ON c.url=s.url "
            "WHERE s.route=? AND s.first_seen BETWEEN ? AND ? ORDER BY s.first_seen",
            (mm.GNW_ROUTE, start - 86400, end),
        )
        return start, [dict(r) for r in rows], gate


def direct_previous(capture, number):
    before = []
    for name, feed in capture["feeds"].items():
        if name == "financialcontent":
            continue
        prior = next(
            (p for p in reversed(feed["polls"]) if p["number"] == number - 1), None
        )
        if not prior or not successful(prior):
            return None
        before.append(precise_date(prior["at_utc"]).timestamp())
    return min(before) if before else None


def observed_order(
    first,
    previous,
    peer_first,
    peer_previous,
    interval,
    *,
    labels=("marketminute_first", "direct_first"),
):
    if (
        previous is None
        or peer_previous is None
        or first - previous > 2 * interval + 10
        or peer_first - peer_previous > 2 * interval + 10
    ):
        return "incomplete_polling"
    if first < peer_previous:
        return labels[0]
    if peer_first < previous:
        return labels[1]
    return "overlapping_poll_windows"


def market_evidence(row, transport, context, gate, bodies):
    if row["url"] not in bodies:
        saved = json.loads(row["entry"]) if row["entry"] else {}
        if "_gnw_evidence" in saved:
            bodies[row["url"]] = saved
        else:
            if gate:
                raise ValueError("MarketMinute host on hold")
            if mm.article_url(row["url"], mm.GNW_ROUTE) != row["url"]:
                raise ValueError("unexpected MarketMinute URL")
            _, _, _, body = transport.fetch(row["url"])
            bodies[row["url"]] = marketminute_gnw.prepare(body, row, context)
    return bodies[row["url"]]


def verify(row, native, read_market):
    if release_identity(native["url"]) != ("globenewswire", native["wire_id"], "en"):
        raise ValueError("unrecognized official release URL")
    saved = json.loads(row["entry"]) if row["entry"] else {}
    official_time = precise_date(native.get("published_utc"))
    if saved.get("id") == "gnw:" + native["wire_id"] + ":en" and saved.get(
        "_gnw_confirmation"
    ):
        entry, proof = saved, saved["_gnw_confirmation"]
    else:
        entry = read_market(row)
        evidence = entry["_gnw_evidence"]
        proof = gnw.independent_evidence(entry, native.get("contributors") or [], "")
        if not proof and any(
            has_rss_excerpt(gnw.tokens(evidence[k]), native)
            for k in ("excerpt", "lead")
        ):
            proof = "RSS excerpt"
        if not proof:
            raise ValueError("independent release evidence missing")
    published = precise_date(entry["published"])
    if (
        not official_time
        or not published
        or published.replace(second=0, microsecond=0)
        != official_time.replace(second=0, microsecond=0)
    ):
        raise ValueError("publication minutes differ")
    return {
        "published_utc": entry["published"],
        "evidence": proof,
        "cef_tickers": sorted(entry["_page_ticker_hits"]),
    }


def mirror_proof(row, replica, read_market, transport):
    entry = read_market(row)
    if not valid_replica_url(replica["url"]):
        raise ValueError("unexpected FinancialContent URL")
    _, _, _, data = transport.fetch(replica["url"])
    published, body, byline = mirror_article(data, replica)
    evidence = entry["_gnw_evidence"]
    named_issuer = gnw.tokens(evidence["issuer"])
    if (
        published != precise_date(entry["published"])
        or not named_issuer
        or "globenewswire" in named_issuer
        or named_issuer != gnw.tokens(byline)
        or not gnw.matching_body_leads(evidence["lead"], text_of(body), row["title"])
    ):
        raise ValueError(
            "issuer, publication time or release text differs between mirrors"
        )
    return {
        "published_utc": entry["published"],
        "issuer": evidence["issuer"],
        "cef_tickers": sorted(entry["_page_ticker_hits"]),
    }


def compare_financialcontent(capture, start, rows, check):
    feed = capture["feeds"]["financialcontent"]
    titles = defaultdict(list)
    for item in feed["items"].values():
        titles[gnw.normalized(item["title"])].append(item)
    counts = Counter(gnw.normalized(r["title"]) for r in rows)
    negatives = {
        p["number"]: precise_date(p["at_utc"]).timestamp()
        for p in feed["polls"]
        if successful(p)
    }
    confirmed, excluded = [], []
    for row in rows:
        key = gnw.normalized(row["title"])
        peers = titles.get(key, [])
        if row["initial"] or row["first_seen"] < start or not peers:
            continue
        if len(peers) != 1 or counts[key] != 1:
            excluded.append({"url": row["url"], "reason": "ambiguous headline"})
            continue
        replica = peers[0]
        fc_time = precise_date(replica["first_seen_utc"]).timestamp()
        if replica["baseline"] or fc_time < start:
            continue
        try:
            proof = check(row, replica)
        except (ValueError, httpx.HTTPError, LxmlError) as exc:
            excluded.append(
                {
                    "url": row["url"],
                    "reason": str(exc)
                    if isinstance(exc, ValueError)
                    else type(exc).__name__,
                }
            )
            continue
        if precise_date(proof["published_utc"]).timestamp() < start:
            continue
        previous = negatives.get(replica["first_poll"] - 1)
        order = observed_order(
            row["first_seen"],
            row["last_absent"],
            fc_time,
            previous,
            capture["interval_seconds"],
        )
        confirmed.append(
            dict(
                proof,
                title=row["title"],
                marketminute_url=row["url"],
                financialcontent_url=replica["url"],
                marketminute_first_seen_utc=utc(row["first_seen"]),
                marketminute_last_absent_utc=utc(row["last_absent"])
                if row["last_absent"] is not None
                else None,
                financialcontent_first_seen_utc=replica["first_seen_utc"],
                financialcontent_minus_marketminute_seconds=round(
                    fc_time - row["first_seen"], 3
                ),
                result="financialcontent_first" if order == "direct_first" else order,
            )
        )
    return {
        "verified_pairs": confirmed,
        "unconfirmed": excluded,
        "all_results": dict(Counter(p["result"] for p in confirmed)),
        "cef_results": dict(
            Counter(p["result"] for p in confirmed if p["cef_tickers"])
        ),
    }


def summarize(capture, start, rows, fc, check):
    native, mirrors = defaultdict(dict), defaultdict(list)
    baseline_ids = set()
    for name, feed in capture["feeds"].items():
        if name == "financialcontent":
            continue
        for wire, item in feed["items"].items():
            titles = native[gnw.normalized(item["title"])]
            if item["baseline"]:
                baseline_ids.add(wire)
            if (
                wire not in titles
                or item["first_seen_utc"] < titles[wire]["first_seen_utc"]
            ):
                titles[wire] = item
    for row in rows:
        mirrors[gnw.normalized(row["title"])].append(row)
    confirmed, excluded = [], []
    fresh = [r for r in rows if not r["initial"] and r["first_seen"] >= start]
    for row in fresh:
        title = gnw.normalized(row["title"])
        candidates = native.get(title)
        if not candidates:
            continue
        if len(candidates) != 1 or len(mirrors[title]) != 1:
            excluded.append({"url": row["url"], "reason": "ambiguous headline"})
            continue
        item = next(iter(candidates.values()))
        direct_first = precise_date(item["first_seen_utc"]).timestamp()
        if item["wire_id"] in baseline_ids or direct_first < start:
            continue
        try:
            proof = check(row, item)
        except (ValueError, httpx.HTTPError, LxmlError) as exc:
            excluded.append(
                {
                    "url": row["url"],
                    "reason": str(exc)
                    if isinstance(exc, ValueError)
                    else type(exc).__name__,
                }
            )
            continue
        if precise_date(proof["published_utc"]).timestamp() < start:
            continue
        seen = row["first_seen"]
        prior = direct_previous(capture, item["first_poll"])
        pair = dict(
            proof,
            title=row["title"],
            wire_id=item["wire_id"],
            marketminute_url=row["url"],
            direct_url=item["url"],
            marketminute_first_seen_utc=utc(seen),
            direct_first_seen_utc=item["first_seen_utc"],
            marketminute_last_absent_utc=utc(row["last_absent"])
            if row["last_absent"]
            else None,
            direct_last_absent_utc=utc(prior) if prior else None,
            direct_minus_marketminute_seconds=round(direct_first - seen, 3),
            result=observed_order(
                seen,
                row["last_absent"],
                direct_first,
                prior,
                capture["interval_seconds"],
            ),
        )
        if item["wire_id"] in fc:
            fc_seen = fc[item["wire_id"]]["financialcontent_first_seen_utc"]
            pair.update(
                financialcontent_first_seen_utc=fc_seen,
                financialcontent_minus_marketminute_seconds=round(
                    precise_date(fc_seen).timestamp() - seen, 3
                ),
            )
        confirmed.append(pair)
    return {
        "comparison_started_utc": utc(start),
        "last_reference_poll_utc": capture["updated_utc"],
        "reference_poll": capture["completed_polls"],
        "planned_reference_polls": capture["planned_polls"],
        "interval_seconds": capture["interval_seconds"],
        "marketminute_listing": mm.GNW_LISTING,
        "new_marketminute_headlines": len(fresh),
        "verified_pairs": confirmed,
        "unconfirmed": excluded,
        "all_results": dict(Counter(p["result"] for p in confirmed)),
        "cef_results": dict(
            Counter(p["result"] for p in confirmed if p["cef_tickers"])
        ),
    }


def compare_live_financialcontent(path, capture, mirror_pairs, direct_pairs):
    results = {
        "baseline_at_utc": None,
        "new_headlines": 0,
        "verified_pairs": [],
        "cef_results": {},
    }
    if not path.is_file():
        return results
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    ) as db:
        marker = db.execute(
            "SELECT value FROM fc_meta WHERE key='gnw_live_started'"
        ).fetchone()
        if not marker:
            return results
        start = float(marker[0])
        end = precise_date(capture["updated_utc"]).timestamp()
        rows = db.execute(
            "SELECT s.url,s.first_seen,o.last_absent FROM fc_gnw_observation o JOIN fc_seen s ON s.url=o.url "
            "WHERE s.route=? AND s.initial=0 AND s.first_seen BETWEEN ? AND ?",
            (
                FC_GNW_ROUTE,
                max(start, precise_date(capture["started_utc"]).timestamp()),
                end,
            ),
        )
        sightings = {url: (seen, absent) for url, seen, absent in rows}
    results.update(baseline_at_utc=utc(start), new_headlines=len(sightings))
    for peer, pairs in (("marketminute", mirror_pairs), ("direct", direct_pairs)):
        cef = Counter()
        for pair in pairs:
            url = pair["financialcontent_url"]
            peer_utc = pair[peer + "_first_seen_utc"]
            peer_seen = precise_date(peer_utc).timestamp()
            if (
                url not in sightings
                or min(peer_seen, precise_date(pair["published_utc"]).timestamp())
                < start
            ):
                continue
            seen, absent = sightings[url]
            if peer == "direct":
                peer_absent = direct_previous(capture, pair["direct_poll"])
            else:
                prior = precise_date(pair["marketminute_last_absent_utc"])
                peer_absent = prior.timestamp() if prior else None
            order = observed_order(
                seen,
                absent,
                peer_seen,
                peer_absent,
                capture["interval_seconds"],
                labels=("financialcontent_first", peer + "_first"),
            )
            results["verified_pairs"].append(
                {
                    "peer": peer,
                    "title": pair["title"],
                    "cef_tickers": pair["cef_tickers"],
                    "financialcontent_url": url,
                    "peer_url": pair[peer + "_url"],
                    "financialcontent_first_seen_utc": utc(seen),
                    "financialcontent_last_absent_utc": utc(absent)
                    if absent is not None
                    else None,
                    "peer_first_seen_utc": peer_utc,
                    "peer_last_absent_utc": utc(peer_absent)
                    if peer_absent is not None
                    else None,
                    "peer_minus_financialcontent_seconds": round(peer_seen - seen, 3),
                    "result": order,
                }
            )
            if pair["cef_tickers"]:
                cef[order] += 1
        results["cef_results"][peer] = dict(cef)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", type=Path)
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args()
    path = args.reference.with_name(args.reference.stem + "-marketminute-results.json")
    fc_path = args.reference.with_name(args.reference.stem + "-results.json")
    state = Path(get_settings().marketminute_state_path)
    with get_session_factory()() as db:
        context = load_selection_context(db)
    cache, bodies, mirror_cache = {}, {}, {}
    last = None
    with httpx.Client(
        timeout=10, headers={"User-Agent": "cef-news/1.0 (local research reader)"}
    ) as client:
        transport = ArrivalTransport(client, get_settings().financialcontent_state_path)
        while True:
            capture = json.loads(args.reference.read_bytes())
            n = capture["completed_polls"]
            fc_summary = json.loads(fc_path.read_bytes()) if fc_path.exists() else {}
            fc = {p["wire_id"]: p for p in fc_summary.get("confirmed_pairs", [])}
            revision = (n, fc_summary.get("completed_polls"))
            if last != revision:
                start, rows, gate = snapshot(state, capture)
                if start is not None:

                    def read_market(row, gate=gate):
                        return market_evidence(row, transport, context, gate, bodies)

                    def check(row, item):
                        key = row["url"], item["wire_id"]
                        if key not in cache:
                            cache[key] = verify(row, item, read_market)
                        return cache[key]

                    def check_mirrors(row, replica):
                        key = row["url"], replica["url"]
                        if key not in mirror_cache:
                            mirror_cache[key] = mirror_proof(
                                row, replica, read_market, transport
                            )
                        return mirror_cache[key]

                    report = summarize(capture, start, rows, fc, check)
                    report["financialcontent_comparison"] = compare_financialcontent(
                        capture, start, rows, check_mirrors
                    )
                    report["financialcontent_live"] = compare_live_financialcontent(
                        Path(get_settings().financialcontent_state_path),
                        capture,
                        report["financialcontent_comparison"]["verified_pairs"],
                        fc.values(),
                    )
                    save(path, report)
                    last = revision
                    print(
                        f"Reference poll {n}, {len(report['verified_pairs'])} verified pairs",
                        flush=True,
                    )
            if not args.follow or (
                n >= capture["planned_polls"]
                and fc_summary.get("completed_polls", 0) >= n
            ):
                break
            if time.time() - precise_date(capture["updated_utc"]).timestamp() > max(
                180, 3 * capture["interval_seconds"]
            ):
                raise SystemExit("Reference trial stopped updating")
            time.sleep(10)


if __name__ == "__main__":
    main()
