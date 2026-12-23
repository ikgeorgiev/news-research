"""Verify new releases from a GlobeNewswire arrival capture and report observed leads."""

import argparse
from collections import Counter, defaultdict
from html import unescape
import json
from pathlib import Path
import time
from urllib.parse import urlsplit

import httpx
from lxml import html
from lxml.etree import LxmlError

from gnw_arrival_trial import (
    LISTING,
    REQUEST_HEADERS,
    ArrivalTransport,
    PollError,
    digest,
    direct_rows,
    get_session_factory,
    get_settings,
    release_identity,
    save,
    valid_replica_url,
    words,
)
from app.financialcontent.financialcontent_gnw import read_article as mirror_article
from app.financialcontent.selection import listing_candidate_reason
from app.financialcontent.structured_body import text_of
from app.financialcontent.title_names import load_selection_context
from app.reader_archive import precise_date
from app.sources import PAGE_FETCH_CONFIGS
from app.ticker_extraction import extract_source_html_tickers
from app.ticker_scoring import verified_ticker_hits


def title_key(title):
    return tuple(words(unescape(title or "")))


def has_rss_excerpt(tokens, direct):
    hashes = set(direct.get("excerpt_hashes", ()))
    width = direct.get("excerpt_words", 0)
    return bool(
        hashes
        and 16 <= width <= 24
        and any(
            digest(tokens[i : i + width]) in hashes
            for i in range(len(tokens) - width + 1)
        )
    )


def matching_contributor(title, byline, contributors):
    author = title_key(byline)
    return (
        len(set(title_key(title))) >= 4
        and len("".join(author)) >= 4
        and "globenewswire" not in author
        and author in {title_key(c) for c in contributors}
    )


def confirm(row, direct, transport, context, contributors_for):
    url = direct["url"]
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https"
        or parsed.netloc not in {"globenewswire.com", "www.globenewswire.com"}
        or release_identity(url) != ("globenewswire", direct["wire_id"], "en")
    ):
        raise ValueError("missing official English release identity")
    if not title_key(row["title"]) or title_key(row["title"]) != title_key(
        direct["title"]
    ):
        raise ValueError("headline mismatch")
    # Capture produces these links from the scoped listing. Validate again
    # before doing any network I/O when reopening a saved capture.
    if not valid_replica_url(row["url"]):
        raise ValueError("unexpected FinancialContent article URL")
    _, _, _, content = transport.fetch(row["url"])
    published, body, byline = mirror_article(content, row)
    official_time = precise_date(direct["published_utc"])
    if not official_time or official_time.replace(
        second=0, microsecond=0
    ) != published.replace(second=0, microsecond=0):
        raise ValueError("publication minutes differ or are missing")
    tokens = words(text_of(body))
    if has_rss_excerpt(tokens, direct):
        method = "matching RSS excerpt"
    elif matching_contributor(row["title"], byline, contributors_for(direct)):
        method = "matching named RSS contributor and article byline"
    else:
        raise ValueError(
            "headline and publication match, independent corroboration unavailable"
        )
    hits = extract_source_html_tickers(
        row["title"],
        "",
        row["url"],
        LISTING,
        context.known_symbols,
        html.tostring(body, encoding="unicode"),
        PAGE_FETCH_CONFIGS["globenewswire"],
        symbol_keywords=context.symbol_keywords,
    )
    return {
        "published_utc": published.isoformat(),
        "evidence": method,
        "issuer_byline": byline,
        "cef_tickers": sorted(verified_ticker_hits("globenewswire", hits)),
    }


def rss_contributors(direct, feeds, transport, metadata):
    if "contributors" in direct:
        return direct["contributors"]
    # Older captures kept the RSS excerpt but omitted its dc:contributor.
    # An additional read can supply identity evidence, never arrival times.
    url = feeds[direct["first_route"]]["url"]
    p = urlsplit(url)
    if (
        p.scheme != "https"
        or p.netloc != "www.globenewswire.com"
        or not p.path.lower().startswith("/rssfeed/")
    ):
        return []
    loaded, items = metadata.get(url, (0, {}))
    if direct["wire_id"] not in items and (
        not loaded or time.monotonic() - loaded >= 60
    ):
        _, _, _, content = transport.fetch(
            url, headers=REQUEST_HEADERS, rss="/organization/" not in url
        )
        items.update(direct_rows(content))
        metadata[url] = time.monotonic(), items
    item = items.get(direct["wire_id"], {})
    if (
        title_key(item.get("title")) == title_key(direct["title"])
        and item.get("published_utc") == direct["published_utc"]
    ):
        return item.get("contributors", [])
    return []


def successful(poll):
    return poll.get("http") in (200, 304) and not poll.get("error")


def outcome(feeds, mirror, native, interval):
    a, b = mirror["first_poll"], native["first_poll"]
    first, last = sorted((a, b))
    for feed in feeds.values():
        good = {
            p["number"]: precise_date(p["at_utc"])
            for p in feed["polls"]
            if successful(p)
        }
        if not all(n in good for n in range(first - 1, last + 1)):
            return "incomplete_polling"
        if any(
            (good[n] - good[n - 1]).total_seconds() > interval + 30
            for n in range(first, last + 1)
        ):
            return "incomplete_polling"
    if a == b:
        return "same_poll"
    return "financialcontent_first" if a < b else "direct_first"


def summarize(capture, verify, context):
    feeds = capture["feeds"]
    mirror = feeds["financialcontent"]
    baseline = {}
    coverage = {}
    for name, feed in feeds.items():
        polls = feed["polls"]
        initial = next(
            (p for p in polls if p.get("http") == 200 and successful(p)), None
        )
        if initial:
            baseline[name] = precise_date(initial["at_utc"])
        coverage[name] = {
            "url": feed["url"],
            "successful_polls": sum(map(successful, polls)),
            "errors": dict(Counter(p["error"] for p in polls if p.get("error"))),
            "baseline_items": sum(r["baseline"] for r in feed["items"].values()),
            "new_items": sum(not r["baseline"] for r in feed["items"].values()),
        }

    by_id = {}
    baseline_ids = set()
    for name, feed in feeds.items():
        if name == "financialcontent":
            continue
        for wire_id, item in feed["items"].items():
            if item["baseline"]:
                baseline_ids.add(wire_id)
            if (
                wire_id not in by_id
                or item["first_seen_utc"] < by_id[wire_id]["first_seen_utc"]
            ):
                by_id[wire_id] = dict(item, first_route=name)
    direct_titles, mirror_titles = defaultdict(list), defaultdict(list)
    for direct in by_id.values():
        direct_titles[title_key(direct["title"])].append(direct)
    for item in mirror["items"].values():
        mirror_titles[title_key(item["title"])].append(item)

    confirmed, excluded, only_mirror, only_direct = [], [], [], []
    for key in sorted(mirror_titles.keys() | direct_titles.keys()):
        replica, direct = mirror_titles.get(key, []), direct_titles.get(key, [])
        if not any(not i["baseline"] for i in replica) and not any(
            i["wire_id"] not in baseline_ids for i in direct
        ):
            continue
        if not replica or not direct:
            for item in replica or direct:
                if item["baseline"] or item.get("wire_id") in baseline_ids:
                    continue
                (only_mirror if replica else only_direct).append(
                    {
                        "title": item["title"],
                        "url": item["url"],
                        "first_seen_utc": item["first_seen_utc"],
                        "possible_cef_by_headline": bool(
                            listing_candidate_reason(item, context)
                        ),
                    }
                )
            continue
        row, native = replica[0], direct[0]
        info = {
            "title": row["title"],
            "financialcontent_url": row["url"],
            "direct_url": native["url"],
        }
        if len(replica) != 1 or len(direct) != 1 or not key:
            excluded.append(dict(info, reason="ambiguous headline"))
            continue
        if (
            row["baseline"]
            or native["wire_id"] in baseline_ids
            or len(baseline) != len(feeds)
        ):
            excluded.append(
                dict(
                    info, reason="baseline on at least one route or incomplete baseline"
                )
            )
            continue
        try:
            proof = verify(row, native)
        except (ValueError, httpx.HTTPError, LxmlError) as exc:
            excluded.append(
                dict(
                    info,
                    reason=str(exc)
                    if isinstance(exc, ValueError)
                    else type(exc).__name__,
                )
            )
            continue
        if precise_date(proof["published_utc"]) < max(baseline.values()):
            excluded.append(dict(info, reason="published before observation window"))
            continue
        delta = (
            precise_date(native["first_seen_utc"]) - precise_date(row["first_seen_utc"])
        ).total_seconds()
        confirmed.append(
            dict(
                info,
                **proof,
                wire_id=native["wire_id"],
                financialcontent_first_seen_utc=row["first_seen_utc"],
                direct_first_seen_utc=native["first_seen_utc"],
                financialcontent_poll=row["first_poll"],
                direct_poll=native["first_poll"],
                direct_route=native["first_route"],
                direct_minus_financialcontent_seconds=round(delta, 3),
                result=outcome(feeds, row, native, capture["interval_seconds"]),
            )
        )
    confirmed.sort(key=lambda i: i["financialcontent_first_seen_utc"])
    return {
        "started_utc": capture["started_utc"],
        "last_observation_utc": capture["updated_utc"],
        "completed_polls": capture["completed_polls"],
        "planned_polls": capture["planned_polls"],
        "interval_seconds": capture["interval_seconds"],
        "active_cef_tickers": len(context.known_symbols),
        "coverage": coverage,
        "all_matched_results": dict(Counter(i["result"] for i in confirmed)),
        "cef_matched_results": dict(
            Counter(i["result"] for i in confirmed if i["cef_tickers"])
        ),
        "confirmed_pairs": confirmed,
        "excluded_pairs": excluded,
        "new_financialcontent_only": only_mirror,
        "new_direct_only": only_direct,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument(
        "--follow",
        action="store_true",
        help="Update the report through the final scheduled poll",
    )
    args = parser.parse_args()
    path = args.capture.with_name(args.capture.stem + "-results.json")
    factory = get_session_factory()
    with factory() as db:
        context = load_selection_context(db)
    if not context.known_symbols:
        raise SystemExit("No active CEF tickers in the project registry")
    cache, metadata = {}, {}
    last = 0
    with httpx.Client(
        timeout=10, headers={"User-Agent": "cef-news/1.0 (local research reader)"}
    ) as client:
        transport = ArrivalTransport(client, get_settings().financialcontent_state_path)

        def verify(row, direct):
            key = row["url"], direct["wire_id"]
            if key not in cache:
                try:
                    cache[key] = confirm(
                        row,
                        direct,
                        transport,
                        context,
                        lambda item: rss_contributors(
                            item, capture["feeds"], transport, metadata
                        ),
                    )
                except PollError:
                    raise
                except (ValueError, LxmlError) as exc:
                    cache[key] = str(exc)
            if isinstance(cache[key], str):
                raise ValueError(cache[key])
            return cache[key]

        while True:
            capture = json.loads(args.capture.read_bytes())
            n = capture["completed_polls"]
            if n != last:
                report = summarize(capture, verify, context)
                save(path, report)
                print(
                    f"{n} polls, {len(report['confirmed_pairs'])} verified pairs. {path}",
                    flush=True,
                )
                last = n
            if not args.follow or n >= capture["planned_polls"]:
                break
            age = time.time() - precise_date(capture["updated_utc"]).timestamp()
            if age > max(180, 3 * capture["interval_seconds"]):
                raise SystemExit("Capture stopped updating before the final poll")
            time.sleep(min(15, capture["interval_seconds"]))


if __name__ == "__main__":
    main()
