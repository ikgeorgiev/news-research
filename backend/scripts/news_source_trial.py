"""Measure first sightings of CEF releases alongside the project's configured RSS feeds."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import statistics
import time
from urllib.parse import urlsplit

from dotenv import dotenv_values
import httpx
from lxml.etree import LxmlError

from app.config import ROOT_ENV_FILE, get_settings
from app.constants import TITLE_DEDUP_WINDOW_HOURS
from app.database import get_session_factory
from app.feed_runtime import REQUEST_HEADERS
from app.page_access import retry_deadline
from app.release_matching import WireIdentity
from app.utils import normalize_title
from scripts.news_trial_sources import (
    API,
    Item,
    Route,
    api_body_identity,
    api_items,
    api_query,
    build_routes,
    market_article,
    market_listing,
    rss_items,
)


def utc(stamp: float) -> str:
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat(timespec="milliseconds")


class PollError(ValueError):
    pass


class Transport:
    def __init__(self, client: httpx.Client, key: str | None):
        self.client = client
        self.key = key
        self.holds: dict[str, float] = {}

    def fetch(self, url, *, headers=None, query=None, rss=False):
        host = urlsplit(url).netloc
        if max(self.holds.get(host, 0), self.holds.get(url, 0)) > time.time():
            raise PollError("publisher_hold")
        headers = dict(headers or {})
        if url.startswith(API + "/"):
            headers["Authorization"] = f"privateKey {self.key}"
        started = time.monotonic()
        with self.client.stream(
            "POST" if query is not None else "GET",
            url,
            headers=headers,
            json=query,
            follow_redirects=rss,
        ) as response:
            status = response.status_code
            if status in (401, 403):
                self.holds[host] = math.inf
            elif status in (404, 410):
                self.holds[url] = math.inf
            elif status == 429 or (status >= 400 and "retry-after" in response.headers):
                self.holds[host] = retry_deadline(
                    response.headers.get("retry-after"), datetime.now(timezone.utc)
                ).timestamp()
            if status not in (200, 304):
                raise PollError(f"HTTP {status}")
            content = bytearray()
            for chunk in response.iter_bytes():
                content.extend(chunk)
                if len(content) > 4 * 1024 * 1024 or time.monotonic() - started > 15:
                    raise PollError("response_exceeded_limit")
            return time.time(), status, response.headers, bytes(content)


@dataclass
class Sighting:
    item: Item
    route: str
    received: float
    baseline: bool
    wire: WireIdentity | None
    tickers: tuple[str, ...] = ()
    resolution: str = ""
    published: float | None = None


@dataclass
class Feed:
    route: Route
    validators: dict = field(default_factory=dict)
    polls: int = 0
    successes: int = 0
    last_count: int = 0
    baseline_at: float | None = None
    last_success_at: float | None = None
    errors: Counter = field(default_factory=Counter)
    sightings: dict[str, Sighting] = field(default_factory=dict)

    def poll(self, transport: Transport, context, candidate: str):
        self.polls += 1
        route = self.route
        rss = route.source != candidate
        headers = {**(REQUEST_HEADERS if rss else {}), **self.validators}
        try:
            received, status, response_headers, content = transport.fetch(
                route.url,
                headers=headers,
                query=api_query(route) if route.source == "newsrpm" else None,
                rss=rss,
            )
            if status == 304:
                if self.baseline_at is None:
                    raise PollError("304_before_baseline")
            else:
                if rss:
                    count, items = rss_items(content, route.source)
                elif route.source == "marketminute":
                    count, items = market_listing(content, context)
                else:
                    count, items = api_items(json.loads(content))
                for item in items:
                    seen = self.sightings.get(item.key)
                    if seen is None:
                        self.sightings[item.key] = Sighting(
                            item,
                            route.name,
                            received,
                            self.baseline_at is None,
                            item.wire,
                            published=item.published,
                        )
                    elif seen.wire is None and item.wire is not None:
                        seen.wire = item.wire
                self.last_count = count
                self.validators = {
                    conditional: response_headers[name]
                    for name, conditional in (("etag", "If-None-Match"), ("last-modified", "If-Modified-Since"))
                    if name in response_headers and route.source != "newsrpm"
                }
                if self.baseline_at is None:
                    self.baseline_at = received
            self.successes += 1
            self.last_success_at = received
        except (ValueError, httpx.HTTPError, LxmlError) as exc:
            self.errors[str(exc) if isinstance(exc, PollError) else type(exc).__name__] += 1


def resolve_candidates(feeds, candidate, transport, context, cache):
    for feed in feeds:
        if feed.route.source != candidate:
            continue
        for seen in feed.sightings.values():
            item = seen.item
            if seen.resolution:
                continue
            if item.key in cache:
                seen.wire, seen.tickers, seen.resolution, seen.published = cache[item.key]
                continue
            try:
                if candidate == "marketminute":
                    _, _, _, content = transport.fetch(item.url)
                    seen.wire, symbols, seen.published = market_article(content, item, context)
                    seen.tickers = tuple(symbols)
                    seen.resolution = "validated" if symbols else "no_validated_ticker"
                elif not seen.wire and item.body_id and not seen.baseline:
                    _, _, _, content = transport.fetch(f"{API}/body/{item.body_id}/render")
                    seen.wire = api_body_identity(json.loads(content))
                    seen.resolution = "ticker_filtered"
                else:
                    seen.resolution = "ticker_filtered"
            except (ValueError, httpx.HTTPError, LxmlError) as exc:
                # Preserve the listing receipt. A later successful lookup may resolve the wire ID.
                message = str(exc) if isinstance(exc, PollError) else type(exc).__name__
                feed.errors[f"identity: {message}"] += 1
                continue
            cache[item.key] = (seen.wire, seen.tickers, seen.resolution, seen.published)


def first_per_key(sightings, get_key):
    result = {}
    for seen in sorted(sightings, key=lambda s: s.received):
        key = get_key(seen)
        if key is not None:
            result.setdefault(key, seen)
    return result


def build_report(feeds, candidate, started, ended, interval, universe_size):
    reference_feeds = [f for f in feeds if f.route.source != candidate]
    reference = [s for f in reference_feeds for s in f.sightings.values()]
    sightings_by_wire = defaultdict(dict)
    unidentified_by_title = defaultdict(list)
    for sighting in sorted(reference, key=lambda s: s.received):
        if sighting.wire:
            sightings_by_wire[sighting.wire].setdefault(sighting.route, sighting)
        else:
            unidentified_by_title[normalize_title(sighting.item.title)].append(sighting)
    candidates = first_per_key(
        (s for f in feeds if f.route.source == candidate for s in f.sightings.values()),
        lambda s: s.wire or s.item.key,
    )
    initial_end = max((f.baseline_at for f in feeds if f.baseline_at is not None), default=started)
    reference_complete = all(0 < f.successes == f.polls for f in reference_feeds)
    reference_through = min((f.last_success_at or 0 for f in reference_feeds), default=0)
    leads, rows = [], []
    counts = Counter()
    for seen in candidates.values():
        reference_sightings = sightings_by_wire.get(seen.wire, {})
        match = next(iter(reference_sightings.values()), None)
        possible = next(
            (
                s
                for s in unidentified_by_title.get(normalize_title(seen.item.title), ())
                if seen.published is None
                or s.published is None
                or abs(seen.published - s.published) <= TITLE_DEDUP_WINDOW_HOURS * 3600
            ),
            None,
        )
        lead = None
        initial = (
            seen.baseline
            or seen.received <= initial_end
            or bool(match and (match.baseline or match.received <= initial_end))
        )
        if seen.resolution == "no_validated_ticker":
            outcome = "no_validated_ticker"
        elif not seen.wire or not seen.resolution:
            outcome = "unresolved_candidate"
        elif initial:
            outcome = "baseline_matched" if match else "baseline_only"
        elif seen.published is not None and seen.published < started:
            outcome = "published_before_trial"
        elif possible and (not match or possible.received < match.received):
            outcome = "unconfirmed_reference_headline"
        elif not match and not reference_complete:
            outcome = "incomplete_reference_coverage"
        elif not match and seen.received >= reference_through:
            outcome = "awaiting_reference_followup"
        elif not match:
            outcome = "no_exact_reference_by_end"
        else:
            lead = round(match.received - seen.received, 3)
            leads.append(lead)
            outcome = "candidate_first" if lead > 0 else "reference_first" if lead < 0 else "tie"
        counts[outcome] += 1
        rows.append(
            {
                "candidate_url": seen.item.url,
                "candidate_id": seen.item.key,
                "wire_id": list(seen.wire) if seen.wire else None,
                "tickers": list(seen.tickers),
                "candidate_seen_utc": utc(seen.received),
                "baseline": bool(initial),
                "published_utc": utc(seen.published) if seen.published is not None else None,
                "reference_feed": match.route if match else None,
                "reference_seen_utc": utc(match.received) if match else None,
                "reference_sightings_utc": {name: utc(s.received) for name, s in reference_sightings.items()},
                "outcome": outcome,
                "lead_seconds": lead,
            }
        )
    return {
        "candidate": candidate,
        "started_utc": utc(started),
        "reported_utc": utc(ended),
        "interval_seconds": interval,
        "active_tickers": universe_size,
        "reference": "Read-only RSS samples. Positive lead means the candidate was observed earlier.",
        "all_reference_polls_succeeded": reference_complete,
        "all_candidate_polls_succeeded": all(0 < f.successes == f.polls for f in feeds if f.route.source == candidate),
        "all_references_sampled_through_utc": utc(reference_through) if reference_through else None,
        "reference_items_without_wire_id": len({s.item.key for s in reference if s.wire is None}),
        "counts": dict(counts),
        "timed_matches": len(leads),
        "median_lead_seconds": round(statistics.median(leads), 3) if leads else None,
        "p95_lead_seconds": (
            round(statistics.quantiles(leads, n=100, method="inclusive")[94], 3)
            if len(leads) > 1
            else leads[0]
            if leads
            else None
        ),
        "feeds": {
            f.route.name: {
                "url": f.route.url,
                "polls": f.polls,
                "successful": f.successes,
                "last_items": f.last_count,
                "unique_items": len(f.sightings),
                "errors": dict(f.errors),
                "first_response_utc": utc(f.baseline_at) if f.baseline_at is not None else None,
                "last_response_utc": utc(f.last_success_at) if f.last_success_at is not None else None,
            }
            for f in feeds
        },
        "releases": rows,
    }


def run(routes, context, candidate, transport, polls, interval, output):
    started = time.time()
    feeds = [Feed(r) for r in routes]
    hosts = defaultdict(list)
    for feed in feeds:
        hosts[urlsplit(feed.route.url).netloc].append(feed)
    cache = {}

    def poll_host(group):
        for feed in group:
            feed.poll(transport, context, candidate)

    with ThreadPoolExecutor(max_workers=len(hosts)) as pool:
        for index in range(polls):
            next_poll = time.monotonic() + interval
            list(pool.map(poll_host, hosts.values()))
            resolve_candidates(feeds, candidate, transport, context, cache)
            report = build_report(feeds, candidate, started, time.time(), interval, len(context.known_symbols))
            temporary = output.with_suffix(output.suffix + ".tmp")
            temporary.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            temporary.replace(output)
            print(
                f"Poll {index + 1}/{polls}: {len(report['releases'])} candidates, "
                f"{report['timed_matches']} timed matches",
                flush=True,
            )
            if index + 1 < polls:
                time.sleep(max(0, next_poll - time.monotonic()))
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=("marketminute", "newsrpm"), default="marketminute")
    parser.add_argument("--polls", type=int, default=6)
    parser.add_argument("--interval", type=float, default=60, help="Seconds between poll starts")
    parser.add_argument("--batch-size", type=int, default=40, help="CEF tickers per NewsRPM request")
    parser.add_argument("--output", type=Path, help="New report file, updated after each poll")
    args = parser.parse_args(argv)
    if args.polls < 1 or not math.isfinite(args.interval) or args.interval <= 0 or args.batch_size < 1:
        parser.error("polls, interval and batch size must be positive")
    key = os.getenv("NEWSRPM_API_KEY") or dotenv_values(ROOT_ENV_FILE).get("NEWSRPM_API_KEY")
    if args.source == "newsrpm" and not key:
        parser.error("NewsRPM requires NEWSRPM_API_KEY in the process environment or project .env")
    with get_session_factory()() as db:
        context, routes = build_routes(db, get_settings(), args.source, args.batch_size)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output = args.output or ROOT_ENV_FILE.parent / "data" / "news-trials" / f"{args.source}-{stamp}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.touch(exist_ok=False)
    print(f"Trial report: {output.resolve()}", flush=True)
    with httpx.Client(timeout=10, headers={"User-Agent": "cef-news/1.0 (local research reader)"}) as client:
        report = run(routes, context, args.source, Transport(client, key), args.polls, args.interval, output)
    print(json.dumps({k: report[k] for k in ("counts", "timed_matches", "median_lead_seconds", "p95_lead_seconds")}))
    source_ok = any(report["feeds"][r.name]["successful"] for r in routes if r.source == args.source)
    reference_ok = any(report["feeds"][r.name]["successful"] for r in routes if r.source != args.source)
    return 0 if source_ok and reference_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
