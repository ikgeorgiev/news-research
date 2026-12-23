"""Sample FinancialContent and the project's direct GlobeNewswire feeds side by side."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3
import sys
import time
import unicodedata
from urllib.parse import urljoin, urlsplit

import feedparser
import httpx
from lxml.etree import LxmlError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.config import get_settings  # noqa: E402
from app.database import get_session_factory  # noqa: E402
from app.feed_entries import extract_entry_language  # noqa: E402
from app.feed_runtime import REQUEST_HEADERS  # noqa: E402
from app.financialcontent.listings import BASE, ListingParser  # noqa: E402
from app.financialcontent.store import Store  # noqa: E402
from app.models import FeedPollState, Source  # noqa: E402
from app.release_matching import release_identity  # noqa: E402
from app.sources import build_source_feeds  # noqa: E402
from app.utils import clean_summary_text, parse_datetime  # noqa: E402
from scripts.news_source_trial import PollError, Transport, utc  # noqa: E402

LISTING = BASE + "/news/provider/gnwcq"
ARTICLE_PATH = re.compile(r"/thepilotnews/article/gnwcq-\d{4}-\d{1,2}-\d{1,2}-[^/]+")


class ArrivalTransport(Transport):
    """Share the live FinancialContent reader's host-wide stops without modifying it."""

    def __init__(self, client, state_path):
        super().__init__(client, None)
        self.state_path = Path(state_path).resolve()

    def fetch(self, url, **options):
        if url.startswith(BASE + "/") and self.state_path.is_file():
            try:
                with closing(
                    sqlite3.connect(
                        self.state_path.as_uri() + "?mode=ro", uri=True, timeout=1
                    )
                ) as db:
                    db.row_factory = sqlite3.Row
                    gate = Store._gate(db, time.time())
            except sqlite3.Error as exc:
                raise PollError("FinancialContent host control unavailable") from exc
            if gate:
                raise PollError("FinancialContent host " + gate)
        return super().fetch(url, **options)


def words(value):
    return re.findall(r"[^\W_]+", unicodedata.normalize("NFKC", value or "").casefold())


def digest(tokens):
    return hashlib.sha256(" ".join(tokens).encode()).hexdigest()


def excerpt_fingerprints(title, summary):
    """Keep short hashes of independent RSS text, never count a repeated headline."""
    tokens = words(clean_summary_text(summary))
    headline = words(title)
    if tokens[: len(headline)] == headline:
        tokens = tokens[len(headline) :]
    width = min(len(tokens), 24)
    if width < 16:
        return [], 0
    spans = [
        tokens[i : i + width]
        for i in {0, (len(tokens) - width) // 2, len(tokens) - width}
    ]
    hashes = {
        digest(s)
        for s in spans
        if len(set(s)) >= 10 and " ".join(s) not in " ".join(headline)
    }
    return sorted(hashes), width


def valid_replica_url(url):
    p = urlsplit(url)
    return bool(
        p.scheme == "https"
        and p.netloc == urlsplit(BASE).netloc
        and not p.query
        and not p.fragment
        and ARTICLE_PATH.fullmatch(p.path)
    )


def replica_rows(content):
    parser = ListingParser()
    parser.feed(content.decode("utf-8"))
    rows = {}
    for link in parser.links:
        url = urljoin(LISTING, link["url"])
        title = " ".join(link["title"].split())
        if valid_replica_url(url) and title:
            rows[url] = {"url": url, "title": title}
    if not rows:
        raise PollError("unrecognized FinancialContent listing")
    return rows


def direct_rows(content):
    parsed = feedparser.parse(content)
    if not parsed.get("version") or parsed.bozo:
        raise PollError("unrecognized GlobeNewswire feed")
    rows = {}
    for entry in parsed.entries:
        url, title = entry.get("link", ""), entry.get("title", "")
        wire = release_identity(url)
        if not title or not wire or wire[0] != "globenewswire" or wire[2] != "en":
            continue
        if entry.get("dc_identifier") and str(entry.dc_identifier).strip() != wire[1]:
            raise PollError("GlobeNewswire link and RSS identifier disagree")
        if extract_entry_language(entry, url, source_code="globenewswire") not in (
            None,
            "en",
        ):
            continue
        published = parse_datetime(entry.get("published"))
        row = {
            "url": url,
            "title": title,
            "wire_id": wire[1],
            "published_utc": utc(published.timestamp()) if published else None,
            "contributors": [
                c["name"] for c in entry.get("contributors", ()) if c.get("name")
            ],
        }
        hashes, width = excerpt_fingerprints(title, entry.get("summary", ""))
        if hashes:
            row["excerpt_hashes"], row["excerpt_words"] = hashes, width
        rows[wire[1]] = row
    return rows


def new_feed(url):
    return {"url": url, "polls": [], "items": {}}


def poll(name, feed, validators, transport, number):
    direct = name != "financialcontent"
    headers = {**(REQUEST_HEADERS if direct else {}), **validators}
    try:
        received, status, response_headers, content = transport.fetch(
            feed["url"],
            headers=headers,
            rss=direct and "/organization/" not in feed["url"],
        )
        baseline = not any(
            p.get("http") == 200 and not p.get("error") for p in feed["polls"]
        )
        if status == 304 and baseline:
            raise PollError("304 before first successful full response")
        n = 0
        if status == 200:
            rows = direct_rows(content) if direct else replica_rows(content)
            for key, row in rows.items():
                if key not in feed["items"]:
                    feed["items"][key] = dict(
                        row,
                        first_seen_utc=utc(received),
                        first_poll=number,
                        baseline=baseline,
                    )
            n = len(rows)
            validators.clear()
            for header, conditional in (
                ("ETag", "If-None-Match"),
                ("Last-Modified", "If-Modified-Since"),
            ):
                if response_headers.get(header):
                    validators[conditional] = response_headers[header]
        feed["polls"].append(
            {
                "number": number,
                "at_utc": utc(received),
                "http": status,
                "count": n if status == 200 else None,
            }
        )
    except (ValueError, httpx.HTTPError, LxmlError) as exc:
        error = str(exc) if isinstance(exc, PollError) else type(exc).__name__
        feed["polls"].append(
            {"number": number, "at_utc": utc(time.time()), "error": error}
        )


def save(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    for attempt in range(5):
        try:
            tmp.replace(path)
            return
        except PermissionError as exc:
            # A Windows reader can briefly hold the previous snapshot open.
            if getattr(exc, "winerror", None) not in {5, 32, 33} or attempt == 4:
                raise
            time.sleep(0.05 * 2**attempt)


def capture(output, polls, interval):
    factory = get_session_factory()
    with factory() as db:
        source = db.scalar(select(Source).where(Source.code == "globenewswire"))
        if not source or not source.enabled:
            raise ValueError("The direct GlobeNewswire source is disabled")
        urls = [
            f.url
            for s in build_source_feeds(get_settings(), db)
            if s.code == "globenewswire"
            for f in s.feeds
        ]
    if not urls:
        raise ValueError("No direct GlobeNewswire feeds configured")
    feeds = {
        "financialcontent": new_feed(LISTING),
        **{f"direct-{i}": new_feed(url) for i, url in enumerate(urls, 1)},
    }
    validators = {name: {} for name in feeds}
    started = utc(time.time())
    result = {
        "started_utc": started,
        "updated_utc": started,
        "completed_polls": 0,
        "interval_seconds": interval,
        "planned_polls": polls,
        "feeds": feeds,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as handle:
        json.dump(result, handle)
    with httpx.Client(
        timeout=10, headers={"User-Agent": "cef-news/1.0 (local research reader)"}
    ) as client:
        transport = ArrivalTransport(client, get_settings().financialcontent_state_path)

        def direct_poll(number):
            try:
                with factory() as db:
                    held = {
                        r.feed_url
                        for r in db.scalars(
                            select(FeedPollState).where(
                                FeedPollState.feed_url.in_(urls),
                                FeedPollState.failure_count > 0,
                                FeedPollState.backoff_until
                                > datetime.now(timezone.utc),
                            )
                        )
                    }
                reason = "active_feed_backoff"
            except SQLAlchemyError:
                held, reason = set(urls), "feed_backoff_check_unavailable"
            for name, feed in feeds.items():
                if name == "financialcontent":
                    continue
                if feed["url"] in held:
                    feed["polls"].append(
                        {"number": number, "at_utc": utc(time.time()), "error": reason}
                    )
                else:
                    poll(name, feed, validators[name], transport, number)

        with ThreadPoolExecutor(max_workers=2) as pool:
            for number in range(1, polls + 1):
                next_poll = time.monotonic() + interval
                fc = pool.submit(
                    poll,
                    "financialcontent",
                    feeds["financialcontent"],
                    validators["financialcontent"],
                    transport,
                    number,
                )
                primary = pool.submit(direct_poll, number)
                fc.result()
                primary.result()
                result["updated_utc"] = utc(time.time())
                result["completed_polls"] = number
                save(output, result)
                print(f"{number}/{polls} polls saved to {output}", flush=True)
                if number < polls:
                    time.sleep(max(0, next_poll - time.monotonic()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--polls", type=int, default=16)
    parser.add_argument("--interval", type=float, default=60)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.polls < 1 or not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("Use a positive poll count and interval")
    capture(args.output, args.polls, args.interval)


if __name__ == "__main__":
    main()
