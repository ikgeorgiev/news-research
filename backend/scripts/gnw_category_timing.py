"""Compare observed GlobeNewswire category and Yahoo RSS receipts for the same fund release."""

from collections import defaultdict
from datetime import datetime, timezone
import json
from statistics import median

from sqlalchemy import select

from app.config import get_settings
from app.database import get_session_factory
from app.financialcontent.globenewswire import normalized
from app.models import ArticleTicker, RawFeedItem, Source, Ticker
from app.reader_archive import precise_date
from app.release_matching import release_identity
from app.sources import GNW_CATEGORY_FEEDS
from app.utils import to_utc


def build_report(db, start):
    tickers = defaultdict(set)
    receipts = defaultdict(dict)
    identities = defaultdict(set)
    titles = {}
    rows = db.execute(
        select(RawFeedItem, Source.code, Ticker.symbol)
        .join(Source, Source.id == RawFeedItem.source_id)
        .join(ArticleTicker, ArticleTicker.article_id == RawFeedItem.article_id)
        .join(Ticker, Ticker.id == ArticleTicker.ticker_id)
        .where(
            Source.code.in_(("globenewswire", "yahoo")),
            RawFeedItem.raw_pub_date > start,
            Ticker.active.is_(True),
        )
    )
    for raw, code, symbol in rows:
        minute = to_utc(raw.raw_pub_date).replace(second=0, microsecond=0)
        key = raw.article_id, normalized(raw.raw_title), minute
        if code == "globenewswire":
            identity = release_identity(raw.raw_link)
            if not identity or identity[0] != "globenewswire" or identity[2] != "en":
                continue
            identities[key].add(identity[1])
            titles[key] = raw.raw_title
        tickers[key].add(symbol)
        times = (raw.raw_payload_json or {}).get("_rss_first_seen_utc", {})
        for label, stamp in times.items():
            observed = precise_date(stamp)
            if observed and observed >= start:
                receipts[key][label] = min(receipts[key].get(label, observed), observed)

    gaps = {name: [] for name in GNW_CATEGORY_FEEDS.values()}
    releases = []
    for key, wire_ids in identities.items():
        article_id, title, minute = key
        if not title or len(wire_ids) != 1:
            continue
        observed = receipts[key]
        categories = {name: observed[name] for name in gaps if name in observed}
        if not categories:
            continue
        yahoo = observed.get("Yahoo Finance")
        leads = {}
        if yahoo:
            for name, when in categories.items():
                leads[name] = round((yahoo - when).total_seconds(), 3)
                gaps[name].append(leads[name])
        releases.append(
            {
                "article_id": article_id,
                "wire_id": next(iter(wire_ids)),
                "title": titles[key],
                "tickers": sorted(tickers[key]),
                "publication_minute_utc": minute.isoformat(),
                "first_received_utc": {name: when.isoformat() for name, when in sorted(observed.items())},
                "yahoo_minus_category_seconds": leads,
            }
        )
    return {
        "since_utc": to_utc(start).isoformat(),
        "as_of_utc": datetime.now(timezone.utc).isoformat(),
        "category_releases": len(releases),
        "also_seen_on_yahoo": sum(bool(r["yahoo_minus_category_seconds"]) for r in releases),
        "by_feed": {
            name: {
                "paired_releases": len(values),
                "category_first": sum(v > 0 for v in values),
                "yahoo_first": sum(v < 0 for v in values),
                "tied": values.count(0),
                "median_yahoo_minus_category_seconds": median(values) if values else None,
            }
            for name, values in gaps.items()
        },
        "releases": sorted(releases, key=lambda row: row["publication_minute_utc"], reverse=True),
    }


if __name__ == "__main__":
    start = get_settings().globenewswire_category_start
    if start is None:
        raise SystemExit("GlobeNewswire category monitoring is disabled")
    with get_session_factory()() as db:
        print(json.dumps(build_report(db, start), indent=2))
