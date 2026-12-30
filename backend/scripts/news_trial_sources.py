"""Inputs for the prospective CEF news-source comparison."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import re

import feedparser
from lxml import html
from sqlalchemy import select

from app.feed_entries import extract_entry_language, primary_language
from app.financialcontent import marketminute
from app.financialcontent.selection import listing_candidate_reason
from app.financialcontent.title_names import load_selection_context
from app.models import Source
from app.release_matching import WireIdentity, release_identity
from app.sources import MARKETMINUTE_BASE, build_source_feeds
from app.utils import parse_datetime


MARKET = MARKETMINUTE_BASE
LISTING = marketminute.LISTING
API = "https://api.newsrpm.com"


@dataclass(frozen=True)
class Route:
    name: str
    source: str
    url: str
    symbols: tuple[str, ...] = ()


@dataclass(frozen=True)
class Item:
    key: str
    title: str
    url: str
    wire: WireIdentity | None = None
    body_id: str = ""
    published: float | None = None


def published_time(value) -> float | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed.timestamp() if parsed.tzinfo else None


def build_routes(db, settings, candidate: str, batch_size: int):
    context = load_selection_context(db)
    if not context.known_symbols:
        raise ValueError("The project has no active tickers")
    symbols = sorted(context.known_symbols)
    routes = [Route("marketminute", "marketminute", LISTING)]
    if candidate == "newsrpm":
        routes = [
            Route(
                f"newsrpm-{i // batch_size + 1}",
                candidate,
                API + "/search/indexedData",
                tuple(symbols[i : i + batch_size]),
            )
            for i in range(0, len(symbols), batch_size)
        ]
    disabled = set(db.scalars(select(Source.code).where(Source.enabled.is_(False))))
    for source in build_source_feeds(settings, db):
        if source.code not in disabled:
            for i, feed in enumerate(source.feeds, start=1):
                if feed.read_entries is None:  # The trial reads feeds, not list pages.
                    routes.append(Route(f"{source.code}-{i}", source.code, feed.url))
    if all(r.source == candidate for r in routes):
        raise ValueError("The project has no enabled reference RSS feeds")
    return context, routes


def market_listing(content: bytes, context) -> tuple[int, list[Item]]:
    headlines = marketminute.parse_index(content)
    return len(headlines), [
        Item(row["url"], row["title"], row["url"]) for row in headlines if listing_candidate_reason(row, context)
    ]


def market_article(content: bytes, item: Item, context) -> tuple[WireIdentity | None, list[str], float | None]:
    release = marketminute.read_release(content, item.url, item.title, context)
    return release.wire, sorted(release.ticker_hits), release.published.timestamp() if release.published else None


def api_query(route: Route) -> dict:
    return {
        "key": "NormalizedTicker-Type",
        "value": [s + "-Press Release" for s in route.symbols],
        "count": 100,
        "order": "date",
    }


def api_items(payload: dict) -> tuple[int, list[Item]]:
    rows = payload.get("rows") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("NewsRPM response is missing rows")
    items = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid NewsRPM row")
        if not isinstance(row.get("visibility"), str):
            raise ValueError("NewsRPM row is missing visibility")
        if row["visibility"] != "published" or primary_language(row.get("language")) not in (None, "en"):
            continue
        slug, title = row.get("slug"), row.get("headline")
        if not isinstance(slug, str) or not slug or not isinstance(title, str) or not title:
            raise ValueError("NewsRPM published row is missing its slug or headline")
        url = row.get("link") or ""
        if not isinstance(url, str):
            raise ValueError("Invalid NewsRPM article link")
        wire = release_identity(url)
        if wire and wire[2] not in ("", "en"):
            continue
        body_id = row.get("bodyId") or ""
        if not isinstance(body_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", body_id):
            body_id = ""
        items.append(Item(slug, title, url, wire, body_id, published_time(row.get("date"))))
    return len(rows), items


def api_body_identity(payload: dict) -> WireIdentity | None:
    chunks = payload.get("chunks") if isinstance(payload, dict) else None
    if not isinstance(chunks, list):
        raise ValueError("NewsRPM body response is missing chunks")
    ids = set()
    for chunk in chunks:
        if not isinstance(chunk, dict) or chunk.get("format") != "text/html" or not chunk.get("content"):
            continue
        body = html.fragment_fromstring(chunk["content"], create_parent=True)
        for link in body.xpath(
            ".//*[@id='mmgallerylink']//a/@href | .//p[contains(., 'View source version on')]//a/@href"
        ):
            identity = release_identity(link)
            if identity:
                ids.add(identity)
    return next(iter(ids)) if len(ids) == 1 else None


def rss_items(content: bytes, code: str) -> tuple[int, list[Item]]:
    feed = feedparser.parse(content)
    if not feed.get("version") or (feed.bozo and not feed.entries):
        raise ValueError("Unrecognized RSS or Atom response")
    items = []
    for row in feed.entries:
        url, guid, title = row.get("link", ""), row.get("id", ""), row.get("title", "")
        if not title or not (url or guid):
            continue
        if extract_entry_language(row, url, source_code=code) not in (None, "en"):
            continue
        wire = release_identity(url, guid, code) or release_identity(guid)
        date = parse_datetime(row.get("published") or row.get("updated"))
        items.append(Item(guid or url, title, url, wire, published=date.timestamp() if date else None))
    return len(feed.entries), items
