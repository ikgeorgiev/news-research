from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
import re
import threading
import time
from urllib.parse import quote_plus
from urllib.parse import urlparse, urlunparse

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from app import finanznachrichten, http_client
from app.page_access import PageOutcome, get_page_access, get_page_outcome, set_page_outcome
from app.config import Settings
from app.issuer_window import issuer_session
from app.models import Source, Ticker
from app.monitoring import observe_source_page_request
from app.prnewswire_list import LISTING as PRNEWSWIRE_LISTING, LOOKS as PRNEWSWIRE_LOOKS, fresh_address, read_entries
from app.release_matching import release_identity

logger = logging.getLogger(__name__)


POLICY_GENERAL_ALLOWED = "general_allowed"
POLICY_VALIDATED_MAPPING_REQUIRED = "validated_mapping_required"
POLICY_SCOPED_CONTEXT_REQUIRED = "scoped_context_required"
MARKETMINUTE_BASE = "https://mtrustcompany.marketminute.com"
MARKETMINUTE_NAME = "MarketMinute"
GNW_ORIGIN = "https://www.globenewswire.com/"
ACN_ORIGIN = "https://www.accessnewswire.com/"


def has_republisher_attribution(provider: str, canonical_url: str) -> bool:
    return provider == MARKETMINUTE_NAME or (
        provider == "FinancialContent" and canonical_url.startswith((GNW_ORIGIN, ACN_ORIGIN))
    )

SOURCE_POLICY: dict[str, str] = {
    "businesswire": POLICY_GENERAL_ALLOWED,
    "prnewswire": POLICY_VALIDATED_MAPPING_REQUIRED,
    "globenewswire": POLICY_VALIDATED_MAPPING_REQUIRED,
    "yahoo": POLICY_SCOPED_CONTEXT_REQUIRED,
}


@dataclass(slots=True, frozen=True)
class FeedDef:
    url: str
    persistence_policy_override: str | None = None
    article_source_name: str = ""
    published_after: datetime | None = None
    # Seconds after each whole minute when it is asked. Without them it is asked after every cooldown.
    seconds: tuple[float, ...] = ()
    # Only in these minutes of each hour, and not at the start.
    minutes: tuple[int, ...] = ()
    # The least time between two requests that the site asks for.
    pause: timedelta | None = None
    # The address to ask now, where a site answers a repeated address with a stored copy.
    address: Callable[[datetime], str] | None = None
    # Reads a list of all news in place of a feed. Only releases that name a fund are kept.
    read_entries: Callable[[bytes, datetime], list[dict[str, str]]] | None = None


PRNEWSWIRE_FEEDS: list[str] = [
    "https://www.prnewswire.com/rss/financial-services-latest-news/financial-services-latest-news-list.rss",
    "https://www.prnewswire.com/rss/financial-services-latest-news/mutual-funds-list.rss",
    "https://www.prnewswire.com/rss/financial-services-latest-news/dividends-list.rss",
]

# GlobeNewswire publishes each feed as RSS and as Atom, with the same releases and links.
GLOBENEWSWIRE_FEEDS: list[str] = [
    "https://www.globenewswire.com/RssFeed/orgclass/1/feedTitle/GlobeNewswire%20-%20News%20about%20Public%20Companies",
    "https://www.globenewswire.com/AtomFeed/orgclass/1/feedTitle/GlobeNewswire%20-%20News%20about%20Public%20Companies",
]

GUGGENHEIM_FEED = "https://www.globenewswire.com/rssfeed/organization/tFnNZMqUlNlLAjnUc5umPA=="

# Published links from https://www.globenewswire.com/rss/list. One release
# can appear under multiple industries as well as a subject code.
GNW_CATEGORY_FEEDS = {
    "https://www.globenewswire.com/RssFeed/industry/8777-Investment%20Services/feedTitle/GlobeNewswire%20-%20Industry%20News%20on%20Investment%20Services": "Investment Services",
    "https://www.globenewswire.com/AtomFeed/industry/8777-Investment%20Services/feedTitle/GlobeNewswire%20-%20Industry%20News%20on%20Investment%20Services": "Investment Services",
    "https://www.globenewswire.com/RssFeed/industry/8000-Financials/feedTitle/GlobeNewswire%20-%20Industry%20News%20on%20Financials": "Financials",
    "https://www.globenewswire.com/RssFeed/subjectcode/67-Management%20Statements/feedTitle/GlobeNewswire%20-%20Management%20Statements": "Management Statements",
}

# Business Wire keeps its feeds for five minutes. FinancialContent has its releases first.
BUSINESSWIRE_FEEDS: list[FeedDef] = [
    FeedDef(
        url="https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGVtYXg==",
        article_source_name="Business Wire",
        seconds=(15,),
    ),
    FeedDef(
        url="https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGFNTXg==",
        persistence_policy_override=POLICY_VALIDATED_MAPPING_REQUIRED,
        article_source_name="Business Wire",
        seconds=(15,),
    ),
]

# PR Newswire keeps its feeds for up to 10 minutes. They fill in what its list of all releases misses.
PRNEWSWIRE_FEED_SECONDS = (30,)
# GlobeNewswire shows most releases 45 to 55 seconds after their time and the rest by 75.
GLOBENEWSWIRE_RSS_SECONDS = (57,)
GLOBENEWSWIRE_ATOM_SECONDS = (17,)
# Yahoo has copies minutes later. Its requests are spread over the 20 seconds between two looks.
YAHOO_INTERVAL = 20

FEED_POLICY_REGISTRY: dict[str, list[FeedDef]] = {
    "businesswire": BUSINESSWIRE_FEEDS,
}


@dataclass(slots=True)
class SourceFeed:
    code: str
    name: str
    base_url: str
    feeds: list[FeedDef]


@dataclass(slots=True, frozen=True)
class SourcePageConfig:
    source_code: str
    hostname_suffix: str
    table_match_type: str


PAGE_FETCH_CONFIGS: dict[str, SourcePageConfig] = {
    "businesswire": SourcePageConfig("businesswire", "businesswire.com", "bw_table"),
    "prnewswire": SourcePageConfig("prnewswire", "prnewswire.com", "prn_table"),
    "globenewswire": SourcePageConfig("globenewswire", "globenewswire.com", "gnw_table"),
}


def _canonical_source_article_url(url: str) -> str:
    parsed = urlparse(url)
    return urlunparse((parsed.scheme, parsed.netloc, parsed.path, "", "", ""))


def _is_source_article_url(url: str, hostname_suffix: str) -> bool:
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    hostname = (parsed.hostname or "").lower()
    if scheme not in {"http", "https"} or not hostname:
        return False
    return hostname == hostname_suffix or hostname.endswith("." + hostname_suffix)


def _canonical_businesswire_article_url(url: str) -> str:
    return _canonical_source_article_url(url)


def _normalized_businesswire_fetch_url(url: str) -> str:
    parsed = urlparse(url)
    # Business Wire article slugs occasionally include percent-encoded
    # trademark/registered-mark characters from the feed copy
    # (for example `Liberty-All-Star%C2%AE-...`). Those variants can resolve to
    # a Business Wire error page, while the plain slug without the mark returns
    # the actual article. Normalize only the fetch URL so persistence keys stay
    # stable and existing rows do not split across old/new canonical forms.
    path = parsed.path
    for token in ("%C2%AE", "%c2%ae", "%E2%84%A2", "%e2%84%a2", "®", "™"):
        path = path.replace(token, "")
    # Business Wire RSS links are often `http://...`, but article pages redirect
    # to HTTPS. Page fetches disable automatic redirects, so normalize
    # the fetch URL to HTTPS up front while leaving persisted article URLs alone.
    return urlunparse(("https", parsed.netloc, path, "", "", ""))


def _is_businesswire_article_url(url: str) -> bool:
    return _is_source_article_url(url, "businesswire.com")


def _businesswire_canonical_hop(url: str, location: str | None) -> str | None:
    """Only a slug change on the same HTTPS host, release ID and language."""
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    if not location or parsed.scheme != "https" or host not in {"www.businesswire.com", "businesswire.com"}:
        return None
    origin = "https://" + host
    path = location.removeprefix(origin)
    if not re.fullmatch(r"/news/home/[0-9]{12,20}/[a-z]{2}(?:/[A-Za-z0-9_~-][A-Za-z0-9._~()-]{0,511})?/?", path):
        return None
    target = origin + path
    if path == parsed.path or release_identity(target) != release_identity(url):
        return None
    return target


def _cache_source_page(
    cache: OrderedDict[str, tuple[float, str | None]],
    cache_lock: threading.Lock,
    *,
    fetch_url: str,
    fetched_at: float,
    html_text: str | None,
    max_items: int,
) -> None:
    with cache_lock:
        cache[fetch_url] = (fetched_at, html_text)
        cache.move_to_end(fetch_url)
        while len(cache) > max_items:
            cache.popitem(last=False)


def _fetch_source_page_html(
    url: str,
    timeout_seconds: int,
    config: SourcePageConfig,
    *,
    cache: OrderedDict[str, tuple[float, str | None]],
    cache_lock: threading.Lock,
    headers: dict[str, str],
    cache_ttl_seconds: int,
    failure_cache_ttl_seconds: int,
    cache_max_items: int,
    now_fn=time.time,
) -> str | None:
    fetch_url = _canonical_source_article_url(url)
    if config.source_code == "businesswire":
        fetch_url = _normalized_businesswire_fetch_url(fetch_url)
    if not _is_source_article_url(fetch_url, config.hostname_suffix):
        return None

    now = now_fn()
    store = get_page_access()
    set_page_outcome(None)
    if store is None:
        set_page_outcome(PageOutcome("control_unavailable", retry_at=datetime.fromtimestamp(now+60, timezone.utc)))
        return None
    try:
        gate = store.inspect(fetch_url, config, datetime.fromtimestamp(now, timezone.utc))
    except Exception:
        set_page_outcome(PageOutcome("control_unavailable", retry_at=datetime.fromtimestamp(now+60, timezone.utc)))
        return None
    with cache_lock:
        cached = cache.get(fetch_url)
        if cached is not None:
            fetched_at, cached_html = cached
            ttl_seconds = (
                cache_ttl_seconds if cached_html is not None else failure_cache_ttl_seconds
            )
            if now - fetched_at <= ttl_seconds:
                if cached_html is not None:
                    cache.move_to_end(fetch_url)
                    set_page_outcome(PageOutcome("cached_body"))
                    return cached_html
                if gate is None:
                    set_page_outcome(PageOutcome("cached_failure", retry_at=datetime.fromtimestamp(fetched_at+ttl_seconds, timezone.utc)))
                    return None
    if gate is not None:
        set_page_outcome(gate)
        return None
    try:
        permit = store.claim(fetch_url, config, datetime.fromtimestamp(now_fn(), timezone.utc), timeout_seconds)
    except Exception:
        set_page_outcome(PageOutcome("control_unavailable", retry_at=datetime.fromtimestamp(now_fn()+60, timezone.utc)))
        return None
    if isinstance(permit, PageOutcome):
        set_page_outcome(permit)
        return None

    retry_after = None
    html_text: str | None = None
    status_code: int | None = None
    request_error: str | None = None
    request_started = attempt_started = time.perf_counter()
    hop = None
    try:
        client = http_client.get_http_client()
        response = client.get(fetch_url, timeout=timeout_seconds, headers=headers, follow_redirects=False)
        status_code = getattr(response, "status_code", None)
        response_headers = getattr(response, "headers", {})
        retry_after = response_headers.get("Retry-After")
        if status_code == 307 and not retry_after and config.source_code == "businesswire":
            hop = _businesswire_canonical_hop(fetch_url, response_headers.get("Location"))
        if hop:
            first_duration = time.perf_counter() - request_started
            try:
                allowed = first_duration < timeout_seconds and store.reserve_redirect(
                    permit, datetime.fromtimestamp(now_fn(), timezone.utc),
                )
            except Exception:
                allowed = False
            hop_started = time.perf_counter()
            remaining = timeout_seconds - (hop_started - request_started)
            if allowed and remaining > 0:
                observe_source_page_request(config.source_code, status_code, first_duration)
                attempt_started = hop_started
                status_code = None
                response = client.get(hop, timeout=remaining, headers=headers, follow_redirects=False)
                status_code = response.status_code
                retry_after = response.headers.get("Retry-After")
            else:
                hop = None
        if response.is_success and response.text:
            html_text = response.text
    except (httpx.RequestError, httpx.HTTPStatusError) as exc:
        request_error = type(exc).__name__
        html_text = None

    finished = time.perf_counter()
    request_seconds = finished - request_started
    observe_source_page_request(config.source_code, status_code, finished - attempt_started)
    try:
        outcome = store.finish(permit, status=status_code, retry_after=retry_after,
                               error=request_error, now=datetime.fromtimestamp(now_fn(), timezone.utc),
                               usable=html_text is not None)
        set_page_outcome(outcome)
    except Exception:
        # The committed lease remains, so the page is not requested again until it expires.
        set_page_outcome(PageOutcome("transient", attempted=True, status=status_code))

    logger.info("source_page_latency %s", json.dumps({
        "source": config.source_code,
        "page_url": fetch_url,
        "canonical_hop": hop,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "request_ms": round(request_seconds * 1000, 3),
        "configured_timeout_seconds": timeout_seconds,
        "status_code": status_code,
        "request_error": request_error,
        "page_access_outcome": get_page_outcome().kind,
        "received_nonempty_html": html_text is not None,
    }, sort_keys=True))

    _cache_source_page(
        cache,
        cache_lock,
        fetch_url=fetch_url,
        fetched_at=now_fn(),
        html_text=html_text,
        max_items=cache_max_items,
    )
    return html_text


def get_source_policy(source_code: str) -> str:
    return SOURCE_POLICY.get(source_code, POLICY_VALIDATED_MAPPING_REQUIRED)


def get_feed_policy_override(source_code: str, feed_url: str | None) -> str | None:
    if not feed_url:
        return None
    for feed in FEED_POLICY_REGISTRY.get(source_code, []):
        if feed.url == feed_url:
            return feed.persistence_policy_override
    return None


def get_effective_source_policy(
    source_code: str,
    *,
    feed_url: str | None = None,
    persistence_policy_override: str | None = None,
) -> str:
    return (
        persistence_policy_override
        or get_feed_policy_override(source_code, feed_url)
        or get_source_policy(source_code)
    )


def get_strict_feed_urls(source_code: str) -> list[str]:
    return [
        feed.url
        for feed in FEED_POLICY_REGISTRY.get(source_code, [])
        if get_effective_source_policy(
            source_code,
            feed_url=feed.url,
            persistence_policy_override=feed.persistence_policy_override,
        )
        != POLICY_GENERAL_ALLOWED
    ]


def get_active_symbols(db: Session) -> list[str]:
    rows = db.scalars(select(Ticker.symbol).where(Ticker.active.is_(True)).order_by(Ticker.symbol.asc())).all()
    return [symbol.upper() for symbol in rows]


def build_yahoo_feed_urls(symbols: list[str], chunk_size: int) -> list[str]:
    if not symbols:
        return []

    urls: list[str] = []
    for index in range(0, len(symbols), chunk_size):
        chunk = symbols[index : index + chunk_size]
        query = quote_plus(",".join(chunk), safe=",")
        urls.append(f"https://feeds.finance.yahoo.com/rss/2.0/headline?s={query}&region=US&lang=en-US")
    return urls


def _globenewswire_address(url: str) -> Callable[[datetime], str]:
    """The site keeps each address for a minute. It uses two spellings for its feeds, asked here in turn."""
    spellings = {"/RssFeed/": "/rssfeed/", "/rssfeed/": "/RssFeed/", "/AtomFeed/": "/atomfeed/"}
    here = next(spelling for spelling in spellings if spelling in url)
    return lambda now: url.replace(here, spellings[here]) if now.minute % 2 else url


def _yahoo_feeds(urls: list[str]) -> list[FeedDef]:
    return [
        FeedDef(
            url=url,
            article_source_name="Yahoo Finance",
            seconds=tuple(round(YAHOO_INTERVAL * (look + index / len(urls)), 1) for look in range(60 // YAHOO_INTERVAL)),
        )
        for index, url in enumerate(urls)
    ]


def build_source_feeds(settings: Settings, db: Session, *, now: datetime | None = None) -> list[SourceFeed]:
    source_feeds: list[SourceFeed] = []

    if settings.source_enable_yahoo:
        symbols = get_active_symbols(db)
        source_feeds.append(
            SourceFeed(
                code="yahoo",
                name="Yahoo Finance",
                base_url="https://feeds.finance.yahoo.com",
                feeds=_yahoo_feeds(build_yahoo_feed_urls(symbols, settings.yahoo_chunk_size)),
            )
        )

    if settings.source_enable_prn:
        source_feeds.append(
            SourceFeed(
                code="prnewswire",
                name="PR Newswire",
                base_url="https://www.prnewswire.com",
                feeds=[
                    FeedDef(
                        url=PRNEWSWIRE_LISTING,
                        article_source_name="PR Newswire",
                        seconds=PRNEWSWIRE_LOOKS,
                        address=fresh_address,
                        read_entries=read_entries,
                    ),
                    *(
                        FeedDef(url=url, article_source_name="PR Newswire", seconds=PRNEWSWIRE_FEED_SECONDS)
                        for url in PRNEWSWIRE_FEEDS
                    ),
                ],
            )
        )

    if settings.source_enable_gn:
        subscriptions: list[tuple[str, datetime | None]] = [(url, None) for url in GLOBENEWSWIRE_FEEDS]
        if (settings.guggenheim_issuer_feed_start is not None
                and issuer_session(settings.guggenheim_issuer_feed_start, now)[0]):
            subscriptions.append((GUGGENHEIM_FEED, settings.guggenheim_issuer_feed_start))
        category_start = settings.globenewswire_category_start
        if category_start and category_start <= (now or datetime.now(timezone.utc)):
            subscriptions.extend((url, category_start) for url in GNW_CATEGORY_FEEDS)
        source_feeds.append(
            SourceFeed(
                code="globenewswire",
                name="GlobeNewswire",
                base_url="https://rss.globenewswire.com",
                feeds=[
                    FeedDef(
                        url=url,
                        article_source_name="GlobeNewswire",
                        published_after=start,
                        seconds=GLOBENEWSWIRE_ATOM_SECONDS if "/AtomFeed/" in url else GLOBENEWSWIRE_RSS_SECONDS,
                        address=_globenewswire_address(url),
                    )
                    for url, start in subscriptions
                ],
            )
        )

    if settings.source_enable_bw:
        source_feeds.append(
            SourceFeed(
                code="businesswire",
                name="Business Wire",
                base_url="https://feed.businesswire.com",
                feeds=BUSINESSWIRE_FEEDS,
            )
        )

    if settings.source_enable_finanznachrichten:
        source_feeds.append(SourceFeed(
            code=finanznachrichten.CODE, name=finanznachrichten.NAME, base_url=finanznachrichten.BASE,
            feeds=[FeedDef(
                url=finanznachrichten.ACCESS_NEWSWIRE,
                article_source_name="ACCESS Newswire",
                seconds=finanznachrichten.SECONDS,
                minutes=finanznachrichten.MINUTES,
                pause=finanznachrichten.PAUSE,
                read_entries=finanznachrichten.read_entries,
            )],
        ))

    if settings.source_enable_financialcontent:
        # The application-owned FC worker handles bounded HTML discovery/body work.
        source_feeds.append(SourceFeed(
            code="financialcontent", name="FinancialContent",
            base_url="https://markets.chroniclejournal.com", feeds=[],
        ))

    if settings.source_enable_marketminute:
        source_feeds.append(SourceFeed(
            code="marketminute", name=MARKETMINUTE_NAME, base_url=MARKETMINUTE_BASE, feeds=[],
        ))

    return source_feeds


def seed_sources(db: Session, source_feeds: list[SourceFeed]) -> list[SourceFeed]:
    """Keep source metadata current and schedule only enabled sources."""
    existing = {
        row.code: row
        for row in db.scalars(select(Source).where(Source.code.in_([src.code for src in source_feeds]))).all()
    }

    changed = False
    for source in source_feeds:
        current = existing.get(source.code)
        if current is None:
            db.add(
                Source(
                    code=source.code,
                    name=source.name,
                    base_url=source.base_url,
                    enabled=True,
                )
            )
            changed = True
        else:
            if current.name != source.name:
                current.name = source.name
                changed = True
            if current.base_url != source.base_url:
                current.base_url = source.base_url
                changed = True

    enabled = [src for src in source_feeds if src.code not in existing or existing[src.code].enabled]
    if changed:
        db.commit()
    return enabled


is_source_article_url = _is_source_article_url
