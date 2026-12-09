"""Bounded in-memory HTML cache and lookup helpers for source-page fallback fetches."""
from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import datetime, timezone
import threading
import time

from app.page_access import get_page_access
from app.sources import (
    SourcePageConfig,
    _canonical_source_article_url,
    _fetch_source_page_html,
    _is_source_article_url,
    _normalized_businesswire_fetch_url,
)

SOURCE_PAGE_HEADERS: dict[str, str] = {
    "User-Agent": "Mozilla/5.0 (compatible; cef-news-feed/0.1; +local)",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.1",
}
SOURCE_PAGE_CACHE_TTL_SECONDS = 6 * 60 * 60
SOURCE_PAGE_FAILURE_CACHE_TTL_SECONDS = 60
SOURCE_PAGE_CACHE_MAX_ITEMS = 1024

source_page_cache: OrderedDict[str, tuple[float, str | None]] = OrderedDict()
source_page_cache_lock = threading.Lock()


def fetch_source_page_html(
    url: str,
    timeout_seconds: int,
    config: SourcePageConfig,
) -> str | None:
    return _fetch_source_page_html(
        url,
        timeout_seconds,
        config,
        cache=source_page_cache,
        cache_lock=source_page_cache_lock,
        headers=SOURCE_PAGE_HEADERS,
        cache_ttl_seconds=SOURCE_PAGE_CACHE_TTL_SECONDS,
        failure_cache_ttl_seconds=SOURCE_PAGE_FAILURE_CACHE_TTL_SECONDS,
        cache_max_items=SOURCE_PAGE_CACHE_MAX_ITEMS,
        now_fn=time.time,
    )


def source_page_fetch_requires_network(
    url: str,
    config: SourcePageConfig,
    *,
    now_fn: Callable[[], float] = time.time,
) -> bool:
    fetch_url = _canonical_source_article_url(url)
    if config.source_code == "businesswire":
        fetch_url = _normalized_businesswire_fetch_url(fetch_url)
    if not _is_source_article_url(fetch_url, config.hostname_suffix):
        return False

    now = now_fn()
    with source_page_cache_lock:
        cached = source_page_cache.get(fetch_url)
    if cached is not None:
        fetched_at, cached_html = cached
        ttl = (
            SOURCE_PAGE_CACHE_TTL_SECONDS
            if cached_html is not None
            else SOURCE_PAGE_FAILURE_CACHE_TTL_SECONDS
        )
        if now - fetched_at <= ttl:
            return False
    store = get_page_access()
    if store is None:
        return False
    try:
        return store.inspect(fetch_url, config, datetime.fromtimestamp(now, timezone.utc)) is None
    except Exception:
        return False
