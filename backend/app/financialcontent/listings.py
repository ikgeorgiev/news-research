"""Published FinancialContent HTML listings; no article fetches or API discovery."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date
from html.parser import HTMLParser
import re
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

BASE = "https://markets.chroniclejournal.com/thepilotnews"
GNW_ROUTE = "financialcontent-gnw-index"
GNW_LISTING = BASE + "/news/provider/gnwcq"
ACN_ROUTE = "financialcontent-acn-index"
ACN_LISTING = BASE + "/news/provider/accwirecq"
REPUBLISHER_ROUTES: dict[str, str] = {
    "financialcontent-bw-index": BASE + "/news/provider/bizwire",
    "financialcontent-franklin-index": BASE
    + "/news/publisher/franklin%20resources,%20inc.%20and%20legg%20mason%20closed%20end%20funds",
}
# A release can wait over a long weekend while the app is closed.
MAX_RELEASE_AGE = 4 * 86_400


class ListingParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.depth = 0
        self.widget: int | None = None
        self.headline: int | None = None
        self.title: int | None = None
        self.anchor: dict[str, str] | None = None
        self.links: list[dict[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attr_map = dict(attrs)
        classes = (attr_map.get("class") or "").split()
        if tag == "div":
            self.depth += 1
            if "newsrpm-headlines1" in classes:
                self.widget = self.depth
            if self.widget and "headline" in classes:
                self.headline = self.depth
            if self.headline and "title" in classes:
                self.title = self.depth
        href = attr_map.get("href")
        if tag == "a" and self.title and href:
            self.anchor = {"url": href, "title": ""}

    def handle_data(self, data: str) -> None:
        if self.anchor is not None:
            self.anchor["title"] += data

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self.anchor is not None:
            self.links.append(self.anchor)
            self.anchor = None
        if tag == "div":
            for name in ("title", "headline", "widget"):
                if getattr(self, name) == self.depth:
                    setattr(self, name, None)
            self.depth = max(0, self.depth - 1)


def parse_republisher_index(
    content: bytes,
    route: str,
    article_key: Callable[[str], str],
) -> list[dict[str, Any]]:
    parser = ListingParser()
    parser.feed(content.decode("utf-8", errors="replace"))
    items: dict[str, dict[str, Any]] = {}
    for link in parser.links:
        parts = urlsplit(urljoin(REPUBLISHER_ROUTES[route], link["url"]))
        if parts.scheme != "https" or parts.netloc != "markets.chroniclejournal.com":
            continue
        match = re.fullmatch(
            r"/thepilotnews/article/bizwire-(\d{4})-(\d{1,2})-(\d{1,2})-[^/]+",
            parts.path,
        )
        if not match:
            continue
        published = date(*(int(value) for value in match.groups())).isoformat()
        title = " ".join(link["title"].split())
        if not title:
            raise ValueError("Republisher headline lacks a title")
        url = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
        key = article_key(url)
        items.setdefault(
            key,
            {
                "key": key,
                "url": url,
                "title": title,
                "published_at": published,
                "publication_precision": "date_only",
                "publication_date_source": "article_url_date",
                "stock_tickers": None,
                "summary_html": "",
                "republisher_index_url": REPUBLISHER_ROUTES[route],
                "original_wire_id": None,
            },
        )
    if not items:
        raise ValueError("Republisher index has no recognized headlines; not a successful empty feed")
    return list(items.values())
