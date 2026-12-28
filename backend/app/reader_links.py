"""Offer another place to read a saved release without fetching or replaying it."""
from __future__ import annotations

from collections.abc import Iterable
from functools import cache
import json
import logging
from pathlib import Path
import re
from urllib.parse import urlsplit

from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from app.models import Article, ArticleEnrichment, RawFeedItem, Source
from app.query_utils import iter_chunks
from app.release_matching import businesswire_original_url, release_identity
from app.schemas import ReleaseLinks

_LINKS = Path(__file__).resolve().parents[2] / "data" / "businesswire_links.json"
_REVIEWED = {
    "www.eatonvance.com": ("Eaton Vance (PDF)", "/content/dam/im/assets/publication/thought-leadership/press-release/"),
    "www.blackrock.com": ("BlackRock (PDF)", "/us/individual/literature/press-release/"),
    "www.c1fund.com": ("C1 Fund", "/news-events/press-releases/detail/"),
    "markets.financialcontent.com": ("FinancialContent", "/"),
}


@cache
def _reviewed_links() -> dict[str, str]:
    """Optional issuer releases and reviewed copies, keyed by the original wire ID."""
    try:
        values = json.loads(_LINKS.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError):
        logging.getLogger(__name__).warning("Could not read reviewed release links")
        return {}
    return values if isinstance(values, dict) else {}


def _reviewed_link(key: str) -> tuple[str, str] | None:
    url = _reviewed_links().get(key)
    if not isinstance(url, str) or not re.fullmatch(r"https://[a-z0-9.]+/[A-Za-z0-9._%/-]+", url):
        return None
    parts = urlsplit(url)
    name, prefix = _REVIEWED.get(parts.netloc, ("", ""))
    if not name or not parts.path.startswith(prefix) or ".." in url or "%" in url.replace("%20", ""):
        return None
    if name.endswith("(PDF)") and not parts.path.endswith(".pdf"):
        return None
    if parts.netloc == "markets.financialcontent.com" and "/article/bizwire-" not in parts.path:
        return None
    return name, url


def _feed_link(code: str, url: str, guid: str | None, key: str) -> tuple[str, str] | None:
    # A provider's own GUID is not a wire ID. Yahoo also requires an exact
    # published timestamp and headline on an already-associated raw row.
    if code == "yahoo":
        clean = url.split("?", 1)[0]
        if re.fullmatch(r"https://finance\.yahoo\.com/(?:[a-z-]+/){0,3}(?:articles|news)/[a-z0-9-]+\.html", clean):
            return "Yahoo Finance", clean
    if guid == key:
        if code == "marketminute" and re.fullmatch(r"https://mtrustcompany\.marketminute\.com/article/bizwire-[\w-]+", url):
            return "MarketMinute", url
        if code == "financialcontent" and re.fullmatch(r"https://markets\.chroniclejournal\.com/thepilotnews/article/bizwire-[\w-]+", url):
            return "FinancialContent", url
    return None


def release_links(db: Session, article_ids: Iterable[int]) -> dict[int, ReleaseLinks]:
    """Only unarchived, stopped page checks need links. Fetch one batch per page."""
    links: dict[int, ReleaseLinks] = {}
    for ids in iter_chunks(article_ids):
        rows = db.execute(
            select(Article.id, Article.canonical_url, ArticleEnrichment.page_url,
                   Source.code, RawFeedItem.raw_link, RawFeedItem.raw_guid)
            .join_from(Article, ArticleEnrichment, ArticleEnrichment.article_id == Article.id)
            .outerjoin(RawFeedItem, and_(
                RawFeedItem.article_id == Article.id,
                RawFeedItem.raw_title == Article.title,
                RawFeedItem.raw_pub_date == Article.published_at,
            ))
            .outerjoin(Source, Source.id == RawFeedItem.source_id)
            .where(Article.id.in_(ids))
            .order_by(Article.id, RawFeedItem.id)
        )
        for aid, canonical, page, code, url, guid in rows:
            identity = release_identity(page)
            if not identity or identity[0] != "businesswire" or identity[2] != "en":
                continue
            if release_identity(canonical) not in (None, identity):
                continue
            key = f"bw:{identity[1]}:en"
            # Prefer a manually verified issuer copy or explicit wire ID to a
            # syndicated Yahoo item. Never attach a raw row based on title alone.
            if aid in links and links[aid].alternate_name != "Yahoo Finance":
                continue
            choice = _reviewed_link(key) or _feed_link(code, url or "", guid, key)
            if choice:
                name, alternate = choice
                links[aid] = ReleaseLinks(original_url=businesswire_original_url(identity),
                                          alternate_name=name, alternate_url=alternate)
    return links
