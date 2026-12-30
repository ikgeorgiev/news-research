"""Get the full text of an opened article that has none, from the wire that published it."""
from __future__ import annotations

import logging

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.financialcontent.structured_body import save_reader_document
from app.models import Article, Source
from app.reader_archive import build_publisher_document
from app.release_matching import release_identity
from app.source_page_cache import fetch_source_page_html
from app.sources import PAGE_FETCH_CONFIGS
from app.utils import to_utc

logger = logging.getLogger(__name__)
# Business Wire refuses most page requests, and a refusal also ends its live checks of that page.
ON_REQUEST_SOURCES = ("prnewswire", "globenewswire")


def request_reader_archive(db: Session, article_id: int, *, timeout_seconds: int) -> bool:
    """Return whether the text is now saved. The usual limits on publisher requests apply."""
    article = db.get(Article, article_id)
    identity = release_identity(article.canonical_url) if article else None
    if identity is None or identity[0] not in ON_REQUEST_SOURCES:
        return False
    source_code = identity[0]
    if not db.scalar(select(Source.enabled).where(Source.code == source_code)):
        return False
    url = article.canonical_url
    metadata = {
        "source_code": source_code, "page_url": url, "article_url": url, "title": article.title,
        "published_at": to_utc(article.published_at).isoformat(),
    }
    db.rollback()  # Hold no database connection while the publisher answers.
    page = fetch_source_page_html(url, timeout_seconds, PAGE_FETCH_CONFIGS[source_code])
    if page is None:
        return False
    try:
        # The reader has just opened this article, so it is not news to alert about.
        save_reader_document(db, article_id, build_publisher_document(page, **metadata), alert=False)
    except ValueError as exc:
        logger.info("Page not usable as full text article_id=%s: %s", article_id, exc)
        return False
    return True
