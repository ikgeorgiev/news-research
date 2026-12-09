"""Article URL/title matching, deduplication resolution, and upsert persistence."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import feedparser
from sqlalchemy import and_, desc, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.constants import TITLE_DEDUP_WINDOW_HOURS
from app.models import Article, RawFeedItem, Source
from app.pg_utils import acquire_article_dedupe_locks
from app.release_matching import release_identity, select_release_candidate
from app.utils import (
    GENERAL_SOURCE_CODE,
    article_content_hash,
    normalize_title,
    sha256_str,
    to_utc,
)


def clamp_label(value: str | None, max_len: int = 120) -> str:
    text = (value or "").strip()
    if len(text) <= max_len:
        return text
    return text[:max_len]


def extract_provider(entry: feedparser.FeedParserDict, fallback: str) -> str:
    source = entry.get("source")
    if isinstance(source, dict):
        title = source.get("title")
        if title:
            return clamp_label(str(title))
    if isinstance(source, str) and source.strip():
        return clamp_label(source)
    return clamp_label(fallback)


@dataclass(slots=True)
class ArticleMatch:
    article: Article | None = None
    matched_by_url: bool = False


def find_title_window_match(
    db: Session,
    *,
    title_hash: str,
    window_start: datetime,
    window_end: datetime,
    exclude_source_code: str | None = None,
    identity: tuple[str, str, str] | None = None,
    summary: str | None = None,
) -> Article | None:
    conditions = [
        or_(Article.title_normalized_hash == title_hash, Article.cluster_key == title_hash),
        Article.published_at >= window_start,
        Article.published_at <= window_end,
    ]
    if exclude_source_code and identity is None:
        has_excluded_source = (
            select(1)
            .select_from(RawFeedItem)
            .join(Source, Source.id == RawFeedItem.source_id)
            .where(
                and_(
                    RawFeedItem.article_id == Article.id,
                    Source.code == exclude_source_code,
                )
            )
            .correlate(Article)
            .exists()
        )
        has_any_raw = (
            select(1)
            .select_from(RawFeedItem)
            .where(RawFeedItem.article_id == Article.id)
            .correlate(Article)
            .exists()
        )
        conditions.append(has_any_raw)
        conditions.append(~has_excluded_source)
    # Older exact-URL corrections updated cluster_key but left the former title
    # hash. Check the stored headline before using either index as a title match.
    rows = db.scalars(select(Article).where(and_(*conditions)).order_by(desc(Article.id)))
    candidates = [article for article in rows if sha256_str(normalize_title(article.title)) == title_hash]
    return select_release_candidate(db, candidates, identity=identity, summary=summary)


def find_matching_article(
    db: Session,
    *,
    url_hash: str,
    title_hash: str,
    window_start: datetime,
    window_end: datetime,
    source_code: str,
    canonical_url: str | None = None,
    raw_guid: str | None = None,
    summary: str | None = None,
) -> ArticleMatch:
    article = db.scalar(select(Article).where(Article.canonical_url_hash == url_hash))
    if article is not None:
        return ArticleMatch(article=article, matched_by_url=True)

    exclude_source_code = source_code if source_code == GENERAL_SOURCE_CODE else None
    article = find_title_window_match(
        db,
        title_hash=title_hash,
        window_start=window_start,
        window_end=window_end,
        exclude_source_code=exclude_source_code,
        identity=release_identity(canonical_url, raw_guid, source_code),
        summary=summary,
    )
    if article is not None:
        return ArticleMatch(article=article, matched_by_url=False)
    return ArticleMatch()


def upsert_article(
    db: Session,
    *,
    source_code: str,
    canonical_url: str,
    title: str,
    summary: str | None,
    published_at: datetime,
    source_name: str,
    provider_name: str,
    allow_url_match_overwrite: bool = True,
    published_at_is_fallback: bool = False,
    raw_guid: str | None = None,
) -> tuple[Article, bool, bool]:
    url_hash = sha256_str(canonical_url)
    title_hash = sha256_str(normalize_title(title))

    source_name = clamp_label(source_name)
    provider_name = clamp_label(provider_name)
    acquire_article_dedupe_locks(db, url_hash, title_hash)

    window_start = published_at - timedelta(hours=TITLE_DEDUP_WINDOW_HOURS)
    window_end = published_at + timedelta(hours=TITLE_DEDUP_WINDOW_HOURS)

    match = find_matching_article(
        db,
        url_hash=url_hash,
        title_hash=title_hash,
        window_start=window_start,
        window_end=window_end,
        source_code=source_code,
        canonical_url=canonical_url,
        raw_guid=raw_guid,
        summary=summary,
    )
    article = match.article
    matched_by_url = match.matched_by_url
    created = False

    if article is None:
        new_article = Article(
            canonical_url=canonical_url,
            canonical_url_hash=url_hash,
            title=title,
            summary=summary,
            published_at=published_at,
            source_name=source_name,
            provider_name=provider_name,
            content_hash=article_content_hash(title_hash, summary),
            title_normalized_hash=title_hash,
            cluster_key=title_hash,
        )
        try:
            with db.begin_nested():
                db.add(new_article)
                db.flush()
            article = new_article
            created = True
        except IntegrityError:
            match = find_matching_article(
                db,
                url_hash=url_hash,
                title_hash=title_hash,
                window_start=window_start,
                window_end=window_end,
                source_code=source_code,
                canonical_url=canonical_url,
                raw_guid=raw_guid,
                summary=summary,
            )
            article = match.article
            matched_by_url = match.matched_by_url
            if article is None:
                raise

    if article is None:
        raise RuntimeError("article upsert failed to resolve target row")

    if not created and (not matched_by_url or allow_url_match_overwrite):
        if matched_by_url:
            # Same URL, exact source — safe to overwrite all fields.
            article.title = title
            article.source_name = source_name
            article.provider_name = provider_name
            if summary:
                article.summary = summary
        elif summary and len(summary) > len(article.summary or ""):
            # Syndicated copies can enrich the summary while retaining attribution.
            article.summary = summary
        article.title_normalized_hash = title_hash
        article.cluster_key = title_hash
        article.content_hash = article_content_hash(title_hash, article.summary)
        if article.published_at is None or (
            not published_at_is_fallback and to_utc(published_at) > to_utc(article.published_at)
        ):
            article.published_at = published_at

    return article, created, matched_by_url
