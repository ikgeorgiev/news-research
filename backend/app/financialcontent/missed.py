"""Fund releases from Business Wire that came without their text, read from FinancialContent's copy.

Business Wire turns automatic readers away, and its feed has only a headline and a sentence. A
release that came out while the app was closed therefore has no text, and lacks some or all of
its symbols. The address of the copy follows from the headline and the day. The site keeps one
page for each address, so the wire number in the page decides which release it belongs to.
"""
from __future__ import annotations

from collections.abc import Callable, Collection
from datetime import datetime, timedelta, timezone
import re
import time
from zoneinfo import ZoneInfo

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.article_maintenance import upsert_article_tickers
from app.financialcontent.financialcontent_adapter import parse_article
from app.financialcontent.listings import BASE, MAX_RELEASE_AGE
from app.financialcontent.selection import candidate_reason
from app.financialcontent.structured_body import build_reader_document, save_reader_document
from app.financialcontent.title_names import load_selection_context
from app.models import Article, ArticleBody, ArticleTicker
from app.pg_utils import acquire_article_dedupe_locks
from app.push_scopes import skip_alerts
from app.release_matching import release_identity
from app.sse import notify_new_articles
from app.ticker_context import load_ticker_context
from app.ticker_extraction import verified_ticker_hits
from app.utils import to_utc

# The readers of the live listings go first.
SETTLING = timedelta(minutes=30)


def copy_url(title: str, published_at: datetime) -> str:
    """The address the site gives a Business Wire release."""
    day = published_at.astimezone(ZoneInfo("America/New_York"))
    slug = re.sub(r"[^\w\s-]", "", title.lower().replace("&", " and "), flags=re.ASCII)
    slug = re.sub(r"[\s_-]+", "-", slug).strip("-")
    return f"{BASE}/article/" + f"bizwire-{day.year}-{day.month}-{day.day}-{slug}"[:255]


def next_copy(factory: Callable[[], Session], settled: Collection[str]) -> str | None:
    """The copy to read next. Releases without any symbol come first, then the newest."""
    has_symbol = select(ArticleTicker.article_id).where(ArticleTicker.article_id == Article.id).exists()
    has_text = select(ArticleBody.article_id).where(ArticleBody.article_id == Article.id).exists()
    with factory() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SET LOCAL statement_timeout='5s'"))
        rows = db.execute(
            select(Article.title, Article.published_at, Article.canonical_url, has_symbol)
            .where(
                Article.canonical_url.contains("businesswire.com/news/home/"),
                Article.published_at < datetime.now(timezone.utc) - SETTLING,
                ~has_text,
            )
            .order_by(has_symbol, Article.published_at.desc())
        ).all()
        context = load_selection_context(db) if rows else None
    for title, published_at, canonical_url, about_a_fund in rows:
        wire = release_identity(canonical_url)
        if wire is None or wire[2] != "en":
            continue
        url = copy_url(title, to_utc(published_at))
        if url not in settled and (about_a_fund or candidate_reason(title, context)):
            return url
    return None


def fill_in(factory: Callable[[], Session], url: str, content: bytes) -> str:
    """Give the release in this copy its text and all its symbols. Return what came of it."""
    with factory() as db:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SET LOCAL statement_timeout='5s'"))
            db.execute(text("SET LOCAL lock_timeout='4s'"))
        context = load_ticker_context(db)
        entry = parse_article(content, article_url=url, context=context)
        wire = release_identity(entry["source"]["href"])
        assert wire is not None
        same_number = select(Article).where(Article.canonical_url.contains(f"businesswire.com/news/home/{wire[1]}/"))
        article = next((a for a in db.scalars(same_number) if release_identity(a.canonical_url) == wire), None)
        if article is None:
            return "another release"
        acquire_article_dedupe_locks(db, article.canonical_url_hash, article.title_normalized_hash)
        db.refresh(article)
        if time.time() - to_utc(article.published_at).timestamp() > MAX_RELEASE_AGE:
            skip_alerts(db, article.id)
        hits = verified_ticker_hits("financialcontent", entry["_page_ticker_hits"])
        upsert_article_tickers(db, article.id, hits, context.symbol_to_id)
        try:
            document = build_reader_document(content, entry)
        except ValueError as exc:
            db.commit()
            outcome = f"symbols only: {exc}"
        else:
            # Also commits the symbols, and then matches the preferreds that the text names.
            outcome = save_reader_document(db, article.id, document)
        notify_new_articles(db, 0)
    return outcome
