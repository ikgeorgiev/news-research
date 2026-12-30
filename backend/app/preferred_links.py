"""Which preferreds and notes an article names, based on its text and its funds."""
from __future__ import annotations

from collections.abc import Collection, Mapping
from contextlib import nullcontext
import json
import logging
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.models import Article, ArticleBody, ArticlePreferred, ArticleTicker, Ticker
from app.preferreds import PreferredList, get_preferreds, is_about_preferreds, match_preferreds
from app.push_scopes import without_new_alerts
from app.sse import notify_new_articles
from app.ticker_extraction import _extract_article_body
from app.utils import html_to_plain_text, strip_noise_elements, to_utc

logger = logging.getLogger(__name__)


def insert_missing(db: Session, model: type, rows: list[dict[str, Any]]) -> int:
    """Insert rows, leaving any that already exist or that another writer adds first."""
    if not rows:
        return 0
    insert = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
    keys = model.__table__.primary_key.columns
    return len(db.execute(insert(model).values(rows).on_conflict_do_nothing().returning(*keys)).all())


def body_text(document: Mapping[str, Any]) -> str:
    """One line per paragraph, list item and table row, so names never join across them."""
    lines: list[str] = []
    for block in document["blocks"]:
        if block["type"] == "table":
            lines.append(block["caption"])
            lines.extend(" | ".join(cell["text"] for cell in row) for row in block["rows"])
        elif block["type"] == "list":
            lines.extend(block["items"])
        else:
            lines.append(block["text"])
    return "\n".join(lines)


def saved_body_text(body_json: str | None) -> str:
    try:
        return body_text(json.loads(body_json)) if body_json else ""
    except (KeyError, TypeError, ValueError):
        return ""  # The reader reports a damaged copy. Here it only means there is no full text.


def listed_funds(db: Session, article_ids: Collection[int], listed: PreferredList) -> dict[int, dict[str, int]]:
    """The funds of each article that have listed preferreds, as {article: {fund symbol: ticker id}}."""
    funds: dict[int, dict[str, int]] = {}
    if listed.issues:
        for article_id, symbol, ticker_id in db.execute(
            select(ArticleTicker.article_id, Ticker.symbol, Ticker.id)
            .join(Ticker, Ticker.id == ArticleTicker.ticker_id)
            .where(ArticleTicker.article_id.in_(article_ids), Ticker.symbol.in_(listed.by_fund))
        ):
            funds.setdefault(article_id, {})[symbol] = ticker_id
    return funds


def named_preferreds(article: Article, body: str, funds: Mapping[str, int], listed: PreferredList) -> dict[str, int]:
    """The preferreds an article names, with the ticker id of the fund that issued each.

    A headline about preferreds or notes also adds the symbols of the funds themselves.
    """
    text = "\n".join(filter(None, (article.title, article.summary, body)))
    published = to_utc(article.published_at).date()
    found = match_preferreds(text, {fund: listed.by_fund[fund] for fund in funds}, published)
    named = {symbol: funds[listed.by_symbol[symbol].fund] for symbol in found}
    return {**named, **funds} if is_about_preferreds(article.title) else named


def link_preferreds(db: Session, article: Article, *, body: str = "", page_html: str | None = None) -> bool:
    """Link the preferreds an article names. Return whether any link is new.

    Earlier links stay, because a feed summary can say less than the page they came from.
    """
    listed = get_preferreds()
    funds = listed_funds(db, [article.id], listed).get(article.id)
    if not funds:
        return False
    if page_html:
        body = _extract_article_body(page_html) or html_to_plain_text(strip_noise_elements(page_html))
    return insert_missing(db, ArticlePreferred, [
        {"article_id": article.id, "symbol": symbol, "ticker_id": ticker_id}
        for symbol, ticker_id in named_preferreds(article, body, funds, listed).items()
    ]) > 0


def link_saved_body(db: Session, article_id: int, document: Mapping[str, Any], *, alert: bool = True) -> None:
    """Match a newly saved full text. A failure here never undoes the saved text."""
    try:
        article = db.get(Article, article_id)
        if article is None:
            return
        with nullcontext() if alert else without_new_alerts(db, [article_id]):
            linked = link_preferreds(db, article, body=body_text(document))
        if not linked:
            return
        db.commit()
        notify_new_articles(db, 0)
    except SQLAlchemyError:
        db.rollback()
        logger.warning("Preferreds not matched article_id=%s", article_id, exc_info=True)


def relink_from_saved_text(db: Session, article: Article) -> None:
    """Match again after an article gains a fund."""
    body = db.scalar(select(ArticleBody.body_json).where(ArticleBody.article_id == article.id))
    link_preferreds(db, article, body=saved_body_text(body))


def merge_preferred_links(db: Session, winner_id: int, duplicate_ids: Collection[int]) -> None:
    rows = db.scalars(
        select(ArticlePreferred).where(ArticlePreferred.article_id.in_([winner_id, *duplicate_ids]))
    ).all()
    kept = {row.symbol for row in rows if row.article_id == winner_id}
    for row in rows:
        if row.article_id == winner_id:
            continue
        if row.symbol in kept:
            db.delete(row)
        else:
            row.article_id = winner_id
            kept.add(row.symbol)
