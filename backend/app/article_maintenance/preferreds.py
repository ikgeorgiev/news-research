"""Match saved articles again after the preferred list or the matching rules change."""
from __future__ import annotations

from collections.abc import Callable

from sqlalchemy import and_, delete, or_, select
from sqlalchemy.orm import Session

from app.models import Article, ArticleBody, ArticlePreferred, ArticleTicker, PreferredScan, Ticker
from app.preferred_links import insert_missing, listed_funds, named_preferreds, saved_body_text
from app.preferreds import PreferredList, get_preferreds
from app.push_scopes import without_new_alerts
from app.utils import to_utc

BATCH_SIZE = 50


def refresh_preferred_links(db: Session, should_stop: Callable[[], bool] = lambda: False) -> int:
    """Rescan each fund whose list changed. Return how many articles changed. Makes no requests."""
    current = get_preferreds()
    if not current.issues:
        return 0  # A missing file is not an instruction to forget every link.
    scanned = {row.ticker_id: row for row in db.scalars(select(PreferredScan))}
    funds = db.execute(
        select(Ticker.id, Ticker.symbol)
        .where(or_(Ticker.symbol.in_(current.by_fund), Ticker.id.in_(scanned)))
        .order_by(Ticker.symbol)
    ).all()
    changed = 0
    for ticker_id, symbol in funds:
        fingerprint = current.fingerprints.get(symbol, "")
        scan = scanned.get(ticker_id)
        if scan is not None and scan.fingerprint == fingerprint:
            continue
        after = 0
        while (batch := _load_batch(db, ticker_id, after)) and not should_stop():
            changed += _relink(db, batch, current)
            db.commit()
            after = batch[-1][0].id
        if should_stop():
            return changed  # The fund keeps its old fingerprint and is scanned from the start next time.
        db.merge(PreferredScan(ticker_id=ticker_id, fingerprint=fingerprint))
        db.commit()
    return changed


def _load_batch(db: Session, ticker_id: int, after: int):
    return db.execute(
        select(Article, ArticleBody.body_json)
        .join(ArticleTicker, ArticleTicker.article_id == Article.id)
        .outerjoin(ArticleBody, ArticleBody.article_id == Article.id)
        .where(ArticleTicker.ticker_id == ticker_id, Article.id > after)
        .order_by(Article.id)
        .limit(BATCH_SIZE)
    ).all()


def _relink(db: Session, batch, listed: PreferredList) -> int:
    article_ids = [article.id for article, _ in batch]
    funds = listed_funds(db, article_ids, listed)
    linked: dict[int, set[str]] = {}
    for article_id, symbol in db.execute(
        select(ArticlePreferred.article_id, ArticlePreferred.symbol).where(ArticlePreferred.article_id.in_(article_ids))
    ):
        linked.setdefault(article_id, set()).add(symbol)

    added: list[dict] = []
    removed: list[tuple[int, str]] = []
    for article, body_json in batch:
        body = saved_body_text(body_json)
        named = named_preferreds(article, body, funds.get(article.id, {}), listed)
        before = linked.get(article.id, set())
        added += [
            {"article_id": article.id, "symbol": symbol, "ticker_id": ticker_id}
            for symbol, ticker_id in named.items() if symbol not in before
        ]
        published = to_utc(article.published_at).date()
        # Without a saved body, an earlier link may come from a page that is no longer at hand.
        # That is not enough for an issue that had already matured.
        removed += [
            (article.id, symbol) for symbol in before - named.keys()
            if body or symbol not in listed.by_symbol or listed.by_symbol[symbol].had_matured(published)
        ]
    for article_id, symbol in removed:
        db.execute(delete(ArticlePreferred).where(
            and_(ArticlePreferred.article_id == article_id, ArticlePreferred.symbol == symbol)
        ))
    if added:
        with without_new_alerts(db, sorted({row["article_id"] for row in added})):
            insert_missing(db, ArticlePreferred, added)
    return len({row["article_id"] for row in added} | {article_id for article_id, _ in removed})
