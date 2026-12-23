"""Push subscription scope normalization, watermark tracking, and payload encoding."""
from __future__ import annotations

from dataclasses import dataclass
import json
import logging
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.article_filters import GENERAL_UNMAPPED_PROVIDER, build_article_query
from app.config import Settings
from app.models import Article, ArticleTicker, PushSubscription, Ticker
from app.query_utils import iter_chunks
from app.sources import has_republisher_attribution
from app.utils import sha256_str

# Share the push_alerts logger so operational filters and test assertions observe scope warnings.
logger = logging.getLogger("app.push_alerts")

ALL_SCOPE_KEY = "all"
# RFC 8291 section 4 reserves 103 bytes of the 4096-byte record for encryption.
MAX_PUSH_PLAINTEXT_BYTES = 3993


def hash_manage_token(token: str) -> str:
    return sha256_str(token)


@dataclass(frozen=True, slots=True)
class PushScopeQuery:
    key: str
    tickers: tuple[str, ...]
    provider: str | None
    q: str | None
    include_unmapped_from_provider: str | None


@dataclass(frozen=True, slots=True)
class NormalizedPushWatchlist:
    id: str
    name: str | None
    tickers: tuple[str, ...]
    provider: str | None
    q: str | None

    def to_payload(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "tickers": list(self.tickers),
            "provider": self.provider,
            "q": self.q,
        }

    def to_scope_query(self) -> PushScopeQuery:
        provider_is_general = (
            isinstance(self.provider, str)
            and self.provider.strip().lower() == GENERAL_UNMAPPED_PROVIDER.lower()
        )
        return PushScopeQuery(
            key=f"watchlist:{self.id}",
            tickers=self.tickers,
            provider=self.provider,
            q=self.q,
            include_unmapped_from_provider=(
                GENERAL_UNMAPPED_PROVIDER
                if not self.tickers and provider_is_general
                else None
            ),
        )


@dataclass(frozen=True, slots=True)
class NormalizedPushScopes:
    include_all_news: bool
    watchlists: tuple[NormalizedPushWatchlist, ...]

    def to_payload(self) -> dict[str, Any]:
        return {
            "include_all_news": self.include_all_news,
            "watchlists": [watchlist.to_payload() for watchlist in self.watchlists],
        }

    def scope_queries(self) -> list[PushScopeQuery]:
        queries: list[PushScopeQuery] = []
        if self.include_all_news:
            queries.append(
                PushScopeQuery(
                    key=ALL_SCOPE_KEY,
                    tickers=(),
                    provider=None,
                    q=None,
                    include_unmapped_from_provider=GENERAL_UNMAPPED_PROVIDER,
                )
            )
        queries.extend(watchlist.to_scope_query() for watchlist in self.watchlists)
        return queries


@dataclass(slots=True)
class PreparedSubscriptionDispatch:
    scopes_payload: dict[str, Any]
    stable_watermarks: dict[str, int]
    advanced_watermarks: dict[str, int]
    fresh_ids_by_scope: dict[str, list[int]]
    payload: dict[str, Any] | None


def _normalize_watchlist_scope(item: dict[str, Any]) -> NormalizedPushWatchlist | None:
    watchlist_id = str(item.get("id", "")).strip()
    if not watchlist_id:
        return None

    tickers: list[str] = []
    raw_tickers = item.get("tickers")
    if isinstance(raw_tickers, list):
        seen_tickers: set[str] = set()
        for ticker in raw_tickers:
            ticker_text = str(ticker).strip().upper()
            if not ticker_text or ticker_text in seen_tickers:
                continue
            seen_tickers.add(ticker_text)
            tickers.append(ticker_text)

    raw_provider = item.get("provider")
    provider = raw_provider.strip() if isinstance(raw_provider, str) and raw_provider.strip() else None
    raw_q = item.get("q")
    q = raw_q.strip() if isinstance(raw_q, str) and raw_q.strip() else None
    raw_name = item.get("name")
    name = raw_name.strip() if isinstance(raw_name, str) and raw_name.strip() else None
    return NormalizedPushWatchlist(
        id=watchlist_id,
        name=name,
        tickers=tuple(tickers),
        provider=provider,
        q=q,
    )


def coerce_normalized_scopes(
    payload: dict[str, Any] | NormalizedPushScopes | None,
) -> NormalizedPushScopes:
    if isinstance(payload, NormalizedPushScopes):
        return payload

    raw = payload if isinstance(payload, dict) else {}
    include_all_news = bool(raw.get("include_all_news", True))
    watchlists: list[NormalizedPushWatchlist] = []
    raw_watchlists = raw.get("watchlists")
    if isinstance(raw_watchlists, list):
        seen_ids: set[str] = set()
        for item in raw_watchlists:
            if not isinstance(item, dict):
                continue
            watchlist = _normalize_watchlist_scope(item)
            if watchlist is None or watchlist.id in seen_ids:
                continue
            seen_ids.add(watchlist.id)
            watchlists.append(watchlist)
    return NormalizedPushScopes(
        include_all_news=include_all_news,
        watchlists=tuple(watchlists),
    )


def normalize_scopes(payload: dict[str, Any] | None) -> dict[str, Any]:
    return coerce_normalized_scopes(payload).to_payload()


def _build_scope_query(db: Session, *, scope_query: PushScopeQuery):
    return build_article_query(
        db,
        tickers=list(scope_query.tickers) or None,
        provider=scope_query.provider,
        q=scope_query.q,
        include_unmapped_from_provider=scope_query.include_unmapped_from_provider,
    )


def _scope_max_article_id(db: Session, scope_query: PushScopeQuery) -> int:
    query = _build_scope_query(db, scope_query=scope_query)
    value = db.scalar(query.with_only_columns(func.max(Article.id)).order_by(None))
    return int(value or 0)


def _scope_new_article_ids(
    db: Session,
    *,
    scope_query: PushScopeQuery,
    after_id: int,
    limit: int,
) -> list[int]:
    query = _build_scope_query(db, scope_query=scope_query)
    rows = db.execute(
        query.with_only_columns(Article.id)
        .where(Article.id > after_id)
        .order_by(Article.id.asc())
        .limit(limit)
    ).all()
    return [int(article_id) for (article_id,) in rows]


def _normalize_last_notified(
    payload: dict[str, Any] | None,
    *,
    subscription_context: str | None = None,
) -> dict[str, int]:
    result: dict[str, int] = {}
    context_suffix = f" ({subscription_context})" if subscription_context else ""
    if not isinstance(payload, dict):
        return result
    for key, value in payload.items():
        try:
            parsed = int(value)
        except (TypeError, ValueError, OverflowError):
            logger.warning(
                "Ignoring invalid push watermark for scope=%s: value=%r is not an integer%s",
                key,
                value,
                context_suffix,
            )
            continue
        if parsed < 0 or isinstance(value, (bool, float)):
            logger.warning(
                "Ignoring invalid push watermark for scope=%s: value=%r must be a nonnegative integer%s",
                key,
                value,
                context_suffix,
            )
            continue
        result[str(key)] = parsed
    return result


def seed_last_notified_watermarks(
    db: Session,
    *,
    scopes: dict[str, Any] | NormalizedPushScopes,
    existing: dict[str, Any] | None = None,
    subscription_context: str | None = None,
) -> tuple[dict[str, int], dict[str, int]]:
    normalized_scopes = coerce_normalized_scopes(scopes)
    previous = _normalize_last_notified(
        existing,
        subscription_context=subscription_context,
    )
    seeded: dict[str, int] = {}
    next_state: dict[str, int] = {}
    for scope_query in normalized_scopes.scope_queries():
        prev = previous.get(scope_query.key)
        if prev is not None:
            next_state[scope_query.key] = prev
            continue
        max_id = _scope_max_article_id(db, scope_query)
        next_state[scope_query.key] = max_id
        seeded[scope_query.key] = max_id
    return next_state, seeded


def _article_tickers_map(db: Session, article_ids: list[int]) -> dict[int, list[str]]:
    if not article_ids:
        return {}
    rows = []
    for chunk in iter_chunks(article_ids):
        rows.extend(
            db.execute(
                select(ArticleTicker.article_id, Ticker.symbol)
                .join(Ticker, Ticker.id == ArticleTicker.ticker_id)
                .where(ArticleTicker.article_id.in_(chunk), Ticker.active.is_(True))
                .order_by(ArticleTicker.article_id.asc(), Ticker.symbol.asc())
            ).all()
        )
    mapped: dict[int, list[str]] = {}
    for article_id, symbol in rows:
        mapped.setdefault(int(article_id), []).append(str(symbol))
    return mapped


def build_push_payload(
    db: Session,
    *,
    article_ids: list[int],
    scope_keys: list[str],
) -> dict[str, Any]:
    rows: list[Article] = []
    for chunk in iter_chunks(article_ids):
        rows.extend(db.scalars(select(Article).where(Article.id.in_(chunk))).all())
    rows.sort(key=lambda row: row.id, reverse=True)
    if not rows:
        return {}

    tickers_by_article = _article_tickers_map(db, [row.id for row in rows])
    all_tickers: list[str] = []
    seen_tickers: set[str] = set()
    for row in rows:
        for ticker in tickers_by_article.get(row.id, []):
            if ticker in seen_tickers:
                continue
            seen_tickers.add(ticker)
            all_tickers.append(ticker)

    newest = rows[0]
    count = len(rows)
    ticker_text = ", ".join(all_tickers[:5]) if all_tickers else "General"
    headline = newest.title
    if has_republisher_attribution(newest.provider_name, newest.canonical_url):
        headline = f"{newest.provider_name} · {headline}"
    body = f"{ticker_text}{'...' if len(all_tickers) > 5 else ''}\n{headline}"
    return {
        "kind": "news_alert",
        "title": f"CEF News: {count} new article{'s' if count != 1 else ''}",
        "body": body,
        "url": "/",
        "article_ids": [row.id for row in rows],
        "scope_keys": scope_keys,
        "dedupe_key": f"push:{newest.id}",
        "tag": f"cef-news-{newest.id}",
    }


def prepare_subscription_dispatch(
    db: Session,
    settings: Settings,
    subscription: PushSubscription,
) -> PreparedSubscriptionDispatch | None:
    scopes = coerce_normalized_scopes(subscription.alert_scopes_json)
    scope_queries = scopes.scope_queries()
    if not scope_queries:
        subscription.alert_scopes_json = scopes.to_payload()
        return None

    stable_watermarks, _ = seed_last_notified_watermarks(
        db,
        scopes=scopes,
        existing=subscription.last_notified_json,
        subscription_context=f"subscription_id={subscription.id}",
    )
    advanced_watermarks = dict(stable_watermarks)
    article_ids: set[int] = set()
    fresh_ids_by_scope: dict[str, list[int]] = {}
    touched_scope_keys: list[str] = []

    for scope_query in scope_queries:
        previous = int(stable_watermarks.get(scope_query.key, 0) or 0)
        fresh_ids = _scope_new_article_ids(
            db,
            scope_query=scope_query,
            after_id=previous,
            limit=settings.push_max_per_cycle,
        )
        if not fresh_ids:
            continue
        article_ids.update(fresh_ids)
        fresh_ids_by_scope[scope_query.key] = fresh_ids
        touched_scope_keys.append(scope_query.key)

    payload = None
    if article_ids:
        payload = build_push_payload(
            db,
            article_ids=sorted(article_ids, reverse=True),
            scope_keys=sorted(set(touched_scope_keys)),
        )

    return PreparedSubscriptionDispatch(
        scopes_payload=scopes.to_payload(),
        stable_watermarks=stable_watermarks,
        advanced_watermarks=advanced_watermarks,
        fresh_ids_by_scope=fresh_ids_by_scope,
        payload=payload or None,
    )


def build_vapid_sub_claim(raw: str) -> str:
    value = raw.strip()
    if not value:
        return value
    if value.startswith(("mailto:", "https://", "http://")):
        return value
    if "@" in value:
        return f"mailto:{value}"
    return value


def encode_push_payload(payload: dict[str, Any]) -> bytes:
    def encode(message: dict[str, Any]) -> bytes:
        return json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    data = encode(payload)
    if len(data) <= MAX_PUSH_PLAINTEXT_BYTES:
        return data

    # The reader refreshes from the API on push. Keep the full delivery ledger
    # on the server even when optional detail cannot fit in one notification.
    preview = payload.copy()
    body = preview["body"]
    if len(body) > 240:
        preview["body"] = body[:239] + "…"
    for optional in ("scope_keys", "article_ids"):
        data = encode(preview)
        if len(data) <= MAX_PUSH_PLAINTEXT_BYTES:
            return data
        preview.pop(optional)
    return encode(preview)
