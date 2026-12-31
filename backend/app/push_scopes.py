"""Push eligibility, per-browser receipts and payload encoding."""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
import json
import logging
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.article_filters import GENERAL_UNMAPPED_PROVIDER, build_article_query
from app.config import Settings
from app.models import Article, ArticlePreferred, ArticleTicker, PushReceipt, PushSubscription, Ticker
from app.preferreds import get_preferreds
from app.query_utils import active_preferred_links, iter_chunks
from app.sources import has_republisher_attribution
from app.utils import sha256_str

# Share the push_alerts logger so operational filters and test assertions observe scope warnings.
logger = logging.getLogger("app.push_alerts")

ALL_SCOPE_KEY = "all"
PREFERREDS_SCOPE_KEY = "preferreds"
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
    preferreds: bool = False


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
            tickers=tuple(sorted(self.tickers)),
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
    include_preferreds: bool = False

    def to_payload(self) -> dict[str, Any]:
        return {
            "include_all_news": self.include_all_news,
            "include_preferreds": self.include_preferreds,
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
        if self.include_preferreds:
            queries.append(
                PushScopeQuery(
                    key=PREFERREDS_SCOPE_KEY,
                    tickers=(),
                    provider=None,
                    q=None,
                    include_unmapped_from_provider=None,
                    preferreds=True,
                )
            )
        queries.extend(watchlist.to_scope_query() for watchlist in self.watchlists)
        return queries


@dataclass(slots=True)
class PreparedSubscriptionDispatch:
    watermarks: dict[str, int]
    payload: dict[str, Any]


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
        include_preferreds=bool(raw.get("include_preferreds", False)),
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
        preferreds=scope_query.preferreds,
    )


def _scope_max_article_id(db: Session, scope_query: PushScopeQuery) -> int:
    query = _build_scope_query(db, scope_query=scope_query)
    value = db.scalar(query.with_only_columns(func.max(Article.id)).order_by(None))
    return int(value or 0)


def unseen_article_ids(db: Session, scope: PushScopeQuery, subscription_id: int | None):
    # IDs identify articles but say nothing about commit order or when a
    # post-commit ticker match made an article eligible for this browser.
    seen = select(PushReceipt.article_id).where(
        PushReceipt.subscription_id == subscription_id,
        PushReceipt.article_id == Article.id,
    ).exists()
    return _build_scope_query(db, scope_query=scope).with_only_columns(Article.id).where(~seen)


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


def _import_legacy_receipts(db: Session, subscription: PushSubscription) -> None:
    """Preserve existing subscribers' history without swallowing pending alerts."""
    if subscription.receipts_initialized:
        return
    scopes = coerce_normalized_scopes(subscription.alert_scopes_json)
    cutoffs, _ = seed_last_notified_watermarks(
        db, scopes=scopes, existing=subscription.last_notified_json,
        subscription_context=f"subscription_id={subscription.id}",
    )
    history = set()
    for scope in scopes.scope_queries():
        if cutoff := cutoffs[scope.key]:
            history.update(db.scalars(unseen_article_ids(db, scope, subscription.id).where(Article.id <= cutoff)))
    db.add_all(PushReceipt(subscription=subscription, article_id=key) for key in history)
    subscription.last_notified_json = cutoffs
    subscription.receipts_initialized = True
    db.flush()


def configure_push_scopes(db: Session, subscription: PushSubscription, scopes: dict[str, Any]) -> dict[str, int]:
    """Start new filters at their visible snapshot. Preserve already pending matches."""
    previous = {}
    if subscription.id is not None and subscription.active:
        _import_legacy_receipts(db, subscription)
        previous = {s.key: s for s in coerce_normalized_scopes(subscription.alert_scopes_json).scope_queries()}
    current = coerce_normalized_scopes(scopes).scope_queries()
    added = [scope for scope in current if previous.get(scope.key) != scope]
    watermarks = {s.key: subscription.last_notified_json.get(s.key, 0) for s in current if s not in added}
    seeded = {}
    if added:
        history = set()
        for scope in added:
            history.update(db.scalars(unseen_article_ids(db, scope, subscription.id)))
            seeded[scope.key] = _scope_max_article_id(db, scope)
        for scope in previous.values():
            if not history:
                break
            history.difference_update(db.scalars(unseen_article_ids(db, scope, subscription.id)))
        db.add_all(PushReceipt(subscription=subscription, article_id=key) for key in history)
    subscription.receipts_initialized = True
    subscription.alert_scopes_json = scopes
    subscription.last_notified_json = {**watermarks, **seeded}
    return seeded


def skip_alerts(db: Session, article_id: int) -> None:
    """Old news: no browser gets an alert for it, whatever it matches now or later."""
    told = select(PushReceipt.subscription_id).where(PushReceipt.article_id == article_id)
    for subscription_id in db.scalars(
        select(PushSubscription.id).where(PushSubscription.active.is_(True), PushSubscription.id.not_in(told))
    ).all():
        db.add(PushReceipt(subscription_id=subscription_id, article_id=article_id))
    db.flush()


@contextmanager
def without_new_alerts(db: Session, article_ids: list[int]) -> Iterator[None]:
    """Matches added to saved articles are history. Alerts that were already pending still go out."""
    listed = get_preferreds().by_symbol
    pending: list[tuple[int, list[PushScopeQuery], set[int]]] = []

    def unseen(subscription_id: int, scopes: list[PushScopeQuery]) -> set[int]:
        return {
            article_id
            for scope in scopes
            for article_id in db.scalars(
                unseen_article_ids(db, scope, subscription_id).where(Article.id.in_(article_ids))
            )
        }

    for subscription in db.scalars(select(PushSubscription).where(
        PushSubscription.active.is_(True), PushSubscription.receipts_initialized.is_(True),
    )).all():
        scopes = coerce_normalized_scopes(subscription.alert_scopes_json).scope_queries()
        if any(scope.preferreds or scope.q or listed.keys() & set(scope.tickers) for scope in scopes):
            pending.append((subscription.id, scopes, unseen(subscription.id, scopes)))
    yield
    for subscription_id, scopes, before in pending:
        db.add_all(
            PushReceipt(subscription_id=subscription_id, article_id=article_id)
            for article_id in unseen(subscription_id, scopes) - before
        )
    db.flush()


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
        # The series follow the funds: "GAB, GAB-K".
        rows.extend(
            db.execute(
                active_preferred_links(select(ArticlePreferred.article_id, ArticlePreferred.symbol))
                .where(ArticlePreferred.article_id.in_(chunk))
                .order_by(ArticlePreferred.article_id.asc(), ArticlePreferred.symbol.asc())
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
    _import_legacy_receipts(db, subscription)
    scope_queries = coerce_normalized_scopes(subscription.alert_scopes_json).scope_queries()
    watermarks = dict(subscription.last_notified_json)
    # A browser can match many scopes. Limit the union, and only advance
    # compatibility counters for IDs actually included in this delivery.
    matches: dict[int, list[str]] = {}
    for scope_query in scope_queries:
        for article_id in db.scalars(
            unseen_article_ids(db, scope_query, subscription.id).order_by(Article.id).limit(settings.push_max_per_cycle)
        ):
            matches.setdefault(article_id, []).append(scope_query.key)

    if not matches:
        return None
    article_ids = sorted(matches)[:settings.push_max_per_cycle]
    touched_scope_keys = set()
    for article_id in article_ids:
        for key in matches[article_id]:
            watermarks[key] = max(watermarks.get(key, 0), article_id)
            touched_scope_keys.add(key)
    payload = build_push_payload(db, article_ids=article_ids, scope_keys=sorted(touched_scope_keys))
    return PreparedSubscriptionDispatch(watermarks, payload) if payload else None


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
