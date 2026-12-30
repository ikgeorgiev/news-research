from __future__ import annotations

from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from sqlalchemy.dialects.postgresql import aggregate_order_by
from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.article_filters import (
    EPOCH_UTC,
    GENERAL_UNMAPPED_PROVIDER,
    article_resolved_provider_name,
    article_sort_timestamp,
    build_article_query,
    mapped_or_provider_unmapped_condition,
    source_id_by_name_subquery,
)
from app.config import get_settings
from app.database import get_db
from app.deps import require_admin_api_key
from app.models import Article, ArticleBody, ArticleEnrichment, ArticlePreferred, ArticleTicker, Ticker
from app.preferreds import get_preferreds
from app.query_utils import active_preferred_links, iter_chunks, prefix_literal_pattern
from app.reader_archive import ReaderArchiveInvalidError, load_reader_archive
from app.reader_links import release_links
from app.reader_request import request_reader_archive
from app.schemas import (
    MarkAlertsSentRequest,
    MarkAlertsSentResponse,
    NewsGlobalSummary,
    NewsIdsResponse,
    NewsItem,
    NewsListResponse,
    PreferredItem,
    PreferredListResponse,
    TickerItem,
    TickerListResponse,
)
from app.utils import NewsSort, clean_summary_text, decode_cursor, encode_cursor, to_utc

news_router = APIRouter()

MAX_NEWS_IDS_PAGE_SIZE = 5000
GLOBAL_NEWS_TRACKED_LIMIT = 100

IncludeUnmapped = Annotated[bool, Query(description="Include articles not mapped to any active ticker")]
UnmappedProvider = Annotated[
    str | None,
    Query(description="Include unmapped articles from this provider and active-ticker-mapped articles from all providers"),
]
FromTimestamp = Annotated[datetime | None, Query(alias="from")]
SymbolFilter = Annotated[
    str | None, Query(description="Fund, preferred or note symbols, separated by commas. Any may match"),
]
OnlyPreferreds = Annotated[
    bool, Query(description="Only articles that name a preferred or note of their funds, or whose headline is about them"),
]


def _coalesce_row_timestamp(*values: datetime | None) -> datetime:
    for value in values:
        if value is not None:
            return to_utc(value)
    return EPOCH_UTC


def _published_at_for_response(row: object) -> datetime:
    """Protect API serialization/cursoring from legacy rows with missing timestamps."""
    return _coalesce_row_timestamp(
        getattr(row, "published_at", None),
        getattr(row, "created_at", None),
        getattr(row, "first_seen_at", None),
    )


def _first_seen_at_for_response(row: object) -> datetime:
    """Protect serialization for legacy rows created before first_seen_at existed."""
    return _coalesce_row_timestamp(
        getattr(row, "first_seen_at", None),
        getattr(row, "created_at", None),
        getattr(row, "published_at", None),
    )


def _parse_aggregated_symbols(value: object) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        raw_values = [item for item in value.split(",") if item]
    elif isinstance(value, (list, tuple)):
        raw_values = [str(item) for item in value if item]
    else:
        raw_values = [str(value)]
    unique = sorted({item.strip() for item in raw_values if item and item.strip()})
    return unique


def _apply_news_cursor(query, *, sort: NewsSort, cursor: str | None = None):
    sort_key = article_sort_timestamp(sort)
    if cursor:
        cursor_payload = decode_cursor(cursor, sort=sort)
        if cursor_payload is None:
            raise HTTPException(status_code=400, detail="Invalid cursor for this sort order")
        cursor_time, cursor_id = cursor_payload
        query = query.where(
            or_(
                sort_key < cursor_time,
                and_(sort_key == cursor_time, Article.id < cursor_id),
            )
        )
    return query, sort_key


def _build_news_page_subquery(
    db: Session,
    *,
    ticker: str | None = None,
    source: str | None = None,
    provider: str | None = None,
    q: str | None = None,
    include_unmapped: bool = False,
    include_unmapped_from_provider: str | None = None,
    preferreds: bool = False,
    from_: datetime | None = None,
    to: datetime | None = None,
    sort: NewsSort = "published",
    cursor: str | None = None,
    limit: int | None = None,
    article_id: int | None = None,
):
    query = build_article_query(
        db,
        ticker=ticker,
        source=source,
        provider=provider,
        q=q,
        include_unmapped=include_unmapped,
        include_unmapped_from_provider=include_unmapped_from_provider,
        preferreds=preferreds,
        from_=from_,
        to=to,
    )
    query, sort_key = _apply_news_cursor(query, sort=sort, cursor=cursor)
    if article_id is not None:
        query = query.where(Article.id == article_id)
    query = query.with_only_columns(
        Article.id.label("id"),
        Article.canonical_url_hash.label("read_key"),
        Article.title.label("title"),
        Article.canonical_url.label("url"),
        Article.source_name.label("source"),
        Article.provider_name.label("provider_name"),
        Article.summary.label("summary"),
        Article.published_at.label("published_at"),
        Article.created_at.label("created_at"),
        Article.first_seen_at.label("first_seen_at"),
        Article.first_alert_sent_at.label("alert_sent_at"),
        Article.cluster_key.label("dedupe_group"),
        sort_key.label("sort_ts"),
    ).order_by(sort_key.desc(), Article.id.desc())
    if limit is not None:
        query = query.limit(limit)
    return query.subquery("news_page")


def _serialize_news_item(row: object, links=None) -> NewsItem:
    tickers = _parse_aggregated_symbols(row.tickers)
    linked = _parse_aggregated_symbols(row.preferreds)
    return NewsItem(
        id=row.id,
        read_key=row.read_key,
        title=row.title,
        url=row.url,
        source=row.source,
        provider=row.provider,
        summary=clean_summary_text(row.summary),
        reader_status=row.reader_status,
        release_links=links,
        published_at=_published_at_for_response(row),
        first_seen_at=_first_seen_at_for_response(row),
        alert_sent_at=to_utc(row.alert_sent_at) if row.alert_sent_at is not None else None,
        tickers=tickers,
        # A headline about preferreds in general is linked to the fund's own symbol.
        preferreds=[symbol for symbol in linked if symbol not in tickers],
        about_preferreds=bool(linked),
        dedupe_group=row.dedupe_group,
    )


def _symbols_by_article(db: Session, symbol_rows, name: str):
    dialect_name = db.get_bind().dialect.name if db.get_bind() is not None else ""
    if dialect_name == "postgresql":
        symbols = func.array_agg(aggregate_order_by(symbol_rows.c.symbol, symbol_rows.c.symbol.asc()))
    else:
        symbols = func.group_concat(symbol_rows.c.symbol, ",")
    return (
        select(symbol_rows.c.article_id, symbols.label("symbols"))
        .group_by(symbol_rows.c.article_id)
        .subquery(name)
    )


def _build_ticker_agg_subquery(db: Session, news_page):
    ticker_rows = (
        select(
            news_page.c.id.label("article_id"),
            Ticker.symbol.label("symbol"),
        )
        .select_from(news_page)
        .join(ArticleTicker, ArticleTicker.article_id == news_page.c.id)
        .join(Ticker, Ticker.id == ArticleTicker.ticker_id)
        .where(Ticker.active.is_(True))
        .distinct()
        .order_by(news_page.c.id.asc(), Ticker.symbol.asc())
        .subquery("ticker_rows")
    )
    return _symbols_by_article(db, ticker_rows, "ticker_agg")


def _build_preferred_agg_subquery(db: Session, news_page):
    preferred_rows = (
        active_preferred_links(
            select(ArticlePreferred.article_id.label("article_id"), ArticlePreferred.symbol.label("symbol"))
        )
        .join(news_page, news_page.c.id == ArticlePreferred.article_id)
        .subquery("preferred_rows")
    )
    return _symbols_by_article(db, preferred_rows, "preferred_agg")


def _build_enriched_news_select(db: Session, news_page):
    ticker_agg = _build_ticker_agg_subquery(db, news_page)
    preferred_agg = _build_preferred_agg_subquery(db, news_page)
    return (
        select(
            news_page.c.id,
            news_page.c.read_key,
            news_page.c.title,
            news_page.c.url,
            news_page.c.source,
            news_page.c.provider_name,
            news_page.c.summary,
            news_page.c.published_at,
            news_page.c.created_at,
            news_page.c.first_seen_at,
            news_page.c.alert_sent_at,
            news_page.c.dedupe_group,
            news_page.c.sort_ts,
            article_resolved_provider_name(
                article_id_col=news_page.c.id,
                canonical_url_col=news_page.c.url,
                fallback_provider_name_col=news_page.c.provider_name,
            ).label("provider"),
            ticker_agg.c.symbols.label("tickers"),
            preferred_agg.c.symbols.label("preferreds"),
            case(
                (ArticleBody.article_id.is_not(None), "archived"),
                (ArticleEnrichment.status.in_(("held", "expired")), ArticleEnrichment.status),
            ).label("reader_status"),
        )
        .select_from(news_page.outerjoin(ticker_agg, ticker_agg.c.article_id == news_page.c.id))
        .outerjoin(preferred_agg, preferred_agg.c.article_id == news_page.c.id)
        .outerjoin(ArticleBody, ArticleBody.article_id == news_page.c.id)
        .outerjoin(ArticleEnrichment, ArticleEnrichment.article_id == news_page.c.id)
        .order_by(news_page.c.sort_ts.desc(), news_page.c.id.desc())
    )


def _build_global_summary(db: Session, sort: NewsSort) -> NewsGlobalSummary | None:
    sort_key = article_sort_timestamp(sort)
    provider_name = GENERAL_UNMAPPED_PROVIDER
    base_condition = mapped_or_provider_unmapped_condition(
        provider_name,
        source_ids=source_id_by_name_subquery(provider_name),
    )
    base_query = select(Article).where(base_condition)
    rows = db.execute(
        base_query.with_only_columns(
            Article.id.label("id"),
            Article.canonical_url_hash.label("read_key"),
            func.count().over().label("total"),
        )
        .order_by(sort_key.desc(), Article.id.desc())
        .limit(GLOBAL_NEWS_TRACKED_LIMIT)
    ).all()
    tracked_ids = [int(row.id) for row in rows]
    tracked_read_keys = [str(row.read_key) for row in rows]
    total = int(rows[0].total or 0) if rows else 0
    return NewsGlobalSummary(
        total=total,
        tracked_ids=tracked_ids,
        tracked_read_keys=tracked_read_keys,
        tracked_limit=GLOBAL_NEWS_TRACKED_LIMIT,
    )


@news_router.get("/tickers", response_model=TickerListResponse)
def list_tickers(
    q: str | None = Query(default=None, description="Prefix match on ticker symbol"),
    limit: int = Query(default=5000, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
):
    query = select(Ticker).where(Ticker.active.is_(True)).order_by(Ticker.symbol.asc())
    if q:
        query = query.where(
            Ticker.symbol.ilike(
                prefix_literal_pattern(q.strip().upper()),
                escape="\\",
            )
        )

    total = db.scalar(select(func.count()).select_from(query.order_by(None).subquery())) or 0
    rows = db.scalars(query.limit(limit).offset(offset)).all()
    return TickerListResponse(
        items=[
            TickerItem(
                symbol=row.symbol,
                fund_name=row.fund_name,
                sponsor=row.sponsor,
                active=row.active,
            )
            for row in rows
        ],
        total=total,
    )


@news_router.get("/preferreds", response_model=PreferredListResponse)
def list_preferreds(db: Session = Depends(get_db)):
    """The preferreds and notes of followed funds, ordered by fund."""
    counts = dict(
        db.execute(
            active_preferred_links(select(ArticlePreferred.symbol, func.count())).group_by(ArticlePreferred.symbol)
        ).all()
    )
    return PreferredListResponse(
        items=[
            PreferredItem(
                symbol=issue.symbol,
                fund=issue.fund,
                kind=issue.kind,
                series=issue.series,
                coupon=issue.coupon,
                par=issue.par,
                call=issue.call,
                maturity=issue.maturity,
                terms_as_of=issue.terms_as_of,
                article_count=counts.get(issue.symbol, 0),
            )
            for issue in get_preferreds().issues
        ]
    )


@news_router.get("/news/ids", response_model=NewsIdsResponse)
def list_news_ids(
    ticker: SymbolFilter = None,
    source: str | None = None,
    provider: str | None = None,
    q: str | None = None,
    include_unmapped: IncludeUnmapped = False,
    include_unmapped_from_provider: UnmappedProvider = None,
    preferreds: OnlyPreferreds = False,
    from_: FromTimestamp = None,
    to: datetime | None = None,
    limit: Annotated[int, Query(ge=1, le=MAX_NEWS_IDS_PAGE_SIZE)] = MAX_NEWS_IDS_PAGE_SIZE,
    sort: NewsSort = "published",
    cursor: str | None = None,
    db: Session = Depends(get_db),
):
    query = build_article_query(
        db,
        ticker=ticker,
        source=source,
        provider=provider,
        q=q,
        include_unmapped=include_unmapped,
        include_unmapped_from_provider=include_unmapped_from_provider,
        preferreds=preferreds,
        from_=from_,
        to=to,
    )
    query, sort_key = _apply_news_cursor(query, sort=sort, cursor=cursor)

    id_query = (
        query.with_only_columns(
            Article.id,
            Article.canonical_url_hash.label("read_key"),
            sort_key.label("sort_ts"),
        )
        .order_by(sort_key.desc(), Article.id.desc())
        .limit(limit + 1)
    )
    rows = db.execute(id_query).all()
    has_more = len(rows) > limit
    rows = rows[:limit]
    ids = [article_id for article_id, _read_key, _sort_ts in rows]
    read_keys = [read_key for _article_id, read_key, _sort_ts in rows]
    next_cursor = None
    if has_more and rows:
        last_id, _last_read_key, last_sort_ts = rows[-1]
        next_cursor = encode_cursor(last_sort_ts, last_id, sort=sort)
    return NewsIdsResponse(ids=ids, read_keys=read_keys, next_cursor=next_cursor)


@news_router.get("/news", response_model=NewsListResponse)
def list_news(
    ticker: SymbolFilter = None,
    source: str | None = None,
    provider: str | None = None,
    q: str | None = None,
    include_unmapped: IncludeUnmapped = False,
    include_unmapped_from_provider: UnmappedProvider = None,
    preferreds: OnlyPreferreds = False,
    from_: FromTimestamp = None,
    to: datetime | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    include_global_summary: bool = False,
    sort: NewsSort = "published",
    cursor: str | None = None,
    db: Session = Depends(get_db),
):
    news_page = _build_news_page_subquery(
        db,
        ticker=ticker,
        source=source,
        provider=provider,
        q=q,
        include_unmapped=include_unmapped,
        include_unmapped_from_provider=include_unmapped_from_provider,
        preferreds=preferreds,
        from_=from_,
        to=to,
        cursor=cursor,
        sort=sort,
        limit=limit + 1,
    )
    rows = db.execute(_build_enriched_news_select(db, news_page)).all()
    has_more = len(rows) > limit
    rows = rows[:limit]

    links = release_links(db, (row.id for row in rows if row.reader_status in ("held", "expired")))
    items = [_serialize_news_item(row, links.get(row.id)) for row in rows]

    next_cursor = None
    if has_more and rows:
        last = rows[-1]
        next_cursor = encode_cursor(last.sort_ts, last.id, sort=sort)

    global_summary = _build_global_summary(db, sort) if include_global_summary else None

    return NewsListResponse(
        items=items,
        next_cursor=next_cursor,
        meta={
            "count": len(items),
            "limit": limit,
            "sort": "received" if sort == "received" else "latest",
        },
        global_summary=global_summary,
    )


@news_router.get("/news/{article_id}", response_model=NewsItem)
def get_news_item(article_id: int, db: Session = Depends(get_db)):
    news_page = _build_news_page_subquery(
        db,
        article_id=article_id,
        include_unmapped=True,
    )
    row = db.execute(_build_enriched_news_select(db, news_page)).first()
    if row is None:
        raise HTTPException(status_code=404, detail="Article not found")
    links = release_links(db, [row.id]) if row.reader_status in ("held", "expired") else {}
    return _serialize_news_item(row, links.get(row.id))


@news_router.get("/news/{article_id}/body")
def get_news_article_body(article_id: int, db: Session = Depends(get_db)):
    if article_id <= 0 or article_id > 9_999_999_999:
        return Response(status_code=400, headers={"Cache-Control": "no-store"})
    try:
        document = load_reader_archive(db, article_id)
    except ReaderArchiveInvalidError:
        return Response(status_code=422, headers={"Cache-Control": "no-store"})
    except SQLAlchemyError:
        return Response(status_code=503, headers={"Cache-Control": "no-store"})
    if document is None:
        return Response(status_code=404, headers={"Cache-Control": "no-store"})
    return JSONResponse(content=document, headers={"Cache-Control": "private, max-age=60"})


@news_router.post("/news/{article_id}/body")
def request_news_article_body(article_id: int, db: Session = Depends(get_db)):
    """The saved text. An article without one gets it now, if its publisher allows that."""
    response = get_news_article_body(article_id, db)
    settings = get_settings()
    if response.status_code != 404 or not (settings.scheduler_enabled and settings.postcommit_enrichment_enabled):
        return response
    try:
        saved = request_reader_archive(db, article_id, timeout_seconds=settings.ingest_source_page_timeout_seconds)
    except SQLAlchemyError:
        return Response(status_code=503, headers={"Cache-Control": "no-store"})
    return get_news_article_body(article_id, db) if saved else response


@news_router.post(
    "/news/alerts/sent",
    response_model=MarkAlertsSentResponse,
    dependencies=[Depends(require_admin_api_key)],
)
def mark_news_alerts_sent(payload: MarkAlertsSentRequest, db: Session = Depends(get_db)):
    unique_ids = sorted({int(article_id) for article_id in payload.article_ids if int(article_id) > 0})
    if not unique_ids:
        return MarkAlertsSentResponse(requested=0, marked=0, first_alert_sent_at=None)

    sent_at = datetime.now(timezone.utc)
    updated = 0
    for chunk in iter_chunks(unique_ids):
        updated += db.execute(
            update(Article)
            .where(
                Article.id.in_(chunk),
                Article.first_alert_sent_at.is_(None),
            )
            .values(first_alert_sent_at=sent_at)
        ).rowcount or 0
    db.commit()
    return MarkAlertsSentResponse(
        requested=len(unique_ids),
        marked=int(updated),
        first_alert_sent_at=sent_at if updated else None,
    )
