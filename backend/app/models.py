from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    false,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.database import Base


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Ticker(Base):
    __tablename__ = "tickers"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    symbol: Mapped[str] = mapped_column(String(16), unique=True, index=True)
    fund_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    sponsor: Mapped[str | None] = mapped_column(String(255), nullable=True)
    validation_keywords: Mapped[str | None] = mapped_column(Text, nullable=True)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class Source(Base):
    __tablename__ = "sources"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    code: Mapped[str] = mapped_column(String(32), unique=True, index=True)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    base_url: Mapped[str] = mapped_column(String(255), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, index=True)


class FeedPollState(Base):
    __tablename__ = "feed_poll_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    feed_url: Mapped[str] = mapped_column(Text, nullable=False, unique=True, index=True)
    etag: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_modified: Mapped[str | None] = mapped_column(Text, nullable=True)
    failure_count: Mapped[int] = mapped_column(Integer, default=0)
    last_failure_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    backoff_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class Article(Base):
    __tablename__ = "articles"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_url_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, index=True)
    source_name: Mapped[str] = mapped_column(String(120), index=True)
    provider_name: Mapped[str] = mapped_column(String(120), index=True)
    content_hash: Mapped[str] = mapped_column(String(64), index=True)
    title_normalized_hash: Mapped[str] = mapped_column(String(64), index=True)
    cluster_key: Mapped[str] = mapped_column(String(64), index=True)
    # Time this article first entered our system.
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, index=True)
    # First successful push-alert delivery time for this article (if any).
    first_alert_sent_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)

    tickers: Mapped[list[ArticleTicker]] = relationship(back_populates="article", cascade="all, delete-orphan")


class ArticleTicker(Base):
    __tablename__ = "article_tickers"
    __table_args__ = (UniqueConstraint("article_id", "ticker_id", name="uq_article_ticker"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    article_id: Mapped[int] = mapped_column(ForeignKey("articles.id", ondelete="CASCADE"))
    ticker_id: Mapped[int] = mapped_column(ForeignKey("tickers.id", ondelete="CASCADE"), index=True)
    match_type: Mapped[str] = mapped_column(String(32), default="token")
    confidence: Mapped[float] = mapped_column(Float, default=0.5)
    extraction_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")

    article: Mapped[Article] = relationship(back_populates="tickers")
    ticker: Mapped[Ticker] = relationship()


class ArticlePreferred(Base):
    """A release about a preferred or note of one of its funds.

    The symbol is the fund's own when the headline is about preferreds or notes in general.
    Derived from article text, and shown only while the article is still linked to the fund.
    """

    __tablename__ = "article_preferreds"
    __table_args__ = (Index("ix_article_preferreds_symbol", "symbol", "article_id"),)

    article_id: Mapped[int] = mapped_column(ForeignKey("articles.id", ondelete="CASCADE"), primary_key=True)
    symbol: Mapped[str] = mapped_column(String(16), primary_key=True)
    ticker_id: Mapped[int] = mapped_column(ForeignKey("tickers.id", ondelete="CASCADE"))


class PreferredScan(Base):
    """The preferred list and matching rules a fund's saved articles were last matched with."""

    __tablename__ = "preferred_scans"

    ticker_id: Mapped[int] = mapped_column(ForeignKey("tickers.id", ondelete="CASCADE"), primary_key=True)
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)


class RawFeedItem(Base):
    __tablename__ = "raw_feed_items"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id", ondelete="CASCADE"))
    article_id: Mapped[int | None] = mapped_column(ForeignKey("articles.id", ondelete="SET NULL"), index=True)
    feed_url: Mapped[str] = mapped_column(Text, nullable=False)
    raw_guid: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw_title: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw_link: Mapped[str | None] = mapped_column(Text, nullable=True)
    raw_pub_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    raw_payload_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, index=True)


class ArticleEnrichment(Base):
    """One durable full-page coverage check per accepted article."""

    __tablename__ = "article_enrichment"
    __table_args__ = (Index("ix_article_enrichment_due", "status", "available_at"),)

    article_id: Mapped[int] = mapped_column(ForeignKey("articles.id", ondelete="CASCADE"), primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id", ondelete="CASCADE"))
    page_url: Mapped[str] = mapped_column(Text)
    feed_url: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(16), default="pending")
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    lease_token: Mapped[str | None] = mapped_column(String(32), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class ArticleBody(Base):
    """Immutable structured reader document archived per article."""

    __tablename__ = "article_bodies"

    article_id: Mapped[int] = mapped_column(
        ForeignKey("articles.id", ondelete="CASCADE"),
        primary_key=True,
    )
    wire_key: Mapped[str] = mapped_column(String(64), nullable=False)
    body_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)


class IngestionRun(Base):
    __tablename__ = "ingestion_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id", ondelete="CASCADE"))
    feed_url: Mapped[str] = mapped_column(Text, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, index=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(String(24), default="running", index=True)
    items_seen: Mapped[int] = mapped_column(Integer, default=0)
    items_inserted: Mapped[int] = mapped_column(Integer, default=0)
    error_text: Mapped[str | None] = mapped_column(Text, nullable=True)


class IngestionPollDaily(Base):
    """Polls that found nothing. They have no row in ingestion_runs."""
    __tablename__ = "ingestion_poll_daily"

    day: Mapped[date] = mapped_column(Date, primary_key=True)
    source_id: Mapped[int] = mapped_column(ForeignKey("sources.id", ondelete="CASCADE"), primary_key=True)
    runs: Mapped[int] = mapped_column(BigInteger)
    items_seen: Mapped[int] = mapped_column(BigInteger)
    backoff_skips: Mapped[int] = mapped_column(BigInteger)


class PushSubscription(Base):
    __tablename__ = "push_subscriptions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    endpoint: Mapped[str] = mapped_column(Text, unique=True, index=True)
    key_p256dh: Mapped[str] = mapped_column(Text, nullable=False)
    key_auth: Mapped[str] = mapped_column(Text, nullable=False)
    expiration_time: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    alert_scopes_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    last_notified_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    receipts_initialized: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false())
    manage_token_hash: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    failure_count: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, onupdate=utc_now)


class PushReceipt(Base):
    """One article per browser, across all scopes. NULL marks pre-existing matches."""
    __tablename__ = "push_receipts"

    subscription_id: Mapped[int] = mapped_column(ForeignKey("push_subscriptions.id", ondelete="CASCADE"), primary_key=True)
    article_id: Mapped[int] = mapped_column(ForeignKey("articles.id", ondelete="CASCADE"), primary_key=True, index=True)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    subscription: Mapped[PushSubscription] = relationship()


Index("ix_articles_published_id", Article.published_at, Article.id)
Index("ix_runs_source_started", IngestionRun.source_id, IngestionRun.started_at)
Index("ix_push_subscriptions_active_updated", PushSubscription.active, PushSubscription.updated_at)
Index("ix_raw_feed_items_source_guid", RawFeedItem.source_id, RawFeedItem.raw_guid)
Index(
    "ix_raw_feed_items_source_link_pub_date",
    RawFeedItem.source_id,
    RawFeedItem.raw_link,
    RawFeedItem.raw_pub_date,
)
Index(
    "uq_raw_feed_items_source_guid_nn",
    RawFeedItem.source_id,
    RawFeedItem.raw_guid,
    unique=True,
    postgresql_where=RawFeedItem.raw_guid.is_not(None),
    sqlite_where=RawFeedItem.raw_guid.is_not(None),
)
Index(
    "uq_raw_feed_items_source_link_pub_date_nn",
    RawFeedItem.source_id,
    RawFeedItem.raw_link,
    RawFeedItem.raw_pub_date,
    unique=True,
    postgresql_where=(
        RawFeedItem.raw_link.is_not(None) & RawFeedItem.raw_pub_date.is_not(None)
    ),
    sqlite_where=(
        RawFeedItem.raw_link.is_not(None) & RawFeedItem.raw_pub_date.is_not(None)
    ),
)
Index(
    "uq_raw_feed_items_source_link_guidless_undated",
    RawFeedItem.source_id,
    RawFeedItem.raw_link,
    unique=True,
    postgresql_where=(
        RawFeedItem.raw_link.is_not(None)
        & RawFeedItem.raw_guid.is_(None)
        & RawFeedItem.raw_pub_date.is_(None)
    ),
    sqlite_where=(
        RawFeedItem.raw_link.is_not(None)
        & RawFeedItem.raw_guid.is_(None)
        & RawFeedItem.raw_pub_date.is_(None)
    ),
)


class SourcePageControl(Base):
    __tablename__ = "source_page_controls"
    key: Mapped[str] = mapped_column(String(256), primary_key=True)
    refusal_status: Mapped[int | None] = mapped_column(Integer)
    refused_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reason: Mapped[str | None] = mapped_column(String(80))
    next_allowed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_token: Mapped[str | None] = mapped_column(String(32))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_status: Mapped[int | None] = mapped_column(Integer)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    network_attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
