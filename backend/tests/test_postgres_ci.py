from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import create_engine, inspect, select
from sqlalchemy.orm import Session

from app.database import get_engine_kwargs
from app.models import RawFeedItem, Source
from app.raw_feed_items import _upsert_raw_feed_item


@pytest.fixture()
def postgres_engine(disposable_postgres_url):
    engine = create_engine(disposable_postgres_url, pool_pre_ping=True)
    try:
        yield engine
    finally:
        engine.dispose()


def test_app_connections_run_queries_without_jit(disposable_postgres_url):
    engine = create_engine(disposable_postgres_url, **get_engine_kwargs(disposable_postgres_url))
    try:
        with engine.connect() as connection:
            assert connection.exec_driver_sql("SHOW jit").scalar() == "off"
    finally:
        engine.dispose()


def test_postgres_migration_schema_is_visible(postgres_engine):
    inspector = inspect(postgres_engine)

    tables = set(inspector.get_table_names())
    assert {
        "alembic_version",
        "article_tickers",
        "article_enrichment",
        "article_preferreds",
        "articles",
        "feed_poll_state",
        "ingestion_poll_daily",
        "ingestion_runs",
        "preferred_scans",
        "push_receipts",
        "push_subscriptions",
        "raw_feed_items",
        "source_page_controls",
        "sources",
        "tickers",
    } <= tables

    article_columns = {column["name"] for column in inspector.get_columns("articles")}
    ticker_columns = {column["name"] for column in inspector.get_columns("tickers")}
    article_ticker_columns = {
        column["name"] for column in inspector.get_columns("article_tickers")
    }

    assert {"first_seen_at", "first_alert_sent_at"} <= article_columns
    assert inspector.get_pk_constraint("push_receipts")["constrained_columns"] == ["subscription_id", "article_id"]
    assert "receipts_initialized" in {c["name"] for c in inspector.get_columns("push_subscriptions")}
    assert "validation_keywords" in ticker_columns
    assert "extraction_version" in article_ticker_columns

    enrichment_columns = {column["name"] for column in inspector.get_columns("article_enrichment")}
    assert {"article_id", "source_id", "page_url", "feed_url", "status", "attempts",
            "available_at", "lease_token", "created_at", "completed_at"} == enrichment_columns
    assert inspector.get_pk_constraint("article_enrichment")["constrained_columns"] == ["article_id"]
    assert "ix_article_enrichment_due" in {
        index["name"] for index in inspector.get_indexes("article_enrichment")
    }
    run_indexes = {idx["name"]: idx["column_names"] for idx in inspector.get_indexes("ingestion_runs")}
    assert run_indexes["ix_ingestion_runs_started_at"] == ["started_at"]
    assert run_indexes["ix_runs_source_started"] == ["source_id", "started_at"]

    index_names = {index["name"] for index in inspector.get_indexes("raw_feed_items")}
    assert {
        "uq_raw_feed_items_source_guid_nn",
        "uq_raw_feed_items_source_link_pub_date_nn",
        "uq_raw_feed_items_source_link_guidless_undated",
    } <= index_names


def test_postgres_raw_feed_item_upsert_uses_psycopg_conflict_handling(postgres_engine):
    # Let the upsert commit normally while discarding the test's rows on exit.
    with postgres_engine.connect() as connection, Session(
        connection, autoflush=False, join_transaction_mode="create_savepoint"
    ) as db:
        connection.begin()
        source = Source(
            code=f"ci-postgres-{uuid4().hex[:12]}",
            name="CI Postgres",
            base_url="https://example.com",
            enabled=True,
        )
        db.add(source)
        db.commit()
        db.refresh(source)

        first_feed_url = "https://example.com/feed-a.xml"
        second_feed_url = "https://example.com/feed-b.xml"
        base_values = {
            "source_id": source.id,
            "article_id": None,
            "raw_guid": "guid-1",
            "raw_title": "Story title",
            "raw_link": "https://example.com/story",
            "raw_pub_date": None,
            "raw_payload_json": {"title": "Story title"},
        }

        assert _upsert_raw_feed_item(
            db,
            {
                **base_values,
                "feed_url": first_feed_url,
            },
        )
        db.commit()

        assert _upsert_raw_feed_item(
            db,
            {
                **base_values,
                "feed_url": second_feed_url,
                "raw_payload_json": {"title": "Story title", "updated": True},
            },
        )
        db.commit()

        rows = db.scalars(
            select(RawFeedItem).where(RawFeedItem.source_id == source.id)
        ).all()
        assert len(rows) == 1

        row = rows[0]
        assert row.feed_url == second_feed_url
        assert row.raw_guid == "guid-1"
        assert row.raw_payload_json["_alt_feed_urls"] == [first_feed_url]


def test_postgres_links_filters_and_labels_preferreds(disposable_postgres_engine):
    from datetime import datetime, timezone

    from app.article_maintenance import refresh_preferred_links
    from app.models import ArticlePreferred, ArticleTicker
    from app.preferred_links import link_preferreds
    from app.routes.news import list_news, list_news_ids, list_preferreds
    from tests.helpers import seed_article, seed_ticker

    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    with Session(disposable_postgres_engine, autoflush=False) as db:
        funds = {symbol: seed_ticker(db, symbol=symbol) for symbol in ("GAB", "UTF")}
        named, plain, other = (
            seed_article(db, slug=slug, summary=summary, published_at=now)
            for slug, summary in (("named", "Series K Preferred and Series H Preferred"), ("plain", ""), ("other", ""))
        )
        general = seed_article(db, slug="general", title="Fund Announces Preferred Dividends", published_at=now)
        db.add_all(
            ArticleTicker(article_id=article.id, ticker_id=funds[symbol].id)
            for article, symbol in ((named, "GAB"), (named, "UTF"), (plain, "GAB"), (other, "UTF"), (general, "GAB"))
        )
        db.commit()
        assert link_preferreds(db, named)
        assert not link_preferreds(db, named)
        assert link_preferreds(db, general)
        db.commit()

        def ids(**filters) -> set[int]:
            found = {item.id for item in list_news(db=db, **filters).items}
            assert found == set(list_news_ids(db=db, **filters).ids)
            return found

        assert ids(ticker="GAB-K") == ids(q="gab-k") == {named.id}
        assert ids(preferreds=True) == {named.id, general.id}
        assert ids(ticker="GAB-K,UTF") == {named.id, other.id}
        assert ids(ticker="GAB") == {named.id, plain.id, general.id}
        labels = {item.id: (item.tickers, item.preferreds, item.about_preferreds) for item in list_news(db=db).items}
        assert labels[named.id] == (["GAB", "UTF"], ["GAB-H", "GAB-K"], True)
        assert labels[general.id] == (["GAB"], [], True)
        assert labels[plain.id] == (["GAB"], [], False)
        assert {item.symbol for item in list_preferreds(db=db).items if item.article_count} == {"GAB-H", "GAB-K"}

        db.query(ArticlePreferred).delete()
        db.commit()
        assert refresh_preferred_links(db) == 2
        assert refresh_preferred_links(db) == 0
        assert ids(ticker="GAB-H") == {named.id}

        db.delete(named)
        db.commit()
        assert {(link.article_id, link.symbol) for link in db.scalars(select(ArticlePreferred))} == {(general.id, "GAB")}
