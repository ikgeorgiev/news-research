from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import Settings
from app.ingestion import run_feed_ingestion, run_post_ingestion_remaps, run_stale_revalidation, sync_runtime_state
from app.models import Source
from app.sources import (
    FeedDef,
    POLICY_VALIDATED_MAPPING_REQUIRED,
    SourceFeed,
    build_source_feeds,
    seed_sources,
)


def _settings(**overrides):
    disabled = {f"source_enable_{code}": False for code in ("yahoo", "prn", "gn", "finanznachrichten")}
    return Settings(_env_file=None, **{**disabled, **overrides})


def test_seed_sources_preserves_existing_enabled_state(db_session):
    db = db_session
    existing = Source(
        code="businesswire",
        name="Old Name",
        base_url="https://old.example.com",
        enabled=False,
    )
    db.add(existing)
    db.commit()

    seed_sources(
        db,
        [
            SourceFeed(
                code="businesswire",
                name="Business Wire",
                base_url="https://feed.businesswire.com",
                feeds=[
                    FeedDef(
                        url="https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGVtYXg==",
                        article_source_name="Business Wire",
                    )
                ],
            )
        ],
    )

    row = db.scalar(select(Source).where(Source.code == "businesswire"))
    assert row is not None
    assert row.enabled is False
    assert row.name == "Business Wire"
    assert row.base_url == "https://feed.businesswire.com"


def test_build_source_feeds_adds_businesswire_finance_as_validated_only(db_session):
    source_feeds = build_source_feeds(_settings(source_enable_bw=True), db_session)

    businesswire = next(feed for feed in source_feeds if feed.code == "businesswire")

    assert [feed.url for feed in businesswire.feeds] == [
        "https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGVtYXg==",
        "https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGFNTXg==",
    ]
    assert businesswire.feeds[0].persistence_policy_override is None
    assert businesswire.feeds[1].persistence_policy_override == POLICY_VALIDATED_MAPPING_REQUIRED
    assert {feed.article_source_name for feed in businesswire.feeds} == {"Business Wire"}


def test_sources_disabled_in_the_database_are_not_polled(db_session, monkeypatch):
    config = _settings()
    feeds = build_source_feeds(config, db_session)
    seed_sources(db_session, feeds)
    db_session.scalars(select(Source)).one().enabled = False
    db_session.commit()

    def unexpected(*_args, **_kwargs):
        raise AssertionError("A disabled source was polled")

    monkeypatch.setattr("app.ingestion.ingest_feed", unexpected)
    assert run_feed_ingestion(db_session, config, source_feeds=feeds) == ([], 0, 0, 0, False)
    planned = sync_runtime_state(db_session, config, ticker_loader=lambda *_: {})
    assert planned["source_feeds"] == []


def test_one_broken_feed_does_not_starve_the_feeds_after_it(db_session, monkeypatch):
    config = _settings()
    feeds = build_source_feeds(config, db_session)
    seed_sources(db_session, feeds)
    first, second = (feed.url for feed in feeds[0].feeds)

    def ingest(_db, *, source, feed_url, **_kwargs):
        if feed_url == first:
            raise RuntimeError("unexpected failure")
        return {"source": source.code, "feed_url": feed_url, "status": "success",
                "items_seen": 3, "items_inserted": 1, "notify_failed": False, "error": None}

    monkeypatch.setattr("app.ingestion.ingest_feed", ingest)
    results, seen, inserted, failed, notify_failed = run_feed_ingestion(db_session, config, source_feeds=feeds)
    assert [(r["feed_url"], r["status"], r["error"]) for r in results] == [
        (first, "failed", "unexpected failure"), (second, "success", None),
    ]
    assert (seen, inserted, failed, notify_failed) == (3, 1, 1, False)


def test_sync_runtime_state_loads_tickers_before_building_yahoo_feeds(db_session, monkeypatch):
    call_order: list[str] = []

    def fake_load_tickers(_db: Session, _path: str):
        call_order.append("load")
        return {"loaded": 1, "created": 1, "updated": 0, "unchanged": 0}

    def fake_build_source_feeds(_settings, _db):
        call_order.append("build")
        return []

    monkeypatch.setattr("app.ingestion.build_source_feeds", fake_build_source_feeds)

    result = sync_runtime_state(
        db_session,
        _settings(source_enable_yahoo=True),
        ticker_loader=fake_load_tickers,
    )

    assert call_order == ["load", "build"]
    assert result["ticker_sync"] == {"loaded": 1, "created": 1, "updated": 0, "unchanged": 0}
    assert result["source_feeds"] == []


def test_maintenance_uses_the_long_page_timeout(
    db_session, monkeypatch
):
    db = db_session
    observed_remap_timeouts: list[int] = []
    observed_revalidate_timeouts: list[int] = []

    monkeypatch.setattr(
        "app.ingestion.remap_source_articles",
        lambda _db, _settings, *, timeout_seconds, **_kwargs: (
            observed_remap_timeouts.append(int(timeout_seconds))
            or {
                "source_code": "businesswire",
                "processed": 0,
                "articles_with_hits": 0,
                "remapped_articles": 0,
                "only_unmapped": True,
            }
        ),
    )
    monkeypatch.setattr(
        "app.ingestion.revalidate_stale_article_tickers",
        lambda _db, *, timeout_seconds, **_kwargs: (
            observed_revalidate_timeouts.append(int(timeout_seconds))
            or {
                "scanned": 0,
                "revalidated": 0,
                "purged": 0,
                "unchanged": 0,
            }
        ),
    )
    config = _settings(request_timeout_seconds=15, ingest_source_page_timeout_seconds=4)
    unchanged = {"loaded": 1, "created": 0, "updated": 0, "unchanged": 1}
    run_post_ingestion_remaps(db, config, ticker_sync=unchanged)
    assert observed_remap_timeouts == []
    run_post_ingestion_remaps(db, config, ticker_sync={**unchanged, "created": 1})
    run_stale_revalidation(db, config)

    assert observed_remap_timeouts == [15, 15, 15]
    assert observed_revalidate_timeouts == [15]
