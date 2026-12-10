from __future__ import annotations

from datetime import datetime, timezone

import pytest
from sqlalchemy import select

from app.feed_entries import extract_entry_language, prepare_feed_entries, should_skip_entry_language
from app.models import Article, RawFeedItem
from scripts.purge_non_english import purge_non_english
from tests.helpers import call_ingest, seed_source, seed_ticker


@pytest.mark.parametrize(
    ("entry", "raw_link", "source_code", "expected"),
    [
        (
            {"id": "20261210447498fr"},
            "http://www.businesswire.com/news/home/20261210447498/fr",
            "businesswire",
            "fr",
        ),
        (
            {"id": "20261209529046zh-CN"},
            "http://www.businesswire.com/news/home/20261209529046/zh-CN",
            "businesswire",
            "zh",
        ),
        (
            {"id": "20261209529046zh-HK"},
            "http://www.businesswire.com/news/home/20261209529046/zh-HK/Some-Slug",
            "businesswire",
            "zh",
        ),
        (
            {"id": "20261210447498en"},
            "https://www.businesswire.com/news/home/20261210447498/en/Some-Slug",
            "businesswire",
            "en",
        ),
        (
            {"id": "20261210447498fr"},
            "https://example.com/redirect/article",
            "businesswire",
            "fr",
        ),
        (
            {"id": "bw:20261210447498:de"},
            "https://example.com/redirect/article",
            "businesswire",
            "de",
        ),
        (
            {"language": "es-MX"},
            "https://www.prnewswire.com/news-releases/example-302926958.html",
            "prnewswire",
            "es",
        ),
        (
            {"summary_detail": {"language": "de-DE"}},
            "https://www.prnewswire.com/news-releases/example-302926958.html",
            "prnewswire",
            "de",
        ),
        (
            {},
            "https://www.prnewswire.com/fr/news-releases/example-302926958.html",
            "prnewswire",
            "fr",
        ),
        (
            {},
            "https://www.globenewswire.com/news-release/2026/05/13/3294338/0/fr/example.html",
            "globenewswire",
            "fr",
        ),
        # Country/section path prefixes must not be mistaken for non-English languages.
        (
            {},
            "https://finance.yahoo.com/us/news/example.html",
            "yahoo",
            None,
        ),
        (
            {},
            "https://finance.yahoo.com/uk/news/example.html",
            "yahoo",
            None,
        ),
        (
            {},
            "https://finance.yahoo.com/ca/news/example.html",
            "yahoo",
            None,
        ),
        (
            {},
            "https://example.com/ir/news/release-1",
            "yahoo",
            None,
        ),
        # Explicit hyphenated locale segment in leading path position IS recognized.
        (
            {},
            "https://www.newswire.ca/fr-ca/news-releases/example.html",
            "prnewswire",
            "fr",
        ),
        # Positional Business Wire slot still recognizes Ukrainian (uk) and Catalan (ca).
        (
            {},
            "http://www.businesswire.com/news/home/20261210447498/uk",
            "businesswire",
            "uk",
        ),
        (
            {},
            "http://www.businesswire.com/news/home/20261210447498/ca",
            "businesswire",
            "ca",
        ),
    ],
)
def test_extract_entry_language_across_sources(entry, raw_link, source_code, expected):
    assert extract_entry_language(entry, raw_link, source_code=source_code) == expected


def test_should_skip_entry_language_applies_to_all_sources():
    for source_code in ("businesswire", "prnewswire", "globenewswire", "yahoo", None):
        assert should_skip_entry_language(source_code, "fr") is True
        assert should_skip_entry_language(source_code, "zh") is True
        assert should_skip_entry_language(source_code, "en") is False
        assert should_skip_entry_language(source_code, None) is False


def test_businesswire_general_feed_skips_non_english_releases(db_session, stub_feed_io):
    db = db_session
    source = seed_source(
        db,
        code="businesswire",
        name="Business Wire",
        base_url="https://feed.businesswire.com",
    )
    entries = [
        {
            "id": "20261210447498fr",
            "title": "Gestion mondiale d'actifs CI annonce une proposition pour certains fonds",
            "link": "http://www.businesswire.com/news/home/20261210447498/fr?feedref=abc",
            "summary": "TORONTO--(BUSINESS WIRE)--CI Global Asset Management announces a proposal.",
            "published": "Thu, 10 Dec 2026 14:00:00 UT",
        },
        {
            "id": "20261210555555zh-CN",
            "title": "某个基金公告",
            "link": "http://www.businesswire.com/news/home/20261210555555/zh-CN?feedref=abc",
            "summary": "Chinese release",
            "published": "Thu, 10 Dec 2026 14:05:00 UT",
        },
        {
            "id": "20261210447499en",
            "title": "CI Global Asset Management Announces Proposal for Certain Funds",
            "link": "http://www.businesswire.com/news/home/20261210447499/en?feedref=abc",
            "summary": "TORONTO--(BUSINESS WIRE)--CI Global Asset Management announces a proposal.",
            "published": "Thu, 10 Dec 2026 14:10:00 UT",
        },
    ]
    stub_feed_io(entries, "Business Wire")

    result = call_ingest(
        db,
        source,
        "https://feed.businesswire.com/rss/home/?rss=G1QFDERJXkJeGVtYXg==",
    )

    articles = db.scalars(select(Article).order_by(Article.id.asc())).all()
    raw_rows = db.scalars(select(RawFeedItem).order_by(RawFeedItem.id.asc())).all()

    assert result["status"] == "success"
    assert result["items_seen"] == 3
    assert result["items_inserted"] == 1
    assert [article.title for article in articles] == [
        "CI Global Asset Management Announces Proposal for Certain Funds"
    ]
    assert len(raw_rows) == 1
    assert raw_rows[0].raw_payload_json["language"] == "en"


def test_prnewswire_skips_non_english_even_when_ticker_matches(db_session, stub_feed_io):
    db = db_session
    source = seed_source(
        db,
        code="prnewswire",
        name="PR Newswire",
        base_url="https://www.prnewswire.com",
    )
    ticker = seed_ticker(db, symbol="CGO")
    entries = [
        {
            "id": "prn-es-1",
            "title": "Calamos anuncia distribución mensual (NYSE: CGO)",
            "link": "https://www.prnewswire.com/news-releases/calamos-es-302926958.html",
            "summary": "Calamos Global Dynamic Income Fund (NYSE: CGO)",
            "published": "2026-12-10T14:00:00Z",
            "language": "es",
        },
        {
            "id": "prn-en-1",
            "title": "Calamos Declares Monthly Distribution (NYSE: CGO)",
            "link": "https://www.prnewswire.com/news-releases/calamos-en-302926959.html",
            "summary": "Calamos Global Dynamic Income Fund (NYSE: CGO)",
            "published": "2026-12-10T14:05:00Z",
            "language": "en",
        },
    ]
    stub_feed_io(entries, "PR Newswire")

    result = call_ingest(
        db,
        source,
        "https://www.prnewswire.com/rss/financial-services-latest-news/dividends-list.rss",
        known_symbols={"CGO"},
        symbol_to_id={"CGO": ticker.id},
        symbol_keywords={"CGO": frozenset({"calamos"})},
    )

    articles = db.scalars(select(Article).order_by(Article.id.asc())).all()
    raw_rows = db.scalars(select(RawFeedItem).order_by(RawFeedItem.id.asc())).all()

    assert result["status"] == "success"
    assert result["items_inserted"] == 1
    assert [article.title for article in articles] == [
        "Calamos Declares Monthly Distribution (NYSE: CGO)"
    ]
    assert len(raw_rows) == 1
    assert raw_rows[0].raw_guid == "prn-en-1"


def test_prepare_feed_entries_keeps_unknown_language_entries():
    now = datetime(2026, 12, 10, 14, 0, tzinfo=timezone.utc)
    prepared = prepare_feed_entries(
        [
            {
                "id": "yahoo-1",
                "title": "BlackRock Fund Declares Monthly Dividend",
                "link": "https://finance.yahoo.com/news/blackrock-fund-123.html",
                "published": "2026-12-10T14:00:00Z",
            }
        ],
        now,
        source_code="yahoo",
    )
    assert len(prepared) == 1
    assert prepared[0].language is None


def test_purge_non_english_dry_run_and_apply(db_session):
    db = db_session
    bw = seed_source(db, code="businesswire", name="Business Wire", base_url="https://feed.businesswire.com")
    prn = seed_source(db, code="prnewswire", name="PR Newswire", base_url="https://www.prnewswire.com")
    now = datetime(2026, 12, 10, 14, 0, tzinfo=timezone.utc)

    fr_article = Article(
        canonical_url="http://www.businesswire.com/news/home/20261210447498/fr",
        canonical_url_hash="hash-fr",
        title="Gestion mondiale d'actifs CI",
        summary="Summary",
        published_at=now,
        source_name="Business Wire",
        provider_name="Business Wire",
        content_hash="ch-fr",
        title_normalized_hash="th-fr",
        cluster_key="ck-fr",
    )
    en_article = Article(
        canonical_url="http://www.businesswire.com/news/home/20261210447499/en",
        canonical_url_hash="hash-en",
        title="CI Global Asset Management",
        summary="Summary",
        published_at=now,
        source_name="Business Wire",
        provider_name="Business Wire",
        content_hash="ch-en",
        title_normalized_hash="th-en",
        cluster_key="ck-en",
    )
    db.add_all([fr_article, en_article])
    db.flush()

    db.add_all(
        [
            RawFeedItem(
                source_id=bw.id,
                article_id=fr_article.id,
                feed_url="https://feed.businesswire.com/rss/home/?rss=1",
                raw_guid="20261210447498fr",
                raw_title=fr_article.title,
                raw_link="http://www.businesswire.com/news/home/20261210447498/fr?feedref=x",
                raw_pub_date=now,
                raw_payload_json={"language": None},
            ),
            RawFeedItem(
                source_id=bw.id,
                article_id=en_article.id,
                feed_url="https://feed.businesswire.com/rss/home/?rss=1",
                raw_guid="20261210447499en",
                raw_title=en_article.title,
                raw_link="http://www.businesswire.com/news/home/20261210447499/en?feedref=x",
                raw_pub_date=now,
                raw_payload_json={"language": "en"},
            ),
            RawFeedItem(
                source_id=prn.id,
                article_id=None,
                feed_url="https://www.prnewswire.com/rss/dividends-list.rss",
                raw_guid="prn-es-99",
                raw_title="Anuncio en español",
                raw_link="https://www.prnewswire.com/news-releases/anuncio-302926958.html",
                raw_pub_date=now,
                raw_payload_json={"language": "es"},
            ),
        ]
    )
    db.commit()

    dry = purge_non_english(db, dry_run=True)
    assert dry["articles_matched"] == 1
    assert dry["articles_deleted"] == 0
    assert dry["raw_items_matched"] == 2
    assert dry["raw_items_deleted"] == 0
    assert dry["raw_language_counts"] == {"es": 1, "fr": 1}
    assert len(db.scalars(select(Article)).all()) == 2

    applied = purge_non_english(db, dry_run=False)
    assert applied["articles_deleted"] == 1
    assert applied["raw_items_deleted"] == 2
    remaining_articles = db.scalars(select(Article)).all()
    remaining_raw = db.scalars(select(RawFeedItem)).all()
    assert [a.id for a in remaining_articles] == [en_article.id]
    assert [r.raw_guid for r in remaining_raw] == ["20261210447499en"]
