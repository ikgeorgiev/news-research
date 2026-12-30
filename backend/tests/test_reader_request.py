"""An opened article without a saved text gets it from its own page, once."""
from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import source_page_cache
from app.models import ArticleBody
from app.routes import news as news_routes
from tests.helpers import seed_article, seed_source

TITLE = "John Hancock Closed-End Funds Declare Monthly Distributions"
URL = (
    "https://www.prnewswire.com/news-releases/"
    "john-hancock-closed-end-funds-declare-monthly-distributions-302926958.html"
)
PAGE = (Path(__file__).parent / "fixtures/publisher_reader/john-hancock.html").read_text(encoding="utf-8")


@pytest.fixture
def publisher(db_session, monkeypatch):
    """The publisher's site. It records each request."""
    site = SimpleNamespace(requests=[], status_code=200, text=PAGE)
    settings = SimpleNamespace(
        scheduler_enabled=True, postcommit_enrichment_enabled=True, ingest_source_page_timeout_seconds=4,
    )

    def get(url, **_options):
        assert not db_session.in_transaction(), "A database connection is held during the request"
        site.requests.append(url)
        return SimpleNamespace(
            status_code=site.status_code, is_success=site.status_code == 200, text=site.text, headers={},
        )

    monkeypatch.setattr("app.http_client.get_http_client", lambda: SimpleNamespace(get=get))
    monkeypatch.setattr(source_page_cache, "source_page_cache", OrderedDict())
    monkeypatch.setattr(news_routes, "get_settings", lambda: settings)
    site.settings = settings
    site.source = seed_source(db_session, code="prnewswire", name="PR Newswire", base_url="https://www.prnewswire.com")
    return site


def add_article(db, url=URL, title=TITLE) -> int:
    # Old enough that the live checks never queued it.
    return seed_article(
        db, canonical_url=url, title=title, published_at=datetime(2026, 11, 2, 21, 15, tzinfo=timezone.utc),
        source_name="PR Newswire", provider_name="PR Newswire",
    ).id


def test_first_opening_saves_the_text_and_later_ones_use_it(db_session, publisher):
    article_id = add_article(db_session)
    assert news_routes.get_news_article_body(article_id, db=db_session).status_code == 404
    assert publisher.requests == []

    opened = news_routes.request_news_article_body(article_id, db=db_session)
    document = json.loads(opened.body)
    assert opened.status_code == 200
    assert (document["article_id"], document["wire_key"]) == (article_id, "prn:302926958")
    assert {"paragraph", "table"} <= {block["type"] for block in document["blocks"]}

    again = news_routes.request_news_article_body(article_id, db=db_session)
    assert again.body == opened.body == news_routes.get_news_article_body(article_id, db=db_session).body
    assert publisher.requests == [URL]


@pytest.mark.parametrize("url", [
    "https://www.businesswire.com/news/home/20261030641475/en/BlackRock",
    "https://finance.yahoo.com/news/some-story-120000123.html",
    "https://www.prnewswire.com.example.com/news-releases/other-302926958.html",
])
def test_other_sites_are_never_asked(db_session, publisher, url):
    seed_source(db_session)
    article_id = add_article(db_session, url=url)
    assert news_routes.request_news_article_body(article_id, db=db_session).status_code == 404
    assert publisher.requests == []


@pytest.mark.parametrize("setting", ["scheduler_enabled", "postcommit_enrichment_enabled", "source"])
def test_a_source_that_is_switched_off_is_never_asked(db_session, publisher, setting):
    if setting == "source":
        publisher.source.enabled = False
        db_session.commit()
    else:
        setattr(publisher.settings, setting, False)
    article_id = add_article(db_session)
    assert news_routes.request_news_article_body(article_id, db=db_session).status_code == 404
    assert publisher.requests == []


def test_a_different_release_is_not_saved(db_session, publisher):
    article_id = add_article(db_session, title="Another headline")
    assert news_routes.request_news_article_body(article_id, db=db_session).status_code == 404
    assert db_session.get(ArticleBody, article_id) is None
    assert publisher.requests == [URL]


def test_a_refusal_is_remembered(db_session, publisher):
    publisher.status_code = 403
    article_id = add_article(db_session)
    for _ in range(3):
        assert news_routes.request_news_article_body(article_id, db=db_session).status_code == 404
        source_page_cache.source_page_cache.clear()  # As after a restart.
    assert publisher.requests == [URL]


@pytest.mark.parametrize("article_id, status", [(0, 400), (12345, 404)])
def test_unknown_articles_are_refused(db_session, publisher, article_id, status):
    assert news_routes.request_news_article_body(article_id, db=db_session).status_code == status
    assert publisher.requests == []
