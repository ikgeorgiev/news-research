from __future__ import annotations

from datetime import datetime, timezone
import json

from fastapi.routing import APIRoute
import pytest
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.models import Article, ArticleBody
from app.routes import news as news_routes


VALID_BODY = {
    "version": 1,
    "article_id": 1634,
    "wire_key": "bw:20261030641475:en",
    "title": "BlackRock",
    "source_url": "https://example.com/a",
    "original_url": "https://www.businesswire.com/news/home/20261030641475/en/",
    "published_at": "2026-10-30T20:30:00Z",
    "blocks": [{"type": "paragraph", "text": "Saved text."}],
}


def _seed_article_body(
    db: Session,
    article_id: int,
    payload: str,
    *,
    wire_key: str = "bw:20261030641475:en",
) -> None:
    now = datetime(2026, 10, 30, 20, 30, tzinfo=timezone.utc)
    if db.get(Article, article_id) is None:
        db.add(
            Article(
                id=article_id,
                canonical_url=f"https://example.com/article-{article_id}",
                canonical_url_hash=f"url-hash-{article_id}",
                title="BlackRock",
                summary="Saved text.",
                published_at=now,
                source_name="Business Wire",
                provider_name="Business Wire",
                content_hash=f"content-hash-{article_id}",
                title_normalized_hash=f"title-hash-{article_id}",
                cluster_key=f"cluster-{article_id}",
            )
        )
    db.add(
        ArticleBody(
            article_id=article_id,
            wire_key=wire_key,
            body_json=payload,
            created_at=now,
        )
    )
    db.commit()


def test_article_body_route_is_registered_as_public_get():
    route = next(
        route
        for route in news_routes.news_router.routes
        if isinstance(route, APIRoute)
        and route.path == "/news/{article_id}/body"
        and "GET" in route.methods
    )
    assert route.endpoint is news_routes.get_news_article_body
    assert not route.dependencies


def test_serves_validated_local_article_without_network(db_session: Session):
    _seed_article_body(db_session, 1634, json.dumps(VALID_BODY))

    response = news_routes.get_news_article_body(1634, db=db_session)

    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, max-age=60"
    assert json.loads(response.body) == VALID_BODY


@pytest.mark.parametrize("article_id", [0, -1, 10_000_000_000])
def test_rejects_out_of_range_article_ids(db_session: Session, article_id: int):
    response = news_routes.get_news_article_body(article_id, db=db_session)

    assert response.status_code == 400
    assert response.headers["cache-control"] == "no-store"


def test_returns_404_when_archive_is_missing(db_session: Session):
    response = news_routes.get_news_article_body(1634, db=db_session)

    assert response.status_code == 404
    assert response.headers["cache-control"] == "no-store"


@pytest.mark.parametrize(
    "payload",
    [
        json.dumps({**VALID_BODY, "article_id": 1623}),
        json.dumps({**VALID_BODY, "wire_key": "bw:999999:en"}),
        json.dumps({**VALID_BODY, "blocks": []}),
        "x" * (1024 * 1024 + 1),
        "{",
    ],
    ids=["wrong-id", "wrong-wire-key", "empty-blocks", "oversized", "broken-json"],
)
def test_rejects_corrupt_mismatched_or_oversized_archive(
    db_session: Session,
    payload: str,
):
    _seed_article_body(db_session, 1634, payload)

    response = news_routes.get_news_article_body(1634, db=db_session)

    assert response.status_code == 422
    assert response.headers["cache-control"] == "no-store"


def test_returns_503_when_database_read_fails(
    db_session: Session,
    monkeypatch: pytest.MonkeyPatch,
):
    def fail_load(_db: Session, _article_id: int):
        raise OperationalError("SELECT 1", {}, Exception("db down"))

    monkeypatch.setattr(news_routes, "load_reader_archive", fail_load)

    response = news_routes.get_news_article_body(1634, db=db_session)

    assert response.status_code == 503
    assert response.headers["cache-control"] == "no-store"
