from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from fastapi.routing import APIRoute
import pytest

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


def _configure_archive_dir(monkeypatch: pytest.MonkeyPatch, archive_dir: Path) -> None:
    monkeypatch.setattr(
        news_routes,
        "get_settings",
        lambda: SimpleNamespace(article_body_archive_dir=str(archive_dir)),
    )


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


def test_serves_validated_local_article_without_network(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    (tmp_path / "1634.json").write_text(json.dumps(VALID_BODY), encoding="utf-8")
    _configure_archive_dir(monkeypatch, tmp_path)

    response = news_routes.get_news_article_body(1634)

    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, max-age=60"
    assert json.loads(response.body) == VALID_BODY


@pytest.mark.parametrize("article_id", [0, -1, 10_000_000_000])
def test_rejects_out_of_range_article_ids(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, article_id: int):
    _configure_archive_dir(monkeypatch, tmp_path)

    response = news_routes.get_news_article_body(article_id)

    assert response.status_code == 400
    assert response.headers["cache-control"] == "no-store"


def test_returns_404_when_archive_is_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    _configure_archive_dir(monkeypatch, tmp_path)

    response = news_routes.get_news_article_body(1634)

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
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    payload: str,
):
    (tmp_path / "1634.json").write_text(payload, encoding="utf-8")
    _configure_archive_dir(monkeypatch, tmp_path)

    response = news_routes.get_news_article_body(1634)

    assert response.status_code == 422
    assert response.headers["cache-control"] == "no-store"
