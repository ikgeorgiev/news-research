from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

from sqlalchemy.orm import Session

from app.models import Article, ArticleBody
from scripts.import_article_bodies import import_article_bodies, resolve_database_url


def _valid_body(article_id: int, wire_id: str = "20261030641475") -> dict:
    return {
        "version": 1,
        "article_id": article_id,
        "wire_key": f"bw:{wire_id}:en",
        "title": f"Article {article_id}",
        "source_url": f"https://example.com/{article_id}",
        "original_url": f"https://www.businesswire.com/news/home/{wire_id}/en/",
        "published_at": "2026-10-30T20:30:00Z",
        "blocks": [{"type": "paragraph", "text": "Saved text."}],
    }


def _seed_article(db: Session, article_id: int) -> None:
    now = datetime(2026, 10, 30, 20, 30, tzinfo=timezone.utc)
    db.add(
        Article(
            id=article_id,
            canonical_url=f"https://example.com/article-{article_id}",
            canonical_url_hash=f"url-hash-{article_id}",
            title=f"Article {article_id}",
            summary="Saved text.",
            published_at=now,
            source_name="Business Wire",
            provider_name="Business Wire",
            content_hash=f"content-hash-{article_id}",
            title_normalized_hash=f"title-hash-{article_id}",
            cluster_key=f"cluster-{article_id}",
        )
    )
    db.commit()


def test_import_article_bodies_is_idempotent_and_handles_missing_invalid_and_conflicts(
    db_session: Session,
    tmp_path: Path,
):
    _seed_article(db_session, 10)
    _seed_article(db_session, 20)
    existing_doc = _valid_body(20, "20261030999999")
    db_session.add(
        ArticleBody(
            article_id=20,
            wire_key=existing_doc["wire_key"],
            body_json=json.dumps(existing_doc),
        )
    )
    db_session.commit()

    (tmp_path / "10.json").write_text(json.dumps(_valid_body(10)), encoding="utf-8")
    (tmp_path / "20.json").write_text(json.dumps(_valid_body(20, "20261030111111")), encoding="utf-8")
    (tmp_path / "999.json").write_text(json.dumps(_valid_body(999)), encoding="utf-8")
    (tmp_path / "bad-name.json").write_text("{}", encoding="utf-8")
    (tmp_path / "30.json").write_text("{not-json", encoding="utf-8")

    first = import_article_bodies(db_session, tmp_path)
    assert first["scanned"] == 5
    assert first["archived"] == 1
    assert first["already_archived"] == 0
    assert first["skipped_missing_article"] == 1
    assert first["missing_article_ids"] == [999]
    assert {item["file"] for item in first["invalid"]} == {"bad-name.json", "30.json"}
    assert [item["article_id"] for item in first["conflicts"]] == [20]

    saved = db_session.get(ArticleBody, 10)
    assert saved is not None and saved.wire_key == "bw:20261030641475:en"
    preserved = db_session.get(ArticleBody, 20)
    assert preserved is not None and preserved.wire_key == "bw:20261030999999:en"

    second = import_article_bodies(db_session, tmp_path)
    assert second["archived"] == 0
    assert second["already_archived"] == 1


def test_resolve_database_url_rewrites_docker_postgres_host_only_when_local(monkeypatch):
    monkeypatch.setattr("scripts.import_article_bodies.published_postgres_port", lambda: 5433)
    docker_url = "postgresql+psycopg://cef:secret@db:5432/cef_news"
    assert resolve_database_url(docker_url, local=False) == docker_url
    assert resolve_database_url(docker_url, local=True) == "postgresql+psycopg://cef:secret@127.0.0.1:5433/cef_news"
    assert resolve_database_url("sqlite:///test.db", local=True) == "sqlite:///test.db"
