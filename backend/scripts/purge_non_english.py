"""Find and optionally remove previously ingested non-English articles and raw items.

Uses the exact same language detection rules as live ingestion
(``extract_entry_language`` / ``should_skip_entry_language``). Runs in dry-run
mode by default; pass ``--apply`` to delete matching rows.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from sqlalchemy import create_engine, delete, select  # noqa: E402
from sqlalchemy.orm import Session, sessionmaker  # noqa: E402

from app.database import get_engine_kwargs  # noqa: E402
from app.feed_entries import extract_entry_language, should_skip_entry_language  # noqa: E402
from app.models import Article, RawFeedItem, Source  # noqa: E402
from app.sse import notify_new_articles  # noqa: E402
from scripts.import_article_bodies import resolve_database_url  # noqa: E402


def _raw_item_language(row: RawFeedItem, source_code: str | None) -> str | None:
    payload = row.raw_payload_json if isinstance(row.raw_payload_json, dict) else {}
    entry = {
        "id": row.raw_guid,
        "language": payload.get("language"),
    }
    return extract_entry_language(entry, row.raw_link or "", source_code=source_code)


def _article_language(article: Article, raw_languages: list[str | None]) -> str | None:
    url_language = extract_entry_language({}, article.canonical_url or "")
    if url_language is not None:
        return url_language
    non_null = [lang for lang in raw_languages if lang is not None]
    if non_null and all(lang != "en" for lang in non_null):
        return non_null[0]
    return None


def purge_non_english(db: Session, *, dry_run: bool = True) -> dict[str, Any]:
    source_codes = {
        source_id: code
        for source_id, code in db.execute(select(Source.id, Source.code)).all()
    }

    raw_rows = db.scalars(select(RawFeedItem).order_by(RawFeedItem.id.asc())).all()
    raw_langs_by_article: dict[int, list[str | None]] = {}
    non_english_raw_ids: list[int] = []
    raw_language_counts: dict[str, int] = {}

    for raw in raw_rows:
        source_code = source_codes.get(raw.source_id)
        lang = _raw_item_language(raw, source_code)
        if raw.article_id is not None:
            raw_langs_by_article.setdefault(raw.article_id, []).append(lang)
        if should_skip_entry_language(source_code, lang):
            non_english_raw_ids.append(raw.id)
            assert lang is not None
            raw_language_counts[lang] = raw_language_counts.get(lang, 0) + 1

    articles = db.scalars(select(Article).order_by(Article.id.asc())).all()
    non_english_articles: list[dict[str, Any]] = []
    article_ids_to_delete: list[int] = []
    for article in articles:
        lang = _article_language(article, raw_langs_by_article.get(article.id, []))
        if should_skip_entry_language(None, lang):
            article_ids_to_delete.append(article.id)
            non_english_articles.append(
                {
                    "id": article.id,
                    "language": lang,
                    "source_name": article.source_name,
                    "canonical_url": article.canonical_url,
                    "title": article.title,
                }
            )

    if not dry_run and (article_ids_to_delete or non_english_raw_ids):
        if non_english_raw_ids:
            db.execute(delete(RawFeedItem).where(RawFeedItem.id.in_(non_english_raw_ids)))
        if article_ids_to_delete:
            db.execute(delete(Article).where(Article.id.in_(article_ids_to_delete)))
        db.commit()
        if article_ids_to_delete:
            try:
                notify_new_articles(db, 0)
            except Exception:
                db.rollback()

    return {
        "dry_run": dry_run,
        "articles_matched": len(article_ids_to_delete),
        "articles_deleted": 0 if dry_run else len(article_ids_to_delete),
        "raw_items_matched": len(non_english_raw_ids),
        "raw_items_deleted": 0 if dry_run else len(non_english_raw_ids),
        "raw_language_counts": dict(sorted(raw_language_counts.items())),
        "articles": non_english_articles,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect or purge non-English articles and raw_feed_items from the database."
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Actually delete matched non-English articles and raw_feed_items (default is dry-run)",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Override DATABASE_URL (defaults to Settings.database_url)",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Rewrite PostgreSQL host/port to 127.0.0.1 and POSTGRES_PORT for host-side runs",
    )
    args = parser.parse_args(argv)

    database_url = resolve_database_url(args.database_url, local=args.local)
    engine = create_engine(database_url, **get_engine_kwargs(database_url))
    SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    try:
        with SessionLocal() as db:
            summary = purge_non_english(db, dry_run=not args.apply)
    finally:
        engine.dispose()

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
