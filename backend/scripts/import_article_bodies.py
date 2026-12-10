"""Import legacy on-disk reader JSON archives into the article_bodies database table.

Reads validated ``<article_id>.json`` files from a local directory without
performing any network requests and persists them idempotently via
``save_reader_document``.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any

BACKEND_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = BACKEND_DIR.parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.engine import make_url  # noqa: E402
from sqlalchemy.exc import SQLAlchemyError  # noqa: E402
from sqlalchemy.orm import Session, sessionmaker  # noqa: E402

from app.config import get_settings  # noqa: E402
from app.database import get_engine_kwargs  # noqa: E402
from app.financialcontent.structured_body import (  # noqa: E402
    MAX_ARCHIVE_BYTES,
    save_reader_document,
)
from app.models import Article  # noqa: E402
from app.reader_archive import ReaderArchiveInvalidError, validate_reader_document  # noqa: E402
from scripts.local_database import published_postgres_port  # noqa: E402


def resolve_database_url(database_url: str | None = None, *, local: bool = False) -> str:
    resolved = (database_url or get_settings().database_url).strip()
    if not local:
        return resolved
    url = make_url(resolved)
    if url.get_backend_name() != "postgresql":
        return resolved
    return url.set(host="127.0.0.1", port=published_postgres_port()).render_as_string(hide_password=False)


def _parse_article_id(path: Path) -> int | None:
    stem = path.stem
    if not stem or not stem.isascii() or not stem.isdigit():
        return None
    article_id = int(stem)
    if article_id <= 0 or article_id > 9_999_999_999:
        return None
    return article_id


def import_article_bodies(db: Session, archive_dir: Path) -> dict[str, Any]:
    files = sorted(archive_dir.glob("*.json"), key=lambda path: path.name)
    archived = 0
    already_archived = 0
    missing_article_ids: list[int] = []
    invalid: list[dict[str, str]] = []
    conflicts: list[dict[str, Any]] = []

    for path in files:
        if not path.is_file():
            continue
        article_id = _parse_article_id(path)
        if article_id is None:
            invalid.append({"file": path.name, "error": "Filename must be <article_id>.json"})
            continue

        try:
            with path.open("rb") as stream:
                raw = stream.read(MAX_ARCHIVE_BYTES + 1)
            if len(raw) > MAX_ARCHIVE_BYTES:
                raise ReaderArchiveInvalidError("Archive exceeds maximum byte limit")
            payload = json.loads(raw.decode("utf-8"))
            validated = validate_reader_document(payload, article_id)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ReaderArchiveInvalidError) as exc:
            invalid.append({"file": path.name, "error": str(exc)})
            continue

        if db.get(Article, article_id) is None:
            missing_article_ids.append(article_id)
            continue

        try:
            outcome = save_reader_document(db, article_id, validated)
        except (ValueError, SQLAlchemyError) as exc:
            conflicts.append({"file": path.name, "article_id": article_id, "error": str(exc)})
            continue

        if outcome == "archived":
            archived += 1
        elif outcome == "already_archived":
            already_archived += 1

    return {
        "directory": str(archive_dir),
        "scanned": len(files),
        "archived": archived,
        "already_archived": already_archived,
        "skipped_missing_article": len(missing_article_ids),
        "missing_article_ids": missing_article_ids,
        "invalid": invalid,
        "conflicts": conflicts,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Import legacy data/article-bodies/*.json files into the article_bodies table."
    )
    parser.add_argument(
        "--dir",
        default=str(REPO_ROOT / "data" / "article-bodies"),
        help="Directory containing <article_id>.json files (default: data/article-bodies)",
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

    archive_dir = Path(args.dir).resolve()
    if not archive_dir.is_dir():
        print(f"Archive directory not found: {archive_dir}", file=sys.stderr)
        return 2

    database_url = resolve_database_url(args.database_url, local=args.local)
    engine = create_engine(database_url, **get_engine_kwargs(database_url))
    SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    try:
        with SessionLocal() as db:
            summary = import_article_bodies(db, archive_dir)
    finally:
        engine.dispose()

    print(json.dumps(summary, indent=2, sort_keys=True))
    return 1 if summary["invalid"] or summary["conflicts"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
