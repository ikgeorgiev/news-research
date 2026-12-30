"""Retain readable structure as inert JSON, separately from ticker/body evidence."""

from __future__ import annotations

from collections.abc import Callable
from contextlib import nullcontext
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Any

from lxml import html
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from app.models import ArticleBody
from app.preferred_links import link_saved_body
from app.release_matching import release_identity

MAX_ARCHIVE_BYTES = 1024 * 1024
DROP = {
    "script",
    "style",
    "iframe",
    "object",
    "embed",
    "svg",
    "math",
    "form",
    "input",
    "button",
    "noscript",
    "template",
    "img",
}
BLOCK = {
    "p",
    "div",
    "section",
    "article",
    "blockquote",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "ul",
    "ol",
    "table",
    "hr",
}


def tidy(value):
    return " ".join(value.split())


def text_of(node):
    return tidy(" ".join(node.itertext()))


def document_text(blocks):
    parts = []
    for block in blocks:
        if block["type"] == "table":
            if block["caption"]:
                parts.append(block["caption"])
            parts.extend(cell["text"] for row in block["rows"] for cell in row)
        elif block["type"] == "list":
            parts.extend(block["items"])
        else:
            parts.append(block["text"])
    return tidy(" ".join(parts))


def build_reader_document(content, entry):
    if len(content) > MAX_ARCHIVE_BYTES:
        raise ValueError("Body exceeds bound")
    tree = html.fromstring(content.decode("utf-8"))
    bodies = tree.xpath('//*[@itemprop="articleBody"]')
    if len(bodies) != 1:
        raise ValueError("Ambiguous body")
    return build_document_from_element(content, bodies[0], entry, expected_text=entry["summary"])


def build_document_from_element(content, body, entry, *, expected_text=None):
    """Consume one verified HTML subtree. Only inert text and structure survive."""
    if len(content) > MAX_ARCHIVE_BYTES:
        raise ValueError("Body exceeds bound")
    for node in list(body.iterdescendants()):
        if isinstance(node.tag, str) and node.tag.lower() in DROP:
            node.drop_tree()
    if expected_text is None:
        expected_text = text_of(body)
    if len(list(body.iter())) > 30000:
        raise ValueError("Excessive body structure")
    blocks = []

    def emit_text(text, kind="paragraph", **extra):
        value = tidy(text)
        if value:
            blocks.append({"type": kind, "text": value, **extra})

    def walk(node, depth=0):
        if depth > 40:
            raise ValueError("Excessive nesting")
        tag = node.tag.lower() if isinstance(node.tag, str) else ""
        if tag == "table":
            if node.xpath(".//table"):
                raise ValueError("Nested tables need separate review")
            rows = []
            for row in node.xpath(".//tr"):
                cells = []
                for cell in row.xpath("./td|./th"):

                    def span(name, *, current_cell=cell):
                        raw = current_cell.get(name, "1")
                        if not raw.isdigit() or not 1 <= int(raw) <= 40:
                            raise ValueError("Invalid table span")
                        return int(raw)

                    cells.append(
                        {
                            "text": text_of(cell),
                            "header": cell.tag.lower() == "th",
                            "colspan": span("colspan"),
                            "rowspan": span("rowspan"),
                        }
                    )
                if len(cells) > 80:
                    raise ValueError("Excessive table width")
                if cells:
                    rows.append(cells)
            if len(rows) > 2000:
                raise ValueError("Excessive table length")
            if rows:
                captions = node.xpath("./caption")
                blocks.append(
                    {
                        "type": "table",
                        "caption": text_of(captions[0]) if captions else "",
                        "rows": rows,
                    }
                )
            return
        if tag in {"ul", "ol"}:
            items = [text_of(x) for x in node.xpath("./li")]
            if items:
                blocks.append({"type": "list", "ordered": tag == "ol", "items": items})
            return
        if tag in {"h1", "h2", "h3", "h4", "h5", "h6"}:
            emit_text(text_of(node), "heading", level=min(4, max(2, int(tag[1]))))
            return
        # Inline elements stay in their original paragraph; block wrappers recurse.
        pending = [node.text or ""]
        for child in node:
            child_tag = child.tag.lower() if isinstance(child.tag, str) else ""
            if child_tag in BLOCK:
                emit_text(" ".join(pending))
                pending = []
                walk(child, depth + 1)
            elif child_tag == "br":
                pending.append("\n")
            else:
                pending.append(text_of(child) if isinstance(child.tag, str) else "")
            pending.append(child.tail or "")
        emit_text(" ".join(pending))

    walk(body)
    if not blocks or len(blocks) > 2000:
        raise ValueError("Invalid body blocks")
    if document_text(blocks) != tidy(expected_text):
        raise ValueError("Structured text differs from validated body")
    doc = {
        "version": 1,
        "wire_key": entry["id"],
        "title": entry["title"],
        "source_url": entry["link"],
        "original_url": entry["source"]["href"],
        "published_at": entry["published"],
        "blocks": blocks,
        "source_html_sha256": hashlib.sha256(content).hexdigest(),
        "text_sha256": hashlib.sha256(expected_text.encode()).hexdigest(),
    }
    if len(json.dumps(doc, ensure_ascii=False).encode()) > MAX_ARCHIVE_BYTES:
        raise ValueError("Archive exceeds bound")
    return doc


def write_reader_archive(
    db_or_factory: Session | Callable[[], Session],
    article_id: int,
    entry: dict[str, Any],
) -> str:
    """Called only after the existing original-ID/ticker/dedup commit succeeds."""
    doc = entry.get("_reader_document")
    if doc is None:
        return "no_structured_body"
    key = entry.get("id", "")
    identity = release_identity(entry["source"]["href"])
    valid_wire = identity and identity == release_identity(None, key, "financialcontent") and (
        re.fullmatch(r"(?:bw|acn):\d+:en", key) or (key.startswith("gnw:") and entry.get("_gnw_confirmation"))
    )
    if (
        not valid_wire
        or doc["wire_key"] != entry["id"]
        or doc["title"] != entry["title"]
        or doc["source_url"] != entry["link"]
        or doc["original_url"] != entry["source"]["href"]
    ):
        raise ValueError("Reader identity mismatch")
    return save_reader_document(db_or_factory, article_id, doc)


def save_reader_document(
    db_or_factory: Session | Callable[[], Session],
    article_id: int,
    document: dict[str, Any],
    *,
    alert: bool = True,
) -> str:
    """Persist the complete document once in PostgreSQL/SQLite, even under concurrency."""
    if type(article_id) is not int or article_id <= 0:
        raise ValueError("Invalid article ID")
    wire_key = document.get("wire_key")
    if not isinstance(wire_key, str) or not wire_key or len(wire_key) > 64:
        raise ValueError("Invalid reader wire key")
    serialized = json.dumps({**document, "article_id": article_id}, ensure_ascii=False)
    if len(serialized.encode("utf-8")) > MAX_ARCHIVE_BYTES:
        raise ValueError("Reader archive exceeds bound")

    context = nullcontext(db_or_factory) if isinstance(db_or_factory, Session) else db_or_factory()
    with context as db:
        try:
            insert_fn = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
            stmt = (
                insert_fn(ArticleBody)
                .values(
                    article_id=article_id,
                    wire_key=wire_key,
                    body_json=serialized,
                    created_at=datetime.now(timezone.utc),
                )
                .on_conflict_do_nothing(index_elements=["article_id"])
                .returning(ArticleBody.article_id)
            )
            inserted_id = db.scalar(stmt)
            db.commit()
        except Exception:
            db.rollback()
            raise
        if inserted_id is not None:
            link_saved_body(db, article_id, document, alert=alert)
            return "archived"

        existing_row = db.get(ArticleBody, article_id)
        if existing_row is None:
            raise ValueError("Existing reader archive missing after conflict")
        raw = existing_row.body_json.encode("utf-8")
        if len(raw) > MAX_ARCHIVE_BYTES:
            raise ValueError("Existing reader archive exceeds bound")
        try:
            existing = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("Existing reader archive is not valid JSON") from exc
        if (
            not isinstance(existing, dict)
            or type(existing.get("article_id")) is not int
            or existing["article_id"] != article_id
            or existing.get("wire_key") != wire_key
            or existing_row.wire_key != wire_key
        ):
            raise ValueError("Existing reader identity conflict")
        return "already_archived"
