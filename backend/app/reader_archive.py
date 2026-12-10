"""Archive already fetched publisher bodies after a validated article commits.

No HTTP is performed here. Publisher identity, title and publication metadata
must match the committed article. The first saved document remains immutable.
"""
from collections.abc import Callable
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Any
import unicodedata
from urllib.parse import urlsplit

from lxml import html
from lxml.etree import ParserError, XMLSyntaxError
from sqlalchemy.orm import Session

from app.financialcontent.structured_body import (
    DROP, MAX_ARCHIVE_BYTES, build_reader_document, save_reader_document, text_of,
)
from app.models import ArticleBody
from app.release_matching import release_identity

PREFIX = {'businesswire': 'bw', 'globenewswire': 'gnw', 'prnewswire': 'prn'}
HOST = {'businesswire': 'businesswire.com', 'globenewswire': 'globenewswire.com', 'prnewswire': 'prnewswire.com'}


def normalized(value):
    return ' '.join(unicodedata.normalize('NFKC', value).split())


def precise_date(value):
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else None
    except (AttributeError, ValueError):
        return None


def wire_key(url, source_code):
    parsed = urlsplit(url)
    # Legacy wire RSS may label an original URL with HTTP. This is identity
    # comparison only; the actual fetch policy is unchanged and never called here.
    if parsed.scheme not in {'http', 'https'} or parsed.username or parsed.password or parsed.port:
        raise ValueError('Unsupported publisher URL')
    if parsed.hostname not in {HOST.get(source_code), 'www.'+HOST.get(source_code, '')}:
        raise ValueError('Publisher host differs')
    identity = release_identity(url)
    if not identity or identity[0] != source_code:
        raise ValueError('Original wire identity missing')
    return ':'.join([PREFIX[source_code], identity[1]] + ([identity[2]] if identity[2] else []))


def build_publisher_document(html_text, *, source_code, page_url, article_url, title, published_at):
    content = html_text.encode('utf-8')
    if len(content) > MAX_ARCHIVE_BYTES:
        raise ValueError('Publisher body exceeds one MiB')
    expected = wire_key(page_url, source_code)
    if wire_key(article_url, source_code) != expected:
        raise ValueError('Committed article identity differs')
    try:
        tree = html.fromstring(content, parser=html.HTMLParser(encoding='utf-8'))
    except (ParserError, XMLSyntaxError) as exc:
        raise ValueError('Publisher document cannot be parsed') from exc
    canonicals = tree.xpath('//link[contains(concat(" ",normalize-space(@rel)," ")," canonical ")]/@href')
    if len(canonicals) != 1 or wire_key(canonicals[0], source_code) != expected:
        raise ValueError('Publisher canonical identity differs')
    headings = [normalized(text_of(node)) for node in tree.xpath('//h1') if text_of(node)]
    metadata = [normalized(v) for v in tree.xpath('//meta[@property="og:title"]/@content')]
    expected_title = normalized(title)
    if not headings or any(v != expected_title for v in headings+metadata):
        raise ValueError('Publisher headline differs or is ambiguous')
    published = precise_date(published_at)
    labels = tree.xpath('//meta[@name="date" or @property="article:published_time" or @property="og:article:published_time"]/@content')
    dates = [precise_date(v) for v in labels]
    if not published or not dates or any(d is None or abs((d-published).total_seconds()) > 60 for d in dates):
        raise ValueError('Publisher date is missing, imprecise or differs')
    if source_code == 'prnewswire':
        bodies = tree.xpath('//*[contains(concat(" ",normalize-space(@class)," ")," release-body ")]//*[contains(concat(" ",normalize-space(@class)," ")," release-content ")]')
    else:
        bodies = tree.xpath('//*[@itemprop="articleBody"]')
    if len(bodies) != 1:
        raise ValueError('Publisher body is missing or ambiguous')
    body = deepcopy(bodies[0])
    for node in list(body.iterdescendants()):
        if isinstance(node.tag, str) and node.tag.lower() in DROP:
            node.drop_tree()
    body.set('itemprop', 'articleBody')
    entry = dict(id=expected, title=title, link=page_url, source={'href':canonicals[0]},
                 published=published.isoformat(), summary=text_of(body))
    document = build_reader_document(html.tostring(body, encoding='utf-8'), entry)
    document.update(source_html_sha256=hashlib.sha256(content).hexdigest(),
                    body_kind='publisher_body', identity_validation='canonical_title_date',
                    body_published_at=dates[0].isoformat(), archived_at=datetime.now(timezone.utc).isoformat())
    return document


def save_publisher_archive(
    db_or_factory: Session | Callable[[], Session],
    article_id: int,
    html_text: str,
    **metadata: Any,
) -> str:
    document = build_publisher_document(html_text, **metadata)
    return save_reader_document(db_or_factory, article_id, document)


WIRE_KEY_PATTERN = re.compile(r"^(?:(?:bw|gnw):\d+:[a-z]{2}|prn:\d+)$")
MAX_TEXT_CHARS = 60_000
MAX_BLOCKS = 2_000
MAX_LIST_ITEMS = 2_000
MAX_TABLE_ROWS = 2_000
MAX_TABLE_COLS = 80
MAX_TABLE_CELLS = 15_000
MAX_TABLE_SPAN = 40


class ReaderArchiveInvalidError(ValueError):
    """Raised when an archived reader JSON document fails schema or identity checks."""


def _is_valid_text(value: object) -> bool:
    return isinstance(value, str) and len(value) <= MAX_TEXT_CHARS


def _is_valid_span(value: object) -> bool:
    return type(value) is int and 1 <= value <= MAX_TABLE_SPAN


def _original_wire_key(original_url: str) -> str | None:
    for source_code in PREFIX:
        try:
            return wire_key(original_url, source_code)
        except ValueError:
            continue
    return None


def validate_reader_document(value: object, article_id: int) -> dict[str, Any]:
    """Validate an inert reader archive payload for the requested article ID."""
    if not isinstance(value, dict):
        raise ReaderArchiveInvalidError("Archive root must be a JSON object")
    if value.get("version") != 1 or type(value.get("article_id")) is not int or value["article_id"] != article_id:
        raise ReaderArchiveInvalidError("Archive version or article ID mismatch")
    wire_id = value.get("wire_key")
    if not isinstance(wire_id, str) or not WIRE_KEY_PATTERN.fullmatch(wire_id):
        raise ReaderArchiveInvalidError("Invalid archive wire key")
    for field in ("title", "source_url", "original_url", "published_at"):
        if not _is_valid_text(value.get(field)):
            raise ReaderArchiveInvalidError(f"Invalid archive field: {field}")
    if _original_wire_key(value["original_url"]) != wire_id:
        raise ReaderArchiveInvalidError("Archive original URL does not match wire key")
    if precise_date(value["published_at"]) is None:
        raise ReaderArchiveInvalidError("Invalid archive published_at timestamp")

    blocks = value.get("blocks")
    if not isinstance(blocks, list) or not (1 <= len(blocks) <= MAX_BLOCKS):
        raise ReaderArchiveInvalidError("Invalid archive blocks")

    total_cells = 0
    for block in blocks:
        if not isinstance(block, dict):
            raise ReaderArchiveInvalidError("Archive block must be an object")
        block_type = block.get("type")
        if block_type == "paragraph":
            if not _is_valid_text(block.get("text")):
                raise ReaderArchiveInvalidError("Invalid paragraph block")
        elif block_type == "heading":
            level = block.get("level")
            if not _is_valid_text(block.get("text")) or type(level) is not int or level not in {2, 3, 4}:
                raise ReaderArchiveInvalidError("Invalid heading block")
        elif block_type == "list":
            items = block.get("items")
            if (
                type(block.get("ordered")) is not bool
                or not isinstance(items, list)
                or len(items) > MAX_LIST_ITEMS
                or not all(_is_valid_text(item) for item in items)
            ):
                raise ReaderArchiveInvalidError("Invalid list block")
        elif block_type == "table":
            rows = block.get("rows")
            if not _is_valid_text(block.get("caption")) or not isinstance(rows, list) or len(rows) > MAX_TABLE_ROWS:
                raise ReaderArchiveInvalidError("Invalid table block")
            for row in rows:
                if not isinstance(row, list) or len(row) > MAX_TABLE_COLS:
                    raise ReaderArchiveInvalidError("Invalid table row")
                total_cells += len(row)
                if total_cells > MAX_TABLE_CELLS:
                    raise ReaderArchiveInvalidError("Archive table cell limit exceeded")
                for cell in row:
                    if (
                        not isinstance(cell, dict)
                        or not _is_valid_text(cell.get("text"))
                        or type(cell.get("header")) is not bool
                        or not _is_valid_span(cell.get("colspan"))
                        or not _is_valid_span(cell.get("rowspan"))
                    ):
                        raise ReaderArchiveInvalidError("Invalid table cell")
        else:
            raise ReaderArchiveInvalidError("Unsupported archive block type")

    return value


def load_reader_archive(db: Session, article_id: int) -> dict[str, Any] | None:
    """Load and validate an archived reader document from the database without network access."""
    if type(article_id) is not int or article_id <= 0 or article_id > 9_999_999_999:
        raise ValueError("Invalid article ID")
    row = db.get(ArticleBody, article_id)
    if row is None:
        return None
    raw = row.body_json.encode("utf-8")
    if len(raw) > MAX_ARCHIVE_BYTES:
        raise ReaderArchiveInvalidError("Archive exceeds maximum byte limit")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ReaderArchiveInvalidError("Archive is not valid UTF-8 JSON") from exc
    return validate_reader_document(payload, article_id)
