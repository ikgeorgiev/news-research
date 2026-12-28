from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from app.database import Base
from app.financialcontent.financialcontent_adapter import parse_article
from app.financialcontent.structured_body import build_reader_document, document_text, write_reader_archive
from app.models import Article, ArticleBody

FIXTURES = Path(__file__).parent / "fixtures/financialcontent"

CASES = [
    (
        FIXTURES / "blackrock.html",
        "https://markets.chroniclejournal.com/thepilotnews/article/bizwire-2026-10-30-certain-blackrock-closed-end-funds-announce-estimated-sources-of-distributions",
        "Certain BlackRock Closed-End Funds Announce Estimated Sources of Distributions",
        7,
        1634,
    ),
    (
        FIXTURES / "bny.html",
        "https://markets.chroniclejournal.com/thepilotnews/article/bizwire-2026-10-29-bny-mellon-municipal-bond-closed-end-funds-declare-distributions",
        "BNY Mellon Municipal Bond Closed-End Funds Declare Distributions",
        1,
        1617,
    ),
]


def parsed(case=CASES[0]):
    file, url, title, _, _ = case
    entry = parse_article(file.read_bytes(), article_url=url, expected_title=title)
    entry["_reader_document"] = build_reader_document(file.read_bytes(), entry)
    return entry


@pytest.fixture()
def reader_factory(tmp_path: Path):
    db_path = tmp_path / "reader-bodies.db"
    engine = create_engine(
        f"sqlite:///{db_path.as_posix()}",
        connect_args={"timeout": 15, "check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def _configure_sqlite(dbapi_connection, _record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False, autocommit=False)
    now = datetime(2026, 10, 30, 20, 30, tzinfo=timezone.utc)
    with factory() as db:
        for article_id in (1, 1617, 1634):
            db.add(
                Article(
                    id=article_id,
                    canonical_url=f"https://example.com/article-{article_id}",
                    canonical_url_hash=f"url-hash-{article_id}",
                    title=f"Article {article_id}",
                    summary="Summary",
                    published_at=now,
                    source_name="Business Wire",
                    provider_name="Business Wire",
                    content_hash=f"content-hash-{article_id}",
                    title_normalized_hash=f"title-hash-{article_id}",
                    cluster_key=f"cluster-{article_id}",
                )
            )
        db.commit()
    try:
        yield factory
    finally:
        engine.dispose()


@pytest.mark.parametrize("case", CASES)
def test_real_saved_bodies_preserve_every_text_token_and_all_tables(case):
    entry = parsed(case)
    doc = entry["_reader_document"]
    assert document_text(doc["blocks"]) == entry["summary"]
    assert sum(x["type"] == "table" for x in doc["blocks"]) == case[3]
    assert doc["source_html_sha256"] == hashlib.sha256(case[0].read_bytes()).hexdigest()
    assert len(json.dumps(doc).encode()) < 1024 * 1024


def test_real_bny_table_keeps_funds_separate_with_correct_values():
    doc = parsed(CASES[1])["_reader_document"]
    table = next(x for x in doc["blocks"] if x["type"] == "table")
    assert [[c["text"] for c in row][1:] for row in table["rows"][1:]] == [
        ["DSM", "$0.030", "--"],
        ["LEO", "$0.030", "--"],
    ]


def test_reader_strips_active_elements_and_never_retains_html_attributes():
    content = b'<div itemprop="articleBody"><p onclick="evil()">Safe &lt;script&gt; text</p><script>evil()</script><img src="https://tracker.invalid/pixel"><iframe src="https://tracker.invalid"></iframe></div>'
    entry = {**parsed(CASES[1]), "summary": "Safe <script> text"}
    doc = build_reader_document(content, entry)
    assert doc["blocks"] == [{"type": "paragraph", "text": "Safe <script> text"}]
    assert "tracker.invalid" not in json.dumps(doc) and "onclick" not in json.dumps(doc)


@pytest.mark.parametrize(
    "body",
    [
        '<div itemprop="articleBody"><table><tr><td colspan="999999">x</td></tr></table></div>',
        '<div itemprop="articleBody"><table><tr><td><table><tr><td>x</td></tr></table></td></tr></table></div>',
        '<div itemprop="articleBody"><p>x</p></div><div itemprop="articleBody"><p>x</p></div>',
    ],
)
def test_ambiguous_or_unbounded_structure_stays_out_of_reader(body):
    with pytest.raises(ValueError):
        build_reader_document(body.encode(), {**parsed(CASES[1]), "summary": "x"})


def test_text_loss_is_rejected_instead_of_silently_rewriting_evidence():
    with pytest.raises(ValueError, match="differs"):
        build_reader_document(b'<div itemprop="articleBody">Different content</div>', parsed(CASES[1]))


def test_archive_has_one_complete_first_write_under_concurrency(reader_factory):
    entry = parsed()
    before = json.dumps(entry, sort_keys=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: write_reader_archive(reader_factory, 1634, entry), range(8)))
    assert results.count("archived") == 1 and results.count("already_archived") == 7
    with reader_factory() as db:
        rows = db.scalars(select(ArticleBody)).all()
        assert len(rows) == 1
        saved = json.loads(rows[0].body_json)
        assert saved["article_id"] == 1634 and saved["wire_key"] == entry["id"]
    assert json.dumps(entry, sort_keys=True) == before


def test_existing_reader_cannot_be_overwritten_by_different_original_release(reader_factory):
    entry = parsed()
    write_reader_archive(reader_factory, 1634, entry)
    with reader_factory() as db:
        before = db.get(ArticleBody, 1634).body_json
    other = parsed(CASES[1])
    with pytest.raises(ValueError, match="identity conflict"):
        write_reader_archive(reader_factory, 1634, other)
    with reader_factory() as db:
        assert db.get(ArticleBody, 1634).body_json == before


def test_unrelated_original_cannot_claim_a_matching_reader_key(reader_factory):
    entry = parsed()
    entry["_reader_document"]["original_url"] = entry["source"]["href"] = "https://www.businesswire.com/news/home/1/en"
    with pytest.raises(ValueError, match="identity mismatch"):
        write_reader_archive(reader_factory, 1, entry)


def test_old_flattened_entries_are_not_reconstructed_or_replayed(reader_factory):
    entry = parsed()
    entry.pop("_reader_document")
    assert write_reader_archive(reader_factory, 1634, entry) == "no_structured_body"
    with reader_factory() as db:
        assert db.scalars(select(ArticleBody)).all() == []


def test_oversized_existing_archive_is_preserved_without_decoding(reader_factory):
    oversized = "x" * (1024 * 1024 + 1)
    with reader_factory() as db:
        db.add(ArticleBody(article_id=1, wire_key="bw:1:en", body_json=oversized))
        db.commit()
    with pytest.raises(ValueError, match="exceeds"):
        write_reader_archive(reader_factory, 1, parsed(CASES[1]))
    with reader_factory() as db:
        row = db.get(ArticleBody, 1)
        assert row is not None and len(row.body_json) == 1024 * 1024 + 1


def test_boolean_existing_article_id_cannot_claim_the_first_archive(reader_factory):
    entry = parsed(CASES[1])
    with reader_factory() as db:
        db.add(
            ArticleBody(
                article_id=1,
                wire_key=entry["id"],
                body_json=json.dumps({"article_id": True, "wire_key": entry["id"]}),
            )
        )
        db.commit()
    with pytest.raises(ValueError, match="identity conflict"):
        write_reader_archive(reader_factory, 1, entry)
    with reader_factory() as db:
        assert db.get(ArticleBody, 1) is not None


def test_commit_failure_leaves_no_archive_row(reader_factory, monkeypatch):
    def fail_commit(_self):
        raise OperationalError("COMMIT", {}, Exception("disk flush failed"))

    monkeypatch.setattr(Session, "commit", fail_commit)
    with pytest.raises(OperationalError, match="disk flush failed"):
        write_reader_archive(reader_factory, 1, parsed(CASES[1]))
    with reader_factory() as db:
        assert db.scalars(select(ArticleBody)).all() == []
