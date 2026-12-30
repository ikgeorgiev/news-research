import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import threading
import time
from types import SimpleNamespace

import httpx
import psycopg
import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from app.financialcontent import marketminute
from app.financialcontent.delivery import deliver
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.runtime import MarketMinuteWorker
from app.financialcontent.store import Store
from app.models import Article, RawFeedItem, Source
from app.pg_utils import to_psycopg_conninfo
from app.push_scopes import PushScopeQuery, build_push_payload, unseen_article_ids
from app.reader_archive import load_reader_archive
from app.routes.news import get_news_item, list_news
from app.ticker_context import load_ticker_context
from tests.helpers import call_ingest, seed_source, seed_ticker

TITLE = "Board announces monthly distributions"
URL = marketminute.MARKETMINUTE_BASE + "/article/bizwire-2026-12-11-monthly-distributions"
ORIGINAL = "https://www.businesswire.com/news/home/20261211568208/en"
FUND = "Blackstone Long-Short Credit Income Fund"
CONTACTS = '<div class="contacts"><h2>Contacts</h2><article><p>Investor Relations</p></article></div>'


def article_page(title=TITLE, published=None, link=ORIGINAL, body=None):
    stamp = published if published is not None else datetime.now(timezone.utc).isoformat()
    text = body if body is not None else f"{FUND} (NYSE: BGX) announced a distribution to shareholders."
    return f"""<main><div itemtype="https://schema.org/NewsArticle"><h1 itemprop="headline">{title}</h1>
      <span itemprop="datePublished" content="{stamp}"></span><article>
      <p>{text}</p><p id="mmgallerylink">View source version on businesswire.com:
      <a href="{link}">Original</a></p>{CONTACTS}</article>
      <div class="_a1_report-content-box"><p>Report this content</p></div></div></main>""".encode()


@pytest.fixture
def worker(db_session, tmp_path):
    seed_ticker(db_session, symbol="BGX", fund_name=FUND)
    worker = MarketMinuteWorker(SimpleNamespace(), sessionmaker(bind=db_session.get_bind(), autoflush=False))
    worker.store = Store(tmp_path / "marketminute.sqlite", source_code="marketminute")
    return worker


def test_listing_to_api_and_alert_uses_body_evidence_and_skips_baseline(worker, db_session):
    old_card = f'<div><a href="{URL}-previous">Earlier BGX release</a></div>'
    card = f'<div><a href="{URL}">{TITLE}</a><a href="/quote/NY%3ABGX">BGX</a></div>'
    listings = iter([old_card, card + old_card, card + old_card])
    requests = []

    def respond(request):
        requests.append(str(request.url))
        if str(request.url) == marketminute.LISTING:
            return httpx.Response(200, text="<main>" + next(listings) + "</main>")
        assert str(request.url) == URL
        return httpx.Response(200, content=article_page())

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            context = worker.selection_context()

            async def poll():
                await worker.poll_listing(client, marketminute.ROUTE, marketminute.LISTING, 0, context)

            await poll()
            assert worker.store.claim_body(time.time()) is None
            worker.store.recover_owned_work()
            await poll()
            item = worker.store.claim_body(time.time())
            assert item["reason"] == "linked_quote:BGX"
            await worker.process_body(client, item)
            await poll()
            assert worker.store.claim_body(time.time()) is None

    asyncio.run(run())
    assert requests == [marketminute.LISTING, marketminute.LISTING, URL, marketminute.LISTING]
    with worker.store.connect() as state:
        entry, result, status = state.execute("SELECT entry, result, status FROM fc_candidate").fetchone()
        assert status == "done"
        assert FUND not in entry
        article_id = json.loads(result)["article_id"]
    raw = db_session.scalar(select(RawFeedItem).where(RawFeedItem.article_id == article_id))
    assert raw.raw_link == URL and raw.raw_guid == "bw:20261211568208:en"
    assert FUND not in json.dumps(raw.raw_payload_json)
    document = load_reader_archive(db_session, article_id)
    assert document["wire_key"] == raw.raw_guid and document["original_url"] == ORIGINAL
    assert document["source_url"] == URL
    assert document["blocks"] == [
        {"type": "paragraph", "text": f"{FUND} (NYSE: BGX) announced a distribution to shareholders."},
        {"type": "heading", "level": 2, "text": "Contacts"},
        {"type": "paragraph", "text": "Investor Relations"},
    ]
    item = get_news_item(article_id, db=db_session)
    assert (item.provider, item.source, item.url, item.tickers) == ("MarketMinute", "Business Wire", ORIGINAL, ["BGX"])
    assert item.summary is None
    page = list_news(
        provider="MarketMinute",
        include_unmapped=False,
        include_unmapped_from_provider=None,
        limit=10,
        cursor=None,
        include_global_summary=False,
        db=db_session,
    )
    assert [row.id for row in page.items] == [article_id]
    for provider, expected in (("Business Wire", []), ("MarketMinute", [article_id]), (None, [article_id])):
        scope = PushScopeQuery("watchlist", ("BGX",), provider, None, None)
        assert db_session.scalars(unseen_article_ids(db_session, scope, subscription_id=None)).all() == expected
    payload = build_push_payload(db_session, article_ids=[article_id], scope_keys=["watchlist"])
    assert "MarketMinute · " + TITLE in payload["body"]


@pytest.mark.parametrize(
    "changes",
    [
        {"title": "Different headline"},
        {"published": "2026-12-11"},
        {"link": ORIGINAL.replace("/en", "/fr")},
        {"link": "https://example.com/related"},
    ],
)
def test_incomplete_or_conflicting_metadata_cannot_publish(worker, changes):
    with pytest.raises(InvalidArticle):
        marketminute.parse_entry(article_page(**changes), URL, TITLE, worker.selection_context())


def test_marketminute_reader_uses_only_the_verified_release_and_keeps_table_structure(worker):
    content = article_page(body=(
        f"{FUND} (NYSE: BGX)</p><table><tr><th>Month</th><td>June</td></tr></table>"
        "<script>unsafe</script><nav>unrelated</nav><p>Payment date"
    ))
    entry = marketminute.parse_entry(content, URL, TITLE, worker.selection_context(), include_reader=True)
    blocks = entry["_reader_document"]["blocks"]
    assert [b["type"] for b in blocks] == ["paragraph", "table", "paragraph", "heading", "paragraph"]
    assert blocks[1]["rows"][0][1]["text"] == "June"
    assert not any(token in str(blocks) for token in ("unsafe", "unrelated", "View source"))


@pytest.mark.parametrize(
    "old, new",
    [
        # The site closes the release badly, so its own box ends up inside the release.
        (b"</div></article>", b"</div</article>"),
        # An outer article can hold the release and other stories.
        (b"</span><article>", b"</span><article><article>Report this story</article><article>"),
    ],
    ids=["unclosed-release", "outer-article"],
)
def test_reader_keeps_the_contacts_and_leaves_out_the_site(worker, old, new):
    page = article_page()
    assert page.count(old) == 1
    entry = marketminute.parse_entry(page.replace(old, new), URL, TITLE, worker.selection_context(), include_reader=True)
    assert [block["text"] for block in entry["_reader_document"]["blocks"]] == [
        f"{FUND} (NYSE: BGX) announced a distribution to shareholders.", "Contacts", "Investor Relations",
    ]


@pytest.mark.parametrize(
    "body",
    [
        f"{FUND} (NYSE: BGX)<article>Related story</article>",
        f'{FUND} (NYSE: BGX)<article><p id="mmgallerylink"><a href="{ORIGINAL}">Original</a></p></article>',
    ],
    ids=["story-inside", "two-releases"],
)
def test_ambiguous_reader_body_does_not_suppress_valid_metadata(worker, body):
    entry = marketminute.parse_entry(
        article_page(body=body), URL, TITLE, worker.selection_context(), include_reader=True,
    )
    assert entry["id"] == "bw:20261211568208:en"
    assert "BGX" in entry["_page_ticker_hits"]
    assert "_reader_document" not in entry


def test_linked_quote_without_release_evidence_does_not_create_article(worker, db_session):
    entry = marketminute.parse_entry(
        article_page(body="The board announced a general meeting."), URL, TITLE, worker.selection_context()
    )
    assert not entry["_page_ticker_hits"]
    result = deliver(worker.factory, entry, source_code="marketminute", listing_seen_at="test", body_received_at="test")
    assert result["article_id"] is None
    assert db_session.scalar(select(func.count()).select_from(Article)) == 0


@pytest.mark.parametrize("market_first", [False, True])
@pytest.mark.parametrize("wire_url", [ORIGINAL, ORIGINAL + "/Revised-Headline"])
def test_wire_replays_keep_first_provider_and_single_article(worker, db_session, stub_feed_io, market_first, wire_url):
    entry = marketminute.parse_entry(article_page(), URL, TITLE, worker.selection_context())
    wire = seed_source(db_session)
    context = load_ticker_context(db_session)
    stub_feed_io(
        [
            {
                "id": "20261211568208en",
                "link": wire_url,
                "title": "Updated distribution headline",
                "summary": f"{FUND} (NYSE: BGX)",
                "published": entry["published"],
            }
        ]
    )

    def from_market():
        return deliver(
            worker.factory, entry, source_code="marketminute", listing_seen_at="test", body_received_at="test"
        )["created"]

    def from_wire():
        result = call_ingest(
            db_session,
            wire,
            "https://feed.businesswire.com/rss/",
            known_symbols=context.known_symbols,
            symbol_to_id=context.symbol_to_id,
            postcommit_enrichment_enabled=False,
        )
        assert result["status"] == "success"
        return bool(result["items_inserted"])

    first, second = (from_market, from_wire) if market_first else (from_wire, from_market)
    assert first() and not second() and not from_market()
    assert db_session.scalar(select(func.count()).select_from(Article)) == 1
    assert db_session.scalar(select(func.count()).select_from(RawFeedItem)) == 2
    article_id = db_session.scalar(select(Article.id))
    assert get_news_item(article_id, db=db_session).provider == ("MarketMinute" if market_first else "Business Wire")


def test_concurrent_wire_and_marketminute_commit_one_alert(disposable_postgres_engine, stub_feed_io):
    factory = sessionmaker(bind=disposable_postgres_engine, autoflush=False)
    with factory() as db:
        seed_ticker(db, symbol="BGX", fund_name=FUND)
        wire_id = seed_source(db).id
        context = load_ticker_context(db)
    entry = marketminute.parse_entry(article_page(), URL, TITLE, context)
    stub_feed_io(
        [
            {
                "id": "20261211568208en",
                "link": ORIGINAL + "/Other-Slug",
                "title": "Revised headline",
                "published": entry["published"],
                "summary": f"{FUND} (NYSE: BGX)",
            }
        ]
    )
    barrier = threading.Barrier(2)

    def ingest(code):
        barrier.wait(timeout=5)
        if code == "marketminute":
            return deliver(factory, entry, source_code=code, listing_seen_at="test", body_received_at="test")["created"]
        with factory() as db:
            result = call_ingest(
                db,
                db.get(Source, wire_id),
                "https://feed.businesswire.com/rss/",
                known_symbols=context.known_symbols,
                symbol_to_id=context.symbol_to_id,
                postcommit_enrichment_enabled=False,
            )
            assert result["status"] == "success"
            return bool(result["items_inserted"])

    conninfo = to_psycopg_conninfo(disposable_postgres_engine.url.render_as_string(hide_password=False))
    with psycopg.connect(conninfo, autocommit=True) as listener, ThreadPoolExecutor(2) as pool:
        listener.execute("LISTEN new_articles")
        created = list(pool.map(ingest, ("marketminute", "businesswire")))
        assert sum(created) == 1
        assert len(list(listener.notifies(timeout=0.25, stop_after=2))) == 1
    with factory() as db:
        article_id = db.scalars(select(Article.id)).one()
        assert db.scalar(select(func.count()).select_from(RawFeedItem).where(RawFeedItem.article_id == article_id)) == 2
        expected = "MarketMinute" if created[0] else "Business Wire"
        assert get_news_item(article_id, db=db).provider == expected
