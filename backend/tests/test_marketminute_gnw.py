import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import time
import threading
from types import SimpleNamespace

import httpx
from lxml import html
import psycopg
import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.financialcontent import financialcontent_gnw as fc, globenewswire as gnw, marketminute as mm, marketminute_gnw
from app.financialcontent.delivery import IdentityConflict, deliver
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.listings import BASE, GNW_ROUTE
from app.financialcontent.runtime import FinancialContentWorker, MarketMinuteWorker
from app.financialcontent.store import Store
from app.models import Article, ArticleBody, RawFeedItem, Source
from app.page_access import PageAccessStore, configure_page_access
from app.pg_utils import to_psycopg_conninfo
from app.push_scopes import PushScopeQuery, build_push_payload, unseen_article_ids
from app.routes.news import get_news_item
from app.ticker_context import load_ticker_context
from tests.helpers import call_ingest, seed_source, seed_ticker

FUND = "Blackstone Long-Short Credit Income Fund"
TITLE = "Trustees announce the December distribution for shareholders"
ISSUER = "Example Asset Management"
STAMP = datetime.now(timezone.utc)
DAY = STAMP.strftime("%Y-%m-%d")
URL = mm.MARKETMINUTE_BASE + "/article/gnwcq-" + DAY + "-trustees-distribution"
FC_URL = BASE + "/article/gnwcq-" + DAY + "-trustees-distribution"
ORIGINAL = "https://www.globenewswire.com/news-release/" + STAMP.strftime("%Y/%m/%d") + "/8880111/0/en/trustees.html"
BODY = f"{FUND} (NYSE: BGX) announced the distribution. The board set a new monthly rate after considering the investment income received this quarter and expects to provide the full payment schedule to registered shareholders next week following its review of portfolio performance."


@pytest.fixture
def worker(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'app.sqlite'}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False)
    with factory() as db:
        seed_ticker(db, symbol="BGX", fund_name=FUND)
        seed_source(db, code="globenewswire", name="GlobeNewswire", base_url="https://www.globenewswire.com")
    w = MarketMinuteWorker(SimpleNamespace(source_enable_marketminute_gnw=True), factory)
    w.store = Store(tmp_path / "mm.sqlite", source_code="marketminute")
    yield w
    engine.dispose()


def article(text=BODY, original=None, title=TITLE, published=STAMP):
    metadata = {
        "@type": "NewsArticle",
        "mainEntityOfPage": {"@id": URL},
        "headline": title,
        "datePublished": published.isoformat(),
    }
    link = f'<a href="{original}">Source</a>' if original else ""
    return (
        f'<script type="application/ld+json">{json.dumps(metadata)}</script><main><div itemtype="https://schema.org/NewsArticle">'
        f'<h1 itemprop="headline">{title}</h1><a href="/article/provider/gnwcq">GlobeNewswire</a>'
        f'<span itemprop="datePublished" content="{published.isoformat()}"></span><article><p>{text}</p>{link}</article></div></main>'
    ).encode()


def candidate():
    return {"title": TITLE, "url": URL, "issuer": ISSUER, "excerpt": ""}


def fc_article(title=TITLE, metadata_title=None, body=BODY):
    metadata = {
        "@type": "NewsArticle",
        "mainEntityOfPage": {"@id": FC_URL},
        "headline": metadata_title or title,
        "datePublished": STAMP.isoformat(),
    }
    return (
        f'<script type="application/ld+json">{json.dumps(metadata)}</script><article>'
        f'<h1 itemprop="name">{title}</h1><a itemprop="author">{ISSUER}</a>'
        f'<a itemprop="publisher" href="{fc.LISTING}">GlobeNewswire</a>'
        f'<time itemprop="datePublished" content="{STAMP.isoformat()}"></time>'
        f'<div itemprop="articleBody"><p>{body}</p></div></article>'
    ).encode()


def fc_card(url, title=TITLE, quote="BGX"):
    return (
        f'<div class="headline"><div class="title"><a href="{url}">{title}</a></div>'
        f'<div class="meta provider"><a href="{fc.LISTING}">GlobeNewswire</a></div>'
        f'<div class="meta related-tickers"><a href="{BASE}/quote?Symbol=321%3A1234">{quote}</a></div></div>'
    )


def fc_listing(cards):
    return '<div class="newsrpm-headlines1">' + "".join(cards) + "</div>"


def test_financialcontent_requires_scoped_wire_title_and_timestamp(worker):
    item = {"url": FC_URL, "title": TITLE}
    ctx = worker.selection_context()
    relative = FC_URL.removeprefix("https://markets.chroniclejournal.com")
    links = fc.parse_index(
        fc_listing([fc_card(relative), fc_card(FC_URL + "-wrong").replace(fc.LISTING, "/other")]).encode()
    )
    assert links == [dict(item, quote_symbols=["BGX"])]
    assert GNW_ROUTE not in FinancialContentWorker(SimpleNamespace(source_enable_financialcontent_gnw=False), worker.factory).enabled_routes()
    markup = fc_article()
    for changed in (
        markup.replace(fc.LISTING.encode(), b"https://example.org/news/provider/gnwcq"),
        markup.replace(b'<time itemprop="datePublished" content="', b'<time itemprop="datePublished" content="wrong'),
        markup.replace(f'<h1 itemprop="name">{TITLE}'.encode(), b'<h1 itemprop="name">Different title'),
        fc_article(metadata_title=TITLE + " - revised"),
        markup.replace(b"</article>", b'<div itemprop="articleBody">Extra</div></article>'),
    ):
        with pytest.raises(InvalidArticle):
            fc.prepare(changed, item, ctx)
    title = TITLE + " – €0.25"
    assert (
        fc.prepare(fc_article(title, title.encode().decode("latin-1")), dict(item, title=title), ctx)["title"] == title
    )
    with pytest.raises(InvalidArticle):
        fc.prepare(fc_article(title, title.replace("€", "$")), dict(item, title=title), ctx)
    unrelated = "A company announced a quarterly business review for its customers today and expects to publish financial information later this year."
    assert not fc.prepare(fc_article(body=unrelated), links[0], ctx)["_page_ticker_hits"]
    assert fc.article_url(FC_URL.replace("chroniclejournal.com", "example.org")) is None


@pytest.mark.parametrize(
    "label, published, agrees",
    [
        ("December 30, 2026 at 06:59 AM EST", "2026-12-30T11:59:00+00:00", True),
        ("December 29, 2026 at 20:30 PM EST", "2026-12-30T01:30:00+00:00", True),
        ("July 29, 2026 at 16:15 PM EDT", "2026-07-29T20:15:00+00:00", True),
        ("December 30, 2026 at 00:05 AM EST", "2026-12-30T05:05:00+00:00", True),
        ("December 29, 2026 at 20:31 PM EST", "2026-12-30T01:30:00+00:00", False),
        ("December 29, 2026 at 20:30 PM EDT", "2026-12-30T01:30:00+00:00", False),
        ("December 29, 2026", "2026-12-30T01:30:00+00:00", False),
    ],
)
def test_financialcontent_writes_am_or_pm_after_a_24_hour_clock(label, published, agrees):
    node = html.fromstring(f'<div itemprop="datePublished">{label}</div>')
    assert fc.timestamp_matches(node, datetime.fromisoformat(published)) is agrees


def test_financialcontent_attribution_survives_exact_native_replay_and_distinct_wire_ids(worker, stub_feed_io):
    item = {"url": FC_URL, "title": TITLE}
    ctx = worker.selection_context()
    entry = fc.prepare(fc_article(), item, ctx)
    result = deliver(
        worker.factory,
        gnw.confirmed_entry(entry, ORIGINAL, "issuer"),
        source_code="financialcontent",
        listing_seen_at="test",
        body_received_at="test",
    )
    assert result["created"]
    with worker.factory() as db:
        stub_feed_io([dict(link=ORIGINAL, id=ORIGINAL, title=TITLE, published=STAMP.isoformat(), summary=BODY)])
        ticker_context = load_ticker_context(db)
        replay = call_ingest(
            db,
            db.scalar(select(Source).where(Source.code == "globenewswire")),
            "https://www.globenewswire.com/rss",
            known_symbols=ctx.known_symbols,
            symbol_to_id=ticker_context.symbol_to_id,
            postcommit_enrichment_enabled=False,
        )
        assert replay["status"] == "success" and replay["items_inserted"] == 0
        assert get_news_item(result["article_id"], db=db).provider == "FinancialContent"
    market = marketminute_gnw.prepare(article(), candidate(), ctx)
    for url, created in [
        (ORIGINAL.replace("trustees.html", "later.html"), False),
        (ORIGINAL.replace("8880111", "8880112"), True),
    ]:
        release = gnw.confirmed_entry(dict(market, link=URL + "-" + url.split("/")[-4]), url, "issuer")
        delivery = deliver(
            worker.factory, release, source_code="marketminute", listing_seen_at="test", body_received_at="test"
        )
        assert delivery["created"] is created
    with worker.factory() as db:
        assert db.scalar(select(func.count()).select_from(Article)) == 2


def native_raw(worker, url=ORIGINAL, issuer=ISSUER):
    with worker.factory() as db:
        source = db.scalar(select(Source).where(Source.code == "globenewswire"))
        raw = RawFeedItem(
            source_id=source.id,
            feed_url="https://www.globenewswire.com/rss",
            raw_guid=url,
            raw_link=url,
            raw_title=TITLE,
            raw_pub_date=STAMP.replace(second=0, microsecond=0),
            raw_payload_json={"gnw_contributors": [issuer], "summary": TITLE},
        )
        db.add(raw)
        db.commit()


@pytest.mark.parametrize("provider", ["MarketMinute", "FinancialContent"])
def test_listing_baseline_waits_for_wire_without_refetching_or_duplicate_alerts(
    worker, stub_feed_io, tmp_path, provider
):
    prefix = '<main><div><a href="/article/provider/gnwcq">GlobeNewswire</a>'
    card = (
        f'<a href="{URL}">{TITLE}</a><a href="/quote/NY%3ABGX">BGX</a><a href="/article/publisher/Example">{ISSUER}</a>'
    )
    route, listing, mirror, page = mm.GNW_ROUTE, mm.GNW_LISTING, URL, article()
    listings = iter([prefix + card.replace(URL, URL + "-older") + "</div></main>", prefix + card + "</div></main>"])
    if provider == "FinancialContent":
        worker = FinancialContentWorker(SimpleNamespace(source_enable_financialcontent_gnw=True), worker.factory)
        worker.store = Store(tmp_path / "fc.sqlite")
        route, listing, mirror, page = GNW_ROUTE, fc.LISTING, FC_URL, fc_article()
        listings = iter(
            [
                fc_listing([fc_card(FC_URL + "-older")]),
                fc_listing([fc_card(FC_URL), fc_card(FC_URL + "-other", "Other Company News", "XYZ")]),
            ]
        )
    assert worker.enabled_routes()[route] == listing
    calls = []

    def serve(req):
        calls.append(str(req.url))
        if str(req.url) == listing:
            return httpx.Response(200, text=next(listings))
        assert str(req.url) == mirror
        return httpx.Response(200, content=page)

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(serve)) as client:
            for idx in range(2):
                await worker.poll_listing(client, route, listing, 0, worker.selection_context())
                if idx == 0:
                    assert worker.store.claim_body(time.time()) is None
            i = worker.store.claim_body(time.time())
            await worker.process_body(client, i)
            with worker.store.connect() as db:
                state, entry = db.execute("SELECT status,entry FROM fc_candidate").fetchone()
                assert state == "ready" and json.loads(entry)["_gnw_evidence"]["issuer"] == ISSUER
            with worker.factory() as db:
                assert db.scalar(select(func.count()).select_from(Article)) == 0
            native_raw(worker)
            worker.store.recover_owned_work()
            await worker.process_body(client, worker.store.claim_body(time.time() + 60))

    asyncio.run(run())
    assert calls == [listing, listing, mirror]
    with worker.store.connect() as state:
        status, stored = state.execute("SELECT status,entry FROM fc_candidate").fetchone()
        assert status == "done" and json.loads(stored)["id"] == "gnw:8880111:en"
    with worker.factory() as db:
        aid = db.scalars(select(Article.id)).one()
        view = get_news_item(aid, db=db)
        assert (view.provider, view.source, view.tickers, view.url) == (
            provider,
            "GlobeNewswire",
            ["BGX"],
            ORIGINAL,
        )
        scope = PushScopeQuery("watchlist", ("BGX",), provider, None, None)
        assert db.scalars(unseen_article_ids(db, scope, subscription_id=None)).all() == [aid]
        assert f"{provider} · {TITLE}" in build_push_payload(db, article_ids=[aid], scope_keys=[])["body"]
        if provider == "FinancialContent":
            doc = json.loads(db.get(ArticleBody, aid).body_json)
            assert (doc["source_url"], doc["original_url"], doc["wire_key"]) == (FC_URL, ORIGINAL, "gnw:8880111:en")
            with worker.store.connect() as state:
                assert state.execute("SELECT COUNT(*) FROM fc_candidate").fetchone()[0] == 1
                assert state.execute("SELECT COUNT(*) FROM fc_gnw_observation").fetchone()[0] == 2
        raw = db.scalar(select(RawFeedItem).where(RawFeedItem.raw_guid == "gnw:8880111:en"))
        assert raw.raw_link == mirror and raw.raw_payload_json["gnw_original_url"] == ORIGINAL
        ctx = load_ticker_context(db)
        changed = ORIGINAL.replace("trustees.html", "corrected.html")
        stub_feed_io(
            [
                dict(
                    id=changed,
                    link=changed,
                    title="Revised headline",
                    summary=BODY,
                    published=STAMP.isoformat(),
                    contributors=[{"name": ISSUER}],
                )
            ]
        )
        result = call_ingest(
            db,
            db.scalar(select(Source).where(Source.code == "globenewswire")),
            "https://www.globenewswire.com/rss",
            known_symbols=ctx.known_symbols,
            symbol_to_id=ctx.symbol_to_id,
            postcommit_enrichment_enabled=False,
        )
        assert result["status"] == "success" and result["items_inserted"] == 0
        assert db.scalar(select(func.count()).select_from(Article)) == 1
        assert get_news_item(aid, db=db).provider == provider
        assert db.scalar(select(RawFeedItem).where(RawFeedItem.raw_guid == changed)).raw_payload_json[
            "gnw_contributors"
        ] == [ISSUER]


def test_current_original_link_can_confirm_before_native_feed(worker, monkeypatch):
    draft = marketminute_gnw.prepare(article(original=ORIGINAL), candidate(), worker.selection_context())
    original_page = (
        f'<link rel="canonical" href="{ORIGINAL}"><meta name="date" content="{STAMP.isoformat()}">'
        f'<h1>{TITLE}</h1><div itemprop="articleBody"><p>{BODY}</p></div>'
    )
    monkeypatch.setattr(gnw, "fetch_source_page_html", lambda *args: original_page)
    result = gnw.resolve(draft, worker.factory)
    assert result["source"]["href"] == ORIGINAL and result["_gnw_confirmation"] == "publisher article"
    assert deliver(worker.factory, result, source_code="marketminute", listing_seen_at="test", body_received_at="test")[
        "created"
    ]
    monkeypatch.setattr(gnw, "fetch_source_page_html", lambda *args: original_page.replace(BODY, "An unrelated story."))
    assert gnw.resolve(draft, worker.factory) is None


def test_missing_or_conflicting_evidence_does_not_publish(worker, monkeypatch):
    draft = marketminute_gnw.prepare(
        article(original="https://www.globenewswire.com/Tracker?data=123"), candidate(), worker.selection_context()
    )
    assert not draft["_gnw_evidence"]["linked_originals"]
    native_raw(worker, issuer="Different issuer")
    monkeypatch.setattr(gnw, "fetch_source_page_html", lambda *args: None)
    assert gnw.resolve(draft, worker.factory) is None
    native_raw(worker, ORIGINAL.replace("8880111", "8880112"))
    with pytest.raises(IdentityConflict):
        gnw.resolve(draft, worker.factory)
    with pytest.raises(InvalidArticle):
        marketminute_gnw.prepare(article(title="Different release"), candidate(), worker.selection_context())
    neutral = marketminute_gnw.prepare(
        article(
            text="The trustees met to discuss matters at a special meeting on Friday and agreed to return to the same location next year."
        ),
        candidate(),
        worker.selection_context(),
    )
    assert not neutral["_page_ticker_hits"]


def test_concurrent_native_and_two_gnw_mirrors_issue_one_notification(disposable_postgres_engine, stub_feed_io):
    factory = sessionmaker(bind=disposable_postgres_engine, autoflush=False)
    # Worker threads need the same page controls. In-memory SQLite gives each
    # thread its own empty database. The autouse fixture resets this after use.
    configure_page_access(PageAccessStore(factory))
    with factory() as db:
        seed_ticker(db, symbol="BGX", fund_name=FUND)
        sid = seed_source(db, code="globenewswire", name="GlobeNewswire", base_url="https://www.globenewswire.com").id
        ctx = load_ticker_context(db)
    draft = marketminute_gnw.prepare(article(), candidate(), ctx)
    event = gnw.confirmed_entry(draft, ORIGINAL, "issuer")
    fc_event = gnw.confirmed_entry(fc.prepare(fc_article(), {"url": FC_URL, "title": TITLE}, ctx), ORIGINAL, "issuer")
    changed = ORIGINAL.replace("trustees.html", "updated.html")
    stub_feed_io(
        [
            dict(
                link=changed,
                id=changed,
                title="Updated distribution headline",
                summary=BODY,
                published=STAMP.isoformat(),
            )
        ]
    )
    start = threading.Barrier(3)

    def run(source):
        start.wait(timeout=5)
        if source in {"marketminute", "financialcontent"}:
            copy = event if source == "marketminute" else fc_event
            return deliver(factory, copy, source_code=source, listing_seen_at="test", body_received_at="test")[
                "created"
            ]
        with factory() as db:
            result = call_ingest(
                db,
                db.get(Source, sid),
                "https://www.globenewswire.com/rss",
                known_symbols=ctx.known_symbols,
                symbol_to_id=ctx.symbol_to_id,
                postcommit_enrichment_enabled=False,
            )
            assert result["status"] == "success"
            return bool(result["items_inserted"])

    info = to_psycopg_conninfo(disposable_postgres_engine.url.render_as_string(hide_password=False))
    with psycopg.connect(info, autocommit=True) as listener, ThreadPoolExecutor(3) as pool:
        listener.execute("LISTEN new_articles")
        winners = list(pool.map(run, ("marketminute", "financialcontent", "globenewswire")))
        assert sum(winners) == 1
        assert len(list(listener.notifies(timeout=0.25, stop_after=2))) == 1
    with factory() as db:
        aid = db.scalars(select(Article.id)).one()
        assert db.scalar(select(func.count()).select_from(RawFeedItem).where(RawFeedItem.article_id == aid)) == 3
