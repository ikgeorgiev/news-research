"""ACCESS Newswire releases, read from their copies on FinancialContent and MarketMinute."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import threading
import time
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import httpx
import psycopg
import pytest
from sqlalchemy import func, select, update
from sqlalchemy.orm import sessionmaker

from app.article_maintenance import revalidate_stale_article_tickers
from app.financialcontent import accessnewswire, marketminute as mm
from app.financialcontent.delivery import deliver
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.listings import ACN_LISTING, ACN_ROUTE, BASE, GNW_LISTING
from app.financialcontent.runtime import FinancialContentWorker, MarketMinuteWorker
from app.financialcontent.store import Store
from app.financialcontent.structured_body import write_reader_archive
from app.models import Article, ArticleTicker, RawFeedItem, Source
from app.pg_utils import to_psycopg_conninfo
from app.push_scopes import PushScopeQuery, build_push_payload, unseen_article_ids
from app.reader_archive import load_reader_archive
from app.routes.news import get_news_item
from app.ticker_context import load_ticker_context
from tests.helpers import call_ingest, seed_source, seed_ticker

FUND = "Reaves Utility Income Fund"
TITLE = "Trustees approve the year-end payment"
TEXT = f"On December 30, 2026, the {FUND} (NYSE American:UTG) paid a monthly distribution of $0.21 per share."
STAMP = datetime.now(timezone.utc).replace(microsecond=0)
SLUG = f"accwirecq-{STAMP:%Y-%m-%d}-trustees-approve-the-year-end-payment"
ORIGINAL = "https://www.accessnewswire.com/newsroom/en/closed-end-funds-and-trusts/trustees-approve-the-year-end-payment-1562884"
LINE = '<br><br>View the original <a href="{}">press release</a> on ACCESS Newswire<br><br>'
YAHOO_FEED = "https://feeds.finance.yahoo.com/rss/2.0/headline?s=UTG"
SITES = ["FinancialContent", "MarketMinute"]


def release(text=TEXT, line=LINE.format(ORIGINAL)):
    return (
        '<p><strong id="dateline">DENVER, CO / <a href="https://www.accessnewswire.com/">ACCESS Newswire</a> / </strong>'
        f"{text}</p><table><tr><th>Source</th><th>Amount</th></tr><tr><td>Income</td><td>$0.21</td></tr></table>"
        f'<p><strong>SOURCE:</strong> {FUND}</p>{line}<img src="https://app.accessnewswire.com/img.ashx?id=1562884">'
    )


def financialcontent(content, title=TITLE, slug=SLUG):
    local = STAMP.astimezone(ZoneInfo("America/New_York"))
    return (
        f'{metadata(f"{BASE}/article/{slug}", title)}<article>'
        f'<h1 class="title" itemprop="name">{title}</h1><a itemprop="author" href="#"><span itemprop="name">{FUND}</span></a>'
        f'<a itemprop="publisher" href="{ACN_LISTING}"><span itemprop="name">ACCESS Newswire</span></a>'
        f'<div class="date" itemprop="datePublished">{local:%B %d, %Y at %H:%M %p %Z}</div>'
        f'<div itemprop="articleBody"><article slug="{slug}">{content}</article></div></article>'
    ).encode()


def marketminute(content, title=TITLE, slug=SLUG):
    return (
        f'{metadata(f"{mm.MARKETMINUTE_BASE}/article/{slug}", title)}'
        f'<main><div itemtype="https://schema.org/NewsArticle"><h1 itemprop="headline">{title}</h1>'
        f'<a href="/article/provider/accwirecq">ACCESS Newswire</a>'
        f'<span itemprop="datePublished" content="{STAMP.isoformat()}"></span><article>{content}</article></div></main>'
    ).encode()


def metadata(url, title):
    data = {"@type": "NewsArticle", "mainEntityOfPage": {"@id": url}, "headline": title, "datePublished": STAMP.isoformat()}
    return f'<script type="application/ld+json">{json.dumps(data)}</script>'


def item(site, title=TITLE, slug=SLUG):
    if site == "MarketMinute":
        return {"url": f"{mm.MARKETMINUTE_BASE}/article/{slug}", "title": title, "route": mm.ACN_ROUTE}
    return {"url": f"{BASE}/article/{slug}", "title": title, "route": ACN_ROUTE}


def read(site, context, content=None, **page):
    build = marketminute if site == "MarketMinute" else financialcontent
    return accessnewswire.prepare(build(content or release(), **page), item(site, **page), context)


def listing(site, slugs):
    if site == "MarketMinute":
        return "<main>" + "".join(
            f'<div><a href="/article/{slug}">{title}</a><a href="/article/provider/accwirecq">ACCESS Newswire</a>'
            f'<a href="/quote/NY%3A{symbol}">{symbol}</a></div>' for slug, title, symbol in slugs
        ) + "</main>"
    return '<div class="newsrpm-headlines1">' + "".join(
        f'<div class="headline"><div class="title"><a href="{BASE}/article/{slug}">{title}</a></div>'
        f'<div class="meta provider"><a href="{ACN_LISTING}">ACCESS Newswire</a></div>'
        f'<div class="meta related-tickers"><a href="{BASE}/quote?Symbol=321%3A1803654">{symbol}</a></div></div>'
        for slug, title, symbol in slugs
    ) + "</div>"


@pytest.fixture
def factory(db_session):
    seed_ticker(db_session, symbol="UTG", fund_name="Reaves Utility Income", sponsor="Reaves Asset Management")
    seed_source(db_session, code="yahoo", name="Yahoo Finance", base_url="https://feeds.finance.yahoo.com")
    return sessionmaker(bind=db_session.get_bind(), autoflush=False)


def send(factory, site, content=None, **page):
    with factory() as db:
        context = load_ticker_context(db)
    entry = read(site, context, content, **page)
    result = deliver(factory, entry, source_code=site.lower(), listing_seen_at="test", body_received_at="test")
    if result["article_id"]:
        assert write_reader_archive(factory, result["article_id"], entry) in {"archived", "already_archived"}
    return result


def yahoo(factory, stub_feed_io):
    link = "https://finance.yahoo.com/news/trustees-approve-payment-115900123.html"
    # Yahoo leaves out the linked fund name.
    summary = TEXT.replace(f"{FUND} ", "")
    stub_feed_io([dict(id="yahoo-1", link=link, title=TITLE, published=STAMP.isoformat(), summary=summary)], "Yahoo")
    with factory() as db:
        context = load_ticker_context(db)
        result = call_ingest(
            db,
            db.scalar(select(Source).where(Source.code == "yahoo")),
            YAHOO_FEED,
            known_symbols=context.known_symbols,
            symbol_to_id=context.symbol_to_id,
        )
        assert result["status"] == "success"
        return result["items_inserted"]


@pytest.mark.parametrize("site", SITES)
def test_a_listed_release_reaches_the_feed_the_reader_and_alerts(factory, tmp_path, monkeypatch, site):
    kind = MarketMinuteWorker if site == "MarketMinute" else FinancialContentWorker
    settings = SimpleNamespace(source_enable_marketminute_gnw=False, source_enable_financialcontent_gnw=False)
    worker = kind(settings, factory)
    worker.store = Store(tmp_path / "queue.sqlite", source_code=worker.source_code)
    copy = item(site)
    address = worker.enabled_routes()[copy["route"]]
    older = (SLUG + "-older", "Earlier notice", "UTG")
    listings = iter([[older], [older, (SLUG, TITLE, "UTG"), (SLUG + "-shop", "A shop opens", "XYZ")]])
    asked = []

    def answer(request):
        asked.append(str(request.url))
        if str(request.url) == address:
            return httpx.Response(200, text=listing(site, next(listings)))
        assert str(request.url) == copy["url"]
        return httpx.Response(200, content=(marketminute if site == "MarketMinute" else financialcontent)(release()))

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
            for _ in range(2):
                assert worker.store.claim_body(time.time()) is None
                await worker.poll_listing(client, copy["route"], address, 0, worker.selection_context())
            await worker.process_body(client, worker.store.claim_body(time.time()))
            assert worker.store.claim_body(time.time()) is None

    asyncio.run(run())
    assert asked == [address, address, copy["url"]]
    with factory() as db:
        article_id = db.scalars(select(Article.id)).one()
        view = get_news_item(article_id, db=db)
        assert (view.provider, view.source, view.tickers, view.url) == (site, "ACCESS Newswire", ["UTG"], ORIGINAL)
        document = load_reader_archive(db, article_id)
        assert (document["wire_key"], document["source_url"], document["original_url"]) == (
            "acn:1562884:en", copy["url"], ORIGINAL,
        )
        assert [block["type"] for block in document["blocks"]] == ["paragraph", "table", "paragraph"]
        assert document["blocks"][-1]["text"] == f"SOURCE: {FUND}"
        scope = PushScopeQuery("watchlist", ("UTG",), None, None, None)
        assert db.scalars(unseen_article_ids(db, scope, subscription_id=None)).all() == [article_id]
        assert f"{site} · {TITLE}" in build_push_payload(db, article_ids=[article_id], scope_keys=[])["body"]

        # The wire refuses automatic readers. A later check of the fund must not ask it for the page.
        def refuse(*_args, **_kwargs):
            raise AssertionError("Requested a page")

        monkeypatch.setattr("app.source_page_cache.fetch_source_page_html", refuse)
        monkeypatch.setattr("app.http_client.get_http_client", refuse)
        db.execute(update(ArticleTicker).values(extraction_version=0))
        revalidate_stale_article_tickers(db)
        assert get_news_item(article_id, db=db).tickers == ["UTG"]


@pytest.mark.parametrize("order", [("yahoo", *SITES), (*SITES, "yahoo"), ("MarketMinute", "yahoo", "FinancialContent")])
def test_all_copies_of_a_release_share_one_article(factory, stub_feed_io, order):
    created = [
        yahoo(factory, stub_feed_io) if site == "yahoo" else int(send(factory, site)["created"]) for site in order
    ]
    assert created == [1, 0, 0]
    with factory() as db:
        article = db.scalars(select(Article)).one()
        assert article.provider_name == {"yahoo": "Yahoo Finance"}.get(order[0], order[0])
        assert db.scalar(select(func.count()).select_from(RawFeedItem).where(RawFeedItem.article_id == article.id)) == 3
        # An article first received from Yahoo gets the full text from the later copies.
        assert load_reader_archive(db, article.id)["original_url"] == ORIGINAL


def test_a_corrected_headline_is_the_same_release_and_another_number_is_not(factory):
    assert send(factory, "FinancialContent")["created"]
    corrected = release(line=LINE.format(ORIGINAL.replace("trustees-approve-the-year-end-payment", "corrected")))
    assert not send(factory, "MarketMinute", corrected, title="Corrected headline")["created"]
    another = release(line=LINE.format(ORIGINAL.replace("1562884", "1562885")))
    assert send(factory, "MarketMinute", another, slug=SLUG + "-2")["created"]


@pytest.mark.parametrize("site", SITES)
def test_only_the_closing_line_names_the_original(factory, site):
    with factory() as db:
        context = load_ticker_context(db)
    cited = f'{TEXT} See the <a href="{ORIGINAL.replace("1562884", "1500000")}">earlier press release</a>.'
    assert read(site, context, release(cited))["id"] == "acn:1562884:en"
    for line in (
        "",
        LINE.format(ORIGINAL.replace("/en/", "/fr/")),
        LINE.format(ORIGINAL) + LINE.format(ORIGINAL.replace("1562884", "1562885")),
        LINE.format("https://www.globenewswire.com/news-release/2026/12/30/3420244/0/en/fund.html"),
        LINE.format(ORIGINAL.replace("www.accessnewswire.com", "accessnewswire.com.example.org")),
    ):
        with pytest.raises(InvalidArticle, match="ACCESS Newswire original"):
            read(site, context, release(cited, line))


def test_a_release_credited_to_another_wire_is_refused(factory):
    with factory() as db:
        context = load_ticker_context(db)
    for page, copy, old, new in (
        (financialcontent, item("FinancialContent"), ACN_LISTING, GNW_LISTING),
        (financialcontent, item("FinancialContent"), ">ACCESS Newswire</span></a>", ">GlobeNewswire</span></a>"),
        (marketminute, item("MarketMinute"), "/article/provider/accwirecq", "/article/provider/gnwcq"),
    ):
        content = page(release())
        assert old.encode() in content
        with pytest.raises(InvalidArticle, match="attribution"):
            accessnewswire.prepare(content.replace(old.encode(), new.encode()), copy, context)


def test_a_release_about_no_fund_is_not_published(factory):
    result = send(factory, "FinancialContent", release("A shop opened today (TSX: UTG) and sells shoes, coats and hats."))
    assert result["article_id"] is None


def test_two_copies_at_once_send_one_alert(disposable_postgres_engine):
    factory = sessionmaker(bind=disposable_postgres_engine, autoflush=False)
    with factory() as db:
        seed_ticker(db, symbol="UTG", fund_name="Reaves Utility Income", sponsor="Reaves Asset Management")
    start = threading.Barrier(2)

    def run(site):
        start.wait(timeout=5)
        return send(factory, site)["created"]

    info = to_psycopg_conninfo(disposable_postgres_engine.url.render_as_string(hide_password=False))
    with psycopg.connect(info, autocommit=True) as listener, ThreadPoolExecutor(2) as pool:
        listener.execute("LISTEN new_articles")
        assert sorted(pool.map(run, SITES)) == [False, True]
        assert len(list(listener.notifies(timeout=0.25, stop_after=2))) == 1
    with factory() as db:
        assert db.scalar(select(func.count()).select_from(Article)) == 1
