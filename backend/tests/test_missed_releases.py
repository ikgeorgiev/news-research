"""Business Wire releases that came without their text get it, and their symbols, from a copy."""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import time
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.financialcontent import missed, runtime
from app.financialcontent.delivery import deliver
from app.financialcontent.financialcontent_adapter import InvalidArticle, parse_article, validate_url
from app.financialcontent.listings import REPUBLISHER_ROUTES
from app.financialcontent.store import Store
from app.models import Article, ArticleBody, ArticleTicker, PushReceipt, PushSubscription, Ticker
from app.push_scopes import PushScopeQuery, unseen_article_ids
from tests.helpers import build_article_ticker, seed_article, seed_ticker

BNY_PAGE = (Path(__file__).parent / "fixtures/financialcontent/bny.html").read_bytes()
BNY_TITLE = "BNY Mellon Municipal Bond Closed-End Funds Declare Distributions"
BNY_URL = "https://markets.chroniclejournal.com/thepilotnews/article/bizwire-2026-10-29-bny-mellon-municipal-bond-closed-end-funds-declare-distributions"
BNY_NUMBER = "20261029421545"
BNY_DAY = datetime(2026, 10, 29, 20, 30, tzinfo=timezone.utc)
LISTING_ROUTE = "financialcontent-bw-index"


def release(db, number, title, published_at, language="en", host="http://www.businesswire.com"):
    slug = title.replace(" ", "-")
    url = f"{host}/news/home/{number}/{language}/{slug}"
    return seed_article(
        db, canonical_url=url, title=title, summary="Category: Distribution Related", published_at=published_at,
        source_name="Business Wire", provider_name="Business Wire",
    ).id


def symbols(db, article_id):
    rows = select(Ticker.symbol).join(ArticleTicker, ArticleTicker.ticker_id == Ticker.id)
    return set(db.scalars(rows.where(ArticleTicker.article_id == article_id)))


@pytest.fixture
def factory(tmp_path):
    engine = create_engine("sqlite:///" + (tmp_path / "app.sqlite").as_posix())
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, autoflush=False)
    with factory() as db:
        seed_ticker(db, symbol="DSM", fund_name="BNY Mellon Strategic Muni Bond", sponsor="BNY Mellon")
        seed_ticker(db, symbol="LEO", fund_name="BNY Mellon Strategic Municipals", sponsor="BNY Mellon")
        db.add(PushSubscription(
            endpoint="https://example.invalid/browser", key_p256dh="key", key_auth="auth", manage_token_hash="token",
            alert_scopes_json={"include_all_news": True, "watchlists": [{"id": "bny", "tickers": ["DSM"]}]},
            last_notified_json={}, active=True, receipts_initialized=True,
        ))
        db.commit()
    yield factory
    engine.dispose()


@pytest.fixture
def worker(factory, tmp_path):
    worker = runtime.FinancialContentWorker(SimpleNamespace(), factory)
    worker.store = Store(tmp_path / "fc.sqlite")
    return worker


def ask(worker, answer):
    """Run one turn of the repair against a site that gives this answer. Return the addresses asked for."""
    requests = []

    def respond(request):
        requests.append(str(request.url))
        return answer

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            return await worker.read_missed(client)

    assert asyncio.run(run()) == bool(requests)
    return requests


@pytest.mark.parametrize("title, published, name", [
    (BNY_TITLE, "2026-10-29T20:30:00+00:00", BNY_URL.rpartition("/")[2]),
    # The day is the one in New York.
    ("C1 Fund to Hold First Annual Meeting of Stockholders on December 1, 2026", "2026-11-17T02:00:00+00:00",
     "bizwire-2026-11-16-c1-fund-to-hold-first-annual-meeting-of-stockholders-on-december-1-2026"),
    ("Blackstone Credit & Insurance Closed-End Funds – 19(a) Notices", "2026-06-05T12:00:00+00:00",
     "bizwire-2026-6-5-blackstone-credit-and-insurance-closed-end-funds-19a-notices"),
    ("Word " * 80, "2026-06-05T12:00:00+00:00", ("bizwire-2026-6-5-" + "word-" * 80)[:255]),
])
def test_the_address_of_a_copy_follows_from_the_headline_and_the_day(title, published, name):
    base = BNY_URL.rpartition("/")[0]
    assert missed.copy_url(title, datetime.fromisoformat(published)) == f"{base}/{name}"


def test_releases_without_a_symbol_come_first_then_the_newest(factory):
    now = datetime.now(timezone.utc)
    with factory() as db:
        dsm = db.scalar(select(Ticker).where(Ticker.symbol == "DSM"))
        known = [release(db, 100 + days, f"Annual report {days}", now - timedelta(days=days)) for days in (3, 2)]
        done = release(db, 110, f"{BNY_TITLE} again", now - timedelta(days=1))
        db.add_all([build_article_ticker(article=a, ticker=dsm, match_type="exchange", confidence=0.88) for a in known])
        db.add(ArticleBody(article_id=done, wire_key="bw:110:en", body_json="{}"))
        release(db, 120, BNY_TITLE, now - timedelta(days=40), host="https://www.businesswire.com")
        release(db, 130, "A company opens an office", now - timedelta(days=1))  # Not about a fund.
        release(db, 140, f"{BNY_TITLE} in a minute", now - timedelta(minutes=10))  # The live readers go first.
        release(db, 150, f"{BNY_TITLE} en Francais", now - timedelta(days=1), language="fr")
        release(db, 160, f"{BNY_TITLE} elsewhere", now - timedelta(days=1), host="https://example.com")
        db.commit()
    order = []
    while url := missed.next_copy(factory, order):
        order.append(url)
    assert [url.split("-", 4)[4] for url in order] == [
        "bny-mellon-municipal-bond-closed-end-funds-declare-distributions", "annual-report-2", "annual-report-3",
    ]


def test_an_earlier_release_gets_its_text_and_symbols_without_an_alert(worker, factory):
    with factory() as db:
        article_id = release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY)
    assert ask(worker, httpx.Response(200, content=BNY_PAGE)) == [BNY_URL]
    with factory() as db:
        assert symbols(db, article_id) == {"DSM", "LEO"}
        assert "BNY Mellon Strategic Municipals" in db.get(ArticleBody, article_id).body_json
        article = db.get(Article, article_id)
        assert (article.title, article.provider_name) == (BNY_TITLE, "Business Wire")
        assert [receipt.sent_at for receipt in db.scalars(select(PushReceipt))] == [None]
        scope = PushScopeQuery("watchlist:bny", ("DSM",), None, None, None)
        assert db.scalars(unseen_article_ids(db, scope, 1)).all() == []
    assert ask(worker, httpx.Response(500)) == []  # Nothing is left to ask for.


def test_the_wire_number_decides_which_release_a_copy_belongs_to(worker, factory):
    with factory() as db:
        first = release(db, "20261029000001", BNY_TITLE, BNY_DAY)
        second = release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY - timedelta(minutes=30))
    assert ask(worker, httpx.Response(200, content=BNY_PAGE)) == [BNY_URL]
    with factory() as db:
        assert symbols(db, first) == set() and symbols(db, second) == {"DSM", "LEO"}
        assert db.get(ArticleBody, first) is None
    assert ask(worker, httpx.Response(500)) == []  # The site has only this one page for both.


def test_a_corrected_headline_still_belongs_to_the_release(worker, factory):
    with factory() as db:
        article_id = release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY)
    page = BNY_PAGE.replace(BNY_TITLE.encode(), b"CORRECTING and REPLACING " + BNY_TITLE.encode())
    assert page != BNY_PAGE
    ask(worker, httpx.Response(200, content=page))
    with factory() as db:
        assert symbols(db, article_id) == {"DSM", "LEO"} and db.get(Article, article_id).title == BNY_TITLE


def test_a_recent_release_can_still_alert_a_watchlist(worker, factory, monkeypatch):
    monkeypatch.setattr(missed, "MAX_RELEASE_AGE", 365 * 86_400 * 100)
    with factory() as db:
        article_id = release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY)
    ask(worker, httpx.Response(200, content=BNY_PAGE))
    with factory() as db:
        scope = PushScopeQuery("watchlist:bny", ("DSM",), None, None, None)
        assert db.scalars(unseen_article_ids(db, scope, 1)).all() == [article_id]


def test_a_missing_copy_is_asked_for_three_times_an_hour_apart(worker, factory, monkeypatch):
    with factory() as db:
        release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY)
    clock = [time.time()]
    monkeypatch.setattr(runtime.time, "time", lambda: clock[0])
    asked = []
    for minutes in (0, 5, 61, 62, 122, 183, 1000):
        clock[0] += minutes * 60
        asked.append(len(ask(worker, httpx.Response(404))))
    assert asked == [1, 0, 1, 1, 0, 0, 0]


def test_a_refusal_ends_the_repair_but_not_the_live_listings(worker, factory):
    with factory() as db:
        release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY)
        release(db, "20261028000001", BNY_TITLE, BNY_DAY - timedelta(days=1))
    assert len(ask(worker, httpx.Response(403))) == 1
    assert ask(worker, httpx.Response(200, content=BNY_PAGE)) == []
    assert worker.store.begin_listing(LISTING_ROUTE, now=time.time(), interval=30) is not None


def test_a_pause_the_site_asks_for_covers_the_listings_too(worker, factory):
    with factory() as db:
        release(db, BNY_NUMBER, BNY_TITLE, BNY_DAY)
    ask(worker, httpx.Response(429, headers={"retry-after": "900"}))
    assert worker.store.begin_listing(LISTING_ROUTE, now=time.time() + 800, interval=30) is None
    assert worker.store.begin_listing(LISTING_ROUTE, now=time.time() + 901, interval=30) is not None


def test_a_failing_repair_leaves_the_live_readers_running(worker, monkeypatch):
    turns = []

    async def fail(_client):
        turns.append(1)
        if len(turns) == 2:
            worker.stop_event.set()
        raise ConnectionError("database is restarting")

    async def no_wait(_seconds):
        return None

    monkeypatch.setattr(worker, "read_missed", fail)
    monkeypatch.setattr(worker, "session", lambda now: (True, "", None))
    monkeypatch.setattr(runtime, "next_look", lambda now, _seconds: 0)
    monkeypatch.setattr(runtime.asyncio, "sleep", no_wait)
    worker.source_enabled = True
    asyncio.run(worker._missed_loop(None))
    assert len(turns) == 2


def test_the_live_reader_also_finds_symbols_that_only_a_table_names(worker, factory):
    names = {
        "JRS": "Nuveen Real Estate Income", "QQQX": "Nuveen NASDAQ 100 Dynamic Overwrite",
        "SPXX": "Nuveen S&P 500 Dynamic Overwrite", "JCE": "Nuveen Core Equity Alpha",
    }
    with factory() as db:
        for symbol, name in names.items():
            seed_ticker(db, symbol=symbol, fund_name=name, sponsor="Nuveen Fund Advisors, LLC.")
    title = "Four Nuveen Closed-End Funds Announce Availability of 19(a) Notices"
    rows = "".join(f"<tr><td><p>{symbol} (FYE 12/31)</p></td><td>.7380</td></tr>" for symbol in names)
    text = f"<article><p>The notices are now available on the website of each fund.</p><table>{rows}</table>"
    start, end = BNY_PAGE.index(b"<article><p>"), BNY_PAGE.index(b'<p id="mmgallerylink">')
    page = (BNY_PAGE[:start] + text.encode() + BNY_PAGE[end:]).replace(BNY_TITLE.encode(), title.encode())

    async def fetch():
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=page))) as client:
            return await worker.fetch_entry(client, {"route": LISTING_ROUTE, "url": BNY_URL, "title": title})

    entry, _ = asyncio.run(fetch())
    assert entry["_page_ticker_hits"] == dict.fromkeys(names, ("bw_table", 0.84))


def bny_entry(factory, **changes):
    context = runtime.FinancialContentWorker(SimpleNamespace(), factory).selection_context()
    return {**parse_article(BNY_PAGE, article_url=BNY_URL, expected_title=BNY_TITLE, context=context), **changes}


@pytest.mark.parametrize("age_days, alerts", [(1, True), (6, False)])
def test_a_copy_brings_all_its_symbols_and_alerts_only_while_it_is_news(factory, age_days, alerts):
    published = (datetime.now(timezone.utc) - timedelta(days=age_days)).isoformat()
    # The text alone does not say that these symbols are funds. The table does.
    entry = bny_entry(factory, published=published, summary="The board declared monthly distributions for its funds.")
    result = deliver(factory, entry, listing_seen_at="test", body_received_at="test")
    with factory() as db:
        assert result["created"] and symbols(db, result["article_id"]) == {"DSM", "LEO"}
        scope = PushScopeQuery("all", (), None, None, None)
        assert db.scalars(unseen_article_ids(db, scope, 1)).all() == ([result["article_id"]] if alerts else [])


def test_a_no_break_space_in_a_doubly_encoded_headline_is_not_a_different_headline():
    title = "Eaton Vance Closed-End Funds Release Estimated Sources"
    page = BNY_PAGE.replace(BNY_TITLE.encode(), title.replace("Funds Release", "Funds\u00c2\u00a0Release").encode())
    assert parse_article(page, article_url=BNY_URL, expected_title=title)["title"] == title
    assert parse_article(page, article_url=BNY_URL)["title"] == title
    with pytest.raises(InvalidArticle, match="title mismatch"):
        parse_article(page, article_url=BNY_URL, expected_title=title + " Again")


def test_the_repair_asks_only_for_article_pages(factory):
    with factory() as db:
        release(db, BNY_NUMBER, "Franklin Templeton Closed-End Funds / BNY Mellon ../news?a=1#b", BNY_DAY)
        release(db, "20261029000001", BNY_TITLE, BNY_DAY - timedelta(days=1))
    order = []
    while url := missed.next_copy(factory, order):
        validate_url(url)  # Raises for anything but an article of the copy site.
        assert url not in REPUBLISHER_ROUTES.values()
        order.append(url)
    assert order
