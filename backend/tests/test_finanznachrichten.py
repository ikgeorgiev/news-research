"""FinanzNachrichten: the headline of an ACCESS Newswire release, minutes before its full text."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from html import escape
import threading
import time
from types import SimpleNamespace

import httpx
import pytest
from sqlalchemy import delete, func, select
from sqlalchemy.orm import sessionmaker

from app import article_ingest, finanznachrichten as fn
from app.article_matching import upsert_article
from app.config import Settings
from app.feed_runtime import _fetch_issuer_feed
from app.financialcontent import runtime
from app.financialcontent.store import Store
from app.ingestion import run_feed_ingestion
from app.models import Article, ArticleBody, ArticleTicker, FeedPollState, RawFeedItem, Source
from app.reader_archive import load_reader_archive
from app.routes.news import get_news_item
from app.source_health import polling_problems, source_activity
from app.source_scheduler import EMPTY_SYNC, SourceCoordinator
from app.sources import FeedDef, SourceFeed, build_source_feeds, seed_sources
from app.ticker_context import load_ticker_context
from app.utils import to_utc
from tests.helpers import call_ingest, seed_ticker
from tests.test_access_newswire import FUND, ORIGINAL, SITES, STAMP, TEXT, financialcontent, item, release, send
from tests.test_access_newswire import factory  # noqa: F401 - pytest fixture

TITLE = f"{FUND} Section 19(a) Notice"
LINK = fn.BASE + "/nachrichten-2026-12/70483109-reaves-utility-income-fund-section-19-a-notice-200.htm"
COLLECTED = STAMP + timedelta(minutes=3)
NOTICE = (TITLE, LINK, COLLECTED)
SHOP = ("Example Bakery Opens Its Fifth Shop", LINK.replace("70483109", "70483110"), COLLECTED)
SLUG = f"accwirecq-{STAMP:%Y-%m-%d}-reaves-utility-income-fund-section-19a-notice"


def rss(*releases, text="DENVER, CO / ACCESS Newswire / First words..."):
    items = "".join(
        f"<item><title>{escape(title)}</title><description>{escape(text)}</description>"
        f"<link>{link}</link><pubDate>{stamp:%Y-%m-%dT%H:%M:%SZ}</pubDate></item>" for title, link, stamp in releases
    )
    return f'<rss version="2.0"><channel><title>FinanzNachrichten.de</title>{items}</channel></rss>'.encode()


@pytest.fixture
def german(factory, monkeypatch):  # noqa: F811
    """The site with a changeable answer, as the only feed."""
    config = Settings(
        _env_file=None, source_enable_yahoo=False, source_enable_prn=False, source_enable_gn=False, source_enable_bw=False,
    )
    with factory() as db:
        sources = build_source_feeds(config, db)
        seed_sources(db, sources)
    asked, answer, client = [], {"status_code": 200, "content": rss(NOTICE, SHOP)}, httpx.AsyncClient

    def respond(request):
        asked.append(request)
        return httpx.Response(**answer)

    monkeypatch.setattr(httpx, "AsyncClient", lambda **options: client(**{"transport": httpx.MockTransport(respond), **options}))

    def look(factory=factory):
        with factory() as db:
            [result], *_ = run_feed_ingestion(db, config, source_feeds=sources)
        return result

    return SimpleNamespace(look=look, asked=asked, answer=answer)


@pytest.mark.parametrize("title, expected", [
    ("Clough Global Equity Fund | GLQ: Clough Global Equity Fund Section 19(a) Notice", "Clough Global Equity Fund Section 19(a) Notice"),
    ("Patterson-UTI Energy: Patterson-UTI to Acquire Ensign's Business", "Patterson-UTI to Acquire Ensign's Business"),
    (TITLE, TITLE),
    (f"Correction: {TITLE}", f"Correction: {TITLE}"),
    ("SRH Total Return Fund, Inc. Webinar: Outlook 2027", "SRH Total Return Fund, Inc. Webinar: Outlook 2027"),
])
def test_only_the_company_in_front_of_a_headline_is_removed(title, expected):
    assert [entry["title"] for entry in fn.read_entries(rss((title, LINK, COLLECTED)), COLLECTED)] == [expected]


def test_only_links_to_its_own_articles_are_read():
    entries = fn.read_entries(rss((TITLE, "https://www.example.com/nachrichten-2026-12/1.htm", COLLECTED), NOTICE), COLLECTED)
    assert [entry["link"] for entry in entries] == [LINK]


def test_only_headline_and_link_of_fund_releases_are_saved(factory, german):  # noqa: F811
    assert german.look()["items_inserted"] == 1
    with factory() as db:
        [article_id] = db.scalars(select(Article.id)).all()
        view = get_news_item(article_id, db=db)
        assert (view.title, view.url, view.provider, view.source) == (TITLE, LINK, "FinanzNachrichten", "ACCESS Newswire")
        assert (view.published_at, view.tickers, view.summary) == (COLLECTED, ["UTG"], None)
        assert "First words" not in str(db.scalars(select(RawFeedItem)).one().raw_payload_json)
    [request] = german.asked
    assert str(request.url) == fn.ACCESS_NEWSWIRE and request.headers["Accept"].startswith("application/rss+xml")


@pytest.mark.parametrize("answer, status, minutes", [
    ({}, "success", 10),
    ({"status_code": 503, "headers": {"Retry-After": "1"}}, "failed", 10),
    ({"status_code": 429, "headers": {"Retry-After": "7200"}}, "failed", 120),
    ({"status_code": 403}, "failed", 10),
    ({"status_code": 302, "headers": {"Location": "/elsewhere"}}, "failed", 10),
    ({"content": b"<html>Please wait</html>"}, "failed", 10),
])
def test_the_site_is_asked_once_and_then_not_for_10_minutes(factory, german, answer, status, minutes):  # noqa: F811
    german.answer.update(answer)
    start = datetime.now(timezone.utc)
    assert [german.look()["status"] for _ in range(2)] == [status, "skipped_backoff"]
    assert len(german.asked) == 1
    with factory() as db:
        state = db.scalars(select(FeedPollState)).one()
        assert timedelta() <= to_utc(state.backoff_until) - start - timedelta(minutes=minutes) < timedelta(minutes=1)
        state.backoff_until = start
        db.commit()
    assert german.look()["status"] == status and len(german.asked) == 2


@pytest.mark.parametrize("site", [*SITES, "Yahoo Finance"])
def test_the_copy_with_the_text_takes_the_place_of_the_first_sign(factory, german, monkeypatch, site):  # noqa: F811
    title = TITLE.replace("(a)", "(A)")  # The headline can differ in its small letters.
    page = rss((title, "https://finance.yahoo.com/news/reaves-utility-income-fund-notice-115900123.html", STAMP), text=TEXT)
    monkeypatch.setattr(article_ingest, "_fetch_feed_with_retries", lambda **_: httpx.Response(200, content=page))

    def copy():
        if site in SITES:
            assert send(factory, site, title=title, slug=SLUG)["article_id"]
            return
        with factory() as db:
            yahoo, context = db.scalars(select(Source).where(Source.code == "yahoo")).one(), load_ticker_context(db)
            call_ingest(db, yahoo, "https://feeds.finance.yahoo.com/rss/2.0/headline?s=UTG",
                        known_symbols=context.known_symbols, symbol_to_id=context.symbol_to_id)

    def saved():
        with factory() as db:
            article = db.scalars(select(Article)).one()
            view = get_news_item(article.id, db=db).model_dump(exclude={"first_seen_at"})
            return article.first_seen_at, (view, article.content_hash, load_reader_archive(db, article.id))

    copy()
    _, alone = saved()
    with factory() as db:
        for table in (ArticleBody, ArticleTicker, RawFeedItem, Article):
            db.execute(delete(table))
        db.commit()
    german.look()
    first_seen, first_sign = saved()
    assert first_sign[0]["provider"] == "FinanzNachrichten" and first_sign[0]["id"] == alone[0]["id"]
    copy()
    # It is as if the copy had come first, but received earlier. The same row also means no second alert.
    assert saved() == (first_seen, alone)
    assert alone[0]["published_at"] == STAMP and alone[0]["provider"] == site


def test_a_copy_without_its_own_time_keeps_the_early_one(factory, german):  # noqa: F811
    german.look()
    with factory() as db:
        article, *_ = upsert_article(
            db, source_code="yahoo", canonical_url="https://finance.yahoo.com/news/1.html", title=TITLE, summary=TEXT,
            published_at=COLLECTED + timedelta(minutes=9), published_at_is_fallback=True,
            source_name="Yahoo Finance", provider_name="Yahoo Finance",
        )
        assert (article.provider_name, article.summary, to_utc(article.published_at)) == ("Yahoo Finance", TEXT, COLLECTED)


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("early", [True, False])
def test_a_later_look_leaves_a_saved_release_as_it_is(factory, german, site, early):  # noqa: F811
    if early:
        german.look()
        with factory() as db:
            db.scalars(select(FeedPollState)).one().backoff_until = None
            db.commit()
    article_id = send(factory, site, title=TITLE, slug=SLUG)["article_id"]

    def saved():
        with factory() as db:
            return get_news_item(article_id, db=db), load_reader_archive(db, article_id)

    before = saved()
    assert german.look()["status"] == "success"
    assert saved() == before and before[0].published_at == STAMP
    with factory() as db:
        assert db.scalar(select(func.count()).select_from(Article)) == 1


@pytest.mark.parametrize("early", [True, False])
def test_an_open_reader_is_told_when_the_text_arrives(factory, german, tmp_path, monkeypatch, early):  # noqa: F811
    if early:
        german.look()
    told = []
    monkeypatch.setattr(runtime, "notify_new_articles", lambda _db, count: told.append(count))
    worker = runtime.FinancialContentWorker(SimpleNamespace(source_enable_financialcontent_gnw=False), factory)
    worker.store = Store(tmp_path / "queue.sqlite", source_code=worker.source_code)
    page = item("FinancialContent", title=TITLE, slug=SLUG)
    with worker.store.connect() as db:
        db.execute(
            "INSERT INTO fc_candidate(url,title,route,observed,status,due) VALUES(?,?,?,?,'pending',0)",
            (page["url"], page["title"], page["route"], time.time()),
        )

    async def run():
        content = financialcontent(release(), title=TITLE, slug=SLUG)
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, content=content))) as client:
            await worker.process_body(client, worker.store.claim_body(time.time()))

    asyncio.run(run())
    with factory() as db:
        assert load_reader_archive(db, db.scalars(select(Article.id)).one()) is not None
    assert told == ([0] if early else [])


def test_the_first_sign_and_the_copy_at_once_are_one_release(disposable_postgres_engine, german):
    postgres = sessionmaker(bind=disposable_postgres_engine, autoflush=False)
    with postgres() as db:
        seed_ticker(db, symbol="UTG", fund_name="Reaves Utility Income", sponsor="Reaves Asset Management")
        seed_sources(db, build_source_feeds(Settings(_env_file=None), db))
    start = threading.Barrier(2)

    def run(job):
        start.wait(timeout=5)
        return job()

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(run, [lambda: german.look(postgres), lambda: send(postgres, "FinancialContent", title=TITLE, slug=SLUG)]))
    with postgres() as db:
        article = db.scalars(select(Article)).one()
        assert (article.provider_name, article.canonical_url, article.published_at) == ("FinancialContent", ORIGINAL, STAMP)


def test_no_test_can_ask_the_real_site():
    with pytest.raises(AssertionError, match="Unexpected network connection"):
        _fetch_issuer_feed("https://feed.example.invalid/", 4, {})


def test_it_can_be_switched_off(db_session):
    codes = [
        [feed.code for feed in build_source_feeds(Settings(_env_file=None, source_enable_finanznachrichten=on), db_session)]
        for on in (True, False)
    ]
    assert set(codes[0]) - set(codes[1]) == {"finanznachrichten"}


def test_it_waits_for_its_minute_also_after_the_computer_slept(monkeypatch):
    # At 21:50 the next look is 13 minutes away. Then the computer sleeps until just before 22:03:10.
    started, slept = time.monotonic(), [0.0]
    wall = datetime(2026, 12, 30, 21, 50, tzinfo=timezone.utc).timestamp()
    monkeypatch.setattr("app.source_scheduler.time", SimpleNamespace(
        time=lambda: wall + slept[0] + time.monotonic() - started, monotonic=time.monotonic, perf_counter=time.perf_counter,
    ))
    hourly = SourceFeed(fn.CODE, fn.NAME, fn.BASE, [FeedDef(fn.ACCESS_NEWSWIRE, seconds=fn.SECONDS, minutes=fn.MINUTES)])
    other = SourceFeed("businesswire", "Business Wire", "", [FeedDef("https://example.invalid/")])
    stop, asked = threading.Event(), []
    config = Settings(_env_file=None, ingest_cooldown_seconds=0.1, source_plan_refresh_seconds=1, ingestion_max_workers=2)
    coordinator = SourceCoordinator(config, None, stop)
    coordinator._plan = lambda: {"source_feeds": [hourly, other], "ticker_sync": dict(EMPTY_SYNC)}
    coordinator._maintenance = lambda _: None

    def poll(job):
        asked.append((job.code, wall + slept[0] + time.monotonic() - started))
        if len(asked) == 5:
            assert "finanznachrichten" not in dict(asked)
            [wait] = [row["next_look_at"] for key, row in coordinator.snapshot()["sources"].items() if key == fn.CODE]
            assert 700 < (datetime.fromisoformat(wait) - datetime.now(timezone.utc)).total_seconds() < 800
            slept[0] = 13 * 60 + 8.0
        if job.code == fn.CODE:
            stop.set()
        return time.monotonic()

    coordinator._poll = poll
    timer = threading.Timer(8, stop.set)
    timer.start()
    coordinator.run()
    timer.cancel()
    [look] = [moment for code, moment in asked if code == fn.CODE]
    assert 0 <= look - (wall + 13 * 60 + 10) < 0.5


def test_an_hour_between_two_looks_is_not_a_delay():
    now = datetime(2026, 12, 30, 21, 50, tzinfo=timezone.utc)

    def at(minutes):
        return (now + timedelta(minutes=minutes)).isoformat()

    row = {"source": fn.CODE, "name": fn.NAME, "status": "queued", "queued_at": at(-40), "next_look_at": at(13)}
    scheduler = {"status": "running", "cooldown_seconds": 2, "sources": {fn.CODE: row}}
    assert polling_problems(scheduler, now) == {} and source_activity(scheduler, {})[0].status == "waiting"
    row["next_look_at"] = at(-6)
    assert polling_problems(scheduler, now) == {fn.CODE: "waiting for a worker for over 5 min"}
    row.update(status="waiting", finished_at=at(-47), last_success_at=at(-47), next_look_at=at(13))
    assert polling_problems(scheduler, now) == {} and source_activity(scheduler, {})[0].status == "running"
    row["next_look_at"] = at(-6)
    assert polling_problems(scheduler, now) == {fn.CODE: "poll overdue by over 5 min"}
    row.update(next_look_at=at(13), consecutive_failures=3)
    assert polling_problems(scheduler, now) == {fn.CODE: "polls repeatedly failing"}
