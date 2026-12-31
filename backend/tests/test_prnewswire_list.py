from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from sqlalchemy import func, select

from app import article_ingest, prnewswire_list
from app.config import Settings
from app.ingestion import run_feed_ingestion
from app.models import Article, ArticleTicker, FeedPollState, RawFeedItem, Ticker
from app.prnewswire_list import LISTING, LOOKS, fresh_address, read_entries
from app.sources import PRNEWSWIRE_FEEDS, build_source_feeds, seed_sources
from tests.helpers import seed_ticker

NOW = datetime(2026, 12, 30, 21, 5, 7, tzinfo=timezone.utc)
FUND = "/news-releases/dnp-select-income-fund-inc-declares-monthly-distribution-302970001.html"
OTHER = "/news-releases/example-bakery-opens-its-fifth-shop-302970002.html"


def card(link, stamp, title, text="First words of the release...", lang="en-US"):
    return (f'<div class="row newsCards" lang="{lang}"><div class="card"><a class="newsreleaseconsolidatelink" '
            f'href="{link}"><h3>\n <small>{stamp}</small>\n {title}\n </h3><p class="remove-outline">{text}</p></a></div></div>')


def page(*cards):
    return ("<html><body><main>" + "".join(cards) + "</main></body></html>").encode()


@pytest.mark.parametrize("stamp, now, expected", [
    ("16:05 ET", NOW, datetime(2026, 12, 30, 21, 5)),
    ("Dec 29, 2026, 22:13 ET", NOW, datetime(2026, 12, 30, 3, 13)),
    ("16:05 ET", datetime(2026, 7, 1, 20, 5, 9, tzinfo=timezone.utc), datetime(2026, 7, 1, 20, 5)),
    # The page was made just before midnight in New York and read just after it.
    ("23:59 ET", datetime(2026, 12, 31, 5, 0, 2, tzinfo=timezone.utc), datetime(2026, 12, 31, 4, 59)),
])
def test_list_times_are_new_york_times(stamp, now, expected):
    entry = read_entries(page(card(FUND, stamp, "Title")), now)[0]
    assert datetime.fromisoformat(entry["published"]) == expected.replace(tzinfo=timezone.utc)


def test_an_entry_is_named_like_the_same_release_in_the_feeds():
    content = page(card(FUND, "16:05 ET", "DNP Fund&#174; <i>Declares</i> Distribution", "Chicago &amp; New York..."),
                   card(OTHER, "sometime", "No time, no entry"))
    assert read_entries(content, NOW) == [{
        "id": "https://www.prnewswire.com" + FUND,
        "link": "https://www.prnewswire.com" + FUND,
        "title": "DNP Fund® Declares Distribution",
        "summary": "Chicago & New York...",
        "published": "2026-12-30T21:05:00+00:00",
        "language": "en-US",
    }]


def test_a_page_without_releases_is_an_error():
    with pytest.raises(ValueError, match="Unusable PR Newswire list"):
        read_entries(b"<html><body>Please wait</body></html>", NOW)


@pytest.mark.parametrize("late", [-0.2, 0, 5])
def test_every_look_of_12_minutes_has_its_own_address_even_after_a_restart(late):
    looks = [NOW.replace(second=0) + timedelta(minutes=minute, seconds=second + late)
             for minute in range(13) for second in LOOKS]
    asked = [fresh_address(look) for look in looks]
    assert len(set(asked[:48])) == 48 and asked[48:] == asked[:4]
    assert all(url.startswith(LISTING + "?") for url in asked)
    options = [parse_qs(urlsplit(url).query) for url in asked]
    # A day in the future shows the newest releases, whatever the hour.
    assert {(o["year"][0], o["month"][0], o["day"][0]) for o in options} == {("2027", "01", "01")}


@pytest.fixture
def newswire(db_session, monkeypatch):
    """PR Newswire with a changeable answer per address, and no other source."""
    seed_ticker(db_session, symbol="DNP", fund_name="DNP Select Income Fund Inc.")
    disabled = {f"source_enable_{code}": False for code in ("yahoo", "gn", "bw", "finanznachrichten")}
    config = Settings(_env_file=None, **disabled)
    feeds = build_source_feeds(config, db_session)
    seed_sources(db_session, feeds)
    answers, asked, pages = {}, [], []

    def fetch(*, feed_url, extra_headers, **_):
        asked.append((feed_url, extra_headers))
        content = answers.get(feed_url.partition("?")[0], b"<rss version='2.0'><channel><title>Dividends</title></channel></rss>")
        return httpx.Response(200, content=content, headers={"ETag": '"1"'}, request=httpx.Request("GET", feed_url))

    def lookup(title, summary, link, *_args, **_kwargs):
        pages.append(link)
        return {}

    monkeypatch.setattr(article_ingest, "_fetch_feed_with_retries", fetch)
    monkeypatch.setattr(article_ingest, "_extract_source_fallback_tickers", lookup)

    def poll():
        details, *_ = run_feed_ingestion(db_session, config, source_feeds=feeds)
        assert all(d["status"] == "success" for d in details), details
        return sum(d["items_inserted"] for d in details)

    return poll, answers, asked, pages


def stamp(moment):
    return moment.astimezone(prnewswire_list.NEW_YORK).strftime("%b %d, %Y, %H:%M ET")


def test_the_list_saves_fund_releases_and_drops_other_news_without_opening_it(db_session, newswire):
    poll, answers, asked, pages = newswire
    now = datetime.now(timezone.utc)
    answers[LISTING] = page(
        card(FUND, stamp(now), "DNP Select Income Fund Inc. Declares Monthly Distribution"),
        card(OTHER, stamp(now), "Example Bakery Opens Its Fifth Shop"),
        card("/news-releases/fonds-302970003.html", stamp(now), "DNP Select Income Fund Inc. (Deutsch)", lang="de"),
        card("/news-releases/alert-302970004.html", stamp(now),
             "DNP DEADLINE ALERT: Example & Example, LLP Reminds DNP Select Income Fund Inc. (NYSE: DNP) Investors"),
    )
    assert poll() == 1 and pages == []
    article = db_session.scalar(select(Article))
    assert article.canonical_url == "https://www.prnewswire.com" + FUND
    assert article.source_name == article.provider_name == "PR Newswire"
    assert db_session.scalars(select(Ticker.symbol).join(ArticleTicker, ArticleTicker.ticker_id == Ticker.id)).all() == ["DNP"]
    assert db_session.scalar(select(func.count()).select_from(RawFeedItem)) == 1
    # Each look has its own address, so an earlier answer's validator does not apply to it.
    assert poll() == 0
    looks = [headers for url, headers in asked if url.startswith(LISTING)]
    assert looks == [{"Accept": "text/html"}] * 2
    assert db_session.scalar(select(FeedPollState.feed_url).where(FeedPollState.feed_url.startswith(LISTING))) == LISTING


def test_a_title_that_names_a_fund_is_kept_for_a_page_lookup(newswire):
    poll, answers, _, pages = newswire
    answers[LISTING] = page(card(FUND, stamp(datetime.now(timezone.utc)), "DNP Announces Results of Its Annual Meeting"),
                            card(OTHER, stamp(datetime.now(timezone.utc)), "Example Bakery Opens Its Fifth Shop"))
    poll()
    assert set(pages) <= {"https://www.prnewswire.com" + FUND}


def test_the_later_feed_copy_completes_the_short_text(db_session, newswire):
    poll, answers, _, _ = newswire
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    title = "DNP Select Income Fund Inc. Declares Monthly Distribution"
    answers[LISTING] = page(card(FUND, stamp(now), title, "DNP Select Income Fund Inc. (NYSE: DNP) today..."))
    assert poll() == 1
    first = db_session.scalar(select(Article))
    before = (first.id, first.content_hash, first.first_seen_at)
    link = "https://www.prnewswire.com" + FUND
    longer = "CHICAGO, Dec. 30, 2026 /PRNewswire/ -- DNP Select Income Fund Inc. (NYSE: DNP) today declared 6.5 cents per share."
    answers[PRNEWSWIRE_FEEDS[1]] = (
        f"<rss version='2.0'><channel><title>Mutual Funds</title><item><title>{title}</title><guid>{link}</guid><link>{link}</link>"
        f"<pubDate>{now:%a, %d %b %Y %H:%M:%S} +0000</pubDate><description>{longer}</description></item></channel></rss>"
    ).encode()
    assert poll() == 0
    db_session.expire_all()
    article = db_session.scalar(select(Article))
    assert article.summary == longer and article.content_hash != before[1]
    assert (article.id, article.first_seen_at) == (before[0], before[2])
    assert article.published_at.replace(tzinfo=timezone.utc) == now
    row = db_session.scalar(select(RawFeedItem))
    assert row.feed_url == LISTING and row.raw_payload_json["_alt_feed_urls"] == [PRNEWSWIRE_FEEDS[1]]
    # The list still shows its short text. It must not come back.
    assert poll() == 0
    db_session.expire_all()
    assert db_session.scalar(select(Article.summary)) == longer
    assert timedelta(0) <= datetime.now(timezone.utc) - now < timedelta(minutes=5)
