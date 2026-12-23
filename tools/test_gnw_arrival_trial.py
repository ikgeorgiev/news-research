import json
import sqlite3
from types import SimpleNamespace

import httpx
import pytest

from gnw_arrival_report import confirm, matching_contributor, summarize
from gnw_arrival_trial import (
    BASE,
    LISTING,
    ArrivalTransport,
    PollError,
    Transport,
    direct_rows,
    excerpt_fingerprints,
    new_feed,
    poll,
)


TITLE = "Example fund announces its December distribution"
MIRROR = BASE + "/article/gnwcq-2026-12-11-example-fund"
WIRE = "https://www.globenewswire.com/news-release/2026/12/11/1234567/0/en/Example.html"
CONTEXT = SimpleNamespace(
    known_symbols=set(), symbol_keywords={}, fund_names={}, sponsors={}
)


def stamp(n):
    return f"2026-12-11T16:{n:02d}:00.000+00:00"


def row(n, direct=False):
    value = {
        "url": WIRE if direct else MIRROR,
        "title": TITLE,
        "first_poll": n,
        "first_seen_utc": stamp(n),
        "baseline": n == 1,
    }
    if direct:
        value.update(
            wire_id="1234567",
            published_utc=stamp(2),
            contributors=["Example Management"],
        )
    return value


def markup(byline="Example Management", published=None, canonical=MIRROR):
    meta = {
        "@type": "NewsArticle",
        "mainEntityOfPage": {"@id": canonical},
        "headline": TITLE,
        "datePublished": published or stamp(2),
    }
    return (
        f'<script type="application/ld+json">{json.dumps(meta)}</script>'
        f'<article><h1 itemprop="name">{TITLE}</h1><a itemprop="author">{byline}</a>'
        f'<a itemprop="publisher" href="{LISTING}">GlobeNewswire</a>'
        f'<time itemprop="datePublished" content="{meta["datePublished"]}"></time>'
        '<div itemprop="articleBody"><p>The trustees met on Friday morning.</p></div></article>'
    ).encode()


def verify_page(content, native=None, mirror=None):
    hits = []

    def serve(request):
        hits.append(str(request.url))
        return httpx.Response(200, content=content)

    with httpx.Client(transport=httpx.MockTransport(serve)) as client:
        verified = confirm(
            mirror or row(2),
            native or row(3, True),
            Transport(client, None),
            CONTEXT,
            lambda item: item["contributors"],
        )
    assert hits == [MIRROR]
    return verified


def test_contributor_match_needs_same_headline_minute_and_named_sender():
    assert (
        verify_page(markup())["evidence"]
        == "matching named RSS contributor and article byline"
    )
    with pytest.raises(ValueError, match="publication minutes"):
        verify_page(markup(published=stamp(3)))
    with pytest.raises(ValueError, match="corroboration"):
        verify_page(markup(byline="Another issuer"))
    with pytest.raises(ValueError, match="metadata"):
        verify_page(markup(canonical=MIRROR + "-other"))
    assert not matching_contributor(TITLE, "GlobeNewswire", ["GlobeNewswire"])
    assert not matching_contributor(
        "Distribution", "Example Management", ["Example Management"]
    )


def test_repeated_headline_is_not_independent_body_evidence():
    assert excerpt_fingerprints(TITLE, TITLE) == ([], 0)
    text = "The trustees reviewed a new quarterly rate and approved these distributions for December after examining projected annual fund income."
    native = row(3, True)
    native["excerpt_hashes"], native["excerpt_words"] = excerpt_fingerprints(
        TITLE, text
    )
    page = markup(byline="").replace(
        b"The trustees met on Friday morning.", text.encode()
    )
    assert verify_page(page, native)["evidence"] == "matching RSS excerpt"


def test_trial_honors_shared_financialcontent_host_stop(tmp_path):
    state = tmp_path / "fc.sqlite"
    with sqlite3.connect(state) as db:
        db.execute("CREATE TABLE fc_control (key TEXT, value TEXT)")
        db.execute("INSERT INTO fc_control VALUES ('disabled','403')")
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: pytest.fail("unexpected fetch"))
    ) as client:
        with pytest.raises(PollError, match="host disabled"):
            ArrivalTransport(client, state).fetch(LISTING)


def test_extract_release_identity_and_official_contributor():
    xml = f"""<rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/"><channel><title>GNW</title>
        <item><title>{TITLE}</title><link>{WIRE}</link><dc:identifier>1234567</dc:identifier>
        <dc:contributor>Example Management</dc:contributor><pubDate>Fri, 11 Dec 2026 16:02 GMT</pubDate>
        </item></channel></rss>""".encode()
    assert direct_rows(xml)["1234567"]["contributors"] == ["Example Management"]
    with pytest.raises(PollError, match="identifier disagree"):
        direct_rows(xml.replace(b">1234567</dc:", b">8765432</dc:"))
    with pytest.raises(PollError):
        direct_rows(b"<html>not an RSS feed</html>")


def test_only_first_success_is_baseline_and_304_preserves_first_sightings():
    def listing(slugs):
        return (
            '<div class="newsrpm-headlines1">'
            + "".join(
                f'<div class="headline"><div class="title"><a href="{MIRROR}-{slug}">{slug}</a></div></div>'
                for slug in slugs
            )
            + "</div>"
        ).encode()

    responses = iter(
        [
            httpx.Response(304),
            httpx.Response(200, content=listing(["old"]), headers={"etag": "1"}),
            httpx.Response(304),
            httpx.Response(200, content=listing(["old", "new"])),
        ]
    )
    feed, validators = new_feed(LISTING), {}
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: next(responses))
    ) as client:
        transport = Transport(client, None)
        for n in range(1, 5):
            poll("financialcontent", feed, validators, transport, n)
    assert "error" in feed["polls"][0]
    assert feed["items"][MIRROR + "-old"]["baseline"]
    assert feed["items"][MIRROR + "-old"]["first_poll"] == 2
    assert not feed["items"][MIRROR + "-new"]["baseline"]
    assert feed["items"][MIRROR + "-new"]["first_poll"] == 4


def capture(a=3, b=4):
    feeds = {
        k: new_feed(url)
        for k, url in (
            ("financialcontent", LISTING),
            ("direct-1", "main"),
            ("direct-2", "issuer"),
        )
    }
    for feed in feeds.values():
        feed["polls"] = [
            {"number": n, "at_utc": stamp(n), "http": 200} for n in range(1, 6)
        ]
    feeds["financialcontent"]["items"][MIRROR] = row(a)
    feeds["direct-1"]["items"]["1234567"] = row(b, True)
    return {
        "feeds": feeds,
        "started_utc": stamp(1),
        "updated_utc": stamp(5),
        "completed_polls": 5,
        "planned_polls": 5,
        "interval_seconds": 60,
    }


def report(c):
    return summarize(
        c,
        lambda a, b: {
            "published_utc": stamp(2),
            "evidence": "verified",
            "cef_tickers": ["ASG"],
        },
        CONTEXT,
    )


@pytest.mark.parametrize(
    ("a", "b", "label"),
    [(3, 4, "financialcontent_first"), (4, 3, "direct_first"), (3, 3, "same_poll")],
)
def test_earliest_observation_across_direct_feeds(a, b, label):
    c = capture(a, 5)
    c["feeds"]["direct-2"]["items"]["1234567"] = row(b, True)
    got = report(c)
    assert got["cef_matched_results"] == {label: 1}
    assert (
        got["confirmed_pairs"][0]["direct_minus_financialcontent_seconds"]
        == (b - a) * 60
    )
    assert got["confirmed_pairs"][0]["direct_route"] == "direct-2"


def test_baseline_one_sided_ambiguous_and_incomplete_pairs_cannot_win():
    assert not report(capture(1, 3))["confirmed_pairs"]
    c = capture()
    new = dict(row(3, True), wire_id="7654321", url=WIRE.replace("1234567", "7654321"))
    c["feeds"]["direct-2"]["items"]["7654321"] = new
    assert report(c)["excluded_pairs"][0]["reason"] == "ambiguous headline"
    c = capture()
    c["feeds"]["direct-2"]["polls"][2] = {
        "number": 3,
        "at_utc": stamp(3),
        "error": "HTTP 404",
    }
    assert report(c)["all_matched_results"] == {"incomplete_polling": 1}
    c = capture()
    c["feeds"]["financialcontent"]["items"].clear()
    got = report(c)
    assert not got["confirmed_pairs"] and len(got["new_direct_only"]) == 1
