import json
from types import SimpleNamespace

import httpx
import pytest

from scripts import news_source_trial as trial
from scripts import news_trial_sources as sources


BGX = "https://www.businesswire.com/news/home/20260911568208/en/"
WIRE = ("businesswire", "20260911568208", "en")
ARTICLE = sources.MARKET + "/article/bizwire-2026-9-11-distributions"
CONTEXT = SimpleNamespace(known_symbols={"BGX"}, symbol_keywords={})


def test_public_listing_and_nested_article_keep_one_original_identity(monkeypatch):
    markup = f"""<main><div><a href="{ARTICLE}">BGX distributions</a>
        <a href="/quote/NY%3ABGX">NYSE: BGX</a></div>
        <a href="{ARTICLE}"><img></a>
        <a href="https://elsewhere.test/article/bizwire-2026-9-11-other">BGX</a></main>"""
    count, items = sources.market_listing(markup.encode(), CONTEXT)
    assert count == len(items) == 1
    article = f"""<main><article><article>Related <a href="{BGX.replace("568208", "123456")}">link</a></article>
        <p id="mmgallerylink">View source version on businesswire.com: <a href="{BGX}">source</a></p>
        </article></main>"""
    monkeypatch.setattr(sources.marketminute, "extract_source_html_tickers", lambda *a, **k: {"BGX": ("exchange", 0.88)})
    assert sources.market_article(article.encode(), items[0], CONTEXT) == (WIRE, ["BGX"], None)
    two = article.replace("</p>", f'<a href="{BGX.replace("568208", "123456")}">second</a></p>')
    assert sources.market_article(two.encode(), items[0], CONTEXT)[0] is None


def test_api_keeps_published_english_releases_and_unknown_identities():
    base = dict(visibility="published", slug="release", headline="BGX distribution", link=BGX, language="en-US")
    _, items = sources.api_items(
        {
            "rows": [
                base,
                {**base, "slug": "other", "link": ARTICLE, "bodyId": "valid-123"},
                {**base, "visibility": "embargo"},
                {**base, "visibility": "retracted"},
                {**base, "language": "fr"},
            ]
        }
    )
    assert [(item.key, item.wire) for item in items] == [("release", WIRE), ("other", None)]
    assert (
        sources.api_body_identity(
            {"chunks": [{"format": "text/html", "content": f'<p>Related <a href="{BGX}">announcement</a></p>'}]}
        )
        is None
    )
    assert (
        sources.api_body_identity(
            {
                "chunks": [
                    {
                        "format": "text/html",
                        "content": f'<p id="mmgallerylink">View source version on businesswire.com: <a href="{BGX}">source</a></p>',
                    }
                ]
            }
        )
        == WIRE
    )


def test_timing_uses_first_receipt_excludes_baseline_and_deduplicates_batches():
    feed = trial.Feed(sources.Route("bw", "businesswire", ""), polls=3, successes=3, baseline_at=2, last_success_at=23)
    api = trial.Feed(sources.Route("api-1", "newsrpm", ""), polls=3, successes=3, baseline_at=1)
    other_batch = trial.Feed(sources.Route("api-2", "newsrpm", ""), polls=3, successes=3, baseline_at=3)

    def insert(route, item_id, title, wire, stamp, initial=False):
        item = sources.Item(item_id, title, "", wire)
        route.sightings[item_id] = trial.Sighting(
            item, route.route.name, stamp, initial, wire, resolution="ticker_filtered"
        )

    insert(api, "primary", "Distribution", WIRE, 10)
    insert(other_batch, "duplicate", "Distribution", WIRE, 12)
    insert(feed, "direct", "Distribution", WIRE, 17)
    insert(api, "old", "Previous", ("businesswire", "2", "en"), 1, True)
    insert(api, "unknown", "Unresolved", None, 18)
    insert(api, "extra", "Different original", ("businesswire", "3", "en"), 19)
    insert(feed, "same-title", "Different original", ("businesswire", "4", "en"), 15)
    insert(api, "opaque", "Another release", ("businesswire", "5", "en"), 21)
    insert(feed, "copy", "Another release", None, 22)
    insert(api, "late", "Arrived after final reference poll", ("businesswire", "6", "en"), 24)
    insert(api, "backfill", "Old backfill", ("businesswire", "7", "en"), 18)
    api.sightings["backfill"].published = -100
    report = trial.build_report([feed, api, other_batch], "newsrpm", 0, 25, 5, 2)
    assert report["counts"] == {
        "candidate_first": 1,
        "baseline_only": 1,
        "unresolved_candidate": 1,
        "no_exact_reference_by_end": 1,
        "unconfirmed_reference_headline": 1,
        "awaiting_reference_followup": 1,
        "published_before_trial": 1,
    }
    assert report["timed_matches"] == 1
    assert report["median_lead_seconds"] == report["p95_lead_seconds"] == 7
    other_reference = trial.Feed(sources.Route("bw-2", "businesswire", ""), polls=3, successes=3, baseline_at=2)
    insert(other_reference, "also-direct", "Distribution", WIRE, 20)
    insert(other_reference, "last-month", "Distribution", None, 2, True)
    api.sightings["primary"].published = 8
    other_reference.sightings["last-month"].published = 8 - 30 * 86400
    detailed = trial.build_report([feed, other_reference, api], "newsrpm", 0, 25, 5, 2)
    row = next(r for r in detailed["releases"] if r["candidate_id"] == "primary")
    assert row["reference_sightings_utc"] == {"bw": trial.utc(17), "bw-2": trial.utc(20)}
    assert row["outcome"] == "candidate_first"
    feed.successes -= 1
    assert trial.build_report([feed, api], "newsrpm", 0, 25, 5, 2)["counts"]["incomplete_reference_coverage"] == 2


def test_trial_entry_points_send_keys_only_to_api_and_reuse_conditional_get(tmp_path):
    candidate = sources.Route("api", "newsrpm", sources.API + "/search/indexedData", ("BGX", "BSL"))
    reference = sources.Route("bw", "businesswire", "https://feed.businesswire.com/rss/")
    calls = []

    def handler(request):
        calls.append(request)
        if request.url.host == "api.newsrpm.com":
            assert request.headers["authorization"] == "privateKey test-only"
            assert json.loads(request.content) == {
                "key": "NormalizedTicker-Type",
                "value": ["BGX-Press Release", "BSL-Press Release"],
                "count": 100,
                "order": "date",
            }
            return httpx.Response(
                200, json={"rows": [{"slug": "bgx", "visibility": "published", "link": BGX, "headline": "BGX release"}]}
            )
        assert "authorization" not in request.headers
        if "if-none-match" in request.headers:
            assert request.headers["if-none-match"] == '"first"'
            return httpx.Response(304)
        return httpx.Response(
            200,
            headers={"etag": '"first"'},
            content=f"""
            <rss version="2.0"><channel><title>BW</title><item><title>BGX release</title>
            <link>{BGX}</link></item></channel></rss>""".strip().encode(),
        )

    output = tmp_path / "report.json"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        report = trial.run(
            [candidate, reference], CONTEXT, "newsrpm", trial.Transport(client, "test-only"), 2, 0.001, output
        )
    assert len(calls) == 4
    assert report["counts"] == {"baseline_matched": 1}
    assert report["all_reference_polls_succeeded"] and report["timed_matches"] == 0
    assert json.loads(output.read_text()) == report
    assert "test-only" not in output.read_text()


def test_rate_limit_holds_all_batches_on_that_host():
    def limited(request):
        return httpx.Response(429, headers={"retry-after": "120"})

    with httpx.Client(transport=httpx.MockTransport(limited)) as client:
        transport = trial.Transport(client, "test-only")
        with pytest.raises(trial.PollError, match="HTTP 429"):
            transport.fetch(sources.API + "/search/indexedData", query={})
        with pytest.raises(trial.PollError, match="publisher_hold"):
            transport.fetch(sources.API + "/body/other/render")


def test_invalid_listing_does_not_seed_a_baseline_or_advance_validators():
    feed = trial.Feed(sources.Route("marketminute", "marketminute", sources.LISTING))
    responses = iter(
        [
            httpx.Response(200, headers={"etag": '"invalid"'}, content=b""),
            httpx.Response(
                200,
                headers={"etag": '"valid"'},
                content=f'''
            <main><a href="{ARTICLE}">BGX</a></main>'''.encode(),
            ),
        ]
    )

    def handler(request):
        assert "if-none-match" not in request.headers
        return next(responses)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        transport = trial.Transport(client, None)
        feed.poll(transport, CONTEXT, "marketminute")
        assert feed.baseline_at is None and not feed.validators
        feed.poll(transport, CONTEXT, "marketminute")
    assert feed.successes == 1 and sum(feed.errors.values()) == 1
    assert feed.sightings[ARTICLE].baseline and feed.validators == {"If-None-Match": '"valid"'}


def test_no_key_fails_before_network_or_database(monkeypatch, tmp_path):
    monkeypatch.delenv("NEWSRPM_API_KEY", raising=False)
    monkeypatch.setattr(trial, "ROOT_ENV_FILE", tmp_path / ".env")
    with pytest.raises(SystemExit) as exc:
        trial.main(["--source", "newsrpm", "--output", str(tmp_path / "trial.json")])
    assert exc.value.code == 2 and not (tmp_path / "trial.json").exists()
