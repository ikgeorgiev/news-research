import json

import httpx
import pytest

from gnw_arrival_trial import BASE, LISTING, Transport, utc
from marketminute_gnw_timing import (
    compare_financialcontent,
    compare_live_financialcontent,
    mirror_proof,
    observed_order,
)
from app.financialcontent.listings import GNW_ROUTE
from app.financialcontent.store import Store


TITLE = "Example fund announces a quarterly distribution"
FC = BASE + "/article/gnwcq-2026-12-11-example-fund"
TEXT = (
    "The board of directors reviewed investment income, realized capital gains and operating expenses "
    "at its scheduled meeting on Friday morning. Following their review, the trustees declared a quarterly "
    "distribution and approved payment to common shareholders of record at the close of business next month."
)


@pytest.mark.parametrize(
    ("mm", "mm_neg", "peer", "peer_neg", "result"),
    [
        (125, 65, 128, 68, "overlapping_poll_windows"),
        (125, 65, 188, 128, "marketminute_first"),
        (188, 128, 125, 65, "direct_first"),
        (125, None, 188, 128, "incomplete_polling"),
    ],
)
def test_timing_uses_last_absence_to_resolve_leads(mm, mm_neg, peer, peer_neg, result):
    assert observed_order(mm, mm_neg, peer, peer_neg, 60) == result


def test_live_financialcontent_uses_worker_receipts_after_activation(tmp_path):
    store = Store(tmp_path / "fc.sqlite")
    capture = {
        "started_utc": utc(40),
        "updated_utc": utc(300),
        "interval_seconds": 60,
        "feeds": {
            "direct-1": {"polls": [{"number": 2, "http": 200, "at_utc": utc(190)}]}
        },
    }
    pair = {
        "financialcontent_url": FC,
        "title": TITLE,
        "published_utc": utc(110),
        "cef_tickers": ["BGX"],
        "marketminute_first_seen_utc": utc(160),
        "marketminute_last_absent_utc": utc(101),
        "marketminute_url": "marketminute-url",
    }
    direct = dict(
        pair, direct_first_seen_utc=utc(245), direct_poll=3, direct_url="direct-url"
    )
    assert (
        compare_live_financialcontent(store.path, capture, [pair], [direct])[
            "baseline_at_utc"
        ]
        is None
    )
    with store.connect() as db:
        db.execute("INSERT INTO fc_meta VALUES('gnw_live_started', '100')")
        db.executemany(
            "INSERT INTO fc_seen VALUES(?,?,?,?,?)",
            [
                (GNW_ROUTE, FC, TITLE, 150, 0),
                (GNW_ROUTE, FC + "-baseline", TITLE, 100, 1),
                (GNW_ROUTE, FC + "-historical", TITLE, 70, 0),
            ],
        )
        db.execute("INSERT INTO fc_gnw_observation VALUES(?, ?)", (FC, 100))
    mirrors = [
        pair,
        dict(pair, financialcontent_url=FC + "-baseline"),
        dict(pair, financialcontent_url=FC + "-historical"),
    ]
    results = compare_live_financialcontent(store.path, capture, mirrors, [direct])
    assert results["new_headlines"] == 1
    assert results["cef_results"] == {
        "marketminute": {"overlapping_poll_windows": 1},
        "direct": {"financialcontent_first": 1},
    }
    assert [
        r["peer_minus_financialcontent_seconds"] for r in results["verified_pairs"]
    ] == [10, 95]


def test_same_release_on_two_mirrors_does_not_require_a_direct_rss_sighting():
    published = utc(115)
    meta = {
        "@type": "NewsArticle",
        "mainEntityOfPage": {"@id": FC},
        "headline": TITLE,
        "datePublished": published,
    }
    markup = (
        f'<script type="application/ld+json">{json.dumps(meta)}</script><article><h1 itemprop="name">{TITLE}</h1>'
        f'<a itemprop="author">Example Funds</a><a itemprop="publisher" href="{LISTING}">GlobeNewswire</a><time itemprop="datePublished" content="{published}"></time><div itemprop="articleBody">{TEXT}</div></article>'
    )
    mm = {
        "url": "market-url",
        "title": TITLE,
        "first_seen": 125.0,
        "initial": 0,
        "last_absent": 65,
    }
    replica = {
        "url": FC,
        "title": TITLE,
        "baseline": False,
        "first_seen_utc": utc(128),
        "first_poll": 2,
    }
    capture = {
        "interval_seconds": 60,
        "feeds": {
            "financialcontent": {
                "items": {FC: replica},
                "polls": [
                    {"number": 1, "http": 200, "at_utc": utc(68)},
                    {"number": 2, "http": 200, "at_utc": utc(128)},
                ],
            }
        },
    }
    evidence = {
        "_gnw_evidence": {"issuer": "Example Funds", "lead": TEXT},
        "published": published,
        "_page_ticker_hits": {"BGX": ("exchange", 0.9)},
    }
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, text=markup))
    ) as client:

        def verify(row, other):
            return mirror_proof(row, other, lambda r: evidence, Transport(client, None))

        got = compare_financialcontent(capture, 70, [mm], verify)
        assert got["cef_results"] == {"overlapping_poll_windows": 1}
        assert (
            got["verified_pairs"][0]["financialcontent_minus_marketminute_seconds"] == 3
        )
        evidence["_gnw_evidence"]["issuer"] = "Another issuer"
        assert not compare_financialcontent(capture, 70, [mm], verify)["verified_pairs"]
        replica["baseline"] = True
        got = compare_financialcontent(capture, 70, [mm], verify)
        assert not got["verified_pairs"] and not got["unconfirmed"]
