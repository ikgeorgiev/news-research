
import pytest

from app.article_ingest import _clamp_label
from app.ticker_extraction import (
    _extract_entry_tickers,
    _is_businesswire_article_url,
    _is_source_article_url,
    _should_persist_entry,
    extract_table_symbols_from_html,
)


def test_extract_tickers_from_context_and_text():
    known = {"GOF", "UTF", "AAPL"}
    title = "Fund update for (GOF) and NYSE: UTF"
    summary = "The manager also mentioned AAPL in a comparison section."
    link = "https://example.com/story"
    feed_url = "https://feeds.finance.yahoo.com/rss/2.0/headline?s=GOF,UTF"

    hits = _extract_entry_tickers(title, summary, link, feed_url, known)

    assert "GOF" in hits
    assert "UTF" in hits
    assert "AAPL" in hits
    assert hits["GOF"][1] >= 0.75

def test_multi_symbol_context_does_not_mass_assign():
    known = {"GOF", "UTF", "PDI"}
    title = "GOF monthly update"
    summary = "Distribution policy unchanged."
    link = "https://example.com/story"
    feed_url = "https://feeds.finance.yahoo.com/rss/2.0/headline?s=GOF,UTF,PDI"

    hits = _extract_entry_tickers(title, summary, link, feed_url, known)

    assert "GOF" in hits
    assert "UTF" not in hits
    assert "PDI" not in hits

@pytest.mark.parametrize("query", ["s=GOF", "s=GOF,gof", "s=GOF&s=gof"])
def test_single_symbol_context_is_allowed(query):
    known = {"GOF", "UTF"}
    title = "Monthly portfolio commentary"
    summary = "No explicit symbol in text."
    link = "https://example.com/story"
    feed_url = f"https://feeds.finance.yahoo.com/rss/2.0/headline?{query}"

    hits = _extract_entry_tickers(title, summary, link, feed_url, known)

    assert hits.get("GOF") == ("context", 0.93)

def test_clamp_label_caps_to_column_width():
    long_text = "X" * 240
    clipped = _clamp_label(long_text)
    assert len(clipped) == 120

def test_should_persist_entry_keeps_businesswire_without_tickers():
    assert _should_persist_entry("businesswire", {}) is True

def test_should_persist_entry_drops_businesswire_finance_without_tickers():
    assert (
        _should_persist_entry(
            "businesswire",
            {},
            persistence_policy_override="validated_mapping_required",
        )
        is False
    )

def test_should_persist_entry_drops_non_bw_without_tickers():
    assert _should_persist_entry("prnewswire", {}) is False
    assert _should_persist_entry("globenewswire", {}) is False
    assert _should_persist_entry("yahoo", {}) is False

@pytest.mark.parametrize(("provider", "symbol", "match", "confidence", "persist"), [
    ("prnewswire", "UTF", "token", 0.62, False),
    ("prnewswire", "CGO", "validated_token", 0.68, True),
    ("prnewswire", "CGO", "paren", 0.75, True),
    ("prnewswire", "CGO", "paren", 0.62, False),
    ("globenewswire", "CGO", "exchange", 0.88, True),
])
def test_persist_entry_by_match_confidence(provider, symbol, match, confidence, persist):
    assert _should_persist_entry(provider, {symbol: (match, confidence)}) is persist

def test_should_persist_entry_keeps_businesswire_finance_validated_hits():
    hits = {"CGO": ("exchange", 0.88)}
    assert (
        _should_persist_entry(
            "businesswire",
            hits,
            persistence_policy_override="validated_mapping_required",
        )
        is True
    )

def test_extract_entry_tickers_can_disable_token_scan():
    known = {"DSM"}
    hits = _extract_entry_tickers(
        "BNY update",
        "DSM distribution declared",
        "https://example.com/story",
        "",
        known,
        include_token=False,
    )
    assert "DSM" not in hits

def test_extract_entry_tickers_ignores_ambiguous_fund_token():
    known = {"FUND", "PDT"}
    hits = _extract_entry_tickers(
        "JOHN HANCOCK PREMIUM DIVIDEND FUND NOTICE TO SHAREHOLDERS",
        "",
        "https://finance.yahoo.com/news/john-hancock-premium-dividend-fund-214400046.html?.tsrc=rss",
        "",
        known,
    )
    assert "FUND" not in hits

def test_extract_entry_tickers_keeps_explicit_fund_symbol():
    known = {"FUND"}
    hits = _extract_entry_tickers(
        "Acquirer announces NYSE: FUND merger update",
        "",
        "https://example.com/story",
        "",
        known,
    )
    assert hits.get("FUND") == ("exchange", 0.88)

def test_table_symbols_use_column_headers_and_their_own_row():
    known = {"DSM", "LEO", "GOF", "FUND"}
    html = """
    <table>
      <tr><th>Fund</th><th>Ticker</th></tr>
      <tr><th scope="row">Unlisted fund</th><td></td></tr>
      <tr><th scope="row">BNY Mellon Strategic Municipal Bond Fund</th><td>DSM</td></tr>
      <tr><td>BNY Mellon Strategic Municipals</td><td>LEO</td></tr>
    </table>
    """

    found = extract_table_symbols_from_html(html, known)
    assert {symbol: evidence.contexts for symbol, evidence in found.items()} == {
        "DSM": ["fund ticker bny mellon strategic municipal bond fund dsm"],
        "LEO": ["fund ticker bny mellon strategic municipals leo"],
    }
    assert found["LEO"].rows == [("BNY Mellon Strategic Municipals", "LEO")]

def test_is_businesswire_article_url_allows_expected_hosts():
    assert _is_businesswire_article_url("https://www.businesswire.com/news/home/abc")
    assert _is_businesswire_article_url("http://feed.businesswire.com/rss/home")
    assert _is_businesswire_article_url("https://businesswire.com/news/home/abc?x=1")
    assert not _is_businesswire_article_url("https://example.com/news/home/abc")
    assert not _is_businesswire_article_url("file:///tmp/businesswire.html")

def test_is_source_article_url_prnewswire():
    assert _is_source_article_url(
        "https://www.prnewswire.com/news-releases/abc-123.html", "prnewswire.com"
    )
    assert _is_source_article_url(
        "https://prnewswire.com/news-releases/abc-123.html", "prnewswire.com"
    )
    assert not _is_source_article_url(
        "https://evil.com/prnewswire.com", "prnewswire.com"
    )
    assert not _is_source_article_url("file:///tmp/prnewswire.html", "prnewswire.com")

def test_is_source_article_url_globenewswire():
    assert _is_source_article_url(
        "https://www.globenewswire.com/news-release/2026/01/abc", "globenewswire.com"
    )
    assert _is_source_article_url(
        "https://globenewswire.com/news-release/abc", "globenewswire.com"
    )
    assert not _is_source_article_url(
        "https://example.com/globenewswire", "globenewswire.com"
    )
