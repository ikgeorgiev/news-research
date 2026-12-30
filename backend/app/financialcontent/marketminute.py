"""Published MarketMinute listings and Business Wire release metadata."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import re
from urllib.parse import unquote, urljoin, urlsplit

from lxml import html

from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.structured_body import build_document_from_element
from app.release_matching import WireIdentity, businesswire_original_url, release_identity
from app.sources import MARKETMINUTE_BASE, PAGE_FETCH_CONFIGS
from app.ticker_extraction import extract_source_html_tickers

LISTING = MARKETMINUTE_BASE + "/article/provider/bizwire"
ROUTE = "marketminute-bw-index"
GNW_ROUTE = "marketminute-gnw-index"
GNW_LISTING = MARKETMINUTE_BASE + "/article/provider/gnwcq"
ACN_ROUTE = "marketminute-acn-index"
ACN_LISTING = MARKETMINUTE_BASE + "/article/provider/accwirecq"
LISTINGS = {ROUTE: LISTING, GNW_ROUTE: GNW_LISTING, ACN_ROUTE: ACN_LISTING}


def article_url(href: str, route: str = ROUTE) -> str | None:
    url = urljoin(MARKETMINUTE_BASE, href)
    parts = urlsplit(url)
    prefix = LISTINGS.get(route, "").rpartition("/")[2]
    if (
        prefix
        and parts.scheme == "https"
        and parts.netloc == urlsplit(MARKETMINUTE_BASE).netloc
        and not parts.query
        and not parts.fragment
        and re.fullmatch(rf"/article/{prefix}-\d{{4}}-\d{{1,2}}-\d{{1,2}}-[\w%-]+", parts.path)
    ):
        return url
    return None


def parse_index(content: bytes, route: str = ROUTE) -> list[dict]:
    root = html.fromstring(content, parser=html.HTMLParser(encoding="utf-8"))
    headlines = {}
    for anchor in root.xpath("//main//a[@href]"):
        url = article_url(anchor.get("href"), route)
        title = " ".join(anchor.text_content().split())
        if url and title:
            card = anchor.getparent()
            links = card.xpath(".//a[starts-with(@href, '/quote/')]/@href")
            symbols = {unquote(link).rsplit(":", 1)[-1].upper() for link in links}
            row = {"url": url, "title": title, "quote_symbols": sorted(symbols)}
            if route != ROUTE:
                # Use only metadata inside this headline's card.
                card_links = card.xpath(".//a[@href]/@href")
                story_links = [href for href in card_links if article_url(href, route)]
                has_wire = any(urljoin(MARKETMINUTE_BASE, href) == LISTINGS[route] for href in card_links)
                if len(story_links) != 1 or not has_wire:
                    continue
                issuers = card.xpath(".//a[starts-with(@href, '/article/publisher/')]")
                summaries = card.xpath("./div[contains(@class,'_summary')]")
                row["issuer"] = " ".join(issuers[0].text_content().split())[:400] if len(issuers) == 1 else ""
                row["excerpt"] = " ".join(summaries[0].text_content().split())[:3000] if len(summaries) == 1 else ""
            headlines[url] = row
    if not headlines:
        raise InvalidArticle("MarketMinute listing has no recognized release links")
    return list(headlines.values())


@dataclass(frozen=True)
class Release:
    headline: str | None
    wire: WireIdentity | None
    published: datetime | None
    ticker_hits: dict[str, tuple[str, float]]
    article: html.HtmlElement = field(repr=False, compare=False)


def read_release(content: bytes, url: str, title: str, context) -> Release:
    # The site cuts the last ">" off a release ("</div</article>"). HTML parsers
    # disagree on that, and some then read the rest of the page as the release.
    repaired = re.sub(rb"</(\w+)(?=<)", rb"</\1>", content)
    root = html.fromstring(repaired, parser=html.HTMLParser(encoding="utf-8"))
    articles = root.xpath("//main//article[not(ancestor::article)]")
    if len(articles) != 1:
        raise InvalidArticle("MarketMinute article markup is unrecognized")
    article = articles[0]
    original_links = article.xpath(
        ".//*[@id='mmgallerylink']//a/@href | .//p[contains(., 'View source version on businesswire.com')]//a/@href"
    )
    ids = {identity for link in original_links if (identity := release_identity(link))}
    wire = next(iter(ids)) if len(ids) == 1 else None
    if wire and (wire[0] != "businesswire" or wire[2] != "en"):
        wire = None
    scope = article.xpath("ancestor::*[@itemtype='https://schema.org/NewsArticle'][1]")
    headings = scope[0].xpath(".//h1[@itemprop='headline']") if scope else []
    headline = " ".join(headings[0].text_content().split()) if len(headings) == 1 else None
    dates = set((scope[0] if scope else root).xpath(".//*[@itemprop='datePublished']/@content"))
    try:
        published = datetime.fromisoformat(dates.pop()) if len(dates) == 1 else None
    except ValueError:
        published = None
    hits = extract_source_html_tickers(
        title,
        "",
        url,
        LISTING,
        context.known_symbols,
        html.tostring(article, encoding="unicode"),
        PAGE_FETCH_CONFIGS["businesswire"],
        symbol_keywords=context.symbol_keywords,
    )
    return Release(headline, wire, published if published and published.tzinfo else None, hits, article)


def parse_entry(content: bytes, url: str, title: str, context, *, include_reader=False) -> dict:
    release = read_release(content, url, title, context)
    if (
        release.headline != title
        or not release.wire
        or not re.fullmatch(r"[0-9]{12,20}", release.wire[1])
        or not release.published
    ):
        raise InvalidArticle("Missing or conflicting MarketMinute headline, publication time or wire identity")
    wire_id = release.wire[1]
    entry = {
        "id": f"bw:{wire_id}:en",
        "link": url,
        "title": title,
        "published": release.published.isoformat(),
        "language": "en",
        "source": {"title": "Business Wire", "href": businesswire_original_url(release.wire)},
        "_page_ticker_hits": release.ticker_hits,
    }
    if include_reader and release.ticker_hits:
        try:
            entry["_reader_document"] = _reader_document(content, release.article, entry)
        except ValueError as exc:
            # A layout we cannot reproduce must not suppress a verified headline.
            entry["_reader_error"] = str(exc)
    return entry


def _reader_document(content, article, entry):
    # The release is the innermost article around the link to its original. The
    # contacts below that link sit in an article of their own. Any other article
    # belongs to the site.
    contacts = "contains(concat(' ', normalize-space(@class), ' '), ' contacts ')"
    wire = release_identity(entry["source"]["href"])
    links = article.xpath(".//*[@id='mmgallerylink'] | .//p[contains(., 'View source version on businesswire.com')]")
    bodies = {
        node.xpath("ancestor::article[1]")[0]
        for node in links
        if any(release_identity(href) == wire for href in node.xpath(".//a/@href"))
    }
    if len(bodies) != 1:
        raise ValueError("Original link is missing from the release body, or in several")
    body = bodies.pop()
    if body.xpath(f".//article[not(ancestor::*[{contacts}])]"):
        raise ValueError("Ambiguous MarketMinute body")
    for node in body.xpath(".//nav | .//aside | .//footer | .//header") + links:
        if node.getparent() is not None:
            node.drop_tree()
    doc = build_document_from_element(content, body, entry)
    doc.update(body_kind="republisher_body", identity_validation="wire_id_title_date")
    return doc
