"""FinancialContent's public listing and release pages for GlobeNewswire and ACCESS Newswire."""

from datetime import datetime
import re
from urllib.parse import parse_qs, urljoin, urlsplit
from zoneinfo import ZoneInfo

from lxml import html

from app.financialcontent import globenewswire as gnw
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.listings import ACN_LISTING, BASE, GNW_LISTING as LISTING
from app.financialcontent.structured_body import MAX_ARCHIVE_BYTES, build_reader_document, text_of
from app.reader_archive import precise_date


# Each wire's listing, with the name its links show.
WIRES = {LISTING: "globenewswire", ACN_LISTING: "access newswire"}


def article_url(href, listing=LISTING):
    url = urljoin(listing, href)
    provider = listing.rsplit("/", 1)[1]
    if re.fullmatch(re.escape(BASE) + rf"/article/{provider}-\d{{4}}-\d{{1,2}}-\d{{1,2}}-[\w%-]+", url):
        return url
    return None


def parse_index(content, listing=LISTING):
    root = html.fromstring(content, parser=html.HTMLParser(encoding="utf-8"))
    items = {}
    for widget in root.find_class("newsrpm-headlines1"):
        for card in widget.find_class("headline"):
            anchors = [a for title in card.find_class("title") for a in title.xpath("./a[@href]")]
            wires = [a for provider in card.find_class("provider") for a in provider.xpath("./a[@href]")]
            if len(anchors) != 1 or len(wires) != 1 or not wire_link(wires[0], listing):
                continue
            url, title = article_url(anchors[0].get("href"), listing), text_of(anchors[0])
            if not url or not title:
                continue
            symbols = set()
            for anchor in (a for group in card.find_class("related-tickers") for a in group.xpath(".//a[@href]")):
                quote = urlsplit(urljoin(listing, anchor.get("href")))
                if quote._replace(query="", fragment="").geturl() != BASE + "/quote":
                    continue
                symbol = text_of(anchor).upper()
                values = parse_qs(quote.query).get("Symbol", [])
                # The query carries an internal security ID. The ticker is the visible link text.
                if (
                    re.fullmatch(r"[A-Z][A-Z0-9.-]{0,11}", symbol)
                    and len(values) == 1
                    and re.fullmatch(r"\d+:\d+", values[0])
                ):
                    symbols.add(symbol)
            items[url] = {"url": url, "title": title, "quote_symbols": sorted(symbols)}
    if not items:
        raise InvalidArticle("FinancialContent listing has no recognized headlines")
    return list(items.values())


def wire_link(anchor, listing):
    return urljoin(listing, anchor.get("href", "")) == listing and gnw.normalized(text_of(anchor)) == WIRES[listing]


def metadata_headline_matches(headline, expected):
    if gnw.normalized(headline) == expected:
        return True
    # Some metadata contains UTF-8 bytes interpreted as Latin-1. The visible
    # heading must independently match the listing before accepting a repair.
    try:
        return gnw.normalized(headline.encode("latin-1").decode("utf-8")) == expected
    except (AttributeError, UnicodeError):
        return False


def timestamp_matches(node, published):
    if node.get("content"):
        return precise_date(node.get("content")) == published
    local = published.astimezone(ZoneInfo("America/New_York"))
    try:
        label, zone = text_of(node).rsplit(" ", 1)
        # The site adds AM or PM to a 24-hour clock, as in "20:30 PM".
        minute = datetime.strptime(label, "%B %d, %Y at %H:%M %p")
    except ValueError:
        return False
    return zone == local.tzname() and minute == local.replace(tzinfo=None, second=0, microsecond=0)


def read_article(content, item, listing=LISTING):
    url = item["url"]
    if article_url(url, listing) != url or len(content) > MAX_ARCHIVE_BYTES:
        raise InvalidArticle("Unexpected FinancialContent article")
    root = html.fromstring(content, parser=html.HTMLParser(encoding="utf-8"))
    metadata = gnw.article_metadata(root, url)
    bodies = root.xpath('//*[@itemprop="articleBody"]')
    if len(bodies) != 1 or len(scopes := bodies[0].xpath("ancestor::article[1]")) != 1:
        raise InvalidArticle("Missing or ambiguous FinancialContent release body")

    def outside_body(prop):
        return scopes[0].xpath('.//*[@itemprop=$prop and not(ancestor::*[@itemprop="articleBody"])]', prop=prop)

    headings = [h for h in outside_body("name") if h.tag == "h1"]
    expected = gnw.normalized(item["title"])
    if (
        not expected
        or len(headings) != 1
        or gnw.normalized(text_of(headings[0])) != expected
        or not metadata_headline_matches(metadata.get("headline"), expected)
    ):
        raise InvalidArticle("FinancialContent release headline differs from listing")
    wires = outside_body("publisher")
    if len(wires) != 1 or wires[0].tag != "a" or not wire_link(wires[0], listing):
        raise InvalidArticle("FinancialContent release has no unique wire attribution")
    published = precise_date(metadata.get("datePublished"))
    dates = outside_body("datePublished")
    if not published or len(dates) != 1 or not timestamp_matches(dates[0], published):
        raise InvalidArticle("FinancialContent publication timestamps disagree")
    authors = outside_body("author")
    issuer = text_of(authors[0]) if len(authors) == 1 else ""
    gnw.clean_body(bodies[0])
    return published, bodies[0], issuer


def prepare(content, item, context):
    published, body, issuer = read_article(content, item)
    entry = gnw.prepare_body(body, item, published, issuer, LISTING, context)
    if entry["_page_ticker_hits"]:
        entry["summary"] = text_of(body)
        try:
            entry["_reader_draft"] = build_reader_document(content, dict(entry, id=None, source={"href": None}))
        except ValueError as exc:
            entry["_reader_error"] = str(exc)
    return entry
