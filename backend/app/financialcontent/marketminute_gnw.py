"""Read a GlobeNewswire or ACCESS Newswire release from its MarketMinute page."""

from urllib.parse import urlsplit

from lxml import html

from app.financialcontent import globenewswire as gnw, marketminute
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.structured_body import MAX_ARCHIVE_BYTES, text_of
from app.reader_archive import precise_date


def read_article(content, item, route, wire):
    url, title = item["url"], item["title"]
    if marketminute.article_url(url, route) != url or len(content) > MAX_ARCHIVE_BYTES:
        raise InvalidArticle("Unexpected MarketMinute article")
    root = html.fromstring(content, parser=html.HTMLParser(encoding="utf-8"))
    articles = root.xpath("//main//article[not(ancestor::article)]")
    scopes = (
        articles[0].xpath("ancestor::*[@itemtype='https://schema.org/NewsArticle'][1]") if len(articles) == 1 else []
    )
    if len(scopes) != 1:
        raise InvalidArticle("Missing or ambiguous MarketMinute release body")
    body, scope = articles[0], scopes[0]
    headings = scope.xpath(".//h1[@itemprop='headline']")
    provider = urlsplit(marketminute.LISTINGS[route]).path
    wires = scope.xpath(".//a[@href=$provider and not(ancestor::article)]", provider=provider)
    if (
        len(headings) != 1
        or gnw.normalized(text_of(headings[0])) != gnw.normalized(title)
        or not any(gnw.normalized(text_of(w)) == wire for w in wires)
    ):
        raise InvalidArticle("MarketMinute headline or wire attribution differs")
    metadata = gnw.article_metadata(root, url)
    dates = scope.xpath(".//*[@itemprop='datePublished']/@content")
    if len(dates) != 1 or gnw.normalized(metadata.get("headline")) != gnw.normalized(title):
        raise InvalidArticle("Missing or ambiguous MarketMinute release metadata")
    published = precise_date(dates[0])
    if not published or precise_date(metadata.get("datePublished")) != published:
        raise InvalidArticle("MarketMinute publication timestamps disagree")
    gnw.clean_body(body)
    return published, body


def prepare(content, item, context):
    published, body = read_article(content, item, marketminute.GNW_ROUTE, "globenewswire")
    return gnw.prepare_body(body, item, published, item.get("issuer") or "", marketminute.GNW_LISTING, context)
