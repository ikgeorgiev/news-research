"""Read ACCESS Newswire releases from their copies on FinancialContent and MarketMinute.

ACCESS Newswire turns automatic readers away, so its own pages are never requested. Every
copy ends with "View the original press release on ACCESS Newswire". That link identifies
the release.
"""

from lxml import html

from app.financialcontent import financialcontent_gnw, marketminute, marketminute_gnw
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.listings import ACN_LISTING, ACN_ROUTE
from app.financialcontent.structured_body import build_document_from_element, text_of
from app.release_matching import release_identity
from app.sources import SourcePageConfig
from app.ticker_extraction import extract_source_html_tickers
from app.utils import canonicalize_url

# Used on copies only. PAGE_FETCH_CONFIGS leaves this wire out, because it lists pages to request.
PAGE = SourcePageConfig("accessnewswire", "accessnewswire.com", "acn_table")


def take_original(body):
    """Return the release number and address of the original, and take the line that names it out of the text."""
    originals = set()
    for link in body.xpath(".//a[@href]"):
        previous, parent = link.getprevious(), link.getparent()
        before = ((previous.tail if previous is not None else parent.text) or "").rstrip()
        after = (link.tail or "").lstrip()
        if not before.endswith("View the original") or not after.startswith("on ACCESS Newswire"):
            continue
        originals.add(link.get("href"))
        if previous is not None:
            previous.tail = before.removesuffix("View the original")
        else:
            parent.text = before.removesuffix("View the original")
        link.tail = after.removeprefix("on ACCESS Newswire")
        link.drop_tree()
    identities = {release_identity(original) for original in originals}
    identity = identities.pop() if len(identities) == 1 else None
    if identity is None or identity[0] != "accessnewswire" or identity[2] != "en":
        raise InvalidArticle("Missing or ambiguous ACCESS Newswire original")
    return identity[1], canonicalize_url(originals.pop())


def prepare(content, item, context):
    if item["route"] == ACN_ROUTE:
        listing = ACN_LISTING
        published, body, _ = financialcontent_gnw.read_article(content, item, listing)
    else:
        listing = marketminute.ACN_LISTING
        published, body = marketminute_gnw.read_article(content, item, marketminute.ACN_ROUTE, "access newswire")
    number, original = take_original(body)
    entry = {
        "id": f"acn:{number}:en",
        "link": item["url"],
        "title": item["title"],
        "published": published.isoformat(),
        "language": "en",
        "source": {"title": "ACCESS Newswire", "href": original},
        "_page_ticker_hits": extract_source_html_tickers(
            item["title"],
            "",
            item["url"],
            listing,
            context.known_symbols,
            html.tostring(body, encoding="unicode"),
            PAGE,
            symbol_keywords=context.symbol_keywords,
        ),
    }
    if entry["_page_ticker_hits"]:
        if item["route"] == ACN_ROUTE:
            entry["summary"] = text_of(body)
        try:
            entry["_reader_document"] = build_document_from_element(content, body, entry)
        except ValueError as exc:
            # A layout we cannot reproduce must not suppress a verified headline.
            entry["_reader_error"] = str(exc)
    return entry
