"""Confirm syndicated GlobeNewswire releases against the original publisher."""

from datetime import timedelta
from difflib import SequenceMatcher
from html import unescape
import json
import re
import unicodedata
from urllib.parse import urlsplit

from lxml import html
from sqlalchemy import select

from app.financialcontent.delivery import IdentityConflict
from app.financialcontent.financialcontent_adapter import InvalidArticle
from app.financialcontent.structured_body import DROP, document_text, text_of
from app.models import RawFeedItem, Source
from app.reader_archive import build_publisher_document, precise_date
from app.release_matching import release_identity
from app.source_page_cache import fetch_source_page_html
from app.sources import PAGE_FETCH_CONFIGS
from app.ticker_extraction import extract_source_html_tickers
from app.ticker_scoring import verified_ticker_hits
from app.utils import clean_summary_text


def normalized(value):
    return " ".join(unicodedata.normalize("NFKC", unescape(value)).casefold().split()) if isinstance(value, str) else ""


def tokens(value):
    return re.findall(r"[^\W_]+", normalized(value))


def original_url(value):
    if not value:
        return None
    try:
        parts = urlsplit(value)
    except ValueError:
        return None
    if (
        parts.scheme not in {"https", "http"}
        or parts.netloc.lower() not in {"www.globenewswire.com", "globenewswire.com"}
        or parts.query
        or parts.fragment
        or not re.fullmatch(
            r"/(?:[a-z]{2}(?:-[a-z]{2})?/)?news-release/\d{4}/\d{2}/\d{2}/\d+/\d+/en(?:/[^/]+)?/?",
            parts.path,
            re.I,
        )
    ):
        return None
    return "https://www.globenewswire.com" + parts.path


def article_metadata(root, url):
    documents = []
    for raw in root.xpath('//script[@type="application/ld+json"]/text()'):
        try:
            data = json.loads(raw)
        except ValueError:
            continue
        if (
            isinstance(data, dict)
            and data.get("@type") == "NewsArticle"
            and isinstance(page := data.get("mainEntityOfPage"), dict)
            and page.get("@id") == url
        ):
            documents.append(data)
    if len(documents) != 1:
        raise InvalidArticle("Missing or ambiguous GlobeNewswire release metadata")
    return documents[0]


def clean_body(body):
    for node in list(body.iterdescendants()):
        if node.tag in DROP:
            node.drop_tree()


def prepare_body(body, item, published, issuer, listing_url, context):
    text = text_of(body)
    if len(tokens(text)) < 20:
        raise InvalidArticle("GlobeNewswire body is missing or too short")
    # A link in release text may cite another story. An official article is
    # confirmed below against its own canonical URL, headline, time and lead.
    links = {
        u
        for href in body.xpath(".//a/@href")
        if (u := original_url(href)) and "/news-release/" + published.strftime("%Y/%m/%d/") in u.lower()
    }
    entry = {
        "title": item["title"],
        "link": item["url"],
        "published": published.isoformat(),
        "language": "en",
        "_gnw_evidence": {
            "issuer": issuer,
            "excerpt": item.get("excerpt") or "",
            "lead": " ".join(tokens(text)[:240]),
            "linked_originals": sorted(links)[:2],
        },
    }
    hits = extract_source_html_tickers(
        entry["title"],
        "",
        item["url"],
        listing_url,
        context.known_symbols,
        html.tostring(body, encoding="unicode"),
        PAGE_FETCH_CONFIGS["globenewswire"],
        symbol_keywords=context.symbol_keywords,
    )
    entry["_page_ticker_hits"] = verified_ticker_hits("globenewswire", hits)
    return entry


def independent_evidence(entry, contributors, summary):
    evidence = entry["_gnw_evidence"]
    issuer = tokens(evidence["issuer"])
    if (
        len(set(tokens(entry["title"]))) >= 4
        and len("".join(issuer)) >= 4
        and "globenewswire" not in issuer
        and any(tokens(name) == issuer for name in contributors if isinstance(name, str))
    ):
        return "issuer"
    official = tokens(clean_summary_text(summary))[:200]
    title = tokens(entry["title"])
    if title and official[: len(title)] == title:
        official = official[len(title) :]
    if len(official) >= 10 and len(set(official)) >= 8 and official != title:
        for text in (evidence["excerpt"], evidence["lead"]):
            seq = tokens(text)[:300]
            i, _, size = SequenceMatcher(None, official, seq, autojunk=False).find_longest_match()
            segment = " ".join(official[i : i + size])
            if (
                size >= min(16, len(official))
                and len(set(official[i : i + size])) >= 8
                and segment not in " ".join(title)
            ):
                return "RSS excerpt"
    return None


def confirmed_entry(entry, url, method):
    identity = release_identity(url)
    result = {k: v for k, v in entry.items() if k != "_gnw_evidence"}
    result.update(id=f"gnw:{identity[1]}:en", source={"title": "GlobeNewswire", "href": url}, _gnw_confirmation=method)
    if reader := result.pop("_reader_draft", None):
        result["_reader_document"] = dict(reader, wire_key=result["id"], original_url=url)
    return result


def matching_body_leads(first, second, title):
    a, b = tokens(first)[:240], tokens(second)[:240]
    i, _, size = SequenceMatcher(None, a, b, autojunk=False).find_longest_match()
    return size >= 36 and len(set(a[i : i + size])) >= 14 and " ".join(a[i : i + size]) not in " ".join(tokens(title))


def resolve(entry, factory):
    published = precise_date(entry["published"])
    minute = published.replace(second=0, microsecond=0)
    matches = {}
    with factory() as db:
        rows = db.execute(
            select(RawFeedItem.raw_title, RawFeedItem.raw_link, RawFeedItem.raw_payload_json)
            .join(Source, Source.id == RawFeedItem.source_id)
            .where(
                Source.code == "globenewswire",
                RawFeedItem.raw_pub_date >= minute,
                RawFeedItem.raw_pub_date < minute + timedelta(minutes=1),
            )
        )
        for title, link, payload in rows:
            url = original_url(link)
            if not url or normalized(title) != normalized(entry["title"]):
                continue
            info = payload or {}
            ident = release_identity(url)
            method = independent_evidence(entry, info.get("gnw_contributors") or [], info.get("summary"))
            if ident not in matches or method:
                matches[ident] = (url, method)
    if len(matches) > 1:
        raise IdentityConflict("Several official GlobeNewswire releases have this title and publication minute")
    if matches:
        url, method = next(iter(matches.values()))
        if method:
            return confirmed_entry(entry, url, method)
    else:
        links = entry["_gnw_evidence"]["linked_originals"]
        if len(links) != 1:
            return None
        url = links[0]
    # Uses the application's existing page access controls and cache.
    source = fetch_source_page_html(url, 4, PAGE_FETCH_CONFIGS["globenewswire"])
    if source:
        try:
            doc = build_publisher_document(
                source,
                source_code="globenewswire",
                page_url=url,
                article_url=url,
                title=entry["title"],
                published_at=entry["published"],
            )
        except ValueError:
            return None
        if matching_body_leads(entry["_gnw_evidence"]["lead"], document_text(doc["blocks"]), entry["title"]):
            return confirmed_entry(entry, url, "publisher article")
    return None
