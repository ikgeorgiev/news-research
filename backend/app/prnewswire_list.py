"""PR Newswire's list of all releases, read in place of a feed.

The site keeps feeds and list pages for up to 10 minutes, one copy per address. With a
"Jump to" day in the future the list shows the newest releases at any hour, so every
look can use an hour that was not asked for lately and gets a page made at that moment.
"""
from __future__ import annotations

from bisect import bisect
from datetime import datetime, timedelta, timezone
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

from dateutil.parser import ParserError, parse
from lxml import html

LISTING = "https://www.prnewswire.com/news-releases/news-releases-list/"
NEW_YORK = ZoneInfo("America/New_York")
# Seconds after each whole minute. Four of five releases are there within 10 seconds of
# their minute, the others within that minute.
LOOKS = (6, 14, 26, 44)
_PAGES = [(size, hour) for size in (100, 75) for hour in range(24)]


def fresh_address(now: datetime) -> str:
    """Each look has its own address for 12 minutes. It follows from the clock, so a restart repeats none."""
    minute, second = divmod(int(now.timestamp()) + 2, 60)  # A look may start a moment early.
    size, hour = _PAGES[(minute * len(LOOKS) + bisect(LOOKS, second) - 1) % len(_PAGES)]
    day = now + timedelta(days=2)
    return f"{LISTING}?page=1&pagesize={size}&month={day:%m}&day={day:%d}&year={day:%Y}&hour={hour:02d}"


def _published(stamp: str, now: datetime) -> datetime | None:
    """Releases of the current day show only "16:05 ET", older ones also their date."""
    today = now.astimezone(NEW_YORK).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    try:
        published = parse(stamp.strip().removesuffix("ET"), default=today).replace(tzinfo=NEW_YORK)
    except (ParserError, OverflowError):
        return None
    if published > now + timedelta(minutes=5):
        published -= timedelta(days=1)  # The page was made just before midnight.
    return published.astimezone(timezone.utc)


def read_entries(content: bytes, now: datetime) -> list[dict[str, str]]:
    """The releases as feed entries, with the address that the feeds use as their ID."""
    page = html.fromstring(content, parser=html.HTMLParser(encoding="utf-8"))
    entries = []
    for card in page.xpath("//div[contains(concat(' ', @class, ' '), ' newsCards ')]"):
        links = card.xpath(".//a[starts-with(@href, '/news-releases/')][.//h3/small]")
        if not links:
            continue
        stamp = links[0].xpath(".//h3/small")[0].text_content()
        published = _published(stamp, now)
        if published is None:
            continue
        url = urljoin(LISTING, links[0].get("href"))
        entries.append({
            "id": url,
            "link": url,
            "title": links[0].xpath(".//h3")[0].text_content().replace(stamp, "", 1).strip(),
            "summary": " ".join(p.text_content().strip() for p in links[0].xpath(".//p")),
            "published": published.isoformat(),
            "language": card.get("lang", ""),
        })
    if not entries:
        raise ValueError("Unusable PR Newswire list")
    return entries
