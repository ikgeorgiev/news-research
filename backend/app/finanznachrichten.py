"""FinanzNachrichten.de lists ACCESS Newswire's releases minutes before the sites that have their text.

It collects this wire at minutes 2, 14, 26, 38 and 50 of each hour. Funds publish on the hour or a
minute before it. A look at minute 3 finds those releases up to seven minutes earlier, while for all
others the copy sites are as fast. The site lets others show its headlines with a link to its own
page, and wants 10 minutes between two requests. So only headline, link and time are kept.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import re

import feedparser

CODE = "finanznachrichten"
NAME = "FinanzNachrichten"
BASE = "https://www.finanznachrichten.de"
ACCESS_NEWSWIRE = BASE + "/rss-nachrichten-medien-access-newswire"
MINUTES, SECONDS = (3,), (10,)
PAUSE = timedelta(minutes=10)
# Some headlines follow the company's name: "Example Fund | EXF: Example Fund Declares Distribution".
_COMPANY = re.compile(r"^(\w+)\b[^:]*: (?=\1\b)", re.IGNORECASE)


def read_entries(content: bytes, _now: datetime) -> list[dict[str, str]]:
    entries = [
        {"id": item.link, "link": item.link, "title": _COMPANY.sub("", item.title), "published": item.published}
        for item in feedparser.parse(content).entries
        if item.get("link", "").startswith(BASE + "/nachrichten-") and item.get("title") and item.get("published")
    ]
    if not entries:
        raise ValueError("Unusable FinanzNachrichten feed")
    return entries
