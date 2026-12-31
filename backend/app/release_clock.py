"""The times at which news is asked for: seconds after a whole minute, for some feeds only in certain minutes.

Wires publish on whole minutes: all 460 fund releases saved in 120 days did. A look a
few seconds later finds a release at once, with far fewer requests than asking all the time.
"""
from __future__ import annotations

from collections.abc import Iterable


def next_look(now: float, seconds: Iterable[float], minutes: tuple[int, ...] = ()) -> float:
    """The first of these seconds after a whole minute that is not before `now`, in Unix time.

    With `minutes` it is one of these minutes of an hour.
    """
    span = 3600 if minutes else 60
    start = now // span * span
    looks = [
        begin + minute * 60 + second
        for second in seconds for minute in minutes or (0,) for begin in (start, start + span)
    ]
    return min(look for look in looks if look >= now)
