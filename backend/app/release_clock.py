"""The seconds after each whole minute at which news is asked for.

Wires publish on whole minutes: all 460 fund releases saved in 120 days did. A look a
few seconds later finds a release at once, with far fewer requests than asking all the time.
"""
from __future__ import annotations

from collections.abc import Iterable


def next_look(now: float, seconds: Iterable[float]) -> float:
    """The first of these seconds after a whole minute that is not before `now`, in Unix time."""
    minute = now // 60 * 60
    looks = [start + second for second in seconds for start in (minute, minute + 60)]
    return min(look for look in looks if look >= now)
