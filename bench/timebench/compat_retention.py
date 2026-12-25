"""Tables whose retention drops old partitions while a rollup keeps their history: for ``compat.py``.

The rows are placed around cuts that a retention makes, days away from any of them, so that what is dropped doesn't
depend on the time of day at which the check runs.
"""

from __future__ import annotations

import datetime as dt
import math
from collections import defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from timebench.compat_changes import Readings

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    Row = dict[str, Any]
    Bucket = tuple[float, str]

HOUR = 3600
DAY = 24 * HOUR
WEEK = 7 * DAY
ACROSS = 36 * HOUR
"""Buckets that can begin and end inside of a partition."""
DAYS = (-47, -46, -33, -29, -19, -15, -3, -2)
"""The days with rows, counted from a day on which a bucket of a week begins, and one of 36 hours: every 21st does."""
MEDIUM, SHORT = -31, -17
CUTS = {"long": -60, "medium": MEDIUM, "short": SHORT, "none": None}
"""The day up to which a retention drops partitions. Two of them halve a week that has rows on both sides."""


TODAY = int(dt.datetime.now(dt.timezone.utc).timestamp()) // DAY * DAY


def day(number: int) -> int:
    """The start of a day, counted as in ``DAYS``."""
    return TODAY // (3 * WEEK) * (3 * WEEK) + number * DAY


def retention(cut: str) -> str | None:
    """The setting for a cut."""
    first = CUTS[cut]
    return None if first is None else f"{(TODAY - day(first)) // DAY}d"


def reading(number: int, hour: int, device: str, temp: float, *, second: int = 0) -> Row:
    """A row."""
    return {"time": day(number) + hour * HOUR + second, "device": device, "temp": temp}


def readings(part: int) -> list[Row]:
    """The first append has rows on all days, the next ones on the newest and on one in a week that a cut halves.

    One device ends before the others.
    """
    if part == 0:
        rows = [reading(n, h, f"d{i}", 20 + h + i - n / 4) for n in DAYS for h in (1, 9, 17) for i in range(3)]
        return rows + [reading(n, 3, "d3", 40.0 + n) for n in DAYS if n < -20]
    return [reading(n, 3 + part, f"d{i}", 50.0 + part + i) for n in (-15, -2) for i in range(3)]


def from_the_halved_week(part: int) -> list[Row]:
    """The same without the days before the week that the medium retention halves: it drops nothing else."""
    return [row for row in readings(part) if row["time"] >= day(MEDIUM) // WEEK * WEEK]


def late(part: int) -> list[Row]:
    """A reading of one device on the last day that the medium retention drops."""
    return [reading(-33, 2 + part, "d0", 90.0 + part)]


def late_across(part: int) -> list[Row]:
    """The same, and more readings of the next afternoon than that day had: a bucket of 36 hours ends before them."""
    afternoon = [(h, i) for h in range(13, 18) for i in range(3)]
    return late(part) + [reading(-32, h, f"d{i}", 60.0 + part + h + i, second=part) for h, i in afternoon]


def unnoticed() -> list[Row]:
    """The buckets of 36 hours that late readings make in the order ``kept-shorter``, where they are the fourth append.

    They begin after what this version has a record of, and before the next cut. 0.7.0 dropped that time without a
    record. No reading was there, so the rollup has no other buckets of these devices then.
    """
    rows = buckets(late_across(3), ACROSS).values()
    return [row for row in rows if day(-32) <= row["day"] < day(SHORT)]


def backfill(part: int) -> list[Row]:
    """A reading on each of the days that the medium retention drops."""
    return [reading(n, 2 + part, "d1", 80.0 + part) for n in DAYS if n < MEDIUM]


def deleted(width: int) -> Readings:
    """The readings of a device that another program deletes: on the oldest four days, or in the week that a cut halves.

    A week that is halved before that can't be put right: the rows that are left don't make the bucket.
    """
    first, end = (-21, -14) if width == WEEK else (-47, -28)
    return Readings(day(first), day(end), "d1")


def buckets(rows: Iterable[Row], width: int) -> dict[Bucket, Row]:
    """What a rollup with buckets of ``width`` seconds has of these rows."""
    groups: dict[Bucket, list[float]] = defaultdict(list)
    for row in rows:
        groups[row["time"] // width * width, row["device"]].append(row["temp"])
    return {
        (start, device): {
            "day": start,
            "device": device,
            "n": len(temps),
            "total": sum(temps),
            "low": min(temps),
            "high": max(temps),
        }
        for (start, device), temps in groups.items()
    }


@dataclass
class History:
    """What a rollup must hold whose table drops old partitions."""

    width: int
    """Seconds of a bucket."""
    buckets: dict[Bucket, Row] = field(default_factory=dict)
    dropped: float = -math.inf
    """Up to when partitions were dropped: a bucket that begins before that stays as it is."""
    replaced: dict[Bucket, Row | None] = field(default_factory=dict)
    """Buckets of that time in which nothing is left to keep: the last release has replaced them, or none of their rows
    was dropped. What the rows in the table make of them is right as well: that is here."""

    def maintain(self, rows: list[Row], cut: str) -> list[Row]:
        """Refreshes the rollup, then drops the partitions before a cut; returns the rows that stay."""
        now = buckets(rows, self.width)
        history = {key: row for key, row in self.buckets.items() if key[0] < self.dropped}
        self.buckets = history | {key: row for key, row in now.items() if key[0] >= self.dropped}
        self.replaced = {key: now.get(key) for key in self.replaced}
        first = CUTS[cut]
        if first is None:
            return rows
        kept, gone = split(rows, lambda row: row["time"] >= day(first))
        self.dropped = max([self.dropped, *(row["time"] // DAY * DAY + DAY for row in gone)])
        return kept

    def go_on(self, found: dict[Bucket, Row], rows: list[Row], *, damaged: bool) -> None:
        """Goes on with what the rollup has, after a release that is known to replace buckets, or this version."""
        if damaged:
            now = buckets(rows, self.width)
            left = (key for key, row in found.items() if row == now.get(key) or row != self.buckets.get(key))
            self.replaced |= {key: None for key in left if key[0] < self.dropped}
            # What no refresh saw before it was dropped is in neither table: nothing says that there was something.
            ends = [start + self.width for start, _ in found if start < self.dropped]
            self.dropped = min(self.dropped, max(ends, default=-math.inf))
        self.buckets = found


def split(rows: Iterable[Row], keep: Callable[[Row], bool]) -> tuple[list[Row], list[Row]]:
    """The rows for which something is so, and the others."""
    both: tuple[list[Row], list[Row]] = ([], [])
    for row in rows:
        both[not keep(row)].append(row)
    return both
