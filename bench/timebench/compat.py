"""This Timelake and the last release on the same tables: each reads, appends to, and maintains what the other wrote.

A case is a kind of table (``KINDS``), what its head holds (``HEADS``), and who does what in which order (``ORDERS``).
At every ``check``, one of the two answers questions about the table, and the answers must be those worked out here from
the rows, or for rollups those of the same query of the table itself. The TypeScript client of the same version answers
some of them too.

This is a check from outside, with the package as it is installed or another build of it (``--engine``), and the release
from PyPI and npm. Without a release, the installed package stands in for it, which only tests the check itself.
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from functools import partial
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any

from timebench import BENCH, DATA, compat_changes, compat_retention, meta
from timebench.compat_changes import SEQUENCE, Change, Columns, Readings
from timebench.compat_retention import History
from timebench.process import CheckError, Process, UnfinishedError, python, side_by_side
from timebench.s3_memory import BUCKET, Bucket, Gate, Server

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence

    Row = dict[str, Any]

LAKE = f"{BUCKET}/lake"
TABLE, FOLDER = "iot.r", "lake/iot/r"
"""The table, and where it is in the bucket."""
ROLLUP, ROLLUP_FOLDER = "iot.r_daily", "lake/iot/r_daily"
START = 1_769_731_200
"""2026-01-30 00:00 UTC: the first rows cross into another month."""
HOUR = 3600
DAY = 24 * HOUR
YEAR = 365 * DAY
STEP = 2 * HOUR
DEVICES = ("d0", "d1", "d2")
OUT_OF_USE = "Drop the rollup and create it again"
"""What this version says when it maintains a table with a rollup that it can't refresh: another program has changed the
columns, or has rewritten the rollup after a drop that nothing records. It doesn't answer from the rollup then. It does
the rest of the maintenance, but drops no partitions if the rollup keeps their history."""
INGESTED = "_ingest_ts"
"""The column in which Timelake notes when a row was written: the newer of two rows with the same key stays."""
RETENTION_DAYS = 7300
LONG_AGO = START - 9000 * DAY
"""Past the retention, for as long as this check will be run."""
QUIET = {"timelake.auto-maintain": "false", "timelake.compact-min-files": "2", "timelake.version-check-interval": "0s"}
"""Maintenance only when a case says so, and then of any two files. A lake looks for a newer version at every query."""
EXPIRING = {"timelake.max-snapshots": "3", "timelake.min-snapshots": "1", "write.metadata.previous-versions-max": "2"}


def readings(part: int, **values: Callable[[int, int], Any]) -> list[Row]:
    """A reading every two hours of every device, the last third at the times where the next part begins.

    ``values`` are further columns, from the number of the step and that of the device.
    """
    return [
        {"time": START + s * STEP, "device": d, "temp": 20 + s % 16 / 4 + i + part}
        | {name: value(s, i) for name, value in values.items()}
        for s in range(4 * part, 4 * part + 6)
        for i, d in enumerate(DEVICES)
    ]


def with_nan(part: int) -> list[Row]:
    """Some temperatures are NaN; another float column has none."""
    rows = readings(part, level=lambda s, i: float(s + i))
    return [row | {"temp": math.nan} if n % 5 == 0 else row for n, row in enumerate(rows)]


def nested(part: int) -> list[Row]:
    """A struct with a float that is sometimes NaN, and a list."""
    return readings(
        part,
        point=lambda s, i: {"x": math.nan if (s + i) % 5 == 0 else float(s), "label": f"p{i}"},
        samples=lambda s, i: [float(s)] * i,
    )


def types(part: int) -> list[Row]:
    """The other column types, with nulls."""
    return readings(
        part,
        small=lambda s, i: None if s % 3 == 0 else s / 2 + i,
        count=lambda s, i: s * 10 + i,
        on=lambda s, _: s % 2 == 0,
        note=lambda s, i: None if i == 1 else f"note {s}",
    )


def one_series(part: int) -> list[Row]:
    """The readings of one device."""
    return [row for row in readings(part) if row["device"] == "d0"]


def with_old(part: int) -> list[Row]:
    """The first part has a reading past the retention."""
    old = {"time": LONG_AGO, "device": "d0", "temp": 1.0}
    return [*readings(part), old] if part == 0 else readings(part)


def measured(part: int) -> list[Row]:
    """Two temperatures, and two texts: a slot, which is always the same for a device, and a note for all devices."""
    return readings(
        part,
        level=lambda s, i: 100.0 + s + i,
        slot=lambda _, i: f"s{i % 2}",
        note=lambda s, _: f"n{s % 3}",
    )


def numbers(part: int) -> list[Row]:
    """A map whose keys aren't texts."""
    return readings(part, by_number=lambda s, i: [(n, float(s)) for n in range(i)])


def points(part: int) -> list[Row]:
    """Structs with two floats, in a list and as the values of a map."""

    def point(s: int, i: int) -> Row:
        return {"x": float(s), "y": 100.0 + s + i}

    return readings(
        part, points=lambda s, i: [point(s, i)] * i, by_name=lambda s, i: [(f"p{n}", point(s, n)) for n in range(i)]
    )


def counted(part: int) -> list[Row]:
    """Numbers of the types that Iceberg can widen: in columns of their own, and in a struct, a list, and a map."""
    return readings(
        part,
        small=lambda s, i: s / 2 + i,
        count=lambda s, i: s * 10 + i,
        point=lambda s, i: {"x": float(s), "label": f"p{i}"},
        counts=lambda s, i: [s + n for n in range(i)],
        by_name=lambda s, i: [(f"n{n}", s + n) for n in range(i)],
    )


def one_device_later(part: int) -> list[Row]:
    """Only one of the devices still sends something after the third append, which brings the first rows of a day."""
    return one_series(part) if part > 2 else readings(part)


def silent(part: int) -> list[Row]:
    """A day in each part. Only the first one has two alarms, of one device, and readings of another device.

    In the files of the other days, both lie between the smallest and the largest value.
    """
    rows = readings(3 * part, state=lambda s, i: "alarm" if s in (1, 2) and i == 0 else ("active", "on")[s % 2])
    return [row for row in rows if part == 0 or row["device"] != "d1"]


def device_by_device(part: int) -> list[Row]:
    """The first three parts have two days of one device each, so that each has its own files."""
    if part > 2:
        return one_series(part)
    return [row for p in (0, 2) for row in readings(p) if row["device"] == DEVICES[part]]


def dashed(part: int) -> list[Row]:
    """A time column whose name isn't an identifier."""
    return [{"event-time" if name == "time" else name: v for name, v in row.items()} for row in readings(part)]


READING = {"time": "time", "device": "string", "temp": "double"}
MEASURED = READING | {"level": "double", "slot": "string", "note": "string"}
COUNTED = READING | {
    "small": "real",
    "count": "int",
    "point": "small point",
    "counts": "ints",
    "by_name": "ints by name",
}
STATES = (
    "count(temp) AS n, sum(temp) AS total, time_weighted_mean(time, temp) AS mean, "
    "gap_count(time, INTERVAL '3 hours') AS gaps"
)
"""The aggregates of a rollup, two of which it can only keep as states."""
OF_A_DAY = Change(deletes=Readings(START + DAY, START + 2 * DAY, "d1"))


@dataclass(frozen=True)
class Kind:
    """A kind of table."""

    about: str
    rows: Callable[[int], list[Row]] = readings
    """The rows of the first append, the second, and so on."""
    columns: dict[str, str] = field(default_factory=lambda: READING)
    """The columns with their types, as ``compat_process.TYPES`` names them."""
    time: str | None = "time"
    series: tuple[str, ...] = ("device",)
    """The columns of the series key."""
    dedup: bool = True
    options: dict[str, Any] = field(default_factory=dict)
    """Further arguments of ``create_table``."""
    properties: dict[str, str] = field(default_factory=dict)
    compacted: bool = True
    """Whether maintenance merges the files of the appends."""
    rollup: str = ""
    """The aggregates of a rollup of the table."""
    bucket: str = "1 day"
    """The width of the rollup's buckets."""
    history: int = 0
    """The same in seconds, if the rollup keeps the history that a retention of the table drops."""
    late: Callable[[int], list[Row]] = compat_retention.late
    """The rows of the step ``late``."""
    states: tuple[str, ...] = ()
    """Columns of the rollup that hold states: only a query of the table itself turns them into values."""
    since: tuple[int, ...] = ()
    """The first version that can create it, if it isn't an old one."""
    refused: str = ""
    """What an older version says instead of maintaining it. The table has to stay right."""
    change: Change | None = None
    """What another program does to it, in the orders with that."""

    def create(self, head: dict[str, str]) -> dict[str, Any]:
        """The arguments of ``create_table``."""
        options: dict[str, Any] = {"properties": QUIET | self.properties | head} | self.options
        if self.time:
            options |= {"time_column": self.time, "dedup": self.dedup}
        if self.series:
            options["series_key"] = [*self.series]
        return options

    def definition(self, names: Mapping[str, str]) -> str:
        """The rollup's SQL. As with the table itself, a lake looks for a newer version at every query."""
        return self.rollup and (
            f"CREATE MATERIALIZED ROLLUP {ROLLUP} AS {self.aggregated(names)} WITH (version_check_interval = '0s')"
        )

    def aggregated(self, names: Mapping[str, str]) -> str:
        """The query that the rollup stores the answer of, with the names that the table's columns have now."""
        aggregates = re.sub(r"\(temp\b", f"({names['temp']}", self.rollup)
        day = f"time_bucket(INTERVAL '{self.bucket}', time) AS day"
        return f"SELECT {day}, device, {aggregates} FROM {TABLE} GROUP BY 1, 2"

    def key(self, row: Row) -> tuple[Any, ...]:
        """What makes two rows one, if the table does that."""
        return (row[self.time or ""], *(row[column] for column in self.series))


WIDTHS = {
    "hour": ("1 hour", HOUR),
    "day": ("1 day", DAY),
    "36-hours": ("36 hours", compat_retention.ACROSS),
    "week": ("7 days", 7 * DAY),
}
"""The buckets of rollups that keep the history."""


def with_history(
    width: str,
    does: str,
    change: Callable[[int], Change] | None,
    rows: Callable[[int], list[Row]] = compat_retention.readings,
) -> Kind:
    """A table with a retention, and a rollup that keeps what it drops."""
    bucket, seconds = WIDTHS[width]
    return Kind(
        f"a retention, and a rollup by {width} that keeps the history{does}",
        rows,
        options={"retention": compat_retention.retention("long")},
        rollup="count(temp) AS n, sum(temp) AS total, min(temp) AS low, max(temp) AS high",
        bucket=bucket,
        history=seconds,
        late=compat_retention.late_across if seconds == compat_retention.ACROSS else compat_retention.late,
        change=change(seconds) if change else None,
    )


KINDS = {
    "day": Kind("partitions of a day, the default"),
    "hour": Kind("partitions of an hour", options={"chunk": "hour"}),
    "month": Kind("partitions of a month", options={"chunk": "month"}),
    "duplicates": Kind("no dedup: rows with the same key all stay", dedup=False),
    "no-series": Kind("a time column and no series key", one_series, series=()),
    "no-time": Kind("no time column", time=None, series=(), dedup=False),
    "nan": Kind("NaN in one of two float columns", with_nan, READING | {"level": "double"}),
    "nested": Kind("a struct with a float, and a list", nested, READING | {"point": "point", "samples": "doubles"}),
    "numbers": Kind("a map with numbers as keys", numbers, READING | {"by_number": "numbers"}),
    "types": Kind(
        "other column types, with nulls",
        types,
        READING | {"small": "real", "count": "long", "on": "bool", "note": "string"},
    ),
    "encodings": Kind(
        "float columns without a dictionary, small pages, and another codec",
        properties={
            "timelake.float-encoding": "byte-stream-split",
            "timelake.data-page-rows": "4",
            "write.parquet.compression-codec": "snappy",
        },
        since=(0, 8, 0),
    ),
    "names": Kind(
        "a time column whose name isn't an identifier; one that 0.7.0 creates has manifests nobody can read",
        dashed,
        {"event-time": "time", "device": "string", "temp": "double"},
        time="event-time",
        since=(0, 8, 0),
    ),
    "retention": Kind("a reading past the retention", with_old, options={"retention": f"{RETENTION_DAYS}d"}),
    "silent": Kind("a device that stops sending, and alarms on the first day", silent, READING | {"state": "string"}),
    "expiring": Kind("snapshots and metadata files expire after a few commits", properties=EXPIRING),
    "automatic": Kind("maintenance after every append that needs it", properties={"timelake.auto-maintain": "true"}),
    "automatic-by-one": Kind(
        "maintenance by one of the appends that need it, and other settings that 0.7.0 doesn't know",
        properties={
            "timelake.auto-maintain": "true",
            "timelake.auto-maintain-by": "one-append",
            "timelake.commit-timeout": "30s",
        },
        since=(0, 8, 0),
    ),
    "rollup": Kind(
        "a daily rollup",
        rollup="count(temp) AS n, sum(temp) AS total, min(temp) AS low, max(temp) AS high, avg(temp) AS mean, "
        "first_value(temp ORDER BY time) AS first, last_value(temp ORDER BY time) AS last",
    ),
    "rollup-states": Kind(
        "a daily rollup that keeps the states of signal and gap aggregates",
        rollup=STATES,
        states=("mean", "gaps"),
        since=(0, 8, 0),
        refused="ValueError: a rollup can't store ",
    ),
    "renamed": Kind("another program renames a column", measured, MEASURED, change=Change({"temp": "temperature"})),
    "renamed-series": Kind(
        "another program renames the series key", measured, MEASURED, change=Change({"device": "machine"})
    ),
    "renamed-time": Kind(
        "another program renames the time column", measured, MEASURED, change=Change({"time": "taken"})
    ),
    "swapped": Kind(
        "another program swaps the names of two columns",
        measured,
        MEASURED,
        change=Change({"temp": "level", "level": "temp"}),
    ),
    "swapped-series": Kind(
        "another program swaps the names of the series key and another column",
        measured,
        MEASURED,
        change=Change({"device": "note", "note": "device"}),
    ),
    "swapped-in-key": Kind(
        "another program swaps the names of the two columns of the series key",
        measured,
        MEASURED,
        series=("device", "slot"),
        change=Change({"device": "slot", "slot": "device"}),
    ),
    "replaced": Kind(
        "another program drops a column and adds one with its name",
        measured,
        MEASURED,
        change=Change(replaced=("level",)),
    ),
    "fields": Kind(
        "another program appends rows, then drops a field and adds one in the structs of a list and a map",
        points,
        READING | {"points": "points", "by_name": "points by name"},
        change=Change(
            inside=("y", "z"),
            types={"points": "changed points", "points by name": "changed points by name"},
            appends=True,
        ),
    ),
    **{
        name: Kind(f"another program {what}", counted, COUNTED, change=Change(types=types, columns=columns))
        for name, what, types, columns in (
            ("wider", "makes an int a long", {"int": "long"}, Columns(("count", "long"))),
            ("wider-real", "makes a float a double", {"real": "double"}, Columns(("small", "double"))),
            (
                "wider-field",
                "makes a float in a struct a double",
                {"small point": "point"},
                Columns(("point.x", "double")),
            ),
            ("wider-element", "makes a list's ints longs", {"ints": "longs"}, Columns(("counts.element", "long"))),
            (
                "wider-value",
                "makes a map's ints longs",
                {"ints by name": "longs by name"},
                Columns(("by_name.value", "long")),
            ),
            ("added", "adds a column", {}, Columns(added="level")),
            (
                "added-field",
                "adds a field to a struct",
                {"small point": "small point in space"},
                Columns(added="point.z"),
            ),
            ("removed", "drops a column", {}, Columns(dropped="count")),
        )
    },
    "appended": Kind("another program appends rows", measured, MEASURED, change=Change(appends=True)),
    **{
        name: Kind(
            f"another program {what} of a table with a rollup",
            rows,
            rollup="count(temp) AS n, sum(temp) AS total, max(temp) AS high",
            compacted=rows is one_device_later,
            bucket=bucket,
            change=change,
        )
        for name, what, rows, change, bucket in (
            ("deleted", "deletes a device's readings of the newest day", one_device_later, OF_A_DAY, "1 day"),
            ("deleted-hour", "deletes a device's readings of a day", one_device_later, OF_A_DAY, "1 hour"),
            ("deleted-file", "deletes readings that have a file of their own", device_by_device, OF_A_DAY, "1 day"),
            ("deleted-file-week", "deletes readings with a file of their own", device_by_device, OF_A_DAY, "7 days"),
            (
                "deleted-day",
                "deletes all readings of the newest day",
                one_device_later,
                Change(deletes=Readings(START + DAY, START + 2 * DAY)),
                "1 day",
            ),
            (
                "deleted-device",
                "deletes all readings of a device",
                one_device_later,
                Change(deletes=Readings(START, START + YEAR, "d1")),
                "7 days",
            ),
            (
                "deleted-all",
                "deletes all readings",
                one_device_later,
                Change(deletes=Readings(START, START + YEAR)),
                "1 day",
            ),
            (
                "deleted-expired",
                "deletes readings and expires the snapshots up to then",
                device_by_device,
                replace(OF_A_DAY, expires=True),
                "1 day",
            ),
            (
                "corrected",
                "overwrites readings of a device on two days",
                one_device_later,
                Change(corrects=Readings(START, START + DAY + HOUR, "d1")),
                "1 day",
            ),
            (
                "corrected-device",
                "gives readings of a device to another one",
                one_device_later,
                Change(corrects=Readings(START + DAY, START + 2 * DAY, "d1"), device="d9"),
                "1 day",
            ),
            (
                "rolled-back",
                "takes the newest append back, by a rollback to the snapshot before it",
                device_by_device,
                Change(rolls_back=True),
                "1 day",
            ),
        )
    },
    "deleted-states": Kind(
        "another program deletes a device's readings of a day of a table with a rollup that keeps states",
        one_device_later,
        rollup=STATES,
        states=("mean", "gaps"),
        since=(0, 8, 0),
        refused="ValueError: a rollup can't store ",
        change=OF_A_DAY,
    ),
    "rekeyed": Kind(
        "another program sets the series key to another column",
        measured,
        MEASURED,
        change=Change(settings={"timelake.series-key": ("device", "note")}, stops="series-key"),
    ),
    "swapped-rollup": Kind(
        "another program swaps the names of two columns of a table with a rollup",
        measured,
        MEASURED,
        rollup="count(temp) AS n, sum(temp) AS total, max(temp) AS high",
        change=Change({"temp": "level", "level": "temp"}),
    ),
    **{
        f"{also}history-{name}": with_history(name, does, change)
        for also, does, change in (
            ("", "", None),
            ("deleted-", "; another program deletes rows", lambda w: Change(deletes=compat_retention.deleted(w))),
            ("rewritten-", "; another program rewrites its files", lambda _: Change(rewrites_rollup=True)),
        )
        for name in WIDTHS
    },
    "rewritten-history-half": with_history(
        "week",
        "; another program rewrites its files, and only the oldest bucket has lost rows",
        lambda _: Change(rewrites_rollup=True),
        compat_retention.from_the_halved_week,
    ),
    "no-total": Kind(
        "another program's snapshot doesn't say how many rows there are",
        one_device_later,
        change=Change(forgotten=("total-records", "timelake.last-value-index")),
    ),
}

HEADS = {
    "arrow": {},
    "json": {"timelake.head-format": "json"},
    "none": {"timelake.head-format": "none"},
    "part": {"timelake.head-inline-bytes": "4000"},
    "bare": {"timelake.head-inline-bytes": "0"},
}
"""What a table's head holds: everything, the same as JSON, no head, the sections that fit in 4 kB, or none of them."""

PARTITIONS = {"json": 4}
"""How many partitions the queries use with a head, if the engine doesn't choose. It takes 4 per core, and at least 32,
so what depends on their number shows on some machines only."""

ORDERS = {
    "cached": (
        "main: create append append check append",
        "release: open check append check maintain check",
        "main: open check append check",
        "release: open check",
    ),
    "unread": (
        "main: create append append append",
        "release: open append",
        "main: open append",
        "release: open check",
        "main: open check",
    ),
    "compacted": (
        "main: create append append append check maintain append check append",
        "release: open check maintain check append check",
        "main: open maintain check",
        "release: open check",
    ),
    "held": (
        "main: create append",
        "release: open check",
        "main: check append check append",
        "release: check append check append",
        "main: check append maintain check",
        "release: check append check",
        "main: check",
    ),
    "upgraded": (
        "release: create append append check append",
        "main: open check append check maintain check append",
        "release: open check append maintain check",
        "main: open check",
    ),
    "dropped": (
        "main: create append append drop create append append check",
        "release: open check append check maintain check",
        "main: open check append drop create append check",
        "release: open check append check",
        "main: check",
    ),
    "dropped-held": (
        "main: create append",
        "release: open append check",
        "main: drop create append append check",
        "release: append check maintain check",
        "main: check append check maintain check",
        "release: open check",
    ),
    "dropped-behind": (
        "main: create append",
        "release: open append check",
        "main: append append maintain drop create append append check",
        "release: append check maintain",
        "main: check append check maintain check",
        "main: open check",
        "release: open check append check",
    ),
    "dropped-unmarked": (
        "release: create append append append append append",
        "main: open check",
        "release: drop",
        "main: create append check",
        "release: append check",
        "main: check append check",
        "main: open check",
        "release: append",
        "main: open check append",
        "other: tidy",
        "main: open check append check maintain check",
        "release: open check",
    ),
    "dropped-expired": (
        "release: create append append append append append",
        "main: open check",
        "release: drop",
        "main: create append check",
        "release: append expire",
        "main: check",
        "main: open check",
    ),
    "changed": (
        "release: create append append append",
        "other: change",
        "main: open check append check maintain check append",
        "release: open check append check maintain check",
        "main: open check append check maintain check",
    ),
    "changed-held": (
        "main: create append append append maintain check",
        "release: open check",
        "other: change",
        "main: check append check maintain check append",
        "release: check append check maintain check",
        "main: check append check maintain check",
    ),
    "changed-maintained": (
        "release: create append append append maintain check",
        "other: change",
        "main: open check append check maintain check append",
        "release: open check append maintain check",
        "main: open check maintain check",
    ),
    "changed-refreshed": (
        "release: create append append append maintain check",
        "other: change",
        "release: open append maintain",
        "main: open check append check maintain check recreate check maintain check",
        "release: open check",
    ),
    "changed-compacted": (
        "release: create append append append check",
        "other: change",
        "release: open maintain check",
        "main: open check append check maintain check",
    ),
    "changed-back": (
        "release: create append append append check",
        "other: change",
        "main: open check append",
        "release: open append check",
        "other: back",
        "main: open check append check maintain check",
        "release: open check",
    ),
    "changed-both": (
        "release: create append append append check",
        "main: open check",
        "other: change",
        "main: check append:before check append check maintain check append:before",
        "release: open append:before append check maintain check",
        "main: open append:before check maintain check",
    ),
    "changed-upgraded": (
        "release: create append append append check",
        "main: open check",
        "other: change",
        "release: append check",
        "release: open append check upgrade open check append check",
        "main: check append upgrade check",
        "main: open check append maintain check",
        "release: open check",
    ),
    "changed-upgraded-first": (
        "release: create append append append check",
        "other: change",
        "main: open upgrade check append check maintain check",
        "release: open check append check upgrade check",
    ),
    "changed-altered": (
        "release: create append append append check",
        "other: change",
        "release: open append",
        "main: open alter check append check maintain check",
        "release: open check",
    ),
    "changed-back-merged": (
        "release: create append append append check",
        "other: change",
        "release: open append",
        "other: back",
        "release: open maintain check",
        "main: open check append check maintain check",
    ),
    "changed-back-compacted": (
        "release: create append append append check",
        "main: open check",
        "other: change",
        "release: open append maintain",
        "other: back",
        "main: check append check maintain check",
        "release: open check",
    ),
    "changed-again": (
        "main: create append append append maintain check",
        "other: change",
        "main: maintain check again check maintain check",
        "other: change",
        "main: check maintain check",
        "release: open again maintain check",
        "main: open check maintain check",
    ),
    "kept": (
        "main: create append maintain check cut:medium append maintain check late maintain check",
        "release: open check append maintain check late maintain check",
        "main: check cut:long backfill maintain check",
        "release: check cut:none late maintain check",
        "main: check late append maintain check",
        "release: check",
    ),
    "kept-shorter": (
        "release: create append maintain check",
        "main: open cut:medium append maintain check",
        "release: open cut:short append maintain check",
        "main: check late append maintain check cut:none maintain check",
        "release: check append maintain check",
        "main: check append maintain check",
    ),
    "kept-unrecorded": (
        "release: create append maintain cut:medium maintain check",
        "main: open check late check maintain check cut:none late maintain check append maintain check",
        "release: open check maintain check",
        "main: check",
    ),
    "kept-longer": (
        "release: create append maintain cut:medium maintain cut:long backfill check",
        "main: open check maintain check append maintain check",
        "release: open check",
    ),
    "kept-removed": (
        "release: create append maintain cut:medium maintain cut:none late check",
        "main: open check maintain check append maintain check",
        "release: open check",
    ),
    "kept-late": (
        "release: create append maintain cut:medium maintain cut:none late maintain check",
        "main: open check append check maintain check late maintain check",
        "release: open check",
    ),
    "kept-unseen": (
        "release: create append cut:medium maintain check",
        "main: open check append maintain check cut:none late maintain check",
        "release: open check",
    ),
    "kept-changed": (
        "main: create append maintain cut:medium append maintain check",
        "other: change",
        "main: check maintain check append maintain check",
        "release: open check append maintain check",
        "main: check maintain check",
    ),
    "kept-changed-dropped": (
        "main: create append maintain check",
        "other: change",
        "release: open cut:medium append maintain check",
        "main: open check maintain check append maintain check",
        "release: open check",
    ),
    "kept-changed-first": (
        "main: create append maintain check",
        "other: change",
        "main: cut:short maintain check append maintain check",
        "release: open check append maintain check",
        "main: check maintain check",
    ),
    "kept-changed-unrecorded": (
        "release: create append maintain cut:medium append maintain check",
        "other: change",
        "main: open check maintain check append maintain check",
        "release: open check append maintain check",
        "main: check maintain check",
    ),
    "kept-changed-unseen": (
        "release: create append maintain check",
        "other: change",
        "release: open cut:short append maintain check",
        "main: open check maintain check append maintain check",
    ),
}
"""Who does what. ``open`` is a new process; without it, a process goes on with the table and the caches it has.

``change`` is what another program does to the table (``Kind.change``). ``back`` undoes it, and ``alter`` does so with
this version's command for that. ``append:before`` appends rows with the columns from before the change, and ``again``
the ones that it deleted. ``upgrade``
doesn't compact: in 0.7.0, that would write values into columns that got the name of theirs. ``cut`` sets the retention
(``compat_retention.CUTS``), ``late`` appends a reading of a day that it drops (``Kind.late``), and ``backfill`` one of
each of these days.

Only this version drops tables: 0.7.0 leaves nothing that tells its table from the next one of the name. What that leads
to is in ``dropped-unmarked`` and ``dropped-expired``. There, ``tidy`` deletes the metadata files of the dropped table,
as somebody does by hand, and ``expire`` is maintenance that merges no files.
"""


def possible(kind: Kind, order: str) -> bool:
    """Whether a kind of table goes with an order: those that another program changes have orders of their own."""
    steps = " ".join(ORDERS[order])
    if "cut" in steps or kind.history:
        return "cut" in steps and bool(kind.history) and ("change" in steps) == bool(kind.change)
    if "expire" in steps and not EXPIRING.items() <= kind.properties.items():
        return False
    if "change" not in steps or not kind.change:
        return "change" not in steps and not kind.change
    if "append:before" in steps and not (kind.change.columns and not kind.change.columns.dropped):
        return False
    if "again" in steps and not kind.change.deletes:
        return False
    undone = "other: back" not in steps or not kind.change.final
    return undone and ("alter" not in steps or bool(kind.change.settings))


CI = (
    "cached",
    "upgraded",
    "changed-held",
    "changed-refreshed",
    "changed-back",
    "changed-back-merged",
    "changed-again",
    "kept",
    "kept-removed",
    "kept-unseen",
    "kept-changed",
    "kept-changed-dropped",
)
"""The orders that CI runs with every kind of table: enough for each entry of ``KNOWN`` about this version to show."""


def in_ci(kind: str, head: str, order: str) -> bool:
    """Whether CI runs a case: every kind of table, and all heads and orders with the kind that has most to encode."""
    return kind == "nested" or (head == "arrow" and order in CI)


@dataclass(frozen=True)
class Question:
    """Something to ask about a table, and its answer."""

    name: str
    sql: str
    answer: Callable[[list[Row]], list[Row]] | None = None
    """The answer from the table's rows; without it, it is what this Timelake says without the rollup."""
    limit: int = 0
    """How many rows of the answer it asks for, the first ones ``by`` a key. Without a limit, their order is free."""
    by: Callable[[Row], tuple[Any, ...]] = tuple
    whole: bool = False
    """Whether the answer is whole rows, chosen by nothing but their key."""

    def right(self, rows: list[Row]) -> list[Row] | None:
        """The answer from the table's rows, if they tell it.

        If two rows tie in a question with a limit, more than one answer is right, and the check can't tell a wrong one.
        """
        if not self.answer:
            return None
        answer = self.answer(rows)
        if not self.limit:
            return answer
        answer = sorted(answer, key=self.by)
        if tie := next((pair for pair in pairwise(answer) if self.by(pair[0]) == self.by(pair[1])), None):
            msg = f"the question for {self.name!r} has more than one answer, since these rows tie: {tie}"
            raise CheckError(msg)
        return answer[: self.limit]


def above(value: float, limit: float) -> bool:
    """Whether a value is above another in the engine's order, in which NaN is above all numbers."""
    return math.isnan(value) or value > limit


def per_day(rows: Iterable[Row], statistics: Callable[[list[float]], Row]) -> list[Row]:
    """Statistics of the temperatures of each day and device."""
    groups: dict[tuple[int, str], list[float]] = defaultdict(list)
    for row in rows:
        groups[row["time"] // DAY * DAY, row["device"]].append(row["temp"])
    return [{"day": day, "device": device} | statistics(v) for (day, device), v in groups.items()]


def of_all(rows: Iterable[Row], statistics: Callable[[list[float]], Row]) -> list[Row]:
    """The same of each day, for all devices together."""
    days = per_day([row | {"device": ""} for row in rows], statistics)
    return [{column: value for column, value in day.items() if column != "device"} for day in days]


def newest_rows(kind: Kind, name: Mapping[str, str], limit: int) -> Question:
    """The newest rows, those of the same time by the rest of their key."""
    at = kind.time or ""
    return Question(
        "newest",
        f"SELECT {', '.join(name.values())} FROM {TABLE} "
        f"ORDER BY {', '.join([f'{name[at]} DESC', *(name[column] for column in kind.series)])} LIMIT {limit}",
        lambda rows: rows,
        limit=limit,
        by=lambda r: (-r[at], *(r[column] for column in kind.series)),
        whole=True,
    )


def newest_with(name: Mapping[str, str], column: str, value: str, limit: int) -> Question:
    """The newest rows with a value, which at most one row may have at any time.

    The query sorts by nothing but the time: only then does Timelake 0.7.0 read the newest partitions first.
    """
    return Question(
        f"newest of {column} {value}",
        f"SELECT {', '.join(name.values())} FROM {TABLE} WHERE {name[column]} = '{value}' "
        f"ORDER BY {name['time']} DESC LIMIT {limit}",
        lambda rows: [r for r in rows if r[column] == value],
        limit=limit,
        by=lambda r: (-r["time"],),
        whole=True,
    )


def questions(kind: Kind, names: Mapping[str, str]) -> Iterator[Question]:
    """What to ask about a table of this kind, whose columns have these names now."""
    name = {column: f'"{now}"' for column, now in names.items()}
    columns, temp = ", ".join(name.values()), name["temp"]
    yield Question("rows", f"SELECT {columns} FROM {TABLE}", lambda rows: rows, whole=True)
    yield Question("count", f"SELECT count(*) AS n FROM {TABLE}", lambda rows: [{"n": len(rows)}])
    high = 25.5
    yield Question(
        "high values",
        f"SELECT {columns} FROM {TABLE} WHERE {temp} > {high}",
        lambda rows: [r for r in rows if above(r["temp"], high)],
    )
    if "point" in kind.columns:
        yield Question(
            "high values in the struct",
            f"SELECT {columns} FROM {TABLE} WHERE point['x'] > 10",
            lambda rows: [r for r in rows if above(r["point"]["x"], 10)],
        )
    if not kind.time:
        return
    at, time_ = kind.time, name[kind.time]
    device = name["device"]
    first, last = START + 3 * STEP, START + 9 * STEP
    yield Question(
        "a device's day",
        f"SELECT {columns} FROM {TABLE} WHERE {device} = 'd0' AND {time_} >= to_timestamp({first}) "
        f"AND {time_} < to_timestamp({last})",
        lambda rows: [r for r in rows if r["device"] == "d0" and first <= r[at] < last],
    )
    if kind.dedup:
        yield newest_rows(kind, name, 4)
    if "state" in kind.columns:
        yield newest_with(name, "device", "d1", 4)
        yield newest_with(name, "state", "alarm", 10)
    days = f"SELECT time_bucket(INTERVAL '1 day', {time_}) AS day, {device}"
    if at == "time":
        yield Question(
            "days",
            f"{days}, count({temp}) AS n, sum({temp}) AS total FROM {TABLE} GROUP BY 1, 2",
            lambda rows: per_day(rows, lambda v: {"n": len(v), "total": sum(v)}),
        )
    if kind.rollup:
        yield Question(
            "days of all devices",
            f"SELECT time_bucket(INTERVAL '1 day', {time_}) AS day, count({temp}) AS n, sum({temp}) AS total "
            f"FROM {TABLE} GROUP BY 1",
            lambda rows: of_all(rows, lambda v: {"n": len(v), "total": sum(v)}),
        )
    if at == "time" and kind.rows is not with_nan:  # what min and max make of NaN isn't about versions
        yield Question(
            "lowest and highest",
            f"{days}, min({temp}) AS low, max({temp}) AS high FROM {TABLE} GROUP BY 1, 2",
            lambda rows: per_day(rows, lambda v: {"low": min(v), "high": max(v)}),
        )


def rollup_question(kind: Kind, names: Mapping[str, str]) -> Question:
    """The rollup's own query, which the rollup answers."""
    if kind.history:
        buckets = partial(compat_retention.buckets, width=kind.history)
        return Question("rollup", kind.aggregated(names), lambda rows: [*buckets(rows).values()])
    return Question("rollup", kind.aggregated(names))


def newest(kind: Kind, rows: Iterable[Row]) -> list[Row]:
    """The last row of each series."""
    last: dict[tuple[Any, ...], Row] = {}
    for row in rows:
        time_, *series = kind.key(row)
        seen = last.get(tuple(series))
        if not seen or time_ >= seen[kind.time or ""]:
            last[tuple(series)] = row
    return list(last.values())


def canonical(value: object) -> object:
    """A value that is equal to the same one from elsewhere, and to no other: numbers as floats, and structs by field.

    NaN, true, false, and null go by their names. Strings are in quotes, so that none is one of those. A map is its
    entries, also if it comes as an object, as from the TypeScript client.
    """
    if isinstance(value, bool) or value is None:
        return str(value)
    if isinstance(value, str):
        return repr(value)
    if isinstance(value, (int, float)):
        return "NaN" if math.isnan(value) else round(float(value), 9)
    if isinstance(value, dict):
        return tuple(sorted((canonical(k), canonical(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(canonical(v) for v in value)
    return value


def without_nan(row: Row) -> Row:
    """A row with null where it has NaN."""

    def value(v: object) -> object:
        if isinstance(v, dict):
            return without_nan(v)
        return None if isinstance(v, float) and math.isnan(v) else v

    return {k: value(v) for k, v in row.items()}


def for_client(kind: Kind, row: Row) -> Row:
    """A row as the TypeScript client gives it: an object has only text as keys, and JSON has no NaN."""
    maps = [c for c, type_ in kind.columns.items() if type_ == "numbers"]
    return without_nan(row | {c: {str(k): v for k, v in row[c]} for c in maps if row.get(c)})


def difference(got: list[Row], want: list[Row], *, ordered: bool = False) -> str:
    """What is wrong with an answer, or nothing."""
    a, b = ([{k: canonical(r[k]) for k in sorted(r)} for r in rows] for rows in (got, want))
    if not ordered:
        a, b = sorted(a, key=repr), sorted(b, key=repr)
    if a == b:
        return ""
    if len(a) != len(b):
        return f"{len(a)} rows, not {len(b)}"
    x, y = next((x, y) for x, y in zip(a, b, strict=True) if x != y)
    is_, should = ({k: v for k, v in row.items() if x.get(k) != y.get(k)} for row in (x, y))
    return f"{is_}, not {should}"


@dataclass
class Problem:
    """Something that went wrong in a case."""

    who: str
    step: str
    what: str
    issue: int = 0
    """The open issue it is known by."""
    answers: tuple[list[Row], list[Row]] | None = field(default=None, repr=False)
    """The wrong answer and the right one, if there is an answer."""


@dataclass
class Result:
    """What a case led to."""

    kind: str
    head: str
    order: str
    problems: list[Problem] = field(default_factory=list)
    checks: int = 0
    waiting: int = 0
    """How many files at most were expired and waited to be deleted."""
    seconds: float = 0

    @property
    def wrong(self) -> list[Problem]:
        """The problems without an issue."""
        return [p for p in self.problems if not p.issue]


def without_nested(rows: Iterable[Row]) -> list[Row]:
    """The rows without their structs and lists."""
    return [{k: v for k, v in row.items() if not isinstance(v, (dict, list))} for row in rows]


def nested_left_out(got: list[Row], want: list[Row]) -> bool:
    """Whether only the columns with structs and lists are missing."""
    return not difference(got, without_nested(want))


def nan_is_null(got: list[Row], want: list[Row]) -> bool:
    """Whether the only difference is null where the right answer has NaN."""
    return not difference([without_nan(r) for r in got], [without_nan(r) for r in want])


def nan_rows_lost(got: list[Row], want: list[Row]) -> bool:
    """Whether the only difference is that rows with NaN are missing."""
    rows, right = (Counter(repr(canonical(r)) for r in some) for some in (got, want))
    with_nan = {repr(canonical(r)) for r in want if without_nan(r) != r}
    return not rows - right and (right - rows).keys() <= with_nan


def anything(_got: list[Row], _want: list[Row]) -> bool:
    """Any wrong answer."""
    return True


def fewer(got: list[Row], want: list[Row]) -> bool:
    """Whether the only difference is that rows are missing."""
    return not Counter(repr(canonical(r)) for r in got) - Counter(repr(canonical(r)) for r in want)


def fewer_in_order(got: list[Row], want: list[Row]) -> bool:
    """Whether rows are missing, and the others are in the right order."""
    rest = iter([repr(canonical(r)) for r in want])
    return len(got) < len(want) and all(repr(canonical(r)) in rest for r in got)


def as_many(got: list[Row], want: list[Row]) -> bool:
    """Whether there are as many rows as there should be or more, and each group of a day and a device."""
    a, b = ({(r["day"], r.get("device")) for r in rows if "day" in r} for rows in (got, want))
    return len(got) >= len(want) and a >= b


def counted_twice(got: list[Row], want: list[Row]) -> bool:
    """Whether an answer is one of more rows than there are: none is missing, and no count is lower."""
    a, b = ({(r.get("day"), r.get("device")): r.get("n", 0) for r in rows} for rows in (got, want))
    return as_many(got, want) and all(a.get(group, 0) >= n for group, n in b.items())


def other_values(got: list[Row], want: list[Row]) -> bool:
    """Whether each group of a day and a device has the right count, and only other statistics differ."""
    a, b = (Counter((r.get("day"), r.get("device"), r.get("n")) for r in rows) for rows in (got, want))
    return a == b


def with_unnoticed(got: list[Row], want: list[Row]) -> bool:
    """Whether an answer has all rows that it should have, and one more for each bucket that nothing kept out."""
    return not difference(got, want + compat_retention.unnoticed())


def never(_got: list[Row], _want: list[Row]) -> bool:
    """No wrong answer: only errors come from it."""
    return False


CLIENT = "check (rows|latest)"
"""What the TypeScript client is asked."""
UNRECORDED = "unrecorded, "
"""Before a step of this version that comes before its first maintenance or upgrade of the table."""
LATE = "dropped-(behind|unmarked|expired)"
"""The orders in which 0.7.0 writes to a table that was dropped."""
ONLY_ROWS = "appended|deleted|corrected|rolled|rewritten"
"""The kinds of tables in which another program changes no column: only its files are written in another way."""
EVOLVED = "wider|added|removed"
"""The kinds of tables whose columns PyIceberg changes."""
NO_KEYS = "Only UTF8 keys"
"""What the TypeScript client says of a map whose keys aren't text."""
GONE = "not found|HTTP 404|no version of the table"
"""What an error says about a file that was deleted."""
REFUSED = "(ValueError|RuntimeError: External error: invalid): column .* can't be written to the table's"
"""What this version says if it can't convert a column."""


@dataclass(frozen=True)
class Known:
    """Something known to go wrong. Patterns match from the start."""

    issue: int
    about: str
    who: str
    kinds: str
    steps: str
    follows: Callable[[list[Row], list[Row]], bool]
    """Whether an answer comes from it, given the right one."""
    heads: str = ""
    orders: str = ""
    says: str = ""
    """What an error says that comes from it, from the start: without it, none does."""
    release: tuple[int, ...] = ()
    """The last release that has it, once it is fixed."""
    lasting: bool = False
    """Whether that release damages the table, so that this version's answers are wrong too."""

    def explains(self, result: Result, problem: Problem, version: tuple[int, ...] | None = None) -> bool:
        """Whether this is the reason of a problem in a case beside this version."""
        mine = problem.who.startswith("main") and not self.lasting
        fixed = self.release and (mine or (version or ()) > self.release)
        where = (
            (self.who, problem.who),
            (self.kinds, result.kind),
            (self.steps, problem.step),
            (self.heads, result.head),
            (self.orders, result.order),
        )
        if fixed or not all(re.match(pattern, text) for pattern, text in where):
            return False
        if problem.answers:
            return self.follows(*problem.answers)
        return bool(self.says and re.match(self.says, problem.what))


KNOWN = (
    Known(
        303,
        "no nested columns",
        "release's",
        f"nested|fields|numbers|{EVOLVED}",
        CLIENT,
        nested_left_out,
        release=(0, 7, 0),
    ),
    Known(306, "no NaN in JSON", "release$", "nan|nested", "check latest", nan_is_null, "json", release=(0, 7, 0)),
    Known(284, "queries lose NaN", "release$", "nan|nested", "check high values", nan_rows_lost, release=(0, 7, 0)),
    Known(
        416,
        "rows count as the newest ones before they meet the condition",
        "release$",
        "silent",
        "check newest of",
        fewer_in_order,
        release=(0, 7, 0),
    ),
    Known(
        374,
        "a rollup keeps what was deleted",
        "release$",
        "deleted|corrected-device",
        "changed, (check (days|lowest|rollup)|rollup files)",
        counted_twice,
        release=(0, 7, 0),
    ),
    Known(
        342,
        "a key that was set back",
        "release",
        "rekeyed",
        "(changed back|altered), check",
        counted_twice,
        release=(0, 7, 0),
    ),
    Known(366, "a missing total counts as 0", "release", "no-total", "changed, check latest", fewer, release=(0, 7, 0)),
    Known(406, "an index by a key that was set back", "main", "rekeyed", "changed back, check latest", anything),
    Known(
        407,
        "files merged after the key was set back",
        "main",
        "rekeyed",
        "changed back, check",
        counted_twice,
        orders="changed-back-merged",
    ),
    Known(
        290,
        "an index that 0.7.0 began too late",
        "main",
        "no-total",
        "changed, check latest",
        fewer,
        orders="changed-(refreshed|upgraded)$",
    ),
    Known(
        400,
        "latest reads the old columns as the new ones",
        "release$",
        EVOLVED,
        "changed, check latest",
        as_many,
        says=".",
        release=(0, 7, 0),
    ),
    Known(
        288,
        "an index with a struct or a map from before",
        "main$",
        "wider-value|added-field",
        "changed, (append|upgrade|check latest)",
        never,
        says=REFUSED,
    ),
    Known(282, "late readings replace buckets", "release", "(.*-)?history", "", anything, release=(0, 7, 0)),
    Known(
        291,
        "columns go by name",
        "release",
        f"(?!{ONLY_ROWS}|{EVOLVED})",
        "(changed|altered)",
        anything,
        says=".",
        release=(0, 7, 0),
    ),
    Known(
        291,
        "new columns and types are left out or an error",
        "release",
        EVOLVED,
        "changed",
        as_many,
        says=".",
        release=(0, 7, 0),
    ),
    Known(
        291,
        "a type goes by its name",
        "release's",
        ONLY_ROWS,
        "changed, check",
        never,
        says=".*different data types",
        release=(0, 7, 0),
    ),
    Known(
        51,
        "a commit to a dropped table",
        "release",
        "",
        "(?!tidied).*, ",  # once the dropped table's metadata is deleted by hand, everything is right
        anything,
        orders=LATE,
        says=f".*({GONE}|{NO_KEYS})",
        release=(0, 7, 0),
    ),
    Known(
        277,
        "a version of a dropped table hides the new one",
        "main",
        "",
        "(hidden|gone), ",
        anything,
        orders=LATE,
        says=f".*({GONE})",
        release=(0, 7, 0),
        lasting=True,
    ),
    Known(
        372,
        "a map's keys as JSON",
        ".*client",
        "numbers",
        f"(hidden, |hinted, )?{CLIENT}",
        never,
        says=f".*{NO_KEYS}",
        release=(0, 7, 0),
    ),
    Known(
        374,
        "days without a reading count as dropped",
        "main$",
        "deleted-all$",
        "changed, check rollup table$",  # not queries on the raw table
        counted_twice,
        orders="changed-(maintained|refreshed)$",
        release=(0, 7, 0),
        lasting=True,
    ),
    Known(
        370,
        "a late reading for a dropped day",
        "main$",
        "history-(day|hour|36-hours)$",
        f"{UNRECORDED}check (days|lowest|rollup$)",  # the first maintenance ends it, and the rollup itself is right
        as_many,
        orders="kept-late$",
        release=(0, 7, 0),
        lasting=True,
    ),
    Known(
        370,
        "a drop by the last release after the record",
        "main$",
        "history-36-hours$",
        "rollup files after maintain",
        with_unnoticed,
        orders="kept-shorter$",
        release=(0, 7, 0),
        lasting=True,
    ),
)
"""What is known to go wrong.

A fix takes out its entry, or gives it the last release that has the bug if the entry is also about that one.
Until then, a full run and the one in CI fail, since nothing shows the problem of this version any more.
"""


class Cases:
    """A store and the processes of both sides."""

    def __init__(
        self, engine: Path | None, release: Path | None, version: str = "", partitions: int | None = None
    ) -> None:
        self.bucket, self.gate = Bucket(), Gate()
        self.server = Server(self.bucket, self.gate)
        self.engines = {"main": engine, "release": release and release / "python"}
        self.version = tuple(map(int, version.split("."))) if version else None
        self.processes: dict[str, Process] = {}
        self.partitions, self.used = partitions, partitions
        """How many partitions the queries use whatever the head is, and in this case; without a number, the engine
        chooses."""
        if release:
            script, url = Path(__file__).with_name("compat_process.mjs"), self.server.options()["aws_endpoint"]
            for who, module in (("main", CLIENT), ("release", release / "bun" / INSTALLED_CLIENT)):
                self.processes[f"{who}'s client"] = Process(["bun", str(script), str(module), url, LAKE])

    def close(self) -> None:
        """Ends the processes and the server."""
        for process in self.processes.values():
            process.kill()
        self.server.close()

    def process(self, who: str) -> Process:
        """The process of one side, started when it is first needed, and again if it has ended."""
        process = self.processes.get(who)
        if not process or process.process.poll() is not None:
            script = Path(__file__).with_name("compat_process.py")
            args = [f"s3://{LAKE}", json.dumps(self.server.options())]
            process = self.processes[who] = python(script, args, self.engines[who])
            process.do("use", self.used)
        return process

    def use(self, head: str) -> None:
        """Sets how many partitions the queries of both sides use from here on."""
        self.used = self.partitions or PARTITIONS.get(head)
        for who in self.engines.keys() & self.processes.keys():
            self.process(who).do("use", self.used)

    def kind(self, name: str, heads: Sequence[str], orders: Sequence[str], *, quick: bool = False) -> list[Result]:
        """All cases of a kind of table, or those that CI runs."""
        kind = KINDS[name]
        orders = [o for o in orders if possible(kind, o)]
        orders = [o for o in orders if self.knows(kind) or not ORDERS[o][0].startswith("release")]
        chosen = [(head, order) for order in orders for head in heads if not quick or in_ci(name, head, order)]
        return [Case(self, name, head, order).run() for head, order in chosen]

    def knows(self, kind: Kind) -> bool:
        """Whether the release can create such a table."""
        return self.version is None or self.version >= kind.since


class Case:
    """One case: a table, the rows it must have, and what happens to it."""

    def __init__(self, cases: Cases, kind: str, head: str, order: str) -> None:
        self.cases, self.kind, self.head = cases, KINDS[kind], HEADS[head]
        self.result = Result(kind, head, order)
        self.rows: list[Row] = []
        """The rows the table must have."""
        self.stored: list[Row] = []
        """The rows in its files, with those that others replace."""
        self.parts = 0
        self.gone: set[str] = set()
        """Files that were deleted too early."""
        self.refreshed = ""
        """Who has refreshed the rollup, if it has all of the table's rows."""
        self.meant: dict[str, str] = {}
        """Which first column each name in the rollup's definition stands for: that is settled by its first refresh."""
        self.names = {column: column for column in self.kind.columns}
        """The names the columns have now, by those they were created with."""
        self.held = dict.fromkeys(("main", "release"), self.names)
        """The names they have in the version of the table that a process holds."""
        self.history = History(self.kind.history) if self.kind.history else None
        """What the rollup has to hold, if it keeps what the table drops."""
        self.copies: list[Row] = []
        """The buckets that a rewrite has put into one file with newer copies of them, until the next refresh: nothing
        tells there which is newer."""
        self.unrecorded = False
        """Whether partitions can have been dropped by a version that doesn't record it: the last release."""
        self.looked = False
        """Whether this version has created, maintained, or upgraded the table: from then on, there is a record."""
        self.cut = "long"
        """Up to where the retention drops partitions (``compat_retention.CUTS``)."""
        self.either: dict[tuple[Any, ...], list[Row]] = {}
        """Rows with one key that one write left, by the key."""
        self.stops = ""
        """What this version has to say instead of using the table."""
        self.phase = ""
        """What another program has done, or a late writer of a dropped table, before the name of each step."""
        self.id = ""
        """The table's id: 0.7.0 can leave versions of a dropped table beside its own."""
        self.dropped = False
        self.appends: list[tuple[int, list[Row]]] = []
        """The snapshots of the appends, each with the rows that the table had."""
        self.deleted: list[Row] = []
        """The rows that another program has deleted."""

    @property
    def table(self) -> tuple[Server, Bucket, str]:
        """The table, for PyIceberg."""
        return self.cases.server, self.cases.bucket, FOLDER

    def run(self) -> Result:
        """Does what the order says, until a write fails."""
        began = time.monotonic()
        self.cases.bucket.restore({})
        self.cases.gate.reset()  # it keeps every request with its body until then
        self.cases.use(self.result.head)
        for line in ORDERS[self.result.order]:
            who, steps = line.split(": ")
            if not all(self.step(who, step) for step in steps.split()):
                break
        self.result.seconds = round(time.monotonic() - began, 2)
        return self.result

    def step(self, who: str, step: str) -> bool:
        """One step; returns whether to go on."""
        if step in ("change", "back"):
            self.change(step)
            return True
        if step == "tidy":
            compat_changes.tidy(self.cases.bucket, FOLDER, self.id)
            self.phase = "tidied, "
            return True
        if step == "recreate" and not self.kind.rollup:
            return True
        if step == "append" and self.kind.change and self.held[who] is not self.names:
            step = "append:before"  # it has the version of the table from before the change
        process = self.cases.process(who)
        if step == "check":
            self.check(who, process)
            return True
        command, args, rows = self.request(who, step)
        before = self.objects().keys()
        answer = process.call(command, *args)
        self.cases.gate.settle(0.05)  # the head and the hint follow in the background
        go_on = self.failed(who, step, answer["error"]) if "error" in answer else self.worked(who, step, rows, answer)
        if step not in ("recreate", "drop"):  # also if it failed: some of it may be done by then
            self.check_deleted(who, step, before)
        return go_on

    def worked(self, who: str, step: str, rows: list[Row], answer: Row) -> bool:
        """What follows from a step that worked. The next one can come."""
        self.done(who, step, rows)
        if rows and answer["ok"]:
            self.problem(who, "maintenance after an append", answer["ok"])
        if self.dropped:
            self.phase = self.beside_dropped(step)
        if step not in ("open", "drop"):
            self.check_files(who, step)
        return True

    def request(self, who: str, step: str) -> tuple[str, tuple[object, ...], list[Row]]:
        """The command of a step, its arguments, and the rows it appends."""
        command, _, cut = step.partition(":")
        if command == "expire":
            return "maintain", (False,), []
        definition = self.kind.definition(self.names)
        arguments = {
            "create": (TABLE, self.kind.columns, self.kind.create(self.head), definition),
            "open": (TABLE,),
            "maintain": (self.kind.compacted,),
            "upgrade": (),
            "drop": (),
            "recreate": (ROLLUP, definition),
        }
        if command in arguments:
            return command, arguments[command], []
        if command == "cut":
            return "set", ({"timelake.retention": compat_retention.retention(cut)},), []
        if command == "alter" and self.kind.change:
            return "set", ({name: old for name, (old, _) in self.kind.change.settings.items()},), []
        appended = {
            "append": self.kind.rows,
            "again": lambda _: self.deleted,
            "late": self.kind.late,
            "backfill": compat_retention.backfill,
        }
        rows, self.parts = appended[command](self.parts), self.parts + 1
        names, types = self.held[who], self.kind.columns
        if self.kind.change and self.phase and cut != "before":
            rows = [self.kind.change.after(row) for row in rows]
            types = self.kind.change.left(types)
        sent = [{names[column]: value for column, value in row.items()} for row in rows]
        return "append", (sent, {names[column]: type_ for column, type_ in types.items()}), rows

    def done(self, who: str, step: str, rows: list[Row]) -> None:
        """What a step that worked makes of the table."""
        self.held[who] = self.names  # a process that has written holds the newest version
        self.looked = self.looked or (who == "main" and step in ("create", "maintain", "upgrade"))
        if rows:
            if self.kind.change and step == "append:before":
                rows = [self.kind.change.before(row) for row in rows]
            self.add(rows)
            self.refreshed = ""
            if self.kind.change and self.kind.change.rolls_back:
                self.appends.append((compat_changes.snapshot(*self.table), self.rows))
        elif step == "maintain":
            self.unrecorded = self.unrecorded or who == "release"
            self.copies = []
            self.rows = [r for r in self.rows if r[self.kind.time or "temp"] != LONG_AGO]
            if self.history:
                self.rows = self.history.maintain(self.rows, self.cut)
            if who == "main" or self.phase != "lost, ":  # it has the dropped table, and refreshes that one's rollup
                self.refreshed = who
                self.meant = self.meant or {now: column for column, now in self.names.items()}
        elif step == "recreate":
            self.refreshed = who
            self.meant = {column: column for column in self.names}
        elif step == "create":
            versions = compat_changes.versions(self.cases.bucket, FOLDER)
            self.id = versions[max(versions)]
        elif step == "drop":
            self.rows, self.refreshed, self.meant, self.dropped = [], "", {}, True
        elif step.startswith("cut:"):
            self.cut = step.partition(":")[2]
        elif step == "alter":
            self.stops, self.phase = "", "altered, "

    def beside_dropped(self, step: str) -> str:
        """The phase of a table under the name of a dropped one: what a late writer of that one has done to it.

        Its rows are ``lost``. If its version is above the table's, the table is ``hidden`` from a process that opens
        it, and ``gone`` once the writer has deleted the versions below its own.
        """
        versions = compat_changes.versions(self.cases.bucket, FOLDER)
        own = [version for version, of in versions.items() if of == self.id]
        if step == "drop" or all(of in ("", self.id) for of in versions.values()):
            return self.phase
        if not own:
            return "gone, "
        if step != "open":
            return self.phase or "lost, "
        return "opened again, " if max(versions) in own else "hidden, "

    def hinted(self) -> bool:
        """Whether the version hint names a version of this table. The TypeScript client can't list, and goes by it."""
        hint = int(self.objects()[f"{FOLDER}/metadata/version-hint.text"])
        return compat_changes.versions(self.cases.bucket, FOLDER).get(hint) == self.id

    def failed(self, who: str, step: str, error: str) -> bool:
        """Notes that a step failed; returns whether to go on, which is so if it had to fail."""
        old = who == "release" and not self.cases.knows(self.kind)
        if old and step == "maintain" and self.kind.refused and error.startswith(self.kind.refused):
            return True
        if who == "main" and self.stops and self.stops in error:
            return True
        if self.dropped and step == "append" and "load it again" in error:
            self.cases.process(who).do("open", TABLE)
            return True
        if who == "main" and step == "maintain" and self.kind.change and OUT_OF_USE in error:
            if not self.history:
                self.done(who, step, [])  # everything but the refresh
            elif not self.unrecorded:
                self.problem(who, step, f"out of use, although every drop is recorded: {error}")
            self.refreshed = ""
            self.check_files(who, step)
            return True
        self.problem(who, step, error)
        if not self.result.problems[-1].issue:
            return False
        self.check_files(who, f"failed {step}")
        return True

    def change(self, step: str) -> None:
        """What another program does. The rows stay, except those it deletes and the values of a column it replaces."""
        change = self.kind.change
        if not change:
            msg = f"nothing to change in {self.result.kind}"
            raise CheckError(msg)
        back = step == "back"
        if not back:
            self.use_pyiceberg(change)
        if change.in_metadata:
            compat_changes.commit(self.cases.bucket, FOLDER, (change.undone if back else change).edit)
        self.names = {c: c if back else change.names.get(c, c) for c in change.left(self.kind.columns)}
        self.stops = "" if back else change.stops
        self.phase = "changed back, " if back else "changed, "
        self.rows = [change.before(row) for row in self.rows]
        self.check_files("other", step)

    def use_pyiceberg(self, change: Change) -> None:
        """What another program does with PyIceberg."""
        table = self.table
        if change.appends:
            rows, self.parts = self.kind.rows(self.parts), self.parts + 1
            compat_changes.append(*table, rows)
            self.add(rows)
        if deletes := change.deletes:
            compat_changes.delete(*table, deletes)
            self.deleted = [row for row in self.rows if row in deletes]
            self.rows = [row for row in self.rows if row not in deletes]
        if corrects := change.corrects:
            rows = [change.corrected(row) for row in self.rows if row in corrects]
            compat_changes.append(*table, rows, instead=corrects)
            self.rows = [row for row in self.rows if row not in corrects]
            self.add(rows)
        if change.expires:
            rows = [{"time": START + 5 * DAY, "device": "d0", "temp": 30.0 + self.parts}]
            compat_changes.append(*table, rows)
            compat_changes.expire(*table)
            self.add(rows)
        if change.rolls_back:
            snapshot, self.rows = self.appends[-2]
            compat_changes.roll_back(*table, snapshot)
        if change.rewrites_rollup:
            self.copies = self.rollup_files()
            compat_changes.rewrite(self.cases.server, self.cases.bucket, ROLLUP_FOLDER)
        if change.columns:
            compat_changes.change_columns(*table, change.columns)
        if change.in_rows:
            self.refreshed = ""

    def check_files(self, who: str, step: str) -> None:
        """Compares the rows in the table's files with those the table must have, and goes on with those in the files.

        PyIceberg reads them, by field id. What one version has lost, the other can't bring back.
        """
        columns = {now: column for column, now in self.names.items()}
        try:
            stored = compat_changes.read(self.cases.server, self.cases.bucket, FOLDER, self.id)
        except FileNotFoundError as e:
            self.problem(who, f"files after {step}", f"{type(e).__name__}: {e}")
            return
        rows = self.stored = [{columns[c]: v for c, v in row.items() if c in columns} for row in stored]
        either = {}
        if self.kind.dedup:
            last = self.last_written(rows, [row[INGESTED] for row in stored])
            rows = [some[0] for some in last.values()]
            either = {key: some for key, some in last.items() if len(some) > 1}
        self.result.checks += 1
        if wrong := difference(self.settled(rows), self.rows):
            self.problem(who, f"files after {step}", wrong, (rows, self.rows))
        self.rows, self.either = rows, either
        if self.history:
            self.check_history(who, step, self.history)

    def check_history(self, who: str, step: str, history: History) -> None:
        """The same with the rollup's files. No column says when a row was written, but commits have numbers."""
        buckets = {(row["day"], row["device"]): row for row in self.newer(self.rollup_files(), history)}
        self.result.checks += 1
        right = history.buckets | {key: row for key, row in history.replaced.items() if row and row == buckets.get(key)}
        answers = [*buckets.values()], [*right.values()]
        if wrong := difference(*answers):
            self.problem(who, f"rollup files after {step}", wrong, answers)
        history.go_on(buckets, self.rows, damaged=bool(wrong) and who == "release")

    def rollup_files(self) -> list[Row]:
        """The buckets in the rollup's files, in the order of the commits that wrote them."""
        rows = compat_changes.read(self.cases.server, self.cases.bucket, ROLLUP_FOLDER)
        rows.sort(key=lambda row: row.pop(SEQUENCE))
        return rows

    def newer(self, rows: list[Row], history: History) -> list[Row]:
        """Buckets with the right one in place of an older copy, where nothing tells which it is."""
        return [history.buckets.get((row["day"], row["device"]), row) if row in self.copies else row for row in rows]

    def last_written(self, rows: list[Row], written: list[float]) -> dict[tuple[Any, ...], list[Row]]:
        """The row of each key that was written last.

        One write leaves several only if a version took them for rows with different keys. Then any of them is right.
        """
        copies: dict[tuple[Any, ...], dict[float, list[Row]]] = defaultdict(lambda: defaultdict(list))
        for row, at in zip(rows, written, strict=True):
            copies[self.kind.key(row)][at].append(row)
        return {key: writes[max(writes)] for key, writes in copies.items()}

    def settled(self, rows: list[Row]) -> list[Row]:
        """An answer with the first of several rows that are all right, in place of any of them."""

        def first(row: Row) -> Row:
            some = self.either.get(self.kind.key(row), [])
            return some[0] if any(canonical(row) == canonical(other) for other in some) else row

        return [first(row) for row in rows] if self.either else rows

    def objects(self) -> dict[str, bytes]:
        """What is in the store."""
        with self.cases.bucket.lock:
            return dict(self.cases.bucket.objects)

    def check_deleted(self, who: str, step: str, before: Iterable[str]) -> None:
        """Looks whether a step deleted files that running queries may read (``expired-file-retention``).

        This version keeps them all for an hour, and the ones that expired on lists. The last release deletes what it
        expires at once, up to 0.7.0, but has to leave those on the lists.
        """
        objects = self.objects()
        lists = [json.loads(data) for key, data in objects.items() if "/metadata/timelake-expired-" in key]
        waiting = {uri.removeprefix("s3://" + BUCKET + "/") for found in lists for uri in found["files"]}
        self.result.waiting = max(self.result.waiting, len(waiting))
        kept = waiting | {key for key in before if who == "main" and not key.endswith(".json")}
        if gone := kept - objects.keys() - self.gone:
            self.gone |= gone
            self.problem(who, step, f"deleted {len(gone)} files that queries may read: {min(gone)}")

    def add(self, rows: list[Row]) -> None:
        """Adds rows as the table does: a newer row takes the place of one with its key."""
        if not self.kind.dedup:
            self.rows += rows
            return
        both = {self.kind.key(r): r for r in self.rows} | {self.kind.key(r): r for r in rows}
        self.rows = list(both.values())

    def problem(self, who: str, step: str, what: str, answers: tuple[list[Row], list[Row]] | None = None) -> None:
        """Notes a problem, with its issue if it is known."""
        phase = self.phase
        if phase and self.dropped and who.endswith("client"):
            phase = "hinted, " if self.hinted() else "hidden, "
        if self.history and not phase and who.startswith("main") and not self.looked:
            phase = UNRECORDED
        problem = Problem(who, phase + step, what[:300], answers=answers)
        known = next((k for k in KNOWN if k.explains(self.result, problem, self.cases.version)), None)
        problem.issue, problem.answers = known.issue if known else 0, None
        self.result.problems.append(problem)

    def compare(self, who: str, step: str, answer: Row, want: list[Row], *, ordered: bool = False) -> None:
        """Compares an answer with the right one."""
        self.result.checks += 1
        stops = self.stops if who.startswith("main") else ""
        if "error" in answer:
            if not stops or stops not in answer["error"]:
                self.problem(who, step, answer["error"])
            return
        rows = answer["ok"]
        if stops:
            self.problem(who, step, f"no error, but {len(rows)} rows", (rows, want))
        elif wrong := difference(rows, want, ordered=ordered):
            self.problem(who, step, wrong, (rows, want))

    def by_first_names(self, answer: Row) -> Row:
        """An answer, its rows with the names the columns were created with."""
        columns = {now: column for column, now in self.names.items()}
        return answer | {"ok": [{columns.get(c, c): v for c, v in row.items()} for row in answer.get("ok", [])]}

    def check(self, who: str, process: Process) -> None:
        """Asks one side all questions."""
        asked = [*questions(self.kind, self.names)]
        lost = self.phase in ("hidden, ", "gone, ")  # then this version doesn't have the rollup's right answers either
        if self.kind.rollup and not lost and (who == "main" or self.cases.knows(self.kind)):
            asked.append(rollup_question(self.kind, self.names))
        if self.either:
            asked = [q for q in asked if q.whole]
        for q in asked:
            want = q.right(self.rows)
            if want is None:
                want = self.cases.process("main").do("unrouted", q.sql)
            answer = self.by_first_names(process.call("sql", q.sql))
            if q.whole:
                answer["ok"] = self.settled(answer["ok"])
            self.compare(who, f"check {q.name}", answer, want, ordered=bool(q.limit))
        columns = [*self.names.values()]
        # What a table of a rollup has that this version doesn't use any more isn't its answer.
        others = who == "main" and self.refreshed == "release" and self.kind.change
        if self.kind.rollup and (self.refreshed or self.history) and not others and not lost:
            names = [n for n in re.findall(r" AS (\w+)", self.kind.rollup) if n not in self.kind.states]
            if self.history:
                want = [*self.history.buckets.values()]
            else:
                meant = {name: self.names.get(column, column) for name, column in self.meant.items()}
                want = self.cases.process("main").do("unrouted", rollup_question(self.kind, meant).sql)
                want = [{c: row[c] for c in ("day", "device", *names)} for row in want]
            answer = process.call("sql", f"SELECT day, device, {', '.join(names)} FROM {ROLLUP}")
            if self.history:
                answer["ok"] = self.newer(answer.get("ok", []), self.history)
            self.compare(who, "check rollup table", answer, want)
        if self.kind.series:
            latest = process.call("latest", TABLE)
            latest["ok"] = [{c: r.get(c) for c in columns} for r in latest.get("ok", [])]
            latest = self.by_first_names(latest)
            latest["ok"] = self.settled(latest["ok"])
            self.compare(who, "check latest", latest, newest(self.kind, self.rows))
        client = f"{who}'s client"
        if client in self.cases.processes and self.kind.time:
            self.check_client(client, columns)

    def check_client(self, who: str, columns: list[str]) -> None:
        """Asks the TypeScript client, whose ``range`` also returns the rows that others replace until compaction."""
        client = self.cases.processes[who]
        want, stored = ([for_client(self.kind, r) for r in rows] for rows in (self.rows, self.stored))
        answer = self.times(client.call("range", TABLE, columns))
        if self.kind.dedup:
            old, new = ({repr(canonical(r)) for r in without_nested(rows)} for rows in (stored, want))
            answer["ok"] = [r for r in answer["ok"] if repr(canonical(without_nested([r])[0])) not in old - new]
        self.compare(who, "check rows", answer, want)
        if self.kind.series:
            answer = self.times(client.call("latest", TABLE, columns))
            answer["ok"] = self.settled(answer["ok"])
            self.compare(who, "check latest", answer, newest(self.kind, want))

    def times(self, answer: Row) -> Row:
        """The TypeScript client's answer by the first names, with its times in seconds."""
        import datetime as dt

        at, answer = self.kind.time or "", self.by_first_names(answer)
        rows = [r | {at: dt.datetime.fromisoformat(str(r[at])).timestamp()} if r.get(at) else r for r in answer["ok"]]
        return answer | {"ok": rows}


FIXTURES = BENCH.parent / "fixtures" / "upgrade"
"""A lake of every release: ``scripts/release.py`` adds one, so the newest names the last release."""


CLIENT = BENCH.parent / "packages" / "timelake-client" / "src" / "index.ts"
"""This version's TypeScript client."""
INSTALLED_CLIENT = "node_modules/@timelake/client/dist/index.js"


def last_release() -> str:
    """The last release: the newest with a fixture that PyPI has, which on the commit of a release is the one before."""
    versions = [tuple(map(int, p.name.split("."))) for p in FIXTURES.iterdir() if p.name[0].isdigit()]
    for version in sorted(versions, reverse=True):
        name = ".".join(map(str, version))
        if on_pypi(name):
            return name
    msg = f"no release in {FIXTURES} is on PyPI"
    raise RuntimeError(msg)


def on_pypi(version: str) -> bool:
    """Whether PyPI has a version."""
    try:
        with urllib.request.urlopen(f"https://pypi.org/pypi/timelake/{version}/json", timeout=30):
            return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def install(version: str) -> Path:
    """The folder with a release's Python package and TypeScript client, downloaded once."""
    folder = DATA / "releases" / version
    if not (folder / "python").exists():
        run = partial(subprocess.run, check=True, stdout=sys.stderr)
        uv = os.environ.get("UV", "uv")
        target = folder / "python.part"
        run([uv, "pip", "install", "--python", sys.executable, "--no-deps", "--target", target, f"timelake=={version}"])
        client = folder / "bun"
        client.mkdir(exist_ok=True)
        package = {"private": True, "dependencies": {"@timelake/client": version, "zod": "^4"}}
        (client / "package.json").write_text(json.dumps(package))  # else Bun adds them to the repository's
        run(["bun", "install", "--cwd", client, "--silent"])
        target.rename(folder / "python")
    return folder


@dataclass(frozen=True)
class Options:
    """Which cases to run, and with what."""

    kinds: tuple[str, ...] = tuple(KINDS)
    heads: tuple[str, ...] = tuple(HEADS)
    orders: tuple[str, ...] = tuple(ORDERS)
    quick: bool = False
    """Only the cases that CI runs."""
    jobs: int = 4
    """Kinds side by side, each with a store and processes of its own."""
    engine: Path | None = None
    """A folder with the ``timelake`` package to check, instead of the installed one."""
    release: Path | None = None
    """The folder of a release (``install``); without it, the installed package stands in."""
    version: str = ""
    """The release's version."""
    partitions: int | None = None
    """How many partitions the queries use with every head, instead of ``PARTITIONS``."""

    @property
    def complete(self) -> bool:
        """Whether these are all cases, or all that CI runs: something known has to show then."""
        chosen = ((self.kinds, KINDS), (self.heads, HEADS), (self.orders, ORDERS))
        return all(len(some) == len(every) for some, every in chosen)


@contextmanager
def started(options: Options) -> Generator[Callable[[str], list[Result]]]:
    """The store and the processes, and the function that runs the cases of a kind with them."""
    cases = Cases(options.engine, options.release, options.version, options.partitions)
    try:
        yield partial(cases.kind, heads=options.heads, orders=options.orders, quick=options.quick)
    finally:
        cases.close()


def run(options: Options) -> Iterator[tuple[str, list[Result]]]:
    """Runs the cases, kinds side by side; yields the results of each kind as it ends."""
    return side_by_side(partial(started, options), options.kinds, options.jobs)


def summary(results: Sequence[Result]) -> str:
    """Each problem once, with the cases that have it. Damage that a fixed release does is no bug of this version."""
    lasting = {k.issue for k in KNOWN if k.lasting}
    seen: dict[tuple[str, ...], tuple[str, list[Result]]] = {}
    for r in results:
        for p in r.problems:
            what = "" if p.issue else re.sub(r"\d+", "#", p.what)[:160]
            issue = f"#{p.issue}{' (lasting)' * (p.issue in lasting)}" if p.issue else "WRONG"
            key = (issue, r.kind, p.who, p.step, what)
            _, cases = seen.setdefault(key, (p.what, []))
            if r not in cases:
                cases.append(r)
    lines = []
    for (issue, kind, who, step, _), (first, cases) in sorted(seen.items(), key=lambda item: item[0]):
        where = ", ".join(sorted({f"{r.order}/{r.head}" for r in cases}))
        lines.append(f"{issue} {kind}, {who} {step}: {first}\n    {len(cases)} cases: {where[:200]}")
    return "\n".join(lines)


def gone(results: Iterable[Result]) -> list[Known]:
    """The entries of ``KNOWN`` about this version that no case shows."""
    shown = {p.issue for r in results for p in r.problems if p.who.startswith("main")}
    return [k for k in KNOWN if not k.release and k.issue not in shown]


def main(options: Options, out: Path | None = None) -> bool:
    """Runs the cases and prints them; returns whether nothing was wrong that has no issue."""
    began, results = time.monotonic(), []
    print(f"main {meta.build(meta.library(options.engine))}")
    if options.release:
        print(f"release {options.version} {meta.build(meta.library(options.release / 'python'))}")
    unfinished: dict[str, str] = {}
    try:
        for kind, done in run(options):
            results += done
            wrong = sum(bool(r.wrong) for r in done)
            checks, seconds = sum(r.checks for r in done), sum(r.seconds for r in done)
            print(f"{kind:16} {len(done):3} cases, {checks:5} answers, {wrong} wrong, in {seconds:.0f} s", flush=True)
    except UnfinishedError as e:
        unfinished = e.groups
    if out:
        out.write_text("".join(json.dumps(asdict(r)) + "\n" for r in results))
    wrong, known = sum(bool(r.wrong) for r in results), sum(len(r.problems) > len(r.wrong) for r in results)
    ran = f"{len(results)} cases, {wrong} wrong, {known} with a known issue, in {time.monotonic() - began:.0f} s"
    print(f"\n{summary(results)}\n\n{ran}")
    for kind, why in unfinished.items():
        print(f"NOT FINISHED {kind}: {why}")
    fixed = gone(results) if options.complete and not unfinished else []
    for k in fixed:
        print(f"#{k.issue} ({k.about}) no longer shows: if it is fixed, take it out of KNOWN, or give it a release")
    return bool(results) and not (wrong or fixed or unfinished)
