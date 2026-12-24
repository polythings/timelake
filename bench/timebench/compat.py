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
from dataclasses import asdict, dataclass, field
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from timebench import BENCH, DATA, meta
from timebench.process import Process, python, side_by_side
from timebench.s3_memory import BUCKET, Bucket, Gate, Server

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Iterator, Sequence

    Row = dict[str, Any]

LAKE = f"{BUCKET}/lake"
TABLE = "iot.r"
ROLLUP = "iot.r_daily"
START = 1_769_731_200
"""2026-01-30 00:00 UTC: the first rows cross into another month."""
HOUR = 3600
DAY = 24 * HOUR
STEP = 2 * HOUR
DEVICES = ("d0", "d1", "d2")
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


def dashed(part: int) -> list[Row]:
    """A time column whose name isn't an identifier."""
    return [{"event-time" if name == "time" else name: v for name, v in row.items()} for row in readings(part)]


READING = {"time": "time", "device": "string", "temp": "double"}


@dataclass(frozen=True)
class Kind:
    """A kind of table."""

    about: str
    rows: Callable[[int], list[Row]] = readings
    """The rows of the first append, the second, and so on."""
    columns: dict[str, str] = field(default_factory=lambda: READING)
    """The columns with their types, as ``compat_process.TYPES`` names them."""
    time: str | None = "time"
    series: bool = True
    dedup: bool = True
    options: dict[str, Any] = field(default_factory=dict)
    """Further arguments of ``create_table``."""
    properties: dict[str, str] = field(default_factory=dict)
    rollup: str = ""
    """The aggregates of a daily rollup of the table."""
    states: tuple[str, ...] = ()
    """Columns of the rollup that hold states: only a query of the table itself turns them into values."""
    since: tuple[int, ...] = ()
    """The first version that can create it, if it isn't an old one."""
    refused: str = ""
    """What an older version says instead of maintaining it. The table has to stay right."""

    def create(self, head: dict[str, str]) -> dict[str, Any]:
        """The arguments of ``create_table``."""
        options: dict[str, Any] = {"properties": QUIET | self.properties | head} | self.options
        if self.time:
            options |= {"time_column": self.time, "dedup": self.dedup}
        if self.series:
            options["series_key"] = ["device"]
        return options

    def definition(self) -> str:
        """The rollup's SQL. As with the table itself, a lake looks for a newer version at every query."""
        return self.rollup and (
            f"CREATE MATERIALIZED ROLLUP {ROLLUP} AS SELECT time_bucket(INTERVAL '1 day', time) AS day, device, "
            f"{self.rollup} FROM {TABLE} GROUP BY 1, 2 WITH (version_check_interval = '0s')"
        )

    def key(self, row: Row) -> tuple[Any, ...]:
        """What makes two rows one, if the table does that."""
        return (row[self.time or ""], row["device"] if self.series else None)


KINDS = {
    "day": Kind("partitions of a day, the default"),
    "hour": Kind("partitions of an hour", options={"chunk": "hour"}),
    "month": Kind("partitions of a month", options={"chunk": "month"}),
    "duplicates": Kind("no dedup: rows with the same key all stay", dedup=False),
    "no-series": Kind("a time column and no series key", one_series, series=False),
    "no-time": Kind("no time column", time=None, series=False, dedup=False),
    "nan": Kind("NaN in one of two float columns", with_nan, READING | {"level": "double"}),
    "nested": Kind("a struct with a float, and a list", nested, READING | {"point": "point", "samples": "doubles"}),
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
    "expiring": Kind("snapshots and metadata files expire after a few commits", properties=EXPIRING),
    "automatic": Kind("maintenance after every append that needs it", properties={"timelake.auto-maintain": "true"}),
    "rollup": Kind(
        "a daily rollup",
        rollup="count(temp) AS n, sum(temp) AS total, min(temp) AS low, max(temp) AS high, avg(temp) AS mean, "
        "first_value(temp ORDER BY time) AS first, last_value(temp ORDER BY time) AS last",
    ),
    "rollup-states": Kind(
        "a daily rollup that keeps the states of signal and gap aggregates",
        rollup="count(temp) AS n, sum(temp) AS total, time_weighted_mean(time, temp) AS mean, "
        "gap_count(time, INTERVAL '3 hours') AS gaps",
        states=("mean", "gaps"),
        since=(0, 8, 0),
        refused="ValueError: a rollup can't store ",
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
}
"""Who does what. ``open`` is a new process; without it, a process goes on with the table and the caches it has. Only
this version drops tables: the last release leaves nothing that tells its table from the next one of the name."""


def in_ci(kind: str, head: str, order: str) -> bool:
    """Whether CI runs a case: every kind of table, and all heads and orders with the kind that has most to encode."""
    return kind == "nested" or (head == "arrow" and order in ("cached", "upgraded"))


@dataclass(frozen=True)
class Question:
    """Something to ask about a table, and its answer."""

    name: str
    sql: str
    answer: Callable[[list[Row]], list[Row]] | None = None
    """The answer from the table's rows; without it, it is what this Timelake says without the rollup."""
    ordered: bool = False


def above(value: float, limit: float) -> bool:
    """Whether a value is above another in the engine's order, in which NaN is above all numbers."""
    return math.isnan(value) or value > limit


def per_day(rows: Iterable[Row], statistics: Callable[[list[float]], Row]) -> list[Row]:
    """Statistics of the temperatures of each day and device."""
    groups: dict[tuple[int, str], list[float]] = defaultdict(list)
    for row in rows:
        groups[row["time"] // DAY * DAY, row["device"]].append(row["temp"])
    return [{"day": day, "device": device} | statistics(v) for (day, device), v in groups.items()]


def questions(kind: Kind) -> Iterator[Question]:
    """What to ask about a table of this kind."""
    names = ", ".join(f'"{c}"' for c in kind.columns)
    yield Question("rows", f"SELECT {names} FROM {TABLE}", lambda rows: rows)
    yield Question("count", f"SELECT count(*) AS n FROM {TABLE}", lambda rows: [{"n": len(rows)}])
    high = 25.5
    yield Question(
        "high values",
        f"SELECT {names} FROM {TABLE} WHERE temp > {high}",
        lambda rows: [r for r in rows if above(r["temp"], high)],
    )
    if "point" in kind.columns:
        yield Question(
            "high values in the struct",
            f"SELECT {names} FROM {TABLE} WHERE point['x'] > 10",
            lambda rows: [r for r in rows if above(r["point"]["x"], 10)],
        )
    if not kind.time:
        return
    at = kind.time
    first, last = START + 3 * STEP, START + 9 * STEP
    yield Question(
        "a device's day",
        f"SELECT {names} FROM {TABLE} WHERE device = 'd0' AND \"{at}\" >= to_timestamp({first}) "
        f'AND "{at}" < to_timestamp({last})',
        lambda rows: [r for r in rows if r["device"] == "d0" and first <= r[at] < last],
    )
    if kind.dedup:
        yield Question(
            "newest",
            f'SELECT {names} FROM {TABLE} ORDER BY "{at}" DESC, device LIMIT 4',
            lambda rows: sorted(rows, key=lambda r: (-r[at], r["device"]))[:4],
            ordered=True,
        )
    if at == "time":
        yield Question(
            "days",
            "SELECT time_bucket(INTERVAL '1 day', time) AS day, device, count(temp) AS n, sum(temp) AS total "
            f"FROM {TABLE} GROUP BY 1, 2",
            lambda rows: per_day(rows, lambda v: {"n": len(v), "total": sum(v)}),
        )
    if at == "time" and "level" not in kind.columns:  # what min and max make of NaN isn't about versions
        yield Question(
            "lowest and highest",
            "SELECT time_bucket(INTERVAL '1 day', time) AS day, device, min(temp) AS low, max(temp) AS high "
            f"FROM {TABLE} GROUP BY 1, 2",
            lambda rows: per_day(rows, lambda v: {"low": min(v), "high": max(v)}),
        )


def rollup_question(kind: Kind) -> Question:
    """The rollup's own query, which the rollup answers."""
    query = f"SELECT time_bucket(INTERVAL '1 day', time) AS day, device, {kind.rollup} FROM {TABLE} GROUP BY 1, 2"
    return Question("rollup", query)


def newest(kind: Kind, rows: Iterable[Row]) -> list[Row]:
    """The last row of each series."""
    last: dict[str, Row] = {}
    for row in rows:
        seen = last.get(row["device"])
        if not seen or row[kind.time or ""] >= seen[kind.time or ""]:
            last[row["device"]] = row
    return list(last.values())


def canonical(value: object) -> object:
    """A value that is equal to the same one from elsewhere, and to no other: numbers as floats, structs by field.

    NaN, true, false, and null go by their names. Strings are in quotes, so that none is one of those.
    """
    if isinstance(value, bool) or value is None:
        return str(value)
    if isinstance(value, str):
        return repr(value)
    if isinstance(value, (int, float)):
        return "NaN" if math.isnan(value) else round(float(value), 9)
    if isinstance(value, dict):
        return tuple(sorted((k, canonical(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(canonical(v) for v in value)
    return value


def without_nan(row: Row) -> Row:
    """A row as the TypeScript client gives it: JSON has no NaN."""

    def value(v: object) -> object:
        if isinstance(v, dict):
            return without_nan(v)
        return None if isinstance(v, float) and math.isnan(v) else v

    return {k: value(v) for k, v in row.items()}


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


@dataclass(frozen=True)
class Known:
    """Something known to go wrong. Patterns match from the start."""

    issue: int
    about: str
    who: str
    kinds: str
    steps: str
    follows: Callable[[list[Row], list[Row]], bool]
    """Whether an answer comes from it, given the right one. An error never does."""
    heads: str = ""
    release: tuple[int, ...] = ()
    """The last release that has it, once it is fixed."""

    def explains(self, result: Result, problem: Problem, version: tuple[int, ...] | None = None) -> bool:
        """Whether this is the reason of a problem in a case beside this version."""
        fixed = self.release and (problem.who.startswith("main") or (version or ()) > self.release)
        where = ((self.who, problem.who), (self.kinds, result.kind), (self.steps, problem.step))
        return (
            not fixed
            and all(re.match(pattern, text) for pattern, text in (*where, (self.heads, result.head)))
            and problem.answers is not None
            and self.follows(*problem.answers)
        )


KNOWN = (
    Known(303, "the client has no nested columns", ".*client", "nested", "check (rows|latest)", nested_left_out),
    Known(306, "a JSON head has no NaN", "release$", "nan|nested", "check latest", nan_is_null, "json", (0, 7, 0)),
    Known(284, "queries lose NaN", "release$", "nan|nested", "check high values", nan_rows_lost, release=(0, 7, 0)),
)
"""A fix gives its entry the last release that has the bug: until then, a full run fails if nothing shows it."""


class Cases:
    """A store and the processes of both sides."""

    def __init__(self, engine: Path | None, release: Path | None, version: str = "") -> None:
        self.bucket, self.gate = Bucket(), Gate()
        self.server = Server(self.bucket, self.gate)
        self.engines = {"main": engine, "release": release and release / "python"}
        self.version = tuple(map(int, version.split("."))) if version else None
        self.processes: dict[str, Process] = {}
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
        return process

    def kind(self, name: str, heads: Sequence[str], orders: Sequence[str], *, quick: bool = False) -> list[Result]:
        """All cases of a kind of table, or those that CI runs."""
        orders = [o for o in orders if self.knows(KINDS[name]) or not ORDERS[o][0].startswith("release")]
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
        self.written: list[Row] = []
        """All that were appended."""
        self.parts = 0
        self.gone: set[str] = set()
        """Files that were deleted too early."""
        self.refreshed = False
        """Whether the rollup's own table is up to date."""

    def run(self) -> Result:
        """Does what the order says, until a write fails."""
        began = time.monotonic()
        self.cases.bucket.restore({})
        for line in ORDERS[self.result.order]:
            who, steps = line.split(": ")
            if not all(self.step(who, step) for step in steps.split()):
                break
        self.result.seconds = round(time.monotonic() - began, 2)
        return self.result

    def step(self, who: str, step: str) -> bool:
        """One step; returns whether to go on."""
        process = self.cases.process(who)
        if step == "check":
            self.check(who, process)
            return True
        if step == "append":
            rows, self.parts = self.kind.rows(self.parts), self.parts + 1
            args: tuple[object, ...] = (rows, self.kind.columns)
        elif step == "create":
            args = (TABLE, self.kind.columns, self.kind.create(self.head), self.kind.definition())
        else:
            args = (TABLE,) if step == "open" else ()
        before = self.objects().keys()
        answer = process.call(step, *args)
        self.cases.gate.settle(0.05)  # the head and the hint follow in the background
        if "error" in answer:
            old = who == "release" and not self.cases.knows(self.kind)
            if old and step == "maintain" and self.kind.refused and answer["error"].startswith(self.kind.refused):
                return True
            self.problem(who, step, answer["error"])
            return False
        if step == "append":
            self.add(rows)
            self.refreshed = False
            if answer["ok"]:
                self.problem(who, "maintenance after an append", answer["ok"])
        elif step == "maintain":
            self.rows = [r for r in self.rows if r[self.kind.time or "temp"] != LONG_AGO]
            self.refreshed = True
        elif step == "drop":
            self.rows, self.written, self.refreshed = [], [], False
            return True
        self.check_deleted(who, step, before)
        return True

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
        self.written += rows
        if not self.kind.dedup:
            self.rows += rows
            return
        both = {self.kind.key(r): r for r in self.rows} | {self.kind.key(r): r for r in rows}
        self.rows = list(both.values())

    def problem(self, who: str, step: str, what: str, answers: tuple[list[Row], list[Row]] | None = None) -> None:
        """Notes a problem, with its issue if it is known."""
        problem = Problem(who, step, what[:300], answers=answers)
        known = next((k for k in KNOWN if k.explains(self.result, problem, self.cases.version)), None)
        problem.issue, problem.answers = known.issue if known else 0, None
        self.result.problems.append(problem)

    def compare(self, who: str, step: str, answer: Row, want: list[Row], *, ordered: bool = False) -> None:
        """Compares an answer with the right one."""
        self.result.checks += 1
        if "error" in answer:
            self.problem(who, step, answer["error"])
        elif wrong := difference(answer["ok"], want, ordered=ordered):
            self.problem(who, step, wrong, (answer["ok"], want))

    def check(self, who: str, process: Process) -> None:
        """Asks one side all questions."""
        asked = [*questions(self.kind)]
        if self.kind.rollup and (who == "main" or self.cases.knows(self.kind)):
            asked.append(rollup_question(self.kind))
        for q in asked:
            want = q.answer(self.rows) if q.answer else self.cases.process("main").do("unrouted", q.sql)
            self.compare(who, f"check {q.name}", process.call("sql", q.sql), want, ordered=q.ordered)
        columns = [*self.kind.columns]
        if self.kind.rollup and self.refreshed:
            names = [n for n in re.findall(r" AS (\w+)", self.kind.rollup) if n not in self.kind.states]
            want = self.cases.process("main").do("unrouted", rollup_question(self.kind).sql)
            want = [{c: row[c] for c in ("day", "device", *names)} for row in want]
            answer = process.call("sql", f"SELECT day, device, {', '.join(names)} FROM {ROLLUP}")
            self.compare(who, "check rollup table", answer, want)
        if self.kind.series:
            latest = process.call("latest", TABLE)
            latest["ok"] = [{c: r.get(c) for c in columns} for r in latest.get("ok", [])]
            self.compare(who, "check latest", latest, newest(self.kind, self.rows))
        client = f"{who}'s client"
        if client in self.cases.processes and self.kind.time:
            self.check_client(client, columns)

    def check_client(self, who: str, columns: list[str]) -> None:
        """Asks the TypeScript client, whose ``range`` also returns the rows that others replace until compaction."""
        client = self.cases.processes[who]
        want, written = ([without_nan(r) for r in rows] for rows in (self.rows, self.written))
        answer = self.times(client.call("range", TABLE, columns))
        if self.kind.dedup:
            old, new = ({repr(canonical(r)) for r in without_nested(rows)} for rows in (written, want))
            answer["ok"] = [r for r in answer["ok"] if repr(canonical(without_nested([r])[0])) not in old - new]
        self.compare(who, "check rows", answer, want)
        if self.kind.series:
            answer = self.times(client.call("latest", TABLE, columns))
            self.compare(who, "check latest", answer, newest(self.kind, want))

    def times(self, answer: Row) -> Row:
        """The TypeScript client's answer with its times in seconds."""
        import datetime as dt

        at = self.kind.time or ""
        rows = [r | {at: dt.datetime.fromisoformat(str(r[at])).timestamp()} for r in answer.get("ok", [])]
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

    @property
    def complete(self) -> bool:
        """Whether these are all cases."""
        chosen = ((self.kinds, KINDS), (self.heads, HEADS), (self.orders, ORDERS))
        return not self.quick and all(len(some) == len(every) for some, every in chosen)


@contextmanager
def started(options: Options) -> Generator[Callable[[str], list[Result]]]:
    """The store and the processes, and the function that runs the cases of a kind with them."""
    cases = Cases(options.engine, options.release, options.version)
    try:
        yield partial(cases.kind, heads=options.heads, orders=options.orders, quick=options.quick)
    finally:
        cases.close()


def run(options: Options) -> Iterator[tuple[str, list[Result]]]:
    """Runs the cases, kinds side by side; yields the results of each kind as it ends."""
    return side_by_side(partial(started, options), options.kinds, options.jobs)


def summary(results: Sequence[Result]) -> str:
    """Each problem once, with the cases that have it."""
    seen: dict[tuple[str, ...], tuple[str, list[Result]]] = {}
    for r in results:
        for p in r.problems:
            what = "" if p.issue else re.sub(r"\d+", "#", p.what)[:160]
            key = (f"#{p.issue}" if p.issue else "WRONG", r.kind, p.who, p.step, what)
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
    for kind, done in run(options):
        results += done
        wrong = sum(bool(r.wrong) for r in done)
        checks, seconds = sum(r.checks for r in done), sum(r.seconds for r in done)
        print(f"{kind:14} {len(done):3} cases, {checks:5} answers, {wrong} wrong, in {seconds:.0f} s", flush=True)
    if out:
        out.write_text("".join(json.dumps(asdict(r)) + "\n" for r in results))
    wrong, known = sum(bool(r.wrong) for r in results), sum(len(r.problems) > len(r.wrong) for r in results)
    ran = f"{len(results)} cases, {wrong} wrong, {known} with a known issue, in {time.monotonic() - began:.0f} s"
    print(f"\n{summary(results)}\n\n{ran}")
    fixed = gone(results) if options.complete else []
    for k in fixed:
        print(f"#{k.issue} ({k.about}) no longer shows: if it is fixed, KNOWN needs the last release that has it")
    return bool(results) and not wrong and not fixed
