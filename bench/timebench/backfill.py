"""Loading history into a live table, and bringing its rollups up to date (spec 15).

``timebench backfill`` prepares a table of many series with an hourly and a daily rollup, and then runs cases on it: a
new machine with its history, one series, a month of all series, history in many batches out of order, and a new rollup
level. Each case has a process of its own, so nothing is cached, and new series, so that no case changes another's rows.
Another process appends live readings all along. A case has three phases, each with its time, requests, and bytes: the
appends (``load``), the refresh of the rollups (``refresh``), and ``Table.maintain`` (``maintain``).
"""

from __future__ import annotations

import datetime as dt
import json
import multiprocessing as mp
import resource
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, NamedTuple, TypedDict

import numpy as np
import pyarrow as pa

from timebench import BENCH, meta
from timebench.cost import PRICES, requests_cost
from timebench.process import end_with_parent
from timebench.results import append_jsonl
from timebench.systems import package_versions

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence
    from multiprocessing.context import SpawnContext, SpawnProcess
    from multiprocessing.queues import Queue
    from multiprocessing.synchronize import Event

    import timelake
    from timebench.config import BenchConfig

RESULTS = BENCH / "results" / "backfill"
TABLE = "plant.readings"
ROLLUPS = {"plant.readings_1h": "1 hour", "plant.readings_1d": "1 day"}
"""The rollups the table has, by the width of their buckets, narrowest first."""
START = int(dt.datetime(2025, 1, 1, tzinfo=dt.UTC).timestamp())
DAY = 86_400
SENSORS = 50
"""Sensors of a machine."""
SCHEMA = pa.schema(
    [
        ("time", pa.timestamp("us", tz="UTC")),
        ("machine", pa.string()),
        ("sensor", pa.string()),
        ("value", pa.float64()),
    ]
)
OnConflict = Literal["existing", "loaded"]
STORE = "aws-s3"
"""Whose prices requests cost."""


@dataclass(frozen=True)
class Shape:
    """The table that the cases run on."""

    machines: int = 40
    days: int = 365
    step: int = 600
    """Seconds between a sensor's readings, in the table and in what is loaded."""

    @property
    def per_day(self) -> int:
        """Readings of a sensor in a day."""
        return DAY // self.step

    @property
    def names(self) -> tuple[str, ...]:
        """The machines that the table has from the beginning."""
        return tuple(f"m{n:04}" for n in range(self.machines))


@dataclass(frozen=True)
class Slice:
    """Readings of whole machines, or of some of a machine's sensors, from day ``first`` on."""

    machines: tuple[str, ...]
    first: int
    days: int
    sensors: tuple[int, ...] = tuple(range(SENSORS))
    offset: int = 0
    """Seconds after the table's own readings."""

    def table(self, shape: Shape) -> pa.Table:
        """The rows in the order of time, as a system exports them."""
        steps = np.arange(self.days * shape.per_day, dtype=np.int64)
        times = START + self.first * DAY + steps * shape.step + self.offset
        series = len(self.machines) * len(self.sensors)
        seed = "/".join((*self.machines, str(self.first), str(self.sensors[0]))).encode()
        rng = np.random.default_rng(list(seed))
        level = rng.uniform(10, 90, series)
        wave = np.sin(times[:, None] / rng.uniform(5_000, 50_000, series)) * 5
        values = np.round(level + wave + rng.normal(0, 0.5, (len(times), series)), 1)

        def names(indices: np.ndarray, values: Sequence[str]) -> pa.Array:
            codes = pa.array(np.tile(indices, len(times)).astype(np.int32))
            return pa.DictionaryArray.from_arrays(codes, pa.array(values)).cast(pa.string())

        columns = [
            pa.array(np.repeat(times, series) * 1_000_000).cast(SCHEMA.field("time").type),
            names(np.repeat(np.arange(len(self.machines)), len(self.sensors)), self.machines),
            names(np.tile(np.arange(len(self.sensors)), len(self.machines)), [f"s{s:02}" for s in self.sensors]),
            pa.array(values.reshape(-1)),
        ]
        return pa.table(columns, schema=SCHEMA)


@dataclass(frozen=True)
class Case:
    """What is loaded, one slice per append, or which rollup is created."""

    slices: tuple[Slice, ...] = ()
    creates: str = ""
    """The width of a rollup to create instead."""


def cases(shape: Shape, batches: int) -> dict[str, Case]:
    """The cases by name; ``batches`` is how many appends the one with many has."""
    months = [(first, min(30, shape.days - first)) for first in range(0, shape.days, 30)]
    pieces = [(day, tuple(range(s, s + 5))) for day in range(0, shape.days, 7) for s in range(0, SENSORS, 5)]
    # Weeks of five sensors each, in a random order. If there are more batches than one machine has, others follow.
    machines = [f"m0005-late{n}" for n in range(-(-batches // len(pieces)))]
    many = [Slice((m,), day, min(7, shape.days - day), sensors) for m in machines for day, sensors in pieces]
    order = np.random.default_rng(1).permutation(batches)
    return {
        "machine": Case((Slice(("m0010-new",), 0, shape.days),)),
        "machine-by-month": Case(tuple(Slice(("m0011-new",), *month) for month in months)),
        "one-sensor": Case((Slice(("m0012-new",), 0, shape.days, (0,)),)),
        "between-readings": Case((Slice(shape.names[-1:], 0, shape.days, offset=shape.step // 2),)),
        "same-readings": Case((Slice(shape.names[:1], 0, shape.days),)),
        "all-for-a-month": Case((Slice(shape.names, -30, 30),)),
        "many-batches": Case(tuple(many[i] for i in order)),
        "level-from-rollup": Case(creates="6 hours"),
        "level-from-rows": Case(creates="30 minutes"),
    }


@dataclass(frozen=True)
class Setup:
    """How a run goes."""

    root: str
    """Where the lake is: a folder, or the URL of one."""
    shape: Shape
    way: str = "inline"
    """``inline``: appends do their maintenance, as by default. ``deferred``: they do none, and the end does all.
    ``once``: as ``deferred``, with all slices in one append.
    ``staged``: the slices are parts of one load, which is published once."""
    pace: float = 1
    """Seconds between live appends."""
    settings: dict[str, str] = field(default_factory=dict)
    """Settings of the table, such as ``compact-cold-after``."""
    rollup_refresh: str = "1m"
    """The rollups' ``refresh_interval``: how often the maintenance of an append refreshes them, or ``off``."""
    live_maintains: bool = True
    """Whether the live appends do maintenance."""
    on_conflict: OnConflict = "existing"
    """With ``staged``: which row counts if the table has one with the same series and time."""


class Phase(TypedDict, total=False):
    """What one phase of a case took."""

    seconds: float
    requests: dict[str, int]
    read_mb: float
    written_mb: float
    usd: float
    peak_rss_mb: int
    """The most memory of the process so far."""
    rows: int
    rows_rewritten: int
    """Rows that compaction read."""
    partitions_compacted: int
    rollup_rows: int
    slowest_append_s: float
    conflict: str
    publish_s: float
    """From the last part to the commit that shows the rows."""
    rollups_s: float
    """The refresh of the rollups after that commit."""


class Meter:
    """Measures the phases of a case by the counters of a lake."""

    def __init__(self, lake: timelake.Lake) -> None:
        self.lake = lake
        self.phases: dict[str, Phase] = {}

    def phase(self, name: str, work: Callable[[], Phase]) -> None:
        """Runs a phase and adds what it took to what it returned. Its commits' last writes belong to it."""
        import timelake

        begin_peak()
        before, started = self.lake.request_stats(), time.monotonic()
        out = work()
        timelake.flush()
        seconds = out.get("seconds", time.monotonic() - started)
        after = self.lake.request_stats()
        kinds = {
            "GET": after["get"] - before["get"],
            "HEAD": after["head"] - before["head"],
            "LIST": after["list"] - before["list"],
            "PUT": after["put"] - before["put"],
            "DELETE": after["delete"] - before["delete"],
        }
        out["seconds"] = round(seconds, 3)
        out["requests"] = kinds
        out["read_mb"] = round((after["bytes_read"] - before["bytes_read"]) / 1e6, 2)
        out["written_mb"] = round((after["bytes_written"] - before["bytes_written"]) / 1e6, 2)
        out["usd"] = round(requests_cost(kinds, 0, PRICES[STORE]), 6)
        out["peak_rss_mb"] = peak_rss_mb()
        self.phases[name] = out


def begin_peak() -> None:
    """Lets ``peak_rss_mb`` begin anew. Only Linux can: elsewhere, it goes on from the peak so far."""
    if sys.platform == "linux":
        Path("/proc/self/clear_refs").write_text("5")


def peak_rss_mb() -> int:
    """The most memory this process had since ``begin_peak``, in MB."""
    if sys.platform == "linux":
        # Not from getrusage: a new process inherits the peak of the one that started it.
        status = Path("/proc/self/status").read_text()
        return round(int(status.split("VmHWM:")[1].split()[0]) * 1024 / 1e6)
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(peak / (1e6 if sys.platform == "darwin" else 1e3))


def open_lake(root: str) -> timelake.Lake:
    """The lake of a run; on S3 with the credentials of the environment or the machine."""
    import timelake

    return timelake.Lake(root)


def buckets_of(width: str) -> str:
    """The query that defines a rollup of the table."""
    return f"""SELECT machine, sensor, time_bucket(INTERVAL '{width}', time) AS bucket,
               sum(value) AS sum_value, count(value) AS n, min(value) AS low, max(value) AS high
        FROM {TABLE} GROUP BY machine, sensor, bucket"""


def create_rollup(name: str, width: str, refresh: str = "1m") -> str:
    """The statement that creates a rollup of the table."""
    return f"CREATE MATERIALIZED ROLLUP {name} AS {buckets_of(width)} WITH (refresh_interval = '{refresh}')"


def prepare(setup: Setup) -> dict[str, float]:
    """Creates the table with its rows and rollups; returns the seconds of each step."""
    shape, lake = setup.shape, open_lake(setup.root)
    properties = {f"timelake.{name}": value for name, value in setup.settings.items()}
    keys = ["machine", "sensor"]
    table = lake.create_table(TABLE, SCHEMA, time_column="time", series_key=keys, properties=properties)
    took, started = {}, time.monotonic()
    for first in range(0, shape.days, 10):
        rows = Slice(shape.names, first, min(10, shape.days - first)).table(shape)
        table.append(rows, maintain=False)
    took["rows"] = time.monotonic() - started
    for name, width in ROLLUPS.items():
        started = time.monotonic()
        lake.sql(create_rollup(name, width, setup.rollup_refresh))
        took[name] = time.monotonic() - started
    return {k: round(v, 2) for k, v in took.items()}


def load(table: timelake.Table, case: Case, shape: Shape, *, maintain: bool, once: bool = False) -> Phase:
    """Appends the case's slices. Making the rows isn't timed, but is in ``peak_rss_mb``."""
    rows_loaded = rewritten = compacted = rolled_up = 0
    seconds = []
    parts = (part.table(shape) for part in case.slices)
    for rows in [pa.concat_tables(parts)] if once else parts:
        started = time.monotonic()
        done = table.append(rows, maintain=None if maintain else False)
        seconds.append(time.monotonic() - started)
        rows_loaded += done["rows"]
        if "maintenance_error" in done:
            raise RuntimeError(done["maintenance_error"])
        if "maintenance" in done:
            rewritten += done["maintenance"]["rows_rewritten"]
            compacted += done["maintenance"]["partitions_compacted"]
            rolled_up += done["maintenance"]["rollup_rows"]
    return {
        "seconds": sum(seconds),
        "slowest_append_s": round(max(seconds), 3),
        "rows": rows_loaded,
        "rows_rewritten": rewritten,
        "partitions_compacted": compacted,
        "rollup_rows": rolled_up,
    }


def stage(table: timelake.Table, case: Case, shape: Shape, on_conflict: OnConflict) -> Phase:
    """Loads the case's slices as the parts of one load, whose last step refreshes the rollups."""
    load = table.load(f"{case.slices[0].machines[0]}-{case.slices[0].first}", on_conflict)
    seconds = []
    for i, part in enumerate(case.slices):
        rows = part.table(shape)
        started = time.monotonic()
        load.add(str(i), rows)
        seconds.append(time.monotonic() - started)
    started = time.monotonic()
    done = load.publish()
    publish = time.monotonic() - started
    commit = done["commit_ms"] / 1000
    return {
        "seconds": sum(seconds) + publish,
        "slowest_append_s": round(max(seconds), 3),
        "publish_s": round(commit, 3),
        "rollups_s": round(publish - commit, 3),
        "rows": done["rows"],
        "rollup_rows": done["maintenance"]["rollup_rows"],
    }


def refresh(lake: timelake.Lake) -> Phase:
    """Brings the rollups up to date, the narrowest first."""
    done = [lake.sql(f"REFRESH MATERIALIZED ROLLUP {name}") for name in ROLLUPS]
    return {"rollup_rows": sum(d["rows"][0].as_py() for d in done)}


def maintain(table: timelake.Table) -> Phase:
    """Compacts the table and does the rest of its maintenance, which can lose against the live appends' compaction."""
    from timelake import ConflictError

    try:
        done = table.maintain()
    except ConflictError as e:
        return {"conflict": str(e)}
    return {"rows_rewritten": done["rows_rewritten"], "partitions_compacted": done["partitions_compacted"]}


def queries(shape: Shape, machine: str) -> dict[str, str]:
    """What a dashboard asks for: a loaded sensor by day, its rows of one day, and one day of all machines."""
    middle = START + shape.days // 2 * DAY
    day = f"time >= to_timestamp({middle}) AND time < to_timestamp({middle + DAY})"
    one = f"machine = '{machine}' AND sensor = 's00'"
    return {
        "by-day": f"""SELECT time_bucket(INTERVAL '1 day', time) AS bucket, max(value) AS high
            FROM {TABLE} WHERE {one} GROUP BY bucket""",
        "rows-of-a-day": f"SELECT time, value FROM {TABLE} WHERE {one} AND {day}",
        "all-of-a-day": f"SELECT machine, max(value) AS high FROM {TABLE} WHERE {day} GROUP BY machine",
    }


def ask(root: str, shape: Shape, machine: str, results: Queue[Any]) -> None:
    """Runs each query in this new process: the first run, and the median of the next five, in milliseconds."""
    end_with_parent()
    out = {}
    lake = open_lake(root)
    lake.table(TABLE)
    for name, sql in queries(shape, machine).items():
        took = []
        for _ in range(6):
            started = time.monotonic()
            lake.sql(sql)
            took.append((time.monotonic() - started) * 1000)
        out[name] = [round(took[0], 1), round(float(np.median(took[1:])), 1)]
    results.put(out)


def check(root: str, case: Case) -> dict[str, int]:
    """Counts the readings of the loaded machines in the table and in each rollup, which have to be the same.

    Live appends go on meanwhile, with later readings: those don't count.
    """
    lake = open_lake(root)
    end = START + max(s.first + s.days for s in case.slices) * DAY
    machines = sorted({m for s in case.slices for m in s.machines})
    of = f"machine IN ({', '.join(repr(m) for m in machines)})"

    def count(what: str, table: str, time_column: str) -> int:
        before = f"{time_column} < to_timestamp({end})"
        return lake.sql(f"SELECT {what} AS n FROM {table} WHERE {of} AND {before}")["n"][0].as_py()

    return {TABLE: count("count(*)", TABLE, "time")} | {name: count("sum(n)", name, "bucket") for name in ROLLUPS}


def differences(root: str) -> dict[str, int]:
    """How many buckets of each rollup differ from those computed anew from the table's rows, over all series.

    Sums may differ by a billionth, since the order of adding differs. The live appends have to be over.
    """
    lake = open_lake(root)
    lake.sql("SET timelake.rollup_routing = false")
    refresh(lake)
    out = {}
    for name, width in ROLLUPS.items():
        out[name] = lake.sql(f"""
            SELECT count(*) AS n FROM ({buckets_of(width)}) a FULL JOIN {name} b
            ON a.machine = b.machine AND a.sensor = b.sensor AND a.bucket = b.bucket
            WHERE a.bucket IS NULL OR b.bucket IS NULL OR a.n <> b.n OR a.low <> b.low OR a.high <> b.high
               OR abs(a.sum_value - b.sum_value) > 1e-9 * greatest(abs(a.sum_value), 1)""")["n"][0].as_py()
    return out


def run_case(setup: Setup, case: Case, results: Queue[Any]) -> None:
    """The process of a case."""
    end_with_parent()
    root, shape = setup.root, setup.shape
    lake = open_lake(root)
    table = lake.table(TABLE)
    meter = Meter(lake)
    if case.creates:
        name = f"{TABLE}_{case.creates.replace(' ', '_')}"
        meter.phase("create", lambda: {"rollup_rows": lake.sql(create_rollup(name, case.creates))["rows"][0].as_py()})
        lake.sql(f"DROP MATERIALIZED ROLLUP {name}")
        results.put({"phases": meter.phases} | level_source(root, case.creates))
        return
    machine = case.slices[0].machines[0]
    neighbours = rows_beside(table, case)
    asked = {}
    if setup.way == "staged":
        meter.phase("load", lambda: stage(table, case, shape, setup.on_conflict))
    else:
        meter.phase("load", lambda: load(table, case, shape, maintain=setup.way == "inline", once=setup.way == "once"))
    asked["loaded"] = in_process(ask, root, shape, machine)
    meter.phase("refresh", lambda: refresh(lake))
    asked["refreshed"] = in_process(ask, root, shape, machine)
    before = live_files(table)
    meter.phase("maintain", lambda: maintain(table))
    asked["maintained"] = in_process(ask, root, shape, machine)
    results.put(
        {"phases": meter.phases, "queries_ms": asked, "files": [before, live_files(table)], "rows_beside": neighbours}
    )


def rows_beside(table: timelake.Table, case: Case) -> int:
    """The rows that the table has in the days that the case loads into."""
    days = {START + day * DAY for s in case.slices for day in range(s.first, s.first + s.days)}
    names = {f"{dt.datetime.fromtimestamp(day, dt.UTC):%Y-%m-%d}" for day in days}
    return sum(p["rows"] for p in table.info()["partitions"] if p["partition"] in names)


def split(total: int, needed: int, beside: int) -> dict[str, int]:
    """Splits the rows that were written again by cause.

    These are the loaded ones (or their buckets), once; those beside them, in the same files or buckets, once; and what
    further passes wrote of either.
    """
    own = min(total, needed)
    whole = min(total - own, beside)
    return {"total": total, "loaded": own, "beside": whole, "repeated": total - own - whole}


def buckets(root: str, case: Case) -> tuple[int, int]:
    """The rows of all rollups in the days that the case loads into: of the loaded machines, and of the others."""
    first = START + min(s.first for s in case.slices) * DAY
    last = START + max(s.first + s.days for s in case.slices) * DAY
    of = ", ".join(repr(m) for m in sorted({m for s in case.slices for m in s.machines}))
    lake, own, all_rows = open_lake(root), 0, 0
    for name in ROLLUPS:
        rows = lake.sql(f"""SELECT count(*) AS n, count(*) FILTER (WHERE machine IN ({of})) AS own FROM {name}
            WHERE bucket >= to_timestamp({first}) AND bucket < to_timestamp({last})""")
        own, all_rows = own + rows["own"][0].as_py(), all_rows + rows["n"][0].as_py()
    return own, all_rows - own


def by_cause(root: str, case: Case, out: dict[str, Any], live: Sequence[Appended]) -> dict[str, object]:
    """What compaction read and the rollups computed for a case, by cause.

    The live appends' share is in it, since they do what the load leaves behind, and also by itself (``by_live``). It
    includes the work for their own day.
    """
    phases = out["phases"].values()
    live_rows, live_buckets = sum(a.rows_rewritten for a in live), sum(a.rollup_rows for a in live)
    rewritten = sum(p.get("rows_rewritten", 0) for p in phases) + live_rows
    computed = sum(p.get("rollup_rows", 0) for p in phases) + live_buckets
    return {
        "rewritten": split(rewritten, out["phases"]["load"]["rows"], out["rows_beside"]) | {"by_live": live_rows},
        "rolled_up": split(computed, *buckets(root, case)) | {"by_live": live_buckets},
    }


def level_source(root: str, width: str) -> dict[str, object]:
    """Which tables a query of a level's buckets reads, and its seconds without the writing of a rollup."""
    lake, query = open_lake(root), buckets_of(width)
    plan = "\n".join(str(value) for column in lake.sql(f"EXPLAIN {query}").to_pydict().values() for value in column)
    names = [name for name in (*ROLLUPS, TABLE) if f"{name}/" in plan.replace(".", "/") or name in plan]
    started = time.monotonic()
    lake.sql(f"SELECT count(*) AS buckets, sum(n) AS n FROM ({query})")
    return {"plan": plan, "plan_names": names, "query_s": round(time.monotonic() - started, 3)}


def put_differences(root: str, results: Queue[Any]) -> None:
    """The process that compares, so that its memory isn't in that of a case."""
    end_with_parent()
    results.put(differences(root))


def live_files(table: timelake.Table) -> int:
    """How many live data files the newest version of the table has."""
    table.refresh()
    return table.info()["files"]


def spawn() -> SpawnContext:
    """New processes open their own connections and caches, as a job does."""
    return mp.get_context("spawn")


def in_process(target: Callable[..., None], *args: object) -> Any:  # noqa: ANN401 (whatever the target puts there)
    """Runs ``target`` in a process of its own, and returns what it puts into the queue it gets as the last argument."""
    results: Queue[Any] = spawn().Queue()
    process = spawn().Process(target=target, args=(*args, results))
    process.start()
    while process.is_alive() and results.empty():
        process.join(0.05)
    if results.empty() and process.exitcode:
        msg = f"the process ended with {process.exitcode}"
        raise RuntimeError(msg)
    out = results.get(timeout=10)
    process.join()
    return out


class Appended(NamedTuple):
    """A live append: when it began (by the wall clock), its seconds, and what its maintenance did."""

    began: float
    seconds: float
    rows_rewritten: int = 0
    rollup_rows: int = 0
    commit_s: float = 0
    maintain_s: float = 0
    error: str = ""
    """Why it or its maintenance failed, if one did."""
    stored: bool = True
    """Whether its rows are in the table."""


@dataclass
class Live:
    """Live appends: a reading of every sensor of the table each ``pace`` seconds, in a process of its own."""

    process: SpawnProcess
    stop: Event
    results: Queue[Any] = field(repr=False)

    @classmethod
    def start(cls, setup: Setup) -> Live:
        """Starts the process."""
        stop, results = spawn().Event(), spawn().Queue()
        process = spawn().Process(target=append_live, args=(setup, stop, results))
        process.start()
        return cls(process, stop, results)

    def finish(self) -> list[Appended]:
        """Stops it, and returns its appends."""
        self.stop.set()
        while self.process.is_alive() and self.results.empty():
            self.process.join(0.05)
        if self.results.empty() and self.process.exitcode:
            msg = f"the live appends ended with {self.process.exitcode}"
            raise RuntimeError(msg)
        out = self.results.get(timeout=10)
        self.process.join()
        return out


def append_live(setup: Setup, stop: Event, results: Queue[Any]) -> None:
    """Appends the readings of one moment after another, from the end of the table on, until ``stop`` is set."""
    end_with_parent()
    shape, table = setup.shape, open_lake(setup.root).table(TABLE)
    maintain = None if setup.live_maintains else False
    day = Slice(shape.names, shape.days, 1).table(shape)
    series = shape.machines * SENSORS
    from timelake import ConflictError

    out: list[Appended] = []
    while not stop.is_set():
        began, started = time.time(), time.monotonic()
        try:
            done = table.append(day.slice(len(out) % shape.per_day * series, series), maintain=maintain)
        except ConflictError as e:
            out.append(Appended(began, round(time.monotonic() - started, 4), error=str(e), stored=False))
            continue
        took, commit = time.monotonic() - started, round(done["commit_ms"] / 1000, 4)
        did = done.get("maintenance")
        counts = (
            (did["rows_rewritten"], did["rollup_rows"], commit, round(did["seconds"], 4)) if did else (0, 0, commit, 0)
        )
        # The rows are in the table also if the maintenance after them failed.
        out.append(Appended(began, round(took, 4), *counts, done.get("maintenance_error", "")))
        stop.wait(max(0.0, setup.pace - took))
    results.put(out)


def latencies(appends: Sequence[Appended], begin: float, end: float) -> dict[str, object]:
    """The live appends that began in a span of time.

    How many, their median, p95, p99, and slowest in seconds, the rows that their maintenance wrote again, and the
    slowest one itself. ``seconds`` has those of all, so that several runs can be taken together.
    """
    chosen = [a for a in appends if begin <= a.began < end]
    took = [a.seconds for a in chosen]
    if not took:
        return {"appends": 0}
    p50, p95, p99 = np.percentile(took, [50, 95, 99])
    return {
        "appends": len(took),
        "p50_s": round(float(p50), 3),
        "p95_s": round(float(p95), 3),
        "p99_s": round(float(p99), 3),
        "max_s": round(max(took), 3),
        "rows_rewritten": sum(a.rows_rewritten for a in chosen),
        "rollup_rows": sum(a.rollup_rows for a in chosen),
        "slowest": max(chosen, key=lambda a: a.seconds)._asdict(),
        "maintenance_errors": sorted({a.error for a in chosen if a.error}),
        "maintenance_failed": sum(bool(a.error) and a.stored for a in chosen),
        "not_stored": sum(not a.stored for a in chosen),
        "seconds": took,
    }


def records(setup: Setup, chosen: dict[str, Case]) -> Iterator[dict[str, object]]:
    """Prepares the table and runs the cases in turn, beside the live appends."""
    root = setup.root
    yield {"kind": "prepared", "seconds": prepare(setup)}
    live = Live.start(setup)
    began = time.time()
    time.sleep(20)
    spans, loaded = {"nothing": (began + 5, time.time())}, {}
    for name, case in chosen.items():
        out: dict[str, object] = {"kind": "backfill", "case": name, "way": setup.way}
        began = time.time()
        try:
            out |= in_process(run_case, setup, case)
        except RuntimeError as e:
            out["error"] = str(e)
        spans[name] = (began, time.time())
        if case.slices and "error" not in out:
            counted = check(root, case)
            out |= {"readings": counted, "ok": len(set(counted.values())) == 1}
            loaded[name] = out
        yield out
    appends = live.finish()
    differ = in_process(put_differences, root)
    yield {"kind": "values", "way": setup.way, "differ": differ, "ok": not any(differ.values())}
    during = {name: latencies(appends, *span) for name, span in spans.items()}
    yield {"kind": "live", "way": setup.way, "during": during}
    for name, out in loaded.items():
        beside = [a for a in appends if spans[name][0] <= a.began < spans[name][1]]
        yield {"kind": "causes", "case": name, "way": setup.way} | by_cause(root, chosen[name], out, beside)


def run(setup: Setup, chosen: dict[str, Case], config: BenchConfig) -> Path:
    """Runs the cases on a new table, printing each result; returns the results file."""
    started, shape = dt.datetime.now(dt.UTC), setup.shape
    path = RESULTS / f"{started:%Y%m%dT%H%M%SZ}-{setup.way}.jsonl"
    header: dict[str, object] = {
        "kind": "run",
        "started": started.isoformat(timespec="seconds"),
        "store": "s3" if setup.root.startswith("s3://") else "local",
        "commit": meta.commit(),
        "dirty": meta.dirty(),
        "machine": meta.machine(config.machine),
        "versions": package_versions("timelake"),
        "build": meta.build(meta.library()),
        "machines": shape.machines,
        "sensors": SENSORS,
        "days": shape.days,
        "step_s": shape.step,
        "live_pace_s": setup.pace,
        "live_maintains": setup.live_maintains,
        "settings": setup.settings,
        "rollup_refresh": setup.rollup_refresh,
    }
    append_jsonl(path, header)
    for record in records(setup, chosen):
        append_jsonl(path, record)
        print(json.dumps(record), flush=True)
    return path
