"""Many writers on one table: N processes that append at once, as one function per shard of a stream would.

``timebench writers`` runs one case per writer count and pace. In each, every writer appends its own batches to a new
table, closed loop (the next as soon as the last committed) or paced, and sends some batches a second time, as an
at-least-once source does. Then every row is checked: each must be in the table exactly once, with its value. One more
case lets a writer wait, holding its table, while another commits often enough that maintenance deletes the metadata
files of the version it holds, as a function between two bursts does.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import multiprocessing as mp
import random
import sys
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal, TypedDict

import numpy as np
import pyarrow as pa

from timebench import BENCH, meta
from timebench.cost import PRICES, requests_cost
from timebench.process import end_with_parent
from timebench.results import append_jsonl
from timebench.s3 import S3Endpoint
from timebench.systems import package_versions, store_options
from timebench.targets import Place, Target
from timebench.worker import request_kinds

if TYPE_CHECKING:
    from collections.abc import Sequence
    from multiprocessing.queues import Queue
    from multiprocessing.sharedctypes import Synchronized
    from multiprocessing.synchronize import Barrier
    from pathlib import Path

    import timelake
    from timebench.config import BenchConfig

RESULTS = BENCH / "results" / "writers"
START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
SCHEMA = pa.schema([("time", pa.timestamp("us", tz="UTC")), ("device_id", pa.string()), ("value", pa.float64())])
MAX_FAILURES = 50
"""Failed appends after which a writer stops: something else than contention is wrong."""
GRACE_S = 300
"""How long the writers may take to start, and to finish their last append."""
VERSION_CHECK_S = 1.0
"""How long a lake may read the version it has without looking for a newer one (``timelake.version-check-interval``)."""


@dataclass(frozen=True)
class Case:
    """One measurement: how many writers, how often each appends, and what."""

    writers: int
    pace: float
    """Seconds between a writer's appends (varied by 30% either way); 0 is a closed loop."""
    seconds: float = 20
    rows: int = 5000
    """Rows per batch."""
    series: int = 50
    """Series of each writer."""
    redeliver: float = 0.2
    """Share of batches appended a second time under the same batch id."""
    idle: int = 0
    """Commits the other writers make while the first one waits after its first batch; ``seconds`` start after it."""

    def batch(self, writer: int, number: int) -> pa.Table:
        """A writer's batch: the next ``rows / series`` seconds of its series, with the batch number as the value."""
        steps = self.rows // self.series
        first = int(START.timestamp()) + number * steps
        seconds = np.repeat(np.arange(first, first + steps, dtype=np.int64), self.series)
        devices = pa.DictionaryArray.from_arrays(
            pa.array(np.tile(np.arange(self.series, dtype=np.int32), steps)),
            pa.array([f"w{writer}-d{d}" for d in range(self.series)]),
        )
        columns = [
            pa.array(seconds * 1_000_000).cast(SCHEMA.field("time").type),
            devices.cast(pa.string()),
            np.full(steps * self.series, float(number)),
        ]
        return pa.table(columns, schema=SCHEMA)


@dataclass
class Appends:
    """What one writer did."""

    writer: int
    batches: int = 0
    seconds: list[float] = field(default_factory=list)
    """How long each batch took to be in the table, retries included."""
    attempts: list[int] = field(default_factory=list)
    """Commit attempts of each append that succeeded."""
    versions: list[int] = field(default_factory=list)
    """The table version each of its commits made."""
    conflicts: int = 0
    """Appends that gave up (``ConflictError``); the writer sent the batch again."""
    errors: list[str] = field(default_factory=list)
    """Other failures."""
    redelivered: int = 0
    unrecognized: int = 0
    """Redelivered batches that were committed again: their batch id was forgotten. Deduplication hides the rows."""
    maintenance_errors: list[str] = field(default_factory=list)
    """Inline maintenance that failed after its append had committed: put off, not data lost."""
    rows_rewritten: int = 0
    """Rows inline compaction read."""


class CaseRecord(TypedDict, total=False):
    """One case, as a line of a results file."""

    kind: Literal["writers"]
    writers: int
    pace_s: float
    idle: int
    seconds: float
    """From the shared start to the last writer's last append."""
    commits: int
    commits_per_s: float
    rows_per_s: int
    p50_s: float
    p95_s: float
    max_s: float
    attempts_mean: float
    attempts_max: int
    gave_up: int
    redelivered: int
    unrecognized: int
    maintenance_failures: int
    """Appends whose inline maintenance failed after the commit (a later append runs it again)."""
    maintenance_error: str
    """The first of them."""
    rewritten: float
    """Rows inline compaction read for each row appended."""
    requests: int
    requests_per_commit: float
    kinds: dict[str, int]
    uploaded_bytes: int
    usd: float
    rows_expected: int
    rows_missing: int
    rows_twice: int
    rows_wrong: int
    missing_by_writer: dict[str, int]
    """Of the writers whose rows aren't all there: how many are missing."""
    versions_twice: int
    """Table versions that two appends both say they made: the commits of one of them are lost."""
    reader_behind: int
    """Rows that a lake opened before the case doesn't see after it."""
    ok: bool
    """Whether every row is in the table exactly once with its value, a reader open all along sees them too, and
    nothing failed but conflicts."""
    error: str


def open_lake(place: Place) -> timelake.Lake:
    """The lake of a run."""
    import timelake

    return timelake.Lake(place.root, storage_options=store_options(place, S3Endpoint.object_store_options) or None)


@dataclass(frozen=True)
class Job:
    """What the writers of a case share."""

    place: Place
    table: str
    case: Case
    barrier: Barrier
    commits: Synchronized[int]
    """Batches committed by all writers."""
    until: Synchronized[float]
    """When the writers stop (``time.monotonic``, which all processes share), once that is known."""


class Writer:
    """One writer of a case."""

    def __init__(self, job: Job, number: int) -> None:
        self.job = job
        self.case = job.case
        self.rng = random.Random(number)  # noqa: S311 (pacing, not a secret)
        self.table = open_lake(job.place).table(job.table)
        self.out = Appends(number)

    def append(self, data: pa.Table, batch_id: str) -> bool:
        """Appends a batch, again after each failure as an event source does; returns whether it was a duplicate."""
        from timelake import ConflictError

        out = self.out
        while True:
            try:
                done = self.table.append(data, batch_id=batch_id)
            except ConflictError:
                out.conflicts += 1
            except Exception as e:  # noqa: BLE001 (counted and reported)
                out.errors.append(f"{type(e).__name__}: {e}"[:300])
            else:
                out.attempts.append(done["attempts"])
                if "maintenance_error" in done:
                    out.maintenance_errors.append(done["maintenance_error"][:300])
                out.rows_rewritten += done["maintenance"]["rows_rewritten"] if "maintenance" in done else 0
                if not done["duplicate"]:
                    out.versions.append(done["version"])
                return done["duplicate"]
            if out.conflicts + len(out.errors) >= MAX_FAILURES:
                msg = "too many failed appends"
                raise RuntimeError(msg)

    def next_batch(self) -> None:
        """Appends the next batch, and some batches a second time."""
        out = self.out
        data, batch_id = self.case.batch(out.writer, out.batches), f"{out.writer}-{out.batches}"
        began = time.monotonic()
        self.append(data, batch_id)
        out.seconds.append(time.monotonic() - began)
        out.batches += 1
        with self.job.commits.get_lock():
            self.job.commits.value += 1
        if self.rng.random() < self.case.redeliver:
            out.redelivered += 1
            out.unrecognized += not self.append(data, batch_id)

    def start_the_clock(self) -> None:
        """Lets the writers go on for ``seconds`` from now."""
        self.job.until.value = time.monotonic() + self.case.seconds

    def wait_for_the_others(self) -> None:
        """Holds the table while the others make ``idle`` commits."""
        enough = self.job.commits.value + self.case.idle
        while self.job.commits.value < enough:
            time.sleep(0.05)

    def run(self) -> None:
        """Appends until the time is up."""
        case = self.case
        self.job.barrier.wait(GRACE_S)
        if not case.idle:
            self.start_the_clock()
        elif self.out.writer == 0:
            self.next_batch()
            self.wait_for_the_others()
            self.start_the_clock()
        time.sleep(self.rng.random() * case.pace)
        while (started := time.monotonic()) < (self.job.until.value or math.inf):
            self.next_batch()
            if case.pace:
                time.sleep(max(0.0, case.pace * self.rng.uniform(0.7, 1.3) - (time.monotonic() - started)))


def write(job: Job, number: int, results: Queue[Appends]) -> None:
    """One writer process: appends until the time is up, then reports."""
    end_with_parent()
    writer = Writer(job, number)
    try:
        writer.run()
    except RuntimeError as e:
        writer.out.errors.append(str(e))
    results.put(writer.out)


def run_case(place: Place, table: str, case: Case) -> CaseRecord:
    """Runs one case on a new table and checks the table."""
    lake = open_lake(place)
    # Without dedup: a table with it leaves out rows written twice, and the check wouldn't find them.
    lake.create_table(table, SCHEMA, time_column="time", series_key=["device_id"], dedup=False)
    count = f"SELECT count(*) AS n FROM {table}"
    lake.sql(count)  # from here on, this lake has a version of the table loaded, like a dashboard left open
    looked = time.monotonic()
    context = mp.get_context("spawn")  # each writer opens its own connections and caches, as a function does
    results: Queue[Appends] = context.Queue()
    barrier = context.Barrier(case.writers + 1)
    job = Job(place, table, case, barrier, context.Value("q", 0), context.Value("d", 0.0))
    processes = [context.Process(target=write, args=(job, w, results), daemon=True) for w in range(case.writers)]
    for p in processes:
        p.start()
    barrier.wait(GRACE_S)
    before = place.s3.stats() if place.s3 else None
    started = time.monotonic()
    done = [results.get(timeout=case.seconds + case.idle + GRACE_S) for _ in processes]
    seconds = time.monotonic() - started
    for p in processes:
        p.join(GRACE_S)
    out = summary(case, done, seconds)
    if place.s3 and before is not None:
        after = place.s3.stats()
        requests = after["requests"] - before["requests"]
        kinds = request_kinds(before, after)
        out.update(
            requests=requests,
            requests_per_commit=round(requests / max(out["commits"], 1), 1),
            kinds=kinds,
            uploaded_bytes=after["uploaded"] - before["uploaded"],
        )
        if prices := PRICES.get(place.target.name):
            out["usd"] = round(requests_cost(kinds, 0, prices), 6)
    out.update(check(open_lake(place), table, case, done))  # a new lake: only that is sure to read the newest version
    rows = out["rows_expected"] - out["rows_missing"]
    time.sleep(max(0.0, looked + VERSION_CHECK_S - time.monotonic()))
    out["reader_behind"] = rows - lake.sql(count)["n"][0].as_py()
    problems = ("rows_missing", "rows_twice", "rows_wrong", "versions_twice", "reader_behind", "error")
    out["ok"] = not any(out.get(p) for p in problems)
    return out


def summary(case: Case, done: Sequence[Appends], seconds: float) -> CaseRecord:
    """The writers' measurements together."""
    latencies = [s for w in done for s in w.seconds]
    attempts = [a for w in done for a in w.attempts]
    commits = len(latencies)
    p50, p95 = np.percentile(latencies, [50, 95]) if latencies else (0.0, 0.0)
    out: CaseRecord = {
        "kind": "writers",
        "writers": case.writers,
        "pace_s": case.pace,
        "idle": case.idle,
        "seconds": round(seconds, 2),
        "commits": commits,
        "commits_per_s": round(commits / seconds, 2),
        "rows_per_s": round(commits * case.rows / seconds),
        "p50_s": round(float(p50), 4),
        "p95_s": round(float(p95), 4),
        "max_s": round(max(latencies, default=0.0), 4),
        "attempts_mean": round(sum(attempts) / max(len(attempts), 1), 2),
        "attempts_max": max(attempts, default=0),
        "gave_up": sum(w.conflicts for w in done),
        "redelivered": sum(w.redelivered for w in done),
        "unrecognized": sum(w.unrecognized for w in done),
        "maintenance_failures": sum(len(w.maintenance_errors) for w in done),
        "rewritten": round(sum(w.rows_rewritten for w in done) / max(commits * case.rows, 1), 2),
    }
    if postponed := [e for w in done for e in w.maintenance_errors]:
        out["maintenance_error"] = postponed[0]
    if errors := [e for w in done for e in w.errors]:
        out["error"] = f"{len(errors)} failed appends, first: {errors[0]}"
    return out


def check(lake: timelake.Lake, table: str, case: Case, done: Sequence[Appends]) -> CaseRecord:
    """Compares every row of the table with what the writers appended."""
    found = lake.sql(f"SELECT device_id, time, value FROM {table}")
    steps = case.rows // case.series
    names = {f"w{w.writer}-d{d}": i for i, (w, d) in enumerate((w, d) for w in done for d in range(case.series))}
    longest = max((w.batches for w in done), default=0) * steps
    devices = found["device_id"].cast(pa.string()).combine_chunks().dictionary_encode()
    row_series = np.array([names.get(d, -1) for d in devices.dictionary.to_pylist()], np.int64)[devices.indices]
    row_step = found["time"].cast(pa.int64()).to_numpy() // 1_000_000 - int(START.timestamp())
    known = (row_series >= 0) & (row_step >= 0) & (row_step < longest)
    seen = np.bincount(row_series[known] * max(longest, 1) + row_step[known], minlength=len(names) * longest)
    seen = seen.reshape(len(names), longest)
    expected = np.concatenate(
        [np.broadcast_to(np.arange(longest) < w.batches * steps, (case.series, longest)) for w in done]
    )
    right = found["value"].to_numpy() == row_step // steps
    missing = expected & (seen == 0)
    by_writer = missing.reshape(len(done), -1).sum(axis=1)
    versions = [v for w in done for v in w.versions]
    return {
        "rows_expected": int(expected.sum()),
        "rows_missing": int(missing.sum()),
        "missing_by_writer": {f"w{w.writer}": int(n) for w, n in zip(done, by_writer, strict=True) if n},
        "versions_twice": len(versions) - len(set(versions)),
        "rows_twice": int((seen > 1).sum()),
        "rows_wrong": int((~known).sum() + (known & ~right).sum() + (~expected & (seen > 0)).sum()),
    }


def run(target: Target, cases: Sequence[Case], config: BenchConfig, ttfb_ms: int = 0, label: str = "") -> Path:
    """Runs the cases in turn, printing each; returns the results file."""
    started = dt.datetime.now(dt.UTC)
    name = f"{started:%Y%m%dT%H%M%SZ}"
    place = Place(target, f"writers-{name}", "timelake", config=config)
    path = RESULTS / f"{name}-{target.name}.jsonl"
    header: dict[str, object] = {
        "kind": "run",
        "started": started.isoformat(timespec="seconds"),
        "target": target.name,
        "commit": meta.commit(),
        "dirty": meta.dirty(),
        "machine": meta.machine(config.machine),
        "versions": package_versions("timelake"),
        "build": meta.build(meta.library()),
        "rows_per_batch": cases[0].rows,
        "series_per_writer": cases[0].series,
        "redeliver": cases[0].redeliver,
    }
    if target.s3:
        header["ttfb_ms"] = ttfb_ms
    if label:
        header["label"] = label
    append_jsonl(path, header)
    place.clear()
    for i, case in enumerate(cases):
        record = run_case(place, f"bench.w{case.writers}_{i}", case)
        append_jsonl(path, record)
        print(json.dumps(record), flush=True)
    try:
        place.clear()
    except OSError as e:  # the results are written: a busy store that refuses a delete doesn't make them wrong
        print(f"left {place.root} behind: {e}", file=sys.stderr)
    return path
