"""Many writers on one table: N processes that append at once, as one function per shard of a stream would.

``timebench writers`` runs one case per writer count and pace. In each, every writer appends its own batches to a new
table, closed loop (the next as soon as the last committed) or paced, and sends some batches a second time, as an
at-least-once source does. Then every row is checked: each must be in the table exactly once, with its value.
"""

from __future__ import annotations

import datetime as dt
import json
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
from timebench.results import append_jsonl
from timebench.s3 import S3Endpoint
from timebench.systems import package_versions, store_options
from timebench.targets import Place, Target
from timebench.worker import request_kinds

if TYPE_CHECKING:
    from collections.abc import Sequence
    from multiprocessing.queues import Queue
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
    ok: bool
    """Whether every row is in the table exactly once with its value, and nothing failed but conflicts."""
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


def write(job: Job, writer: int, barrier: Barrier, results: Queue[Appends]) -> None:
    """One writer process: appends until the time is up, then reports."""
    from timelake import ConflictError

    case, out = job.case, Appends(writer)
    rng = random.Random(writer)  # noqa: S311 (pacing, not a secret)
    handle = open_lake(job.place).table(job.table)

    def append(data: pa.Table, batch_id: str) -> bool:
        """Appends a batch, again after each failure as an event source does; returns whether it was a duplicate."""
        while True:
            try:
                done = handle.append(data, batch_id=batch_id)
            except ConflictError:
                out.conflicts += 1
            except Exception as e:  # noqa: BLE001 (counted and reported)
                out.errors.append(f"{type(e).__name__}: {e}"[:300])
            else:
                out.attempts.append(done["attempts"])
                if "maintenance_error" in done:
                    out.maintenance_errors.append(done["maintenance_error"][:300])
                out.rows_rewritten += done["maintenance"]["rows_rewritten"] if "maintenance" in done else 0
                return done["duplicate"]
            if out.conflicts + len(out.errors) >= MAX_FAILURES:
                msg = "too many failed appends"
                raise RuntimeError(msg)

    barrier.wait(GRACE_S)
    until = time.monotonic() + case.seconds
    time.sleep(rng.random() * case.pace)
    try:
        while (started := time.monotonic()) < until:
            data, batch_id = case.batch(writer, out.batches), f"{writer}-{out.batches}"
            began = time.monotonic()
            append(data, batch_id)
            out.seconds.append(time.monotonic() - began)
            out.batches += 1
            if rng.random() < case.redeliver:
                out.redelivered += 1
                out.unrecognized += not append(data, batch_id)
            if case.pace:
                time.sleep(max(0.0, case.pace * rng.uniform(0.7, 1.3) - (time.monotonic() - started)))
    except RuntimeError as e:
        out.errors.append(str(e))
    results.put(out)


def run_case(place: Place, table: str, case: Case) -> CaseRecord:
    """Runs one case on a new table and checks the table."""
    lake = open_lake(place)
    lake.create_table(table, SCHEMA, time_column="time", series_key=["device_id"], dedup=True)
    context = mp.get_context("spawn")  # each writer opens its own connections and caches, as a function does
    results: Queue[Appends] = context.Queue()
    barrier = context.Barrier(case.writers + 1)
    processes = [
        context.Process(target=write, args=(Job(place, table, case), w, barrier, results), daemon=True)
        for w in range(case.writers)
    ]
    for p in processes:
        p.start()
    barrier.wait(GRACE_S)
    before = place.s3.stats() if place.s3 else None
    started = time.monotonic()
    done = [results.get(timeout=case.seconds + GRACE_S) for _ in processes]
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
    out.update(check(lake, table, case, done))
    out["ok"] = not (out["rows_missing"] or out["rows_twice"] or out["rows_wrong"] or "error" in out)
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
    return {
        "rows_expected": int(expected.sum()),
        "rows_missing": int((expected & (seen == 0)).sum()),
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
