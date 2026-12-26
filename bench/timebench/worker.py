"""Runs one query, or one client of the concurrency phase, in a fresh process (started by ``timebench.harness``).

It prints its measurements as one JSON line.

    python -m timebench.worker '{"system": "iceberg", "reader": "duckdb", "target": "local", "dataset": ..., "runs": 2}'

The SQL comes on stdin. The query runs once ("first run": cold metadata, footers and data in this process) and then
``runs`` more times. ``timed`` is the clock: it covers sending the query and taking its whole answer, and nothing else.
What the query needs is imported before, and the answer is checked after. Settings come from the environment
(``BenchConfig``), which the harness sets.
"""

from __future__ import annotations

import json
import resource
import sys
import time
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Literal, NotRequired, TypedDict, TypeVar

from timebench.config import BenchConfig
from timebench.systems import Cached, load_libraries, look, systems
from timebench.targets import Place, Target, Tuning

if TYPE_CHECKING:
    from collections.abc import Callable

    from timebench.results import QueryRecord
    from timebench.s3 import ProxyStats
    from timebench.systems import System


T = TypeVar("T")

MODULES_NOTED = 5
"""How many of the modules loaded while a query was timed its record names."""


class Job(TypedDict):
    """What a worker process runs: a reader of one system's tables, and the query or client loop to run on it."""

    system: str
    reader: str
    target: str
    dataset: str
    tuning: Tuning
    runs: NotRequired[int]
    """Repeat runs after the first run (single queries)."""
    count: NotRequired[bool]
    """Whether to count the query's requests (default: yes, where the proxy counts the system's traffic)."""
    mode: NotRequired[Literal["client", "reads", "export"]]
    """A dashboard client, a stream of reads (``reads.py``), or an export (``export.py``), not a single query."""
    queries: NotRequired[list[dict[str, str]]]
    """A client's queries (``name``, ``sql``)."""
    seconds: NotRequired[float]
    """How long a client queries."""
    offset: NotRequired[int]
    """The query a client starts at."""


class ClientResult(TypedDict):
    """What a dashboard client prints."""

    setup_s: float
    latencies: list[tuple[str, float]]
    """Query name and seconds, of every query it finished."""
    errors: list[str]
    finished: int
    """Queries that finished within the seconds (the last one may run past them)."""


class ReadResult(TypedDict):
    """What one read of a stream measured."""

    name: str
    seconds: float
    """The first read's include opening the reader."""
    rows: int
    sums: list[float | None] | None
    requests: NotRequired[int]
    bytes: NotRequired[int]
    cache: NotRequired[tuple[int, int, int]]
    """Blocks the reader's cache had in memory, had on disk, and fetched."""


class ExportJob(TypedDict):
    """What to export, on stdin."""

    select: str
    destination: str
    """A file: its path, or its ``s3://`` URL."""
    format: str
    """``parquet`` or ``csv``."""


class ExportResult(TypedDict):
    """What one export measured."""

    began: float
    """Epoch seconds."""
    seconds: float
    peak_mb: int
    opened_mb: int
    """The most memory before the export began, the reader open."""
    requests: NotRequired[int]
    kinds: NotRequired[dict[str, int]]
    read_bytes: NotRequired[int]
    uploaded_bytes: NotRequired[int]


class WorkerError(RuntimeError):
    """A process ended without measurements; says why."""


def job_for(system: System, reader: str) -> Job:
    """A job on a system's tables with one of its readers; add what to run."""
    place = system.place
    return {
        "system": system.name,
        "reader": reader,
        "target": place.target.name,
        "dataset": place.dataset,
        "tuning": place.tuning,
    }


def place_of(job: Job, config: BenchConfig) -> Place:
    """Where the job's tables are."""
    return Place(Target(job["target"]), job["dataset"], job["system"], Tuning(job["tuning"]), config=config)


def command(job: Job) -> list[str]:
    """The command that runs a job in a fresh worker process."""
    return [sys.executable, "-m", "timebench.worker", json.dumps(job)]


def failure(stderr: str) -> str:
    """Why a process failed, from its stderr: the last line that names an error, else the last line."""
    lines = stderr.strip().splitlines() or ["?"]
    return next((line for line in reversed(lines) if "Error" in line or "Exception" in line), lines[-1])


def measurements(code: int | None, stdout: str, stderr: str) -> object:
    """What a finished worker (or a reader's own command) measured: the JSON of the last line it printed."""
    if code != 0:
        raise WorkerError(failure(stderr))
    last = (stdout.strip().splitlines() or [""])[-1]
    try:
        return json.loads(last)
    except ValueError:
        msg = f"the process printed no measurements, but {last[:100]!r}"
        raise WorkerError(msg) from None


def request_kinds(before: ProxyStats, after: ProxyStats) -> dict[str, int]:
    """Requests by kind between two proxy snapshots (kinds that didn't change are left out)."""
    old = before.get("kinds", {})
    return {k: n - old.get(k, 0) for k, n in after.get("kinds", {}).items() if n != old.get(k, 0)}


class Clock:
    """Times queries, and notes the modules that were loaded meanwhile: there should be none (``load_libraries``)."""

    def __init__(self) -> None:
        self.loaded: list[str] = []

    def timed(self, work: Callable[[], T]) -> tuple[T, float]:
        """Runs ``work``: what it returned, and its seconds."""
        before = set(sys.modules)
        start = time.perf_counter()
        done = work()
        seconds = time.perf_counter() - start
        self.loaded += sorted(set(sys.modules) - before)
        return done, seconds


def single(job: Job, sql: str, config: BenchConfig) -> QueryRecord:
    """One query: a first run, then ``runs`` repeats, with request counts when the proxy counts them."""
    place = place_of(job, config)
    system = systems()[job["system"]]
    counted = system.on_s3(place.target) and job.get("count", True)
    load_libraries(system)
    clock = Clock()
    setup_start = time.perf_counter()
    run = system.open_reader(job["reader"], place, place.load_state())
    setup_s = time.perf_counter() - setup_start
    times: list[float] = []
    requests: list[int] = []
    nbytes: list[int] = []
    kinds: list[dict[str, int]] = []
    for _ in range(job.get("runs", 0) + 1):
        before = config.proxy.stats() if counted else None
        answer, seconds = clock.timed(partial(run, sql))
        times.append(seconds)
        if before:
            after = config.proxy.stats()
            requests.append(after["requests"] - before["requests"])
            nbytes.append(after["bytes"] - before["bytes"])
            if "kinds" in after:  # AWS mode: requests by kind (GET, HEAD, LIST, PUT, ...)
                kinds.append(request_kinds(before, after))
    result = look(answer)
    out: QueryRecord = {"times": times, "rows": result.rows, "setup_s": setup_s}
    if isinstance(result.value, (int, float)):
        out["value"] = result.value
    if result.sums is not None:
        out["sums"] = result.sums
    if clock.loaded:
        out["loaded_while_timed"] = clock.loaded[:MODULES_NOTED]
    if counted:
        out.update(requests=requests, bytes=nbytes)
        if kinds:
            out["kinds"] = kinds
    return out


def client(job: Job, config: BenchConfig) -> ClientResult:
    """A dashboard backend: one reader kept open, the queries in turn (starting at ``offset``) for ``seconds``.

    Once its reader is open it prints ``ready`` and waits for the start time (epoch seconds) on stdin, which every
    client of the run gets (``concurrency.py``), so they all query over the same seconds.

    A query that fails is counted once and left out from then on (a dashboard panel showing an error isn't retried in
    a loop), so a failure that comes back at once doesn't spin the client.
    """
    place = place_of(job, config)
    system = systems()[job["system"]]
    load_libraries(system)
    clock = Clock()
    setup_start = time.perf_counter()
    run = system.open_reader(job["reader"], place, place.load_state())
    setup_s = time.perf_counter() - setup_start
    queries: list[tuple[str, str]] = [(q["name"], q["sql"]) for q in job.get("queries", [])]
    latencies: list[tuple[str, float]] = []
    errors: list[str] = []
    finished = 0
    print("ready", flush=True)
    start_at = float(sys.stdin.readline())
    time.sleep(max(0.0, start_at - time.time()))
    deadline = time.monotonic() + start_at + job.get("seconds", 0) - time.time()
    i = job.get("offset", 0)
    while queries and time.monotonic() < deadline:
        i %= len(queries)
        name, sql = queries[i]
        try:
            _, seconds = clock.timed(partial(run, sql))  # the answer goes: the queries by themselves have been checked
        except Exception as e:  # noqa: BLE001 (a failed query is counted, and the client goes on without it)
            errors.append(f"{name}: {type(e).__name__}: {e}"[:200])
            queries.pop(i)
            continue
        i += 1
        latencies.append((name, seconds))
        finished += time.monotonic() <= deadline
    if clock.loaded:
        errors.append(f"loaded while timed: {', '.join(clock.loaded[:MODULES_NOTED])}")
    return {"setup_s": setup_s, "latencies": latencies, "errors": errors, "finished": finished}


def reads(job: Job, queries: list[dict[str, str]], config: BenchConfig) -> list[ReadResult]:
    """A stream of reads, one after the other through one reader."""
    place = place_of(job, config)
    system = systems()[job["system"]]
    counted = system.on_s3(place.target)
    load_libraries(system)
    state = system.current_state(place)
    clock = Clock()
    out: list[ReadResult] = []
    before = config.proxy.stats() if counted else None
    run, opening = clock.timed(partial(system.open_reader, job["reader"], place, state))
    used = (0, 0, 0)
    for query in queries:
        answer, seconds = clock.timed(partial(run, query["sql"]))
        result = look(answer)
        read: ReadResult = {
            "name": query["name"],
            "seconds": seconds + (0 if out else opening),
            "rows": result.rows,
            "sums": result.sums,
        }
        if before:
            after = config.proxy.stats()
            read["requests"] = after["requests"] - before["requests"]
            read["bytes"] = after["bytes"] - before["bytes"]
            before = after
        if isinstance(run, Cached) and (now := run.cache_blocks()):
            read["cache"] = (now[0] - used[0], now[1] - used[1], now[2] - used[2])
            used = now
        out.append(read)
    if clock.loaded:
        raise WorkerError(f"loaded while timed: {', '.join(clock.loaded[:MODULES_NOTED])}")
    return out


def peak_mb() -> int:
    """The most memory that this process has had so far.

    On Linux from ``/proc``: ``ru_maxrss`` begins with the peak of the process that started this one.
    """
    if sys.platform == "linux":
        status = Path("/proc/self/status").read_text()
        return int(status.partition("VmHWM:")[2].split()[0]) // 1_000
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1_000_000


def export(job: Job, what: ExportJob, config: BenchConfig) -> ExportResult:
    """Writes the rows of a query to a file on the target."""
    place = place_of(job, config)
    system = systems()[job["system"]]
    counted = system.on_s3(place.target)
    load_libraries(system)
    write = system.open_exporter(job["reader"], place, system.current_state(place))
    opened = peak_mb()
    before = config.proxy.stats() if counted else None
    began = time.time()
    _, seconds = Clock().timed(partial(write, what["select"], what["destination"], what["format"]))
    out: ExportResult = {"began": began, "seconds": seconds, "peak_mb": peak_mb(), "opened_mb": opened}
    if before:
        after = config.proxy.stats()
        out["requests"] = after["requests"] - before["requests"]
        out["kinds"] = request_kinds(before, after)
        out["read_bytes"] = after["bytes"] - before["bytes"]
        out["uploaded_bytes"] = after.get("uploaded", 0) - before.get("uploaded", 0)
    return out


def main() -> None:
    """Runs one job and prints its measurements as one JSON line."""
    job: Job = json.loads(sys.argv[1])
    config = BenchConfig.from_env()
    match job.get("mode"):
        case "client":
            out: object = client(job, config)
        case "reads":
            out = reads(job, json.load(sys.stdin), config)
        case "export":
            out = export(job, json.load(sys.stdin), config)
        case None:
            out = single(job, sys.stdin.read(), config)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
