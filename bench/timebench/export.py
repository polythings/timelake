"""``timebench export``: all rows of one customer out of a database with 100, to Parquet and CSV (#612).

It takes a small, a middle, and the largest customer of the ``tenants`` workload from the tables that an earlier
``timebench run`` left, each in a new process, while readings keep arriving and others query. Reported per customer and
format: the time until the file is on the target, rows per second, requests, bytes read against the bytes that the
customer's rows take, peak memory, and what the requests cost. The appends and queries beside it are timed as well,
and compared with the time before the first export.

Every file is read afterwards: it must have the customer's rows and no others, with the sums that the generator noted.
Rows that arrived meanwhile may be in it or not.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import subprocess
import threading
import time
from dataclasses import dataclass, field
from functools import cached_property, partial
from typing import TYPE_CHECKING, Any, NotRequired, TypedDict, cast

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pads

from timebench import BENCH, meta
from timebench.cost import PRICES, requests_cost
from timebench.harness import Requests
from timebench.results import CLOCK, MAINTAINED, append_jsonl
from timebench.s3 import BUCKET, PROBE_PROXY
from timebench.systems import systems
from timebench.worker import WorkerError, command, job_for, measurements
from timebench.workloads import Query
from timebench.workloads.tenants import READINGS, START, STEP, VALUES, Tenants

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping, Sequence
    from pathlib import Path

    from timebench.results import IngestRecord
    from timebench.systems import Runner, System
    from timebench.targets import Place
    from timebench.worker import ExportJob, ExportResult

RESULTS = BENCH / "results" / "exports"
FORMATS = ("parquet", "csv")
TIMEOUT_S = 1800
ASKING = 9
"""The customer (its place by size, from 0) whom the queries beside the exports are about: none that is exported."""


@dataclass(frozen=True)
class Options:
    """How the exports run."""

    formats: tuple[str, ...] = FORMATS
    runs: int = 3
    """Exports of each customer and format, each in a new process."""
    pace: float = 5
    """Seconds between two appends beside the exports; 0 = nothing else goes on."""
    before: float = 60
    """Seconds of appends and queries alone, before the first export."""
    appends: int = 0
    """Readings of all devices appended before that, one after another, to count their requests."""
    drop: bool = False
    """At the end, drop the tables of the customers that were exported: only where each has its own."""


class Beside(TypedDict):
    """What went on beside the exports: how long an append of all devices' readings and each query took."""

    count: int
    p50_ms: float
    p95_ms: float


class ExportRecord(TypedDict):
    """The exports of one customer in one format: a line of the results file."""

    kind: str
    """``export``."""
    system: str
    reader: str
    customer: str
    """``small``, ``middle``, or ``largest``."""
    format: str
    status: str
    """``ok``, ``wrong`` (the file doesn't have the customer's rows), ``error``, or ``timeout``."""
    error: NotRequired[str]
    rows: NotRequired[int]
    """Of the history; what arrived meanwhile isn't counted."""
    file_bytes: NotRequired[int]
    seconds: NotRequired[list[float]]
    """Of each run: from the command until the file is on the target."""
    peak_mb: NotRequired[list[int]]
    """The most memory that the process had."""
    opened_mb: NotRequired[list[int]]
    """What it had before the command, its reader open."""
    requests: NotRequired[list[int]]
    kinds: NotRequired[list[dict[str, int]]]
    read_bytes: NotRequired[list[int]]
    uploaded_bytes: NotRequired[list[int]]
    needed_bytes: NotRequired[int]
    """The customer's share, by rows, of the tables' data files."""
    dollars: NotRequired[float]
    """Of the first run's requests."""
    beside: NotRequired[dict[str, Beside]]


@dataclass
class Traffic:
    """Appends and queries beside the exports, in two threads, through the proxy's uncounted listener."""

    system: System
    workload: Tenants
    pace: float
    arrived: int
    """How many readings of each device after the history the tables have already."""
    took: list[tuple[str, float, float]] = field(default_factory=list)
    """What, when it began, and its seconds."""
    errors: list[str] = field(default_factory=list)
    stop: threading.Event = field(default_factory=threading.Event)
    threads: list[threading.Thread] = field(default_factory=list)

    def start(self) -> None:
        """Begins with both, unless ``pace`` is 0."""
        if self.pace:
            self.threads = [threading.Thread(target=self.kept, args=(work,)) for work in (self.write, self.ask)]
            for thread in self.threads:
                thread.start()

    def finish(self) -> None:
        """Ends both, after what they are doing."""
        self.stop.set()
        for thread in self.threads:
            thread.join()

    def kept(self, work: Callable[[], None]) -> None:
        """Runs one of the two until it's stopped. An error ends it: the exports go on, and the results say it."""
        try:
            while not self.stop.is_set():
                work()
        except Exception as e:  # noqa: BLE001 (whatever the system's client raises)
            self.errors.append(f"{type(e).__name__}: {e}"[:300])

    def timed(self, what: str, work: Callable[[], object]) -> float:
        """Notes how long ``work`` takes, and returns it."""
        began, start = time.time(), time.perf_counter()
        work()
        seconds = time.perf_counter() - start
        self.took.append((what, began, seconds))
        return seconds

    def write(self) -> None:
        """Appends the next reading of every device, a commit per table, and waits for the rest of ``pace``."""
        batches = self.workload.later(self.arrived)
        self.arrived += 1

        def append() -> None:
            for table, rows in batches:
                self.system.append(table, rows)

        self.stop.wait(self.pace - self.timed("append", append))

    @cached_property
    def queries(self) -> tuple[Runner, dict[str, str]]:
        """A reader that stays open, and what it's asked in turn."""
        kind, place = type(self.system), self.system.place
        reader = kind.readers[0]
        now = self.workload.stages()[-1].now
        customer = self.workload.customers[ASKING]
        table = self.workload.table_of(customer)
        device = self.workload.device_names[int(np.flatnonzero(self.workload.owners == ASKING)[0])].as_py()
        of_customer = f"FROM {table} WHERE customer = '{customer}'"
        asked = {
            "latest": f"SELECT time, temperature {of_customer} AND device = '{device}' ORDER BY time DESC LIMIT 1",
            "week": (f"SELECT device, avg(temperature) AS mean {of_customer} AND time >= @AGO(7 days) GROUP BY device"),
        }
        sql = {name: Query("export", name, q).sql_for(reader, place.tuning, now) for name, q in asked.items()}
        return kind.open_reader(reader, place, kind.current_state(place)), sql

    def ask(self) -> None:
        """Each query once, and a pause of as long as a person takes to click."""
        run, queries = self.queries
        for name, sql in queries.items():
            self.timed(name, partial(run, sql))
        self.stop.wait(0.2)

    def between(self, windows: Sequence[tuple[float, float]]) -> dict[str, Beside]:
        """What was going on within any of the time ranges."""
        out: dict[str, Beside] = {}
        for what in dict.fromkeys(w for w, _, _ in self.took):
            within = [
                s for w, began, s in self.took if w == what and any(a < began + s and began < b for a, b in windows)
            ]
            if within:
                p50, p95 = (np.percentile(within, [50, 95]) * 1000).round(1).tolist()
                out[what] = {"count": len(within), "p50_ms": p50, "p95_ms": p95}
        return out


@dataclass(frozen=True)
class Case:
    """One customer in one format, out of one system's tables."""

    system: System
    workload: Tenants
    size: str
    format: str

    @property
    def customer(self) -> str:
        """Its name."""
        return self.workload.chosen[self.size]

    @property
    def path(self) -> str:
        """Where the file goes, from the root of the target."""
        return f"exports/{self.system.place.dataset}/{self.system.name}-{self.customer}.{self.format}"

    @property
    def destination(self) -> str:
        """The file, as the system is told."""
        place = self.system.place
        return f"s3://{BUCKET}/{self.path}" if place.target.s3 else str(place.config.lakes / "local" / self.path)

    def run(self, reader: str) -> ExportResult:
        """One export, in a new process."""
        place = self.system.place
        if not place.target.s3:
            (place.config.lakes / "local" / self.path).parent.mkdir(parents=True, exist_ok=True)
        columns = ", ".join(READINGS.names)
        select = f"SELECT {columns} FROM {self.workload.table_of(self.customer)} WHERE customer = '{self.customer}'"
        job: ExportJob = {
            "select": select,
            "destination": self.destination,
            "format": self.format,
        }
        proc = subprocess.run(
            command({**job_for(self.system, reader), "mode": "export"}),
            input=json.dumps(job),
            capture_output=True,
            text=True,
            timeout=TIMEOUT_S,
            check=False,
            env=place.config.environ(),
        )
        return cast("ExportResult", measurements(proc.returncode, proc.stdout, proc.stderr))

    def file(self) -> tuple[pads.FileSystemDataset, int]:
        """The file as a dataset, and its size."""
        from pyarrow import fs as pafs

        place = self.system.place
        fs = place.config.setup.pyarrow_fs() if place.target.s3 else pafs.LocalFileSystem()
        path = self.destination.removeprefix("s3://")
        file_format = pads.CsvFileFormat() if self.format == "csv" else pads.ParquetFileFormat()
        found = pads.dataset(path, READINGS, file_format, fs)
        return cast("pads.FileSystemDataset", found), fs.get_file_info(path).size

    def wrong(self, file: pads.FileSystemDataset) -> str | None:
        """What is wrong with the file's rows; None if they are the customer's, all of them, each once."""
        end = pa.scalar((START + self.workload.end * STEP) * 1_000_000, pa.timestamp("us", tz="UTC"))
        rows, others, sums = 0, 0, dict.fromkeys(VALUES, 0.0)
        for batch in file.to_batches():
            theirs = pc.call_function("equal", [batch["customer"], pa.scalar(self.customer)])
            others += batch.num_rows - theirs.true_count
            history = batch.filter(pc.call_function("less", [batch["time"], end]))
            rows += history.num_rows
            for value in VALUES:
                sums[value] += pc.call_function("sum", [history[value]]).as_py() or 0
        expected, noted = self.workload.expected(self.customer)
        if others:
            return f"{others} rows of other customers"
        if rows != expected:
            return f"{rows} rows instead of {expected}"
        off = [v for v in VALUES if not np.isclose(sums[v], noted[v], rtol=1e-9)]
        return f"the sums of {', '.join(off)} differ" if off else None


def export(case: Case, reader: str, options: Options, traffic: Traffic) -> ExportRecord:
    """All runs of one case, each file checked."""
    out: ExportRecord = {
        "kind": "export",
        "system": case.system.name,
        "reader": reader,
        "customer": case.size,
        "format": case.format,
        "status": "ok",
    }
    results: list[ExportResult] = []
    windows: list[tuple[float, float]] = []
    try:
        for _ in range(options.runs):
            result = case.run(reader)
            results.append(result)
            windows.append((result["began"], result["began"] + result["seconds"]))
            file, out["file_bytes"] = case.file()
            if wrong := case.wrong(file):
                return {**out, "status": "wrong", "error": wrong}
    except subprocess.TimeoutExpired:
        return {**out, "status": "timeout"}
    except (WorkerError, OSError, pa.ArrowException) as e:
        return {**out, "status": "error", "error": str(e)[:300]}
    out.update(
        rows=case.workload.expected(case.customer)[0],
        seconds=[round(r["seconds"], 3) for r in results],
        peak_mb=[r["peak_mb"] for r in results],
        opened_mb=[r["opened_mb"] for r in results],
        beside=traffic.between(windows),
    )
    if all("requests" in r for r in results):
        out.update(
            requests=[r.get("requests", 0) for r in results],
            kinds=[r.get("kinds", {}) for r in results],
            read_bytes=[r.get("read_bytes", 0) for r in results],
            uploaded_bytes=[r.get("uploaded_bytes", 0) for r in results],
        )
        if (prices := PRICES.get(case.system.place.target.name)) and out["kinds"][0]:
            out["dollars"] = requests_cost(out["kinds"][0], out["read_bytes"][0], prices)
    return out


def arrived(system: System, workload: Tenants) -> int:
    """How many readings of each device after the history an earlier export left in the tables."""
    kind = type(system)
    run = kind.open_reader(kind.readers[0], system.place, kind.current_state(system.place))
    table = workload.table_of(workload.customers[0])
    # From the history's last reading on: the newest of the whole year takes InfluxDB more memory than it gives a query.
    last = dt.datetime.fromtimestamp(START + (workload.end - 1) * STEP, dt.timezone.utc)
    recent = f"SELECT max(time) AS newest FROM {table} WHERE time >= @TS('{last:%Y-%m-%d %H:%M:%S}')"
    newest = f"SELECT CAST(floor(@EPOCH(newest)) AS BIGINT) AS newest FROM ({recent}) AS t"
    answer = run(Query("export", "newest", newest).sql_for(kind.readers[0], system.place.tuning))
    seconds = answer.column(0)[0].as_py() if isinstance(answer, pa.Table) else answer.fetchall()[0][0]
    return (int(seconds) - START) // STEP + 1 - workload.end


def counted_appends(system: System, traffic: Traffic, count: int) -> Mapping[str, object]:
    """What it takes to append the next ``count`` readings of all devices, a commit per table and reading.

    The maintenance that comes with a commit counts too.
    """
    took: list[float] = []
    requests = Requests(system)
    with requests.counting():
        for _ in range(count):
            batches = traffic.workload.later(traffic.arrived)
            traffic.arrived += 1
            start = time.perf_counter()
            for table, rows in batches:
                system.append(table, rows)
            took.append(time.perf_counter() - start)
    return {
        "kind": "appends",
        "system": system.name,
        "count": count,
        "commits": count * len(traffic.workload.tables),
        "p50_ms": round(float(np.median(took)) * 1000, 1),
        **priced(requests.total(), system),
    }


def dropped(system: System, workload: Tenants) -> Iterator[Mapping[str, object]]:
    """Drops the exported customers' tables, and looks at what is left of them and of the others."""
    names = set(system.table_stats() or {})
    for size, customer in workload.chosen.items():
        table = workload.table_of(customer)
        theirs = {name for name in names if name.startswith(table)}
        requests = Requests(system)
        start = time.perf_counter()
        with requests.counting():
            system.drop(table)
            seconds = time.perf_counter() - start
        names -= theirs
        left = [path for path in system.place.files() if any(f"{name}/" in path for name in theirs)]
        yield {
            "kind": "drop",
            "system": system.name,
            "customer": size,
            "tables": len(theirs),
            "seconds": round(seconds, 3),
            "left": left,
            "others": "ok" if set(system.table_stats() or {}) == names else "wrong",
            **priced(requests.total(), system),
        }


def priced(spent: IngestRecord, system: System) -> Mapping[str, object]:
    """Counted requests with their price (nothing if they aren't counted)."""
    prices = PRICES.get(system.place.target.name)
    return {**spent, "dollars": requests_cost(spent["kinds"], 0, prices)} if prices and "kinds" in spent else {**spent}


def of_system(place: Place, workload: Tenants, options: Options) -> Iterator[Mapping[str, object]]:
    """All exports out of one system's tables, with what went on beside them."""
    system = systems()[place.system](place, workload.namespace)
    if place.load_state()["phase"] != MAINTAINED:
        msg = f"{system.name}'s tables aren't maintained: run them again with `--checkpoints {MAINTAINED}`"
        raise SystemExit(msg)
    uncounted = dataclasses.replace(place, config=dataclasses.replace(place.config, proxy=PROBE_PROXY))
    writer = systems()[place.system](uncounted, workload.namespace)
    writer.specs = system.specs = {t.name: t for t in workload.tables}
    traffic = Traffic(writer, workload, options.pace, arrived(writer, workload))
    size = system.live_bytes()
    rows = (workload.end + traffic.arrived) * len(workload.owners)
    yield {"kind": "tables", "system": system.name, "bytes": size, "rows": rows, "arrived": traffic.arrived}
    if options.appends:
        yield counted_appends(system, traffic, options.appends)
    traffic.start()
    began = time.time()
    try:
        time.sleep(options.before if options.pace else 0)
        yield {"kind": "before", "system": system.name, "beside": traffic.between([(began, time.time())])}
        for customer in workload.chosen:
            for file_format in options.formats:
                for reader in type(system).exporters:
                    record = export(Case(system, workload, customer, file_format), reader, options, traffic)
                    if "rows" in record:
                        record["needed_bytes"] = size * record["rows"] // max(rows, 1)
                    yield record
    finally:
        traffic.finish()
    if traffic.errors:
        yield {"kind": "beside", "system": system.name, "errors": traffic.errors}
    if options.drop:
        yield from dropped(system, workload)


def run(workload: Tenants, places: Sequence[Place], options: Options, label: str = "") -> Path:
    """Exports out of the tables of each place; returns the results file."""
    target, config = places[0].target, places[0].config
    if options.drop and workload.layout != "tables":
        msg = "only the layout with a table per customer (--param layout=tables) has one to drop"
        raise SystemExit(msg)
    workload.prepare()
    started = dt.datetime.now(dt.UTC)
    path = RESULTS / f"{started:%Y%m%dT%H%M%SZ}-{workload.dataset}-{target.name}.jsonl"
    versions: dict[str, str] = {}
    for place in places:
        versions.update(systems()[place.system](place, workload.namespace).versions())
    header: dict[str, object] = {
        "kind": "run",
        "started": started.isoformat(timespec="seconds"),
        "workload": workload.name,
        "scale": workload.scale,
        "params": workload.params(),
        "target": target.name,
        "tuning": places[0].tuning,
        "commit": meta.commit(),
        "dirty": meta.dirty(),
        "machine": meta.machine(config.machine),
        "versions": versions,
        "options": dataclasses.asdict(options),
        "customers": {size: workload.expected(c)[0] for size, c in workload.chosen.items()},
        "label": label,
        "clock": CLOCK,
    }
    if any(place.system == "timelake" for place in places):
        header["builds"] = meta.builds(config.timelake_cli)
    if config.timelake_options:
        header["reader_options"] = dict(config.timelake_options)
    if config.timelake_settings:
        header["reader_settings"] = dict(config.timelake_settings)
    append_jsonl(path, header)
    for place in places:
        for record in of_system(place, workload, options):
            append_jsonl(path, record)
            print(line(record), flush=True)
    return path


def line(record: Mapping[str, Any]) -> str:
    """One record in words, while it runs."""
    beside = ", ".join(f"{k} {v['p50_ms']}/{v['p95_ms']} ms" for k, v in record.get("beside", {}).items())
    if record["kind"] != "export":
        rest = {k: v for k, v in record.items() if k not in ("kind", "system", "beside")}
        return f"{record['system']}: {record['kind']} {rest or ''} {beside}".rstrip()
    name = f"{record['reader']} {record['customer']} {record['format']}"
    if record["status"] != "ok":
        return f"{name}: {record['status']} {record.get('error', '')}"
    return f"{name}: {record['rows']:,} rows in {record['seconds']} s, peak {record['peak_mb']} MB; {beside}"


def table(path: Path) -> str:
    """A results file as a Markdown table."""
    out = [
        "| Reader | Customer | Format | Rows | Median | Rows/s | Requests | Read | Needed | Peak memory | File |",
        "|---|---|---|--:|--:|--:|--:|--:|--:|--:|--:|",
    ]
    for r in map(json.loads, path.read_text().splitlines()):
        if r["kind"] != "export":
            continue
        start = f"| {r['reader']} | {r['customer']} | {r['format']} |"
        if r["status"] != "ok":
            out.append(f"{start} {r['status']} {r.get('error', '')} |" + " |" * 7)
            continue
        seconds = float(np.median(r["seconds"]))
        requests = f"{r['requests'][0]:,}" if "requests" in r else ""
        read = megabytes(r["read_bytes"][0]) if "read_bytes" in r else ""
        out.append(
            f"{start} {r['rows']:,} | {seconds:.2f} s | {r['rows'] / seconds:,.0f} | {requests} | {read} | "
            f"{megabytes(r['needed_bytes'])} | {max(r['peak_mb']):,} MB | {megabytes(r['file_bytes'])} |"
        )
    return "\n".join(out)


def megabytes(n: int) -> str:
    """Bytes in words."""
    return f"{n / 1e6:,.1f} MB"
