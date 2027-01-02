"""The benchmark harness end to end on a tiny workload, on the local disk (no network, no generator)."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import io
import itertools
import json
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, override

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from timebench import harness, waits, worker
from timebench.config import BenchConfig
from timebench.cost import PRICES, phase_cost, query_cost, requests_cost, storage_month
from timebench.live import Commit, Prober, lag
from timebench.queries import apply_dialect
from timebench.report import Run, markdown
from timebench.results import QueryRecord, append_jsonl, read_jsonl
from timebench.s3 import PROBE_PROXY, PROXY, ProxyStats, S3Endpoint
from timebench.s3_memory import BUCKET, Bucket, Fate, Gate, Request, Server, file_kind
from timebench.systems import DIALECTS, System, look
from timebench.systems.iceberg import Iceberg
from timebench.systems.timescaledb import csv_chunks, pg_type
from timebench.targets import Place, Target, Tuning
from timebench.workloads import Batch, Query, TableSpec, Workload
from timebench.workloads.tsbs import stream_windows, windows

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator

    from timebench.results import MemoryRecord
    from timebench.worker import ClientResult, Job

START = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
SCHEMA = pa.schema([("time", pa.timestamp("us", tz="UTC")), ("device", pa.int32()), ("value", pa.float64())])


class Tiny(Workload):
    """Two devices, one reading a minute for two days, arriving an hour at a time."""

    name = "tiny"
    title = "Tiny"
    scales: ClassVar[dict[str, str]] = {"one": "2 devices, 2 days"}
    default_scale = "one"
    namespace = "tiny"
    tables = (TableSpec("devices"), TableSpec("readings", "time", ("device",)))
    suites = ()
    dashboard_suite = "tiny"
    live_table = "readings"
    span_days = 2
    hours = 48
    arrival_pause = 0.0
    """Seconds reading each arrival takes, so probes have time to run."""

    @override
    def prepare(self) -> None:
        pass

    @override
    def schema(self, table: str) -> pa.Schema:
        return pa.schema([("id", pa.int32()), ("name", pa.string())]) if table == "devices" else SCHEMA

    @override
    def initial(self) -> Iterator[Batch]:
        yield "devices", pa.table({"id": pa.array([1, 2], pa.int32()), "name": ["a", "b"]})

    @override
    def stream(self) -> Iterator[list[Batch]]:
        for hour in range(self.hours):
            time.sleep(self.arrival_pause)
            times = [START + dt.timedelta(hours=hour, minutes=m) for m in range(60)]
            yield [
                (
                    "readings",
                    pa.table(
                        {
                            "time": pa.array(times * 2, pa.timestamp("us", tz="UTC")),
                            "device": pa.array([1] * 60 + [2] * 60, pa.int32()),
                            "value": [float(hour)] * 120,
                        },
                        schema=SCHEMA,
                    ),
                )
            ]

    @override
    def queries(self) -> list[Query]:
        return [
            Query("tiny", "count", "SELECT count(*) AS n FROM readings"),
            Query(
                "tiny",
                "per-device",
                "SELECT d.name, avg(r.value) FROM readings r JOIN devices d ON d.id = r.device GROUP BY d.name",
            ),
            Query("tiny", "last-hour", "SELECT * FROM readings WHERE time >= @TS('2026-01-02 23:00:00')"),
        ]


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> BenchConfig:
    """Run files and tables under a temporary directory; the query processes get the same settings."""
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    return BenchConfig(lakes=tmp_path / "lakes")


@dataclass(frozen=True)
class FakeProxy(S3Endpoint):
    """Counters like the proxy's /stats, bumped by hand."""

    sent: list[int] = field(default_factory=list)

    def bump(self, requests: int) -> None:
        """Counts requests."""
        self.sent.append(requests)

    @override
    def stats(self) -> ProxyStats:
        n = sum(self.sent)
        return {"requests": n, "bytes": 0, "uploaded": 10 * n, "kinds": {"GET": n}}


@pytest.mark.parametrize("system", ["timelake", "iceberg", "lance", "parquet"])
def test_a_run_ingests_maintains_and_queries(system: str, config: BenchConfig) -> None:
    spec = harness.RunSpec(
        config=config,
        workload=Tiny(),
        target=Target("local"),
        systems=[system],
        readers=["duckdb", "datafusion"],
        runs=1,
    )
    records = read_jsonl(harness.run(spec))
    kinds = [r["kind"] for r in records]
    assert kinds[0] == "run"
    assert kinds[-1] == "end"
    header = records[0]
    assert header["workload"] == "tiny"
    assert header["target"] == "local"
    assert header["timeout_s"] == 600
    assert len(header["commit"]) == 40
    # The commit is the harness's; the hash says which build of Timelake it measured.
    assert ("builds" in header) == (system == "timelake")
    assert system != "timelake" or header["builds"]["package"]["sha256"]
    # Every reader the system has, not only the ones this run asked for, for reports that don't know the system.
    assert set(header["readers"][system]) <= set(header["systems"][system]["readers"])
    ingest = next(r for r in records if r["kind"] == "ingest")
    assert ingest["status"] == "ok", ingest
    assert ingest["commits"] == 48
    assert ingest["rows"] == 48 * 120
    assert ingest["input_bytes"] == ingest["rows"] * 20  # a timestamp, an integer, and a float per row
    if system == "timelake":
        assert ingest["written_rows"] == ingest["rows"] + 2  # the devices
        assert ingest["rewritten_rows"] > 0
        assert ingest["partition_files_peak"] >= ingest["partition_files"] > 0
    slowest = ingest["slowest_commits"]
    assert len(slowest) == harness.SLOWEST_COMMITS
    assert slowest[0]["ms"] == max(c["ms"] for c in slowest) == ingest["commit_ms_max"]
    assert all(1 <= c["number"] <= 48 and c["table"] == "readings" for c in slowest)
    assert all(c["cpu_ms"] > 0 for c in slowest)
    assert system == "timelake" or not any(c["work"] for c in slowest)
    assert next(r for r in records if r["kind"] == "maintain")["status"] == "ok"
    queries = [r for r in records if r["kind"] == "query"]
    assert {q["checkpoint"] for q in queries} == {"ingested", "maintained"}
    assert all(q["status"] == "ok" for q in queries), [q.get("error") for q in queries]
    counts = {(q["checkpoint"], q["query"], q["reader"]): q["rows"] for q in queries}
    assert all(n == 120 for (_, name, _), n in counts.items() if name == "last-hour")
    assert records[-1]["mismatches"] == []
    report = markdown(Run(harness.RUNS / f"{header['id']}.jsonl"))
    assert "## Queries, maintained" in report


class Clock:
    """Stands in for ``time``: only moves when something says how long it takes, by powers of two to be exact."""

    def __init__(self) -> None:
        self.now = 0.0

    def perf_counter(self) -> float:
        """Seconds."""
        return self.now

    def monotonic(self) -> float:
        """Seconds."""
        return self.now

    def time(self) -> float:
        """Seconds since 1970, as another process would know them."""
        return 1024 + self.now

    def process_time(self) -> float:
        """No CPU time."""
        return 0.0

    def sleep(self, seconds: float) -> None:
        """Takes that long."""
        self.now += seconds


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    """The time of the harness, of a worker in this process, and of these tests."""
    clock = Clock()
    for module in (harness, worker, sys.modules[__name__]):
        monkeypatch.setattr(module, "time", clock)
    return clock


def slow_appends(system: System, clock: Clock, seconds: float, monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Lets every append of a system take that long; when they start is added to the list."""
    started: list[float] = []

    def append(_table: str, _data: pa.Table) -> None:
        started.append(clock.now)
        clock.sleep(seconds)

    monkeypatch.setattr(system, "append", append)
    return started


@pytest.mark.parametrize("linux", [True, False])
def test_the_slowest_commits_say_what_the_machine_waited_for(
    linux: bool, clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"])
    system = spec.system("parquet")
    disk = 0.0

    def append(_table: str, data: pa.Table) -> None:
        nonlocal disk
        slow = data.num_rows == 120 and data["value"][0].as_py() == 7  # the eighth hour
        clock.sleep(4.25 if slow else 0.25)
        disk += 4000 if slow else 0

    def read() -> waits.Reading | None:
        clock.sleep(10)  # far more than a commit: it must not count as one's time, or as the stage's
        memory: MemoryRecord = {"dirty_bytes": 5, "writeback_bytes": 0, "free_bytes": 9}
        return waits.Reading("/proc/pressure", {"disk": disk}, memory) if linux else None

    monkeypatch.setattr(waits, "read", read)
    monkeypatch.setattr(system, "append", append)
    done, _ = harness.ingest(spec, system, lambda _stage: None)
    assert done["status"] == "ok", done
    assert done["seconds"] == 0.25 + 48 * 0.25 + 4  # the devices, then the hours
    slowest = done["slowest_commits"][0]
    assert (slowest["number"], slowest["ms"]) == (8, 4250)
    assert [c["waited"]["ms"] for c in done["slowest_commits"] if "waited" in c] == (
        [{"disk": 4000}, *[{"disk": 0}] * 4] if linux else []
    )


@pytest.mark.parametrize("skip", [True, False])
def test_a_timed_out_query_is_skipped_at_later_checkpoints(
    skip: bool, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    measured: list[tuple[str, str]] = []

    def measure(_spec: harness.RunSpec, _system: object, reader: str, query: Query, at: harness.At) -> QueryRecord:
        measured.append((at.checkpoint, query.name))
        r = harness.query_record("parquet", reader, query, at)
        r.update(status="timeout" if query.name == "count" else "ok", times=[0.1], rows=1)
        return r

    monkeypatch.setattr(harness, "measure", measure)
    spec = harness.RunSpec(
        config=config,
        workload=Tiny(),
        target=Target("local"),
        systems=["parquet"],
        readers=["duckdb"],
        skip_after_timeout=skip,
    )
    path = harness.RUNS / "run.jsonl"
    earlier = harness.query_pass(spec, path, ["parquet"], harness.At("ingested", None))
    later = harness.query_pass(spec, path, ["parquet"], harness.At("maintained", None), earlier)
    count = next(r for r in later if r["query"] == "count")
    if skip:
        assert count["status"] == "skipped"
        assert count["error"] == "timed out at ingested"
        assert ("maintained", "count") not in measured
    else:
        assert count["status"] == "timeout"
        assert ("maintained", "count") in measured
    assert all(r["status"] == "ok" for r in later if r["query"] != "count")


def test_a_reuse_run_starts_each_server_and_skips_after_a_timeout(
    monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """Querying the tables an earlier run left needs the same servers, and a timeout carries across checkpoints."""
    measured: list[tuple[str, str]] = []
    served: list[str] = []

    def measure(_spec: harness.RunSpec, _system: object, reader: str, query: Query, at: harness.At) -> QueryRecord:
        measured.append((at.checkpoint, query.name))
        r = harness.query_record("parquet", reader, query, at)
        r.update(status="timeout" if query.name == "count" else "ok", times=[0.1], rows=1)
        return r

    @contextlib.contextmanager
    def server(_spec: harness.RunSpec, system: System, _path: Path) -> Generator[bool]:
        served.append(system.name)
        yield True

    monkeypatch.setattr(harness, "measure", measure)
    monkeypatch.setattr(harness, "server", server)
    spec = harness.RunSpec(
        config=config,
        workload=Tiny(),
        target=Target("local"),
        systems=["parquet"],
        readers=["duckdb"],
        checkpoints=("ingested", "maintained"),
        reuse=True,
    )
    records = read_jsonl(harness.run(spec))
    assert served == ["parquet"]
    assert ("maintained", "count") not in measured
    count = next(r for r in records if r.get("query") == "count" and r["checkpoint"] == "maintained")
    assert count["status"] == "skipped"


@pytest.mark.parametrize("reuse", [True, False])
def test_a_run_with_no_checkpoints_runs_no_queries(reuse: bool, config: BenchConfig) -> None:
    spec = harness.RunSpec(
        config=config, workload=Tiny(), target=Target("local"), systems=["parquet"], checkpoints=(), reuse=reuse
    )
    assert not [r for r in read_jsonl(harness.run(spec)) if r["kind"] == "query"]


SILENT = "pass"
"""A worker process that ends well, but prints nothing."""
GARBLED = "print('Segmentation fault')"
FAILING = "raise ValueError('no such table')"


@pytest.mark.parametrize(
    ("program", "error"),
    [(SILENT, "no measurements"), (GARBLED, "Segmentation fault"), (FAILING, "ValueError: no such table")],
)
def test_a_worker_without_measurements_is_a_failed_query(
    program: str, error: str, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """Only the query fails: the ingest it is a checkpoint of goes on, and so do the probes and the other clients."""
    from timebench import concurrency, live

    for module in (harness, live, concurrency):
        monkeypatch.setattr(module, "command", lambda _job: [sys.executable, "-c", program])
    spec = harness.RunSpec(
        config=config, workload=Tiny(), target=Target("local"), systems=["parquet"], readers=["duckdb"]
    )
    records = read_jsonl(harness.run(spec))
    assert [r["status"] for r in records if r["kind"] in ("ingest", "maintain")] == ["ok", "ok"]
    queries = [r for r in records if r["kind"] == "query"]
    assert len(queries) == 2 * len(Tiny().queries())
    assert all(q["status"] == "error" and error in q["error"] for q in queries)

    prober = Prober(spec.workload, spec.system("parquet"), 1)
    prober.probe(spec.workload.dashboard_queries()[0])
    assert error in prober.errors[0]

    client = concurrency.dashboards(spec.system("parquet"), [{"name": "q", "sql": "SELECT 1"}], "ingested", 1, 0.1)
    assert client["errors"] == 1


def test_iceberg_maintenance_rewrites_each_day_into_one_file(config: BenchConfig) -> None:
    start = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    data = pa.table(
        {
            "time": pa.array([start + dt.timedelta(hours=h) for h in range(60)], pa.timestamp("us", tz="UTC")),
            "v": range(60),
        }
    )
    place = Place(Target("local"), "days", "iceberg", config=config)
    place.clear()
    iceberg = Iceberg(place, "bench")
    iceberg.create(TableSpec("x", "time", ()), data.schema)
    for i in range(0, 60, 6):
        iceberg.append("x", data.slice(i, 6))
    iceberg.maintain()
    table = iceberg.catalog.load_table("bench.x")
    assert table.inspect.partitions()["file_count"].to_pylist() == [1, 1, 1]
    assert sorted(table.scan().to_arrow()["v"].to_pylist()) == list(range(60))


def test_parquet_files_go_to_the_day_of_their_time_in_any_unit(config: BenchConfig) -> None:
    from timebench.systems.parquet import ParquetFiles

    place = Place(Target("local"), "days", "parquet", config=config)
    place.clear()
    parquet = ParquetFiles(place, "bench")
    parquet.create(TableSpec("x", "time", ()), pa.schema([("time", pa.timestamp("ns", tz="UTC"))]))
    times = [START + dt.timedelta(hours=h) for h in (23, 25)]
    parquet.append("x", pa.table({"time": pa.array(times, pa.timestamp("ns", tz="UTC"))}))
    assert sorted(d.name for d in (place.local_dir / "lake" / "x").iterdir()) == ["day=2026-01-01", "day=2026-01-02"]


def test_questdb_maintenance_closes_the_idle_connection(monkeypatch: pytest.MonkeyPatch, config: BenchConfig) -> None:
    from timebench.systems.questdb import QuestDB

    class Connection:
        closed = False

        def close(self) -> None:
            self.closed = True

    questdb = QuestDB(Place(Target("local"), "tiny", "questdb", config=config), "tiny")
    monkeypatch.setattr(questdb, "execute", lambda *_: [(0,)])
    idle = Connection()
    monkeypatch.setattr(questdb, "_conn", idle)  # the connection ingest left open
    questdb.maintain()
    assert idle.closed


def test_mismatches_name_the_readers_that_disagree() -> None:
    def record(system: str, rows: int) -> QueryRecord:
        return {
            "system": system,
            "reader": "duckdb",
            "checkpoint": "ingested",
            "query": "q",
            "status": "ok",
            "rows": rows,
        }

    assert harness.mismatches([record("a", 1), record("b", 1)]) == []
    assert harness.mismatches([record("a", 1), record("b", 2)]) == ["ingested/q: a+duckdb=1, b+duckdb=2"]


def test_pg_types() -> None:
    assert pg_type(pa.timestamp("us", tz="UTC")) == "timestamptz"
    assert pg_type(pa.int32()) == "integer"
    with pytest.raises(TypeError):
        pg_type(pa.list_(pa.int32()))


def test_csv_for_copy_round_trips() -> None:
    """NULL vs empty string, and a comma inside a value, survive the CSV that COPY reads."""
    table = pa.table(
        {
            "time": pa.array([START] * 3, pa.timestamp("us", tz="UTC")),
            "name": ["", "b,c", None],
            "value": [1.5, None, 3.0],
        }
    )
    csv = b"".join(csv_chunks(table, batch_rows=2))
    # As PostgreSQL reads CSV: an unquoted empty field is NULL, a quoted one an empty string.
    read = pacsv.ReadOptions(column_names=table.column_names)
    convert = pacsv.ConvertOptions(strings_can_be_null=True, quoted_strings_can_be_null=False)
    assert pacsv.read_csv(pa.py_buffer(csv), read_options=read, convert_options=convert).cast(table.schema) == table


def test_probes_during_ingest_and_concurrent_dashboards(config: BenchConfig) -> None:
    workload = Tiny()
    workload.arrival_pause = 0.1  # about 5 s of ingest
    spec = harness.RunSpec(
        config=config,
        workload=workload,
        target=Target("local"),
        systems=["parquet"],
        checkpoints=("maintained",),
        runs=0,
        live_interval=0.5,
        concurrency=(1, 2),
        concurrency_seconds=1,
    )
    records = read_jsonl(harness.run(spec))
    assert records[0]["live_interval_s"] == 0.5
    assert next(r for r in records if r["kind"] == "ingest")["probed"]
    live = next(r for r in records if r["kind"] == "live")
    assert live["rounds"] >= 1
    assert live["lag_s"], live["errors"]
    assert all(x >= 0 for x in live["lag_s"])
    assert not live["errors"]
    concurrency = [r for r in records if r["kind"] == "concurrency"]
    assert [c["clients"] for c in concurrency] == [1, 2]
    assert all(c["queries"] > 0 and c["errors"] == 0 and c["p50_s"] > 0 for c in concurrency), concurrency


@pytest.mark.parametrize("reader", ["duckdb", "datafusion", "postgres"])
def test_the_freshness_probe_is_fully_translated(reader: str) -> None:
    probe = Tiny().freshness_query()
    assert probe is not None
    assert "@" not in apply_dialect(probe.sql, DIALECTS[reader])


def test_the_freshness_probe_uses_the_types_iotdb_has() -> None:
    probe = Tiny().freshness_query()
    assert probe is not None
    sql = probe.sql_for("iotdb", Tuning.DEFAULT)
    assert "AS INT64) AS newest" in sql
    assert "BIGINT" not in sql


def test_lag_counts_from_the_oldest_commit_the_reader_missed() -> None:
    commits = [Commit(10.0, 100), Commit(11.0, 200), Commit(12.0, 300), Commit(20.0, 400)]
    assert lag(commits, 15.0, 300) == 0.0  # saw everything finished before the probe
    assert lag(commits, 15.0, 200) == 3.0  # missed the commit that finished at 12
    assert lag(commits, 15.0, 100) == 4.0
    assert lag(commits, 15.0, None) == 5.0  # an empty table: missed them all


def test_costs_at_list_prices() -> None:
    s3 = PRICES["aws-s3"]
    assert requests_cost({"PUT": 1000, "GET": 1000, "DELETE": 5, "HTTP 404": 3}, 0, s3) == pytest.approx(0.0054)
    first: QueryRecord = {"kinds": [{"GET": 10, "HEAD": 2}], "bytes": [1000], "requests": [12]}
    assert query_cost(first, "aws-s3") == pytest.approx(12 * 0.0004 / 1000)
    # Counts over all runs, scaled to the first run's request count.
    split: QueryRecord = {"kinds_total": {"GET": 30, "LIST": 10}, "bytes": [0], "requests": [4]}
    assert query_cost(split, "aws-s3") == pytest.approx(3 * 0.0004 / 1000 + 1 * 0.005 / 1000)
    assert query_cost(first, "local") is None
    assert phase_cost({"kind": "maintain", "kinds": {"PUT": 2000}}, "aws-s3") == pytest.approx(0.01)
    assert storage_month(1024**3, "aws-s3") == pytest.approx(0.023)


def test_the_report_prices_only_what_the_run_priced(tmp_path: Path) -> None:
    """A database server's disk or S3 Tables isn't billed at S3 Standard's storage price."""
    path = tmp_path / "run.jsonl"
    header = {"kind": "run", "id": "r", "workload": "tiny", "scale": "one", "target": "aws-s3", "params": {}}
    append_jsonl(path, {**header, "commit": "0" * 40, "machine": "m", "started": "2026-10-20T00:00:00+00:00"})
    append_jsonl(path, {"kind": "ingest", "system": "questdb", "status": "ok", "bytes": 10 * 1024**3})
    append_jsonl(path, {"kind": "ingest", "system": "parquet", "status": "ok", "bytes": 1024**3})
    append_jsonl(path, {"kind": "maintain", "system": "parquet", "status": "ok", "storage_usd_month": 0.023})
    report = markdown(Run(path))
    assert "| parquet |  |  | $0.0230 |" in report
    assert "| questdb |" not in report.split("## Cost")[1]


@pytest.mark.parametrize("ordered", [True, False])
def test_streamed_windows_match_the_in_memory_split(tmp_path: Path, *, ordered: bool) -> None:
    """Windows read batch by batch from a time-ordered file are the ones ``windows`` makes; out of order, the same."""
    minutes = [0, 1, 2, 7, 8, 13, 14, 15, 29, 31] * 3
    if ordered:
        minutes.sort()
    times = [START + dt.timedelta(minutes=m) for m in minutes]
    table = pa.table({"time": pa.array(times, pa.timestamp("us", tz="UTC")), "v": list(range(len(times)))})
    path = tmp_path / "t.parquet"
    pq.write_table(table, path, row_group_size=4)  # windows span row groups
    expected = windows(table, 5)
    assert [(w, t.to_pylist()) for w, t in stream_windows(str(path), 5)] == [(w, t.to_pylist()) for w, t in expected]


def test_tsbs_arrivals_hold_each_window_of_every_table(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A table without rows in a window doesn't shift the other tables' windows into the wrong arrival."""
    from timebench import workloads
    from timebench.workloads.tsbs import TsbsIot

    monkeypatch.setattr(workloads, "DATA", tmp_path)
    iot = TsbsIot("small")
    iot.data_dir.mkdir(parents=True)
    for table, minutes in (("readings", [0, 5, 15]), ("diagnostics", [1, 10, 16])):
        times = pa.array([START + dt.timedelta(minutes=m) for m in minutes], pa.timestamp("us", tz="UTC"))
        pq.write_table(pa.table({"time": times, "tags_id": [1, 2, 3]}), iot.path(table))
    arrivals = [[(name, data["tags_id"].to_pylist()) for name, data in arrival] for arrival in iot.stream()]
    assert arrivals == [
        [("readings", [1]), ("diagnostics", [1])],
        [("readings", [2])],
        [("diagnostics", [2])],
        [("readings", [3]), ("diagnostics", [3])],
    ]


def test_tsbs_rows_can_be_late_and_arrive_twice(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import pyarrow.parquet as pq

    from timebench.workloads.tsbs import TsbsIot

    start, n = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc), 10_000
    times = pa.array([start + dt.timedelta(seconds=10 * i) for i in range(n)], pa.timestamp("us", tz="UTC"))
    table = pa.table({"time": times, "tags_id": pa.array(range(n), pa.int32())})
    for name in ("readings", "diagnostics"):
        pq.write_table(table, tmp_path / f"{name}.parquet")
    monkeypatch.setattr(TsbsIot, "data_dir", tmp_path)

    workload = TsbsIot("small", late="20:6", twice=2)
    assert workload.params() == {"window_minutes": 5, "seed": 123, "late": "20:6:uniform", "twice": 2}
    assert workload.spec("readings").dedup
    assert not TsbsIot("small").spec("readings").dedup
    batches = [data for arrival in workload.stream() for name, data in arrival if name == "readings"]
    newest, late = start, 0
    for data in batches:
        seen = data["time"].to_pylist()
        late += sum(newest - t > dt.timedelta(minutes=70) for t in seen)
        assert all(newest - t <= dt.timedelta(hours=7, minutes=10) for t in seen)
        newest = max(newest, *seen)
    rows = pa.concat_tables(batches)["tags_id"].to_pylist()
    assert set(rows) == set(range(n)), "every row arrives"
    assert 0.01 < len(rows) / n - 1 < 0.03

    on_time = [data for arrival in TsbsIot("small", twice=2).stream() for name, data in arrival if name == "readings"]
    assert 0.01 < sum(data.num_rows for data in on_time) / n - 1 < 0.03
    assert 0.12 < late / n < 0.21


def test_a_device_has_one_row_at_a_time_where_rows_arrive_twice() -> None:
    from timebench.workloads.tsbs import one_per_key

    at = [dt.datetime(2026, 1, 1, second=s, tzinfo=dt.timezone.utc) for s in (1, 1, 0, 1, 1)]
    times = pa.array(at, pa.timestamp("us", tz="UTC"))
    rows = pa.table(
        {"time": times, "tags_id": pa.array([1, 2, 1, 1, 3], pa.int32()), "velocity": [5.0, 1.0, 2.0, None, 3.0]}
    )
    assert one_per_key(rows)["velocity"].to_pylist() == [1.0, 2.0, None, 3.0]


def test_ingest_seconds_leave_out_resetting_the_last_run(
    clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """How long deleting the previous run's tables takes depends on what that run left, not on this system."""
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"], checkpoints=())
    system = spec.system("parquet")
    slow_appends(system, clock, 0.25, monkeypatch)
    monkeypatch.setattr(system, "reset", lambda: clock.sleep(2))
    done, _ = harness.ingest(spec, system, lambda _: None)
    assert done["status"] == "ok", done
    assert done["seconds"] == (1 + 48) * 0.25  # the devices, then the hours


def test_ingest_seconds_leave_out_reading_the_source(
    clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """Loading and splitting the generated files is the harness's work, not the system's."""
    workload = Tiny()
    workload.arrival_pause = 0.5
    initial = workload.initial

    def slow_initial() -> Iterator[Batch]:
        clock.sleep(1)
        yield from initial()

    monkeypatch.setattr(workload, "initial", slow_initial)
    spec = harness.RunSpec(
        config=config, workload=workload, target=Target("local"), systems=["parquet"], checkpoints=()
    )
    slow_appends(system := spec.system("parquet"), clock, 0.25, monkeypatch)
    done, _ = harness.ingest(spec, system, lambda _: None)
    assert done["status"] == "ok", done
    assert done["seconds"] == (1 + 48) * 0.25
    assert clock.now == 1 + 48 * 0.5 + (1 + 48) * 0.25


def test_paced_arrivals_read_their_data_while_they_wait(
    clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """With ``--pace``, arrivals are ``pace`` seconds apart; reading the next one fits in that wait."""
    workload = Tiny()
    workload.hours, workload.arrival_pause = 6, 0.25
    spec = harness.RunSpec(
        config=config, workload=workload, target=Target("local"), systems=["parquet"], checkpoints=(), pace=1
    )
    started = slow_appends(system := spec.system("parquet"), clock, 0.5, monkeypatch)
    done, _ = harness.ingest(spec, system, lambda _: None)
    assert done["status"] == "ok", done
    assert [later - earlier for earlier, later in itertools.pairwise(started[1:])] == [1] * 5
    assert done["seconds"] == 0.5 + 5 + 0.5  # the devices, 5 gaps between the 6 arrivals, and the last one's commit


def test_ingest_requests_leave_out_the_checkpoint_queries(monkeypatch: pytest.MonkeyPatch, config: BenchConfig) -> None:
    proxy = FakeProxy("fake")
    config = dataclasses.replace(config, proxy=proxy)
    monkeypatch.setattr(harness, "counted", lambda _: True)
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"])
    system = spec.system("parquet")
    append = system.append

    def counted_append(table: str, data: pa.Table) -> None:
        proxy.bump(1)
        append(table, data)

    def queries(_stage: object) -> None:
        proxy.bump(1000)

    monkeypatch.setattr(system, "append", counted_append)
    done, _ = harness.ingest(spec, system, queries)
    assert done["status"] == "ok", done
    assert done["requests"] == 1 + 48  # the devices, then each arrival
    assert done["kinds"] == {"GET": 49}
    assert done["uploaded_bytes"] == 490


@pytest.mark.parametrize(
    ("readings", "total"), [([1.0, 2.0, 5.0, 9.0], 5.0), ([1.0, 2.0, None, 9.0], None), ([1.0, None, 5.0, 9.0], None)]
)
def test_a_total_of_cpu_time_has_every_stretch(
    readings: list[float | None], total: float | None, config: BenchConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    left = iter(readings)
    monkeypatch.setattr(waits, "cpu_seconds", lambda: next(left, None))
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"])
    requests = harness.Requests(spec.system("parquet"))
    for _ in range(2):
        with requests.counting():
            pass
    assert requests.total().get("machine_cpu_s") == total


def test_requests_in_the_background_count(monkeypatch: pytest.MonkeyPatch, config: BenchConfig) -> None:
    """A commit's requests in the background count wherever counting stops, also if none was through by then."""
    proxy = FakeProxy("fake")
    config = dataclasses.replace(config, proxy=proxy)
    monkeypatch.setattr(harness, "counted", lambda _: True)
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"])
    system = spec.system("parquet")
    append, maintain, waiting = system.append, system.maintain, [0]

    def later(table: str, data: pa.Table) -> None:
        append(table, data)
        waiting[0] += 2

    def maintain_later() -> None:
        maintain()
        waiting[0] += 2

    def finish_requests() -> float:
        proxy.bump(waiting[0])
        waiting[0] = 0
        return 0.0

    def partition_files() -> int:
        proxy.bump(1000)  # the harness's own
        return 1

    for name, replacement in (
        ("append", later),
        ("maintain", maintain_later),
        ("finish_requests", finish_requests),
        ("partition_files", partition_files),
    ):
        monkeypatch.setattr(system, name, replacement)
    done, _ = harness.ingest(spec, system, lambda _: None)
    assert done["status"] == "ok", done
    assert done["requests"] == 2 * (1 + 48)
    assert harness.maintain(system)["requests"] == 2


def hold_the_background(request: Request) -> Fate:
    """Holds the writes that a commit of Timelake leaves to the background."""
    return Fate.HOLD if request.method == "PUT" and file_kind(request.key) in {"hint", "head"} else Fate.SERVE


def test_timelake_finishes_the_requests_of_its_commits(config: BenchConfig) -> None:
    """A commit returns before its version hint and head are there. After ``finish_requests``, both are."""
    import timelake

    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["timelake"])
    server = Server(bucket := Bucket(), gate := Gate())

    def newest_hint() -> str:
        return next((body.decode() for key, body in bucket.objects.items() if file_kind(key) == "hint"), "")

    try:
        lake = timelake.Lake(f"s3://{BUCKET}/lake", storage_options=server.options())
        table = lake.create_table("tiny.readings", SCHEMA, time_column="time", series_key=["device"])
        for value in range(3):
            if value == 2:
                gate.open(hold_the_background)
            table.append(pa.table({"time": [START], "device": [1], "value": [float(value)]}, schema=SCHEMA))
        assert newest_hint() != str(table.version)
        threading.Timer(0.2, gate.open).start()
        spec.system("timelake").finish_requests()
        assert newest_hint() == str(table.version)
        written = [(request.kind, status) for request, status in server.gate.served if request.method == "PUT"]
        assert written.count(("PUT v", 200)) == table.version
        assert ("PUT head", 200) in written
    finally:
        gate.open()
        server.close()


def test_a_query_notes_the_requests_made_before_its_first_run(
    monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """Some readers list files or read metadata when they open, which isn't part of a query's time."""
    proxy = FakeProxy("fake")
    config = dataclasses.replace(config, proxy=proxy)
    monkeypatch.setattr(harness, "counted", lambda _: True)
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"])

    def worker(*_: object) -> subprocess.CompletedProcess[str]:
        proxy.bump(12)
        return subprocess.CompletedProcess([], 0, json.dumps({"times": [0.2, 0.1], "rows": 1, "requests": [5, 1]}), "")

    monkeypatch.setattr(harness, "answered", worker)
    record = harness.measure(spec, spec.system("parquet"), "duckdb", Tiny().queries()[0], harness.At("ingested", None))
    assert (record["status"], record["requests"], record["setup_requests"]) == ("ok", [5, 1], 6)


@pytest.mark.parametrize(
    ("says", "server"), [("running", "running"), (None, None), (ConnectionError("refused"), "no answer: refused")]
)
def test_a_query_without_an_answer_has_the_word_of_its_server(
    says: str | Exception | None, server: str | None, config: BenchConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A client that hangs must not look like a server that is slow."""
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"], timeout=0.5)
    system, query = spec.system("parquet"), Tiny().queries()[0]
    asked = []

    def unanswered(sql: str) -> str | None:
        asked.append(sql)
        if isinstance(says, Exception):
            raise says
        return says

    monkeypatch.setattr(system, "unanswered", unanswered)
    monkeypatch.setattr(harness, "command", lambda _: [sys.executable, "-c", "import time; time.sleep(60)"])
    record = harness.measure(spec, system, "duckdb", query, harness.At("ingested", None))
    assert (record["status"], record.get("server")) == ("timeout", server)
    assert asked == [query.sql_for("duckdb", system.tuning, None)]


def test_maintenance_requests_leave_out_reading_the_state_and_storage(
    monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """Listing the tables or loading their metadata afterwards is the harness's bookkeeping, not maintenance."""
    proxy = FakeProxy("fake")
    config = dataclasses.replace(config, proxy=proxy)
    monkeypatch.setattr(harness, "counted", lambda _: True)
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"], checkpoints=())
    system = spec.system("parquet")
    harness.ingest(spec, system, lambda _: None)
    for method, requests in (("maintain", 1), ("state", 100), ("stats", 10_000)):
        original = getattr(system, method)

        def bumped(original: Callable[[], object] = original, requests: int = requests) -> object:
            proxy.bump(requests)
            return original()

        monkeypatch.setattr(system, method, bumped)
    done = harness.maintain(system)
    assert done["status"] == "ok", done
    assert done["requests"] == 1


def test_ingest_requests_leave_out_saving_the_state_for_probes(
    monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    proxy = FakeProxy("fake")
    config = dataclasses.replace(config, proxy=proxy)
    monkeypatch.setattr(harness, "counted", lambda _: True)

    class NoProbes:
        def __init__(self, *_: object) -> None:
            self.thread = threading.Thread()

        def start(self) -> None:
            pass

        def committed(self, _newest: int) -> None:
            pass

        def finish(self) -> None:
            return None

    monkeypatch.setattr(harness, "Prober", NoProbes)
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"], live_interval=1)
    system = spec.system("parquet")
    state = system.state

    def counted_state() -> dict[str, object]:
        proxy.bump(100)
        return state()

    monkeypatch.setattr(system, "state", counted_state)
    done, _ = harness.ingest(spec, system, lambda _: None)
    assert done["status"] == "ok", done
    assert done.get("requests", 0) == 0


def test_probe_readers_go_through_the_uncounted_listener(monkeypatch: pytest.MonkeyPatch, config: BenchConfig) -> None:
    """Probes run while a system ingests; through the counting listener, their requests would count as ingest's."""
    envs: list[dict[str, str]] = []

    def run(*_args: object, env: dict[str, str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        envs.append(env)
        return subprocess.CompletedProcess([], 0, '{"times": [0.1], "value": 1}', "")

    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("s3"), systems=["parquet"])
    prober = Prober(spec.workload, spec.system("parquet"), 1)
    with monkeypatch.context() as m:
        m.setattr(subprocess, "run", run)
        prober.probe(spec.workload.dashboard_queries()[0])
    assert len(envs) == 1
    # What the probe's worker process connects to.
    address = subprocess.check_output(
        [sys.executable, "-c", "from timebench.config import BenchConfig; print(BenchConfig.from_env().proxy.address)"],
        env=envs[0],
        text=True,
    )
    assert address.strip() == PROBE_PROXY.address != PROXY.address


def test_s3_tables_maintenance_fails_when_compaction_never_ran(config: BenchConfig) -> None:
    """Otherwise the run records maintenance as ok and queries uncompacted tables as ``maintained``."""
    from timebench.systems.iceberg import S3Tables

    class NoRuns:
        def get_table_maintenance_job_status(self, **_: object) -> dict[str, object]:
            return {"status": {"icebergCompaction": {"status": "Not_Yet_Run"}}}

    config = dataclasses.replace(config, table_bucket_arn="arn:aws:s3tables:::bucket/bench", s3tables_wait_s=0)
    s3tables = S3Tables(Place(Target("aws-s3"), "days", "s3tables", config=config), "bench")
    s3tables.place.save_state({"ingested_at": harness.now()})
    s3tables.__dict__["client"] = NoRuns()  # in place of the cached boto3 client
    s3tables.poll_seconds, s3tables.time_series = 0, ["readings"]
    with pytest.raises(TimeoutError, match="compaction"):
        s3tables.maintain()


FAKE_CLIENT = """
import json, sys, time
job = json.loads(sys.argv[1])
time.sleep(0.4 * job["offset"])  # opening the reader: slower for some clients
print("ready", flush=True)
start_at = float(sys.stdin.readline())
# A query that finished after the measured seconds: a latency, but not part of the throughput.
print(json.dumps({"setup_s": 0, "latencies": [["q", start_at], ["q", 0.1]], "errors": [], "finished": 1}))
"""


def test_concurrent_clients_start_together_once_all_are_open(
    monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """qps counts every client's queries over the same seconds, so the clients must run at the same time."""
    from timebench import concurrency

    monkeypatch.setattr(concurrency, "command", lambda job: [sys.executable, "-c", FAKE_CLIENT, json.dumps(job)])
    started = time.time()
    record = concurrency.dashboards(
        harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["parquet"]).system("parquet"),
        [{"name": "q", "sql": "SELECT 1"}],
        "ingested",
        3,
        1,
    )
    assert record["errors"] == 0, record.get("error")
    assert record["p95_s"] == record["p99_s"]  # each fake client reports the start it was given: the same one
    assert record["p95_s"] >= started + 0.8  # after the slowest client had opened its reader
    assert (record["queries"], record["qps"]) == (3, 3.0)


def client_of_slow_queries(
    clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig, *, start: float, seconds: float
) -> tuple[ClientResult, list[float]]:
    """Runs a client from ``start`` on for ``seconds``, whose queries take a quarter of a second; when they started."""
    ran: list[float] = []

    def query(_sql: str) -> None:
        ran.append(clock.now)
        clock.sleep(0.25)

    class Fake:
        libraries = ()

        @classmethod
        def open_reader(cls, *_: object) -> object:
            return query

    monkeypatch.setattr(worker, "systems", lambda: {"fake": Fake})
    monkeypatch.setattr(Place, "load_state", lambda _: {})
    monkeypatch.setattr(sys, "stdin", io.StringIO(f"{clock.time() + start}\n"))
    job: Job = {
        "target": "local",
        "dataset": "d",
        "system": "fake",
        "reader": "r",
        "tuning": Tuning.TUNED,
        "seconds": seconds,
        "queries": [{"name": "q", "sql": "x"}],
    }
    return worker.client(job, config), ran


def test_a_client_counts_only_the_queries_that_finished_in_time(
    clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    """qps is queries per second over the measured seconds: one still running at the end isn't in them."""
    out, ran = client_of_slow_queries(clock, monkeypatch, config, start=0, seconds=0.625)
    assert ran == [0, 0.25, 0.5]
    assert out["latencies"] == [("q", 0.25)] * 3
    assert out["finished"] == 2


def test_a_client_runs_its_queries_from_the_shared_start_for_the_given_seconds(
    clock: Clock, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    out, ran = client_of_slow_queries(clock, monkeypatch, config, start=2, seconds=0.75)
    assert ran == [2, 2.25, 2.5]  # none starts at the end, 2.75
    assert out["finished"] == len(out["latencies"]) == 3


def test_questdb_commits_reuse_one_client(monkeypatch: pytest.MonkeyPatch, config: BenchConfig) -> None:
    """A new client per commit puts a handshake in every commit's time, which the other databases don't pay."""
    import types

    from timebench.systems.questdb import QuestDB

    clients: list[dict[str, object]] = []

    class Client:
        def __init__(self) -> None:
            self.state: dict[str, object] = {"frames": 0, "closed": False}
            clients.append(self.state)

        def dataframe(self, *_: object, **__: object) -> None:
            self.state["frames"] = int(str(self.state["frames"])) + 1

        def close(self) -> None:
            self.state["closed"] = True

        def __enter__(self) -> Client:
            return self

        def __exit__(self, *_: object) -> None:
            self.close()

    monkeypatch.setitem(sys.modules, "questdb", types.SimpleNamespace(connect=lambda _conf: Client()))
    questdb = QuestDB(Place(Target("local"), "tiny", "questdb", config=config), "tiny")
    monkeypatch.setattr(questdb, "execute", lambda *_: [(0,)])
    questdb.specs["readings"] = TableSpec("readings", "time", ("device",))
    data = Tiny().stream().__next__()[0][1]
    for _ in range(3):
        questdb.append("readings", data)
    questdb.settle()
    assert clients == [{"frames": 3, "closed": True}]


def test_an_s3_run_sets_and_records_every_proxy_setting(monkeypatch: pytest.MonkeyPatch, config: BenchConfig) -> None:
    """The proxy keeps what the last run set: a run that doesn't name a setting gets none, not the last run's."""
    settings: list[tuple[str, str]] = []
    monkeypatch.setattr(harness, "set_proxy", lambda _spec, setting, query: settings.append((setting, query)))
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("s3"), systems=[], ttfb_ms=20)
    harness.configure_proxy(spec)
    assert settings == [("ttfb", "ms=20"), ("mibps", "v=0")]
    header = harness.run_header(spec, dt.datetime.now(dt.UTC))
    assert (header["ttfb_ms"], header["mibps"]) == (20, 0)


def test_timelake_reader_settings_reach_the_python_reader(config: BenchConfig) -> None:
    """Probes and dashboard clients read through the Python binding: an A/B arm's settings must apply there too."""
    from timebench.systems.timelake import Timelake

    place = Place(Target("local"), "tiny", "timelake", config=config)
    place.clear()
    system = Timelake(place, "tiny")
    system.create(TableSpec("readings", "time", ("device",), dedup=True), SCHEMA)
    batch = next(Tiny().stream())[0][1]
    system.append("readings", batch)
    system.append("readings", batch)  # arrives twice
    place.save_state(system.state())
    count = "SELECT count(*) FROM readings"
    assert look(Timelake.open_reader("timelake", place, place.load_state())(count)).value == 120
    ab = dataclasses.replace(place, config=dataclasses.replace(config, timelake_settings={"read_dedup": "false"}))
    assert look(Timelake.open_reader("timelake", ab, place.load_state())(count)).value == 240


def test_timelake_deletes_by_itself_what_its_stats_say(config: BenchConfig) -> None:
    """Files no snapshot uses any more wait for an hour. The appends after it delete them, and nothing else."""
    from timebench.systems.timelake import Timelake

    place = Place(Target("local"), "tiny", "timelake", config=config)
    place.clear()
    system = Timelake(place, "tiny")
    keep = {"min-snapshots": "1", "snapshot-retention": "0s", "write.metadata.previous-versions-max": "1000"}
    system.tables["readings"] = system.lake.create_table(
        "tiny.readings", SCHEMA, time_column="time", series_key=["device"], properties=keep
    )
    batches = [data for arrival in Tiny().stream() for _, data in arrival]
    work = [system.append("readings", data) for data in batches]
    assert any("partitions_compacted" in w for w in work), work
    # An append returns before its version hint and head are written, by way of files that are gone a moment later.
    system.finish_requests()

    stats = system.stats()
    assert 0 < stats["expiring_bytes"] < stats["bytes"]
    metadata = Path(place.root) / "tiny/readings/metadata"
    for i, waiting in enumerate(metadata.glob("timelake-expired-*")):
        waiting.rename(metadata / f"timelake-expired-1-{i}.json")  # its hour is over
    before = place.files()
    while any(metadata.glob("timelake-expired-1-*")):
        system.append("readings", batches[-1])
    gone = before.keys() - place.files().keys()
    assert sum(before[path] for path in gone) == stats["expiring_bytes"]


def test_duckdb_opens_the_current_metadata_file(config: BenchConfig) -> None:
    """Every Iceberg table is opened by its metadata file, so no system pays for finding it on every query."""
    from timebench.systems.timelake import Timelake

    place = Place(Target("local"), "tiny", "timelake", config=config)
    place.clear()
    system = Timelake(place, "tiny")
    system.create(TableSpec("readings", "time", ("device",), dedup=True), SCHEMA)
    created = Timelake.metadata_files(place, system.state())["readings"]
    system.append("readings", next(Tiny().stream())[0][1])
    appended = Timelake.metadata_files(place, system.state())["readings"]
    assert created != appended
    assert all(Path(f.removeprefix("file://")).is_file() for f in (created, appended))


def test_a_misconfigured_system_is_a_failed_result_and_the_run_goes_on(config: BenchConfig) -> None:
    """A missing setting fails that system's ingest; the other systems run and the run file ends."""
    spec = harness.RunSpec(
        config=config, workload=Tiny(), target=Target("local"), systems=["timescaledb", "parquet"], checkpoints=()
    )
    records = read_jsonl(harness.run(spec))
    ingest = {r["system"]: r for r in records if r["kind"] == "ingest"}
    assert ingest["timescaledb"]["status"] == "error"
    assert "BENCH_TIMESCALEDB_DSN" in ingest["timescaledb"]["error"]
    assert ingest["parquet"]["status"] == "ok"
    assert records[0]["versions"]["timescaledb"] == "?"
    assert records[-1]["kind"] == "end"


def test_a_server_stops_even_when_reading_its_versions_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, config: BenchConfig
) -> None:
    calls = tmp_path / "calls"
    script = tmp_path / "servers.sh"
    script.write_text(f'#!/bin/sh\necho "$@" >> {calls}\n')
    script.chmod(0o755)
    spec = harness.RunSpec(
        config=dataclasses.replace(config, servers=script), workload=Tiny(), target=Target("local"), systems=["questdb"]
    )
    system = spec.system("questdb")

    def versions() -> dict[str, str]:
        msg = "the server answered nonsense"
        raise RuntimeError(msg)

    monkeypatch.setattr(system, "versions", versions)
    with pytest.raises(RuntimeError), harness.server(spec, system, tmp_path / "run.jsonl"):
        pass
    assert calls.read_text().splitlines() == ["up questdb", "down questdb"]


def test_the_config_reaches_worker_processes_unchanged(tmp_path: Path) -> None:
    config = BenchConfig(
        lakes=tmp_path,
        machine="m",
        servers=tmp_path / "servers.sh",
        proxy=PROBE_PROXY,
        timescaledb_dsn="postgresql://localhost/bench",
        aws_region="us-east-2",
        s3tables_wait_s=60,
        timelake_options={"timelake_cache": "off"},
        timelake_settings={"read_dedup": "false", "a": "b=c"},
        timelake_table_settings={"max-snapshots": "1"},
    )
    back = BenchConfig.from_env(config.to_env())
    assert dataclasses.replace(back, proxy=PROBE_PROXY) == config
    assert back.proxy.address == PROBE_PROXY.address


def test_the_old_runner_asks_no_query_that_is_for_one_reader() -> None:
    import run

    names = [name for name, _ in run.load_queries("iot_point", "duckdb")]
    assert "one-truck-latest" in names
    assert not [name for name in names if "[" in name]
