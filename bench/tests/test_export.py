"""``timebench export`` and its workload: who the customers are, and that a file with wrong rows is found."""

from __future__ import annotations

import http.server
import socketserver
import subprocess
import sys
import threading
from dataclasses import replace
from typing import TYPE_CHECKING

import numpy as np
import pyarrow as pa
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import pytest
from stand_ins import ANSWERS, SQL, Files, Influx, Postgres

from timebench import export, harness
from timebench.config import BenchConfig
from timebench.exporters import Pieces, csv_batches, write_batches
from timebench.results import MAINTAINED, read_jsonl
from timebench.systems import systems
from timebench.systems.timelake import Timelake
from timebench.targets import Place, Target
from timebench.worker import peak_mb
from timebench.workloads import tenants
from timebench.workloads.tenants import CUSTOMERS, STEPS_PER_DAY, VALUES, Tenants

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> BenchConfig:
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    monkeypatch.setattr(export, "RESULTS", tmp_path / "exports")
    monkeypatch.setattr("timebench.workloads.DATA", tmp_path / "data")
    return replace(BenchConfig.from_env(), lakes=tmp_path / "lakes")


@pytest.mark.parametrize("scale", list(Tenants.scales))
def test_the_largest_customer_has_a_fifth_and_every_one_has_devices(scale: str) -> None:
    workload = Tenants(scale)
    devices = np.bincount(workload.owners, minlength=CUSTOMERS).tolist()
    assert devices == workload.sizes
    assert devices[0] / sum(devices) == pytest.approx(tenants.LARGEST, abs=0.001)
    assert devices == sorted(devices, reverse=True)
    assert min(devices) >= 1


@pytest.mark.parametrize("layout", tenants.LAYOUTS)
def test_every_layout_has_the_same_rows(layout: str) -> None:
    whole = Tenants("tiny", days=3).rows(0, 3 * STEPS_PER_DAY)
    parts = [t for batches in Tenants("tiny", days=3, layout=layout).stream() for _, t in batches]
    by = [("time", "ascending"), ("device", "ascending")]
    assert pa.concat_tables(parts).sort_by(by).combine_chunks() == whole.sort_by(by).combine_chunks()


def test_a_table_per_customer_has_only_its_rows() -> None:
    workload = Tenants("tiny", days=1, layout="tables")
    batches = next(workload.stream())
    assert len(batches) == CUSTOMERS
    for (table, rows), customer, devices in zip(batches, workload.customers, workload.sizes, strict=True):
        assert table == workload.table_of(customer)
        assert rows["customer"].unique().to_pylist() == [customer]
        assert rows.num_rows == devices * STEPS_PER_DAY


def test_the_noted_sums_are_those_of_the_rows(config: BenchConfig) -> None:
    assert config
    workload = Tenants("tiny", days=2)
    workload.prepare()
    rows = workload.rows(0, workload.end).to_pandas().groupby("customer")
    for customer in workload.chosen.values():
        n, sums = workload.expected(customer)
        theirs = rows.get_group(customer)
        assert n == len(theirs)
        assert [sums[v] for v in VALUES] == pytest.approx([theirs[v].sum() for v in VALUES])


def test_a_file_with_wrong_rows_is_found(config: BenchConfig) -> None:
    workload = Tenants("tiny", days=2)
    workload.prepare()
    place = Place(Target("local"), workload.dataset, "timelake", config=config)
    case = export.Case(Timelake(place, workload.namespace), workload, "middle", "parquet")
    path = config.lakes / "local" / case.path
    path.parent.mkdir(parents=True)
    # What arrived after the history may be in the file.
    everything = workload.rows(0, workload.end + 1).to_pandas()
    theirs = everything[everything["customer"] == case.customer]

    def verdict(rows: object) -> str | None:
        pq.write_table(pa.Table.from_pandas(rows, tenants.READINGS, preserve_index=False), path)
        return case.wrong(case.file()[0])

    assert verdict(theirs) is None
    rows, _ = workload.expected(case.customer)
    assert verdict(theirs.iloc[1:]) == f"{rows - 1} rows instead of {rows}"
    assert verdict(theirs.assign(flow=theirs["flow"] + 1)) == "the sums of flow differ"
    assert "rows of other customers" in (verdict(everything) or "")


def test_the_peak_memory_is_that_of_the_process_itself() -> None:
    """Linux gives a new process the peak of the one that started it, which has held the tables' rows."""
    held = np.ones(50_000_000)  # 400 MB
    code = "from timebench.worker import peak_mb; print(peak_mb())"
    child = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert int(child.stdout) < held.nbytes / 1e6 < peak_mb()


@pytest.mark.parametrize("layout", tenants.LAYOUTS)
def test_exports_out_of_timelake(config: BenchConfig, layout: str) -> None:
    workload = Tenants("tiny", days=2, layout=layout)
    target = Target("local")
    spec = harness.RunSpec(workload, target, ["timelake"], config=config, checkpoints=(MAINTAINED,))
    assert [r["status"] for r in read_jsonl(harness.run(spec)) if r["kind"] in ("ingest", "maintain")] == ["ok"] * 2

    place = Place(target, workload.dataset, "timelake", config=config)
    formats = export.FORMATS if layout == "customer" else ("csv",)
    options = export.Options(formats, runs=1, pace=0.2, before=1)
    records = read_jsonl(export.run(workload, [place], options))
    exports = [r for r in records if r["kind"] == "export"]
    assert len(exports) == 3 * len(formats) * len(Timelake.exporters)
    assert {r["status"] for r in exports} == {"ok"}
    assert not [r for r in records if r["kind"] == "beside"]
    before = next(r["beside"] for r in records if r["kind"] == "before")
    assert {"latest", "week"} <= set(before)  # an append to 100 tables can take longer than that
    assert all(r["needed_bytes"] > 0 for r in exports)
    if layout == "tables":
        options = replace(options, runs=0, pace=0, appends=1, drop=True, formats=())
        ends = read_jsonl(export.run(workload, [place], options))
        assert [r["commits"] for r in ends if r["kind"] == "appends"] == [CUSTOMERS]
        drops = [r for r in ends if r["kind"] == "drop"]
        assert [(r["customer"], r["tables"], r["others"]) for r in drops] == [
            (size, 2, "ok") for size in ("small", "middle", "largest")
        ]
        # A marker and the version hint of each table: its name stays, and no data.
        assert all(len(r["left"]) == 4 for r in drops)
        assert not [path for r in drops for path in r["left"] if not path.endswith((".json", "version-hint.text"))]
        return
    # The next export goes on where the appends of this one ended.
    again = read_jsonl(export.run(workload, [place], replace(options, pace=0, formats=("csv",))))
    assert next(r["arrived"] for r in again if r["kind"] == "tables") > 0


@pytest.mark.parametrize("name", ["parquet", "iceberg", "lance"])
def test_exports_out_of_other_files(config: BenchConfig, name: str) -> None:
    workload = Tenants("tiny", days=2)
    target = Target("local")
    harness.run(harness.RunSpec(workload, target, [name], config=config, checkpoints=(MAINTAINED,)))
    place = Place(target, workload.dataset, name, config=config)
    records = read_jsonl(export.run(workload, [place], export.Options(runs=1, pace=0.2, before=1)))
    exports = [r for r in records if r["kind"] == "export"]
    assert [(r["status"], r.get("error")) for r in exports] == [("ok", None)] * 6
    assert not [r for r in records if r["kind"] == "beside"]
    assert all(r["needed_bytes"] > 0 for r in exports)


def test_rows_that_a_server_sends_as_csv_become_parquet(config: BenchConfig, tmp_path: Path) -> None:
    """As TimescaleDB's ``COPY`` sends them: a piece ends anywhere, and nothing in quotes isn't a null."""
    place = Place(Target("local"), "tenants", "timescaledb", config=config)
    text = b'device,value\nd1,1.5\n"",\n,2\n'
    pieces = Pieces([text[:9], memoryview(text[9:10]), b"", text[10:]])
    schema = pa.schema([("device", pa.string()), ("value", pa.float64())])
    rows = csv_batches(pieces, schema)
    write_batches(place, str(tmp_path / "rows.parquet"), "parquet", schema, rows)
    assert pq.read_table(tmp_path / "rows.parquet").to_pydict() == {"device": ["d1", "", None], "value": [1.5, None, 2]}


@pytest.fixture
def servers(config: BenchConfig) -> Iterator[BenchConfig]:
    """Settings that name stand-ins for the database servers."""
    influx = Influx("grpc+tcp://127.0.0.1:0")
    postgres = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Postgres)
    files = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Files)
    postgres.daemon_threads = True  # it doesn't wait for a client that is still connected
    for server in (postgres, files):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    yield replace(
        config,
        timescaledb_dsn=f"postgresql://u@127.0.0.1:{postgres.server_address[1]}/d?sslmode=disable",
        clickhouse_url=f"http://127.0.0.1:{files.server_address[1]}",
        questdb_http=f"127.0.0.1:{files.server_address[1]}",
        influxdb_url=f"http://127.0.0.1:{influx.port}",
    )
    influx.shutdown()
    for server in (postgres, files):
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("kind", ["time", "text", "number"])
@pytest.mark.parametrize("file_format", export.FORMATS)
@pytest.mark.parametrize("name", ["clickhouse", "timescaledb", "questdb", "influxdb3"])
def test_exports_out_of_servers(servers: BenchConfig, tmp_path: Path, name: str, file_format: str, kind: str) -> None:
    """Against stand-ins: that the rows arrive whole, not that a real server takes the request."""
    place = Place(Target("local"), "tenants", name, config=servers)
    state = {"url": servers.influxdb_url, "database": "bench", "schema": "bench"}
    system = systems()[name]
    write = system.open_exporter(system.exporters[0], place, state)
    path = tmp_path / "rows"
    write(SQL[kind], str(path), file_format)
    file = pads.CsvFileFormat() if file_format == "csv" else pads.ParquetFileFormat()
    assert pads.dataset(path, ANSWERS[kind].schema, file).to_table() == ANSWERS[kind]


def test_the_servers_are_asked_for_zstd(servers: BenchConfig, tmp_path: Path) -> None:
    for name in ("clickhouse", "questdb"):
        place = Place(Target("local"), "tenants", name, config=servers)
        write = systems()[name].open_exporter(name, place, {"database": "bench"})
        write(SQL["text"], str(tmp_path / name), "parquet")
        assert "zstd" in {v.lower() for v in Files.asked[-1].values()}
