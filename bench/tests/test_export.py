"""``timebench export`` and its workload: who the customers are, and that a file with wrong rows is found."""

from __future__ import annotations

import subprocess
import sys
from dataclasses import replace
from typing import TYPE_CHECKING

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from timebench import export, harness
from timebench.config import BenchConfig
from timebench.results import MAINTAINED, read_jsonl
from timebench.systems.timelake import Timelake
from timebench.targets import Place, Target
from timebench.worker import peak_mb
from timebench.workloads import tenants
from timebench.workloads.tenants import CUSTOMERS, STEPS_PER_DAY, VALUES, Tenants

if TYPE_CHECKING:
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
    # The next export goes on where the appends of this one ended.
    again = read_jsonl(export.run(workload, [place], replace(options, pace=0, formats=("csv",))))
    assert next(r["arrived"] for r in again if r["kind"] == "tables") > 0
