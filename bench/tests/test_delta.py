"""Delta Lake on the tiny workload, written by delta-rs and read by DuckDB."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from lakes import need, rows, table, values
from stand_ins import ROWS
from test_clock import assert_only_the_query_was_timed, measured
from test_harness import Tiny

from timebench import harness
from timebench.config import BenchConfig
from timebench.results import read_jsonl
from timebench.systems.delta import DAY, Delta
from timebench.targets import Place, Target, Tuning
from timebench.workloads import TableSpec

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.usefixtures("extensions")


@pytest.fixture(scope="module")
def extensions() -> None:
    need("delta")


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> BenchConfig:
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    return BenchConfig(lakes=tmp_path / "lakes")


@pytest.mark.parametrize("tuning", [Tuning.TUNED, Tuning.DEFAULT])
def test_a_run_answers_as_the_reference_does(tuning: Tuning, config: BenchConfig) -> None:
    spec = harness.RunSpec(
        config=config, workload=Tiny(), target=Target("local"), systems=["reference", "delta"], tuning=tuning, runs=1
    )
    records = read_jsonl(harness.run(spec))
    phases = [r for r in records if r["kind"] in {"ingest", "maintain"} and r["system"] == "delta"]
    assert [r["status"] for r in phases] == ["ok", "ok"], phases
    assert 0 < phases[1]["current_data_bytes"] <= phases[1]["data_bytes"]
    queries = [r for r in records if r["kind"] == "query" and r["system"] == "delta"]
    assert {q["checkpoint"] for q in queries} == {"ingested", "maintained"}
    assert all(q["status"] == "ok" and q["correct"] for q in queries), queries
    assert {"deltalake", "duckdb_delta"} <= set(records[0]["versions"])


def test_only_the_query_is_timed(config: BenchConfig, tmp_path: Path) -> None:
    place = Place(Target("local"), "d", "delta", config=config)
    place.clear()
    system = Delta(place, "d")
    system.create(TableSpec("readings", "time", ("device",)), ROWS.schema)
    system.append("readings", ROWS)
    place.save_state(system.state())
    assert_only_the_query_was_timed(measured("delta", "duckdb", config, tmp_path))


@pytest.mark.parametrize("tuning", [Tuning.TUNED, Tuning.DEFAULT])
def test_a_row_that_arrives_again_is_kept_once(tuning: Tuning, config: BenchConfig) -> None:
    system = table(Delta, config, tuning, dedup=True)
    system.append("readings", rows(1, 2, 2))
    system.append("readings", rows(2, 3))
    assert values(system) == [1, 2, 3]


def test_the_column_of_the_partitions_is_not_in_an_answer(config: BenchConfig) -> None:
    system = table(Delta, config)
    system.append("readings", rows(1))
    answer = Delta.open_reader("duckdb", system.place, system.state())("SELECT * FROM readings")
    assert isinstance(answer, pa.Table)
    assert DAY not in answer.column_names
    assert any(DAY in path for path in system.place.files())


def test_maintenance_leaves_one_file_a_day(config: BenchConfig) -> None:
    system = table(Delta, config)
    for minute in range(3):
        system.append("readings", rows(minute))
    system.place.save_state(system.state())
    assert system.stats()["data_files"] == 3
    system.maintain()
    assert system.stats()["data_files"] == 1
    assert values(system) == [0, 1, 2]
