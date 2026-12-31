"""DuckLake on the tiny workload, with its catalog in a DuckDB file and in SQLite. PostgreSQL needs a server."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING

import pytest
from lakes import need, rows, table, values
from stand_ins import ROWS
from test_clock import assert_only_the_query_was_timed, measured
from test_harness import Tiny

from timebench import harness
from timebench.config import BenchConfig, ConfigError
from timebench.cost import DISK_GB_MONTH, GB, PRICES
from timebench.results import read_jsonl
from timebench.systems import System, systems
from timebench.systems.ducklake import DuckLake, DuckLakeFiles, DuckLakePostgres, DuckLakeSqlite
from timebench.targets import Place, Target, Tuning
from timebench.workloads import TableSpec

if TYPE_CHECKING:
    from pathlib import Path

ON_FILES = ["ducklake", "ducklake-files", "ducklake-sqlite", "ducklake-sqlite-files"]


@pytest.fixture(scope="module")
def extensions() -> None:
    need("ducklake", "sqlite")


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> BenchConfig:
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    return BenchConfig(lakes=tmp_path / "lakes")


@pytest.mark.usefixtures("extensions")
@pytest.mark.parametrize("tuning", [Tuning.TUNED, Tuning.DEFAULT])
@pytest.mark.parametrize("name", ON_FILES)
def test_a_run_answers_as_the_reference_does(name: str, tuning: Tuning, config: BenchConfig) -> None:
    spec = harness.RunSpec(
        config=config, workload=Tiny(), target=Target("local"), systems=["reference", name], tuning=tuning, runs=1
    )
    records = read_jsonl(harness.run(spec))
    phases = [r for r in records if r["kind"] in {"ingest", "maintain"} and r["system"] == name]
    assert [r["status"] for r in phases] == ["ok", "ok"], phases
    assert all(0 < r["catalog_bytes"] < r["bytes"] for r in phases[1:])
    assert all(0 < r["current_data_bytes"] <= r["data_bytes"] for r in phases[1:])
    queries = [r for r in records if r["kind"] == "query" and r["system"] == name]
    assert {q["checkpoint"] for q in queries} == {"ingested", "maintained"}
    assert all(q["status"] == "ok" and q["correct"] for q in queries), queries
    assert records[0]["versions"]["ducklake"] != "unknown"


@pytest.mark.usefixtures("extensions")
@pytest.mark.parametrize("name", ON_FILES)
def test_only_the_query_is_timed(name: str, config: BenchConfig, tmp_path: Path) -> None:
    place = Place(Target("local"), "d", name, config=config)
    place.clear()
    system = systems()[name](place, "d")
    system.create(TableSpec("readings", "time", ("device",)), ROWS.schema)
    system.append("readings", ROWS)
    place.save_state(system.state())
    assert_only_the_query_was_timed(measured(name, "duckdb", config, tmp_path))


@pytest.mark.usefixtures("extensions")
def test_inlined_rows_wait_in_the_catalog_until_maintenance(config: BenchConfig) -> None:
    system = table(DuckLake, config)
    system.append("readings", rows(1, 2))
    before = system.stats()
    assert before["data_files"] == 0
    assert before["bytes"] == before.get("catalog_bytes")
    assert values(system) == [1, 2]
    system.maintain()
    assert system.stats()["data_files"] == 1
    assert values(system) == [1, 2]


@pytest.mark.usefixtures("extensions")
def test_without_inlining_every_insert_writes_a_file(config: BenchConfig) -> None:
    system = table(DuckLakeFiles, config)
    system.append("readings", rows(1))
    system.append("readings", rows(2))
    assert system.stats()["data_files"] == 2
    system.maintain()
    assert system.stats()["data_files"] == 1  # and the files it replaced are gone


@pytest.mark.usefixtures("extensions")
@pytest.mark.parametrize("kind", [DuckLake, DuckLakeFiles, DuckLakeSqlite])
@pytest.mark.parametrize("tuning", [Tuning.TUNED, Tuning.DEFAULT])
def test_a_row_that_arrives_again_is_kept_once(kind: type[System], tuning: Tuning, config: BenchConfig) -> None:
    system = table(kind, config, tuning, dedup=True)
    system.append("readings", rows(1, 2, 2))
    system.append("readings", rows(2, 3))
    assert values(system) == [1, 2, 3]


@pytest.mark.usefixtures("extensions")
def test_a_path_with_an_apostrophe(tmp_path: Path) -> None:
    system = table(DuckLake, BenchConfig(lakes=tmp_path / "o'hare"))
    system.append("readings", rows(1))
    assert values(system) == [1]


@pytest.mark.usefixtures("extensions")
def test_only_sqlite_is_read_while_the_writer_is_open(config: BenchConfig) -> None:
    """Fresh readers during ingest fail with a DuckDB file: another process holds its lock."""
    for kind, readable in ((DuckLakeSqlite, True), (DuckLake, False)):
        system = table(kind, config)
        system.place.save_state(system.state())
        system.append("readings", rows(1))
        job = harness.job_for(system, "duckdb")
        done = harness.answered(harness.command(job), "SELECT * FROM readings", 60, config.environ(), lambda: None)
        assert (done.returncode == 0) == readable, done.stderr
        if not readable:
            assert "lock" in done.stderr


def test_a_postgresql_catalog_is_a_schema_of_its_own() -> None:
    config = BenchConfig(ducklake_postgres_dsn="postgresql://me@localhost/bench")
    place = Place(Target("local"), "tsbs-iot-small", "ducklake-postgres", Tuning.DEFAULT, config=config)
    assert DuckLakePostgres.catalog(place) == "postgres:postgresql://me@localhost/bench"
    longest = Place(Target("local"), "iiot-tiny-late-20-6-exponential", "ducklake-postgres-files", config=config)
    places = [
        place,
        dataclasses.replace(place, tuning=Tuning.TUNED),
        dataclasses.replace(place, target=Target("aws-s3")),
        longest,
        dataclasses.replace(longest, tuning=Tuning.DEFAULT),
    ]
    schemas = {DuckLakePostgres.schema(p) for p in places}
    assert len(schemas) == len(places)
    # PostgreSQL cuts longer names, and two would become one.
    assert all(len(s) < 64 and s.replace("_", "").isalnum() for s in schemas)
    assert BenchConfig.from_env(config.environ()).ducklake_postgres_dsn == config.ducklake_postgres_dsn


def test_a_postgresql_catalog_needs_an_address() -> None:
    with pytest.raises(ConfigError, match="BENCH_DUCKLAKE_POSTGRES_DSN"):
        DuckLakePostgres.catalog(Place(Target("local"), "d", "ducklake-postgres", config=BenchConfig()))


def test_a_run_starts_the_catalogs_server_and_counts_requests_on_s3(tmp_path: Path) -> None:
    config = BenchConfig(lakes=tmp_path, servers=tmp_path / "servers.sh")
    spec = harness.RunSpec(config=config, workload=Tiny(), target=Target("local"), systems=["ducklake-postgres"])
    system = spec.system("ducklake-postgres")
    assert spec.managed(system)
    assert system.server_name() == "postgres"
    assert not spec.managed(spec.system("ducklake"))
    assert system.on_s3(Target("aws-s3"))


def test_the_catalog_is_priced_as_a_disk(config: BenchConfig) -> None:
    system = DuckLake(Place(Target("aws-s3"), "d", "ducklake", config=config), "tiny")
    r = harness.priced({"kind": "maintain", "bytes": 3 * GB, "catalog_bytes": GB}, system)
    assert r["storage_usd_month"] == pytest.approx(2 * PRICES["aws-s3"].storage_gb_month + DISK_GB_MONTH)


@pytest.mark.usefixtures("extensions")
def test_a_tuned_table_can_be_checkpointed_while_it_is_written(config: BenchConfig) -> None:
    system = table(DuckLake, dataclasses.replace(config, ducklake_checkpoint_commits=2))
    for minute in range(3):
        system.append("readings", rows(minute))
    system.place.save_state(system.state())
    assert system.stats()["data_files"] == 1  # the first two inserts; the third is in the catalog
    assert values(system) == [0, 1, 2]
