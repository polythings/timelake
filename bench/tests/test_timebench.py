"""The shared benchmark helpers."""

from __future__ import annotations

import math
import os
import re
from typing import TYPE_CHECKING

import pytest
import tomllib

from timebench import BENCH, cli, meta, queries
from timebench.config import BenchConfig
from timebench.queries import (
    CLICKBENCH_COMMIT,
    DATAFUSION,
    DUCKDB,
    POLARS,
    TIMESCALEDB,
    Dialect,
    apply_dialect,
    clickbench_queries,
    raw_queries,
)
from timebench.results import INGESTED, MAINTAINED, append_jsonl, best_time, geomean, load_ok, order_engines, read_jsonl
from timebench.systems import systems
from timebench.targets import Place, Target, Tuning
from timebench.workloads import workloads

if TYPE_CHECKING:
    from pathlib import Path


def test_geomean() -> None:
    assert math.isclose(geomean([1.0, 4.0]), 2.0)


def test_geomean_clamps_tiny_times() -> None:
    assert math.isclose(geomean([0.0, 1e-4]), 1e-4)


def test_geomean_of_nothing_is_nan() -> None:
    assert math.isnan(geomean([]))


def test_best_time_skips_the_first_run() -> None:
    assert best_time({"times": [0.1, 0.5, 0.4]}) == 0.4


def test_best_time_of_a_single_run() -> None:
    assert best_time({"times": [0.3]}) == 0.3


def test_order_engines_puts_unknown_last() -> None:
    assert order_engines(["mystery", "v0-timelake", "duckdb"]) == ["duckdb", "v0-timelake", "mystery"]


def test_jsonl_round_trip(tmp_path: Path) -> None:
    path = tmp_path / "out" / "r.jsonl"
    append_jsonl(path, {"a": 1})
    append_jsonl(path, {"a": 2})
    assert read_jsonl(path) == [{"a": 1}, {"a": 2}]


def test_jsonl_has_null_for_numbers_that_json_lacks(tmp_path: Path) -> None:
    path = tmp_path / "r.jsonl"
    append_jsonl(path, {"sums": [1.5, float("nan")], "probes": {"lag": float("inf")}, "rows": 3})
    assert path.read_text() == '{"sums": [1.5, null], "probes": {"lag": null}, "rows": 3}\n'


def test_read_jsonl_of_missing_file_is_empty(tmp_path: Path) -> None:
    assert read_jsonl(tmp_path / "missing.jsonl") == []


def test_load_ok_skips_failures(tmp_path: Path) -> None:
    path = tmp_path / "r.jsonl"
    append_jsonl(path, {"engine": "duckdb", "query": "q1", "status": "ok", "times": [1.0]})
    append_jsonl(path, {"engine": "duckdb", "query": "q2", "status": "timeout"})
    assert list(load_ok(path)["duckdb"]) == ["q1"]


def test_apply_dialect_duckdb() -> None:
    assert apply_dialect("SELECT @B1H(time)", DUCKDB) == "SELECT time_bucket(INTERVAL '1 hour', time)"


def test_apply_dialect_datafusion_timestamp() -> None:
    assert apply_dialect("@TS('2026-01-01')", DATAFUSION) == "CAST('2026-01-01' AS TIMESTAMP)"


@pytest.mark.parametrize("suite", ["tsbs_iot", "iot_point", "tsbs_devops"])
@pytest.mark.parametrize("dialect", [DUCKDB, DATAFUSION, POLARS, TIMESCALEDB])
def test_every_tsbs_query_is_fully_translated(suite: str, dialect: Dialect) -> None:
    assert all("@" not in apply_dialect(sql, dialect) for _, sql in raw_queries(suite))


def test_tsbs_devops_has_the_15_query_types() -> None:
    # Other readers' and tunings' versions (`-- name: q [reader]`) are versions of these, not more queries.
    assert len([n for n, _ in raw_queries("tsbs_devops") if " [" not in n]) == 15


def test_s3_tables_live_in_the_bench_bucket() -> None:
    assert (
        Place(Target("aws-s3"), "tsbs-iot-small", "timelake", config=BenchConfig()).root
        == "s3://bench/lakes/tsbs-iot-small/timelake"
    )


def test_local_target_keeps_tables_on_disk() -> None:
    place = Place(Target("local"), "tsbs-iot-small", "lance", config=BenchConfig())
    assert place.root.endswith("lakes/local/tsbs-iot-small/lance/lake")
    assert not place.target.s3


def test_a_default_system_keeps_its_tables_apart_from_the_tuned_one() -> None:
    tuned = Place(Target("aws-s3"), "iiot-small", "lance", config=BenchConfig())
    default = Place(Target("aws-s3"), "iiot-small", "lance", Tuning.DEFAULT, config=BenchConfig())
    assert tuned.root == "s3://bench/lakes/iiot-small/lance"
    assert default.root == "s3://bench/lakes/iiot-small/lance-default"
    assert default.local_dir.name == "lance-default"


def test_every_system_is_tuned_and_tunings_are_known() -> None:
    for system in systems().values():
        assert Tuning.TUNED in system.tunings
    assert Tuning.DEFAULT in systems()["influxdb3"].tunings


def test_clickbench_queries_come_from_the_download_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(queries, "DATA", tmp_path)
    cached = tmp_path / "clickbench" / "sql" / CLICKBENCH_COMMIT[:12] / "duckdb-parquet-partitioned" / "queries.sql"
    cached.parent.mkdir(parents=True)
    cached.write_text("SELECT 1;\nSELECT 2;\n")
    assert clickbench_queries("duckdb-parquet-partitioned") == [("q00", "SELECT 1;"), ("q01", "SELECT 2;")]


@pytest.mark.parametrize("name", ["weekly", "iiot", "lakehouse", "iot-databases"])
def test_the_profiles_name_real_workloads_systems_and_scales(name: str) -> None:
    profile = tomllib.loads((BENCH / "profiles" / f"{name}.toml").read_text())
    assert {Tuning(t) for t in profile.get("tunings", [Tuning.TUNED])}  # a tuning that doesn't exist raises
    for entry in profile["run"]:
        workload = workloads()[entry["workload"]](entry.get("scale"), **entry.get("params", {}))
        assert set(entry["systems"]) <= set(systems())
        assert set(entry.get("checkpoints", [])) <= {INGESTED, MAINTAINED}
        assert workload.dataset


def clickhouse_edges(sql: str) -> str:
    """``sql`` with ``lag``/``lead`` giving their type's default past a partition's edge, as ClickHouse's do."""

    def default(m: re.Match[str]) -> str:
        arg = m.group(2)
        if arg in ("driving", "broken_down"):
            zero = "false"
        else:
            zero = "0" if arg.startswith("epoch(") else "TIMESTAMPTZ '1970-01-01 00:00:00+00'"
        return f"{m.group(1)}({arg}, 1, {zero}) OVER"

    return re.sub(r"\b(lag|lead)\(((?:[^()]|\([^()]*\))*)\) OVER", default, sql)


@pytest.mark.parametrize("query", ["avg-daily-driving-session", "breakdown-frequency"])
def test_tsbs_iot_answers_hold_where_lag_and_lead_give_defaults_at_the_edges(query: str) -> None:
    """ClickHouse's ``lag``/``lead`` return 0, false or 1970 instead of NULL before a series' first row or after its
    last, so the queries must not tell edges apart by NULL (#183)."""
    import duckdb

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(
        "CREATE TABLE tags AS SELECT * FROM (VALUES (1, 'truck_1', 'F-150'), (2, 'truck_2', 'H-2')) t(id, name, model)"
    )
    # Truck 1 starts driving, stops and drives again; truck 2 starts stopped. 10-minute buckets over two days.
    con.execute(
        """CREATE TABLE readings AS
        SELECT tags_id, TIMESTAMPTZ '2026-01-01 00:00:00 UTC' + INTERVAL (i * 10) MINUTE AS time,
               CASE WHEN (i // (5 + tags_id)) % 2 = tags_id - 1 THEN 30.0 ELSE 1.0 END AS velocity,
               (i % 7 = 0) AS status, 50.0 AS fuel_state
        FROM range(288) r(i), (VALUES (1), (2)) t(tags_id)"""
    )
    con.execute("CREATE TABLE diagnostics AS SELECT tags_id, time, status::INT AS status FROM readings")
    sql = apply_dialect(dict(raw_queries("tsbs_iot"))[query], DUCKDB)
    assert clickhouse_edges(sql) != sql
    # The queries have no ORDER BY, as in TSBS: rows come back in any order.
    assert sorted(con.execute(clickhouse_edges(sql)).fetchall()) == sorted(con.execute(sql).fetchall())


def test_a_run_names_the_build_of_timelake(tmp_path: Path) -> None:
    """Two builds of one version differ by their hash, and by the commit that the build's script left beside them."""
    builds = []
    for name, code in (("before", b"one"), ("after", b"two")):
        library = tmp_path / name / "timelake" / "_timelake.abi3.so"
        library.parent.mkdir(parents=True)
        library.write_bytes(code)
        assert meta.library(tmp_path / name) == library
        builds.append(meta.build(library))
    assert [set(b) for b in builds] == [{"sha256"}, {"sha256"}]
    assert builds[0] != builds[1]
    note, library = tmp_path / "after" / "COMMIT", tmp_path / "after" / "timelake" / "_timelake.abi3.so"
    note.write_text("be6aec5d\n")
    assert meta.build(library) == {**builds[1], "commit": "be6aec5d"}
    later = note.stat().st_mtime + 1
    os.utime(library, (later, later))
    assert meta.build(library) == builds[1], "the note is about an older build"
    assert meta.library(tmp_path) is None
    assert meta.build(None) == meta.build(tmp_path / "absent") == {}


def test_a_part_of_a_profile_can_be_run(monkeypatch: pytest.MonkeyPatch) -> None:
    ran = []
    monkeypatch.setattr(cli, "run", lambda spec: ran.append((spec.workload.name, spec.target.name, spec.tuning)))
    monkeypatch.setattr(cli, "Run", lambda path: path)
    monkeypatch.setattr(cli, "markdown", lambda _: "")
    monkeypatch.setattr(
        "sys.argv",
        ["timebench", "profile", "lakehouse", "--target", "local", "--workload", "iiot", "--tuning", "default"],
    )
    cli.main()
    assert ran == [("iiot", "local", Tuning.DEFAULT)]
