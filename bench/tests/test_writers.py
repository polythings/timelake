"""``timebench writers``: parallel writers on a local table, and the check that every row arrived once."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

import timelake
from timebench import writers
from timebench.config import BenchConfig
from timebench.results import read_jsonl
from timebench.targets import Place, Target
from timebench.writers import SCHEMA, Appends, Case, check, open_lake, run_case

if TYPE_CHECKING:
    from pathlib import Path

CASE = Case(writers=2, pace=0, seconds=0.5, rows=100, series=5, redeliver=1)


def test_writers_append_every_row_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(writers, "RESULTS", tmp_path / "results")
    path = writers.run(Target("local"), [CASE], BenchConfig(lakes=tmp_path / "lakes"), label="test")
    header, case = read_jsonl(path)
    assert (header["kind"], header["target"], header["label"]) == ("run", "local", "test")
    assert case["ok"], json.dumps(case, indent=1)  # a string, so pytest shows all of it
    assert case["commits"] >= 2
    assert case["rows_expected"] == case["commits"] * CASE.rows
    assert case["redelivered"] > 0
    assert case["unrecognized"] == 0
    assert "requests" not in case


def test_a_batch_written_twice_shows_in_the_table_of_a_case(tmp_path: Path) -> None:
    """The table must not hide it, as one that drops duplicates when it is read does."""
    place = Place(Target("local"), "twice", "timelake", config=BenchConfig(lakes=tmp_path))
    run_case(place, "bench.t", CASE)
    lake = open_lake(place)
    lake.table("bench.t").append(CASE.batch(0, 0))
    assert check(lake, "bench.t", CASE, done(1, 1))["rows_twice"] == 100


@pytest.mark.xfail(reason="#256: an idle writer commits onto a deleted version", raises=AssertionError, strict=True)
def test_a_writer_that_waited_while_another_committed_loses_nothing(tmp_path: Path) -> None:
    """150 commits: more than the metadata files that expiry keeps (#256)."""
    place = Place(Target("local"), "idle", "timelake", config=BenchConfig(lakes=tmp_path))
    case = run_case(place, "bench.idle", replace(CASE, idle=150))
    assert case["ok"], json.dumps(case, indent=1)  # a string, so pytest shows all of it


@pytest.fixture
def lake(tmp_path: Path) -> timelake.Lake:
    """A table two writers appended two batches each to."""
    lake = timelake.Lake(str(tmp_path))
    table = lake.create_table("bench.t", SCHEMA, time_column="time", series_key=["device_id"], dedup=False)
    for writer in range(2):
        for number in range(2):
            table.append(CASE.batch(writer, number))
    return lake


def done(*batches: int) -> list[Appends]:
    """Writers that say they appended this many batches."""
    return [Appends(writer, batches=n) for writer, n in enumerate(batches)]


def test_the_check_passes_a_complete_table(lake: timelake.Lake) -> None:
    assert check(lake, "bench.t", CASE, done(2, 2)) == {
        "rows_expected": 400,
        "rows_missing": 0,
        "rows_twice": 0,
        "rows_wrong": 0,
        "missing_by_writer": {},
        "versions_twice": 0,
    }


def test_the_check_finds_lost_doubled_and_unexpected_rows(lake: timelake.Lake) -> None:
    lost = check(lake, "bench.t", CASE, done(3, 2))
    assert (lost["rows_missing"], lost["missing_by_writer"]) == (100, {"w0": 100})
    assert check(lake, "bench.t", CASE, done(2, 1))["rows_wrong"] == 100
    lake.table("bench.t").append(CASE.batch(1, 1))
    assert check(lake, "bench.t", CASE, done(2, 2))["rows_twice"] == 100


def test_the_check_finds_a_version_two_writers_say_they_made(lake: timelake.Lake) -> None:
    writers_versions = [Appends(0, batches=2, versions=[2, 3]), Appends(1, batches=2, versions=[3, 4])]
    assert check(lake, "bench.t", CASE, writers_versions)["versions_twice"] == 1
