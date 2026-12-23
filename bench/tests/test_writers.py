"""``timebench writers``: parallel writers on a local table, and the check that every row arrived once."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

import timelake
from timebench import writers
from timebench.config import BenchConfig
from timebench.results import read_jsonl
from timebench.targets import Target
from timebench.writers import SCHEMA, Appends, Case, check

if TYPE_CHECKING:
    from pathlib import Path

CASE = Case(writers=2, pace=0, seconds=0.5, rows=100, series=5, redeliver=0.5)


def test_writers_append_every_row_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(writers, "RESULTS", tmp_path / "results")
    path = writers.run(Target("local"), [CASE], BenchConfig(lakes=tmp_path / "lakes"), label="test")
    header, case = read_jsonl(path)
    assert (header["kind"], header["target"], header["label"]) == ("run", "local", "test")
    assert case["ok"], case
    assert case["commits"] >= 2
    assert case["rows_expected"] == case["commits"] * CASE.rows
    assert case["redelivered"] > 0
    assert case["unrecognized"] == 0
    assert "requests" not in case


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
    }


def test_the_check_finds_lost_doubled_and_unexpected_rows(lake: timelake.Lake) -> None:
    assert check(lake, "bench.t", CASE, done(3, 2))["rows_missing"] == 100
    assert check(lake, "bench.t", CASE, done(2, 1))["rows_wrong"] == 100
    lake.table("bench.t").append(CASE.batch(1, 1))
    assert check(lake, "bench.t", CASE, done(2, 2))["rows_twice"] == 100
