"""The benchmark that loads history: its data, its cases, and one small run on the local disk."""

from __future__ import annotations

import datetime as dt
import sys
from typing import TYPE_CHECKING

import pytest

from timebench import backfill
from timebench.backfill import START, Appended, Case, Setup, Shape, Slice

if TYPE_CHECKING:
    from pathlib import Path

SMALL = Shape(machines=1, days=3, step=7200)


def test_a_slice_has_a_reading_per_sensor_and_step_in_the_order_of_time() -> None:
    rows = Slice(("m1", "m2"), 1, 2, (0, 3)).table(SMALL)
    assert rows.num_rows == 2 * 2 * 2 * 12
    first = dt.datetime.fromtimestamp(START, dt.UTC) + dt.timedelta(days=1)
    assert rows["time"][0].as_py() == first
    assert rows["time"][-1].as_py() == first + dt.timedelta(days=2, hours=-2)
    assert rows["time"].to_pylist() == sorted(rows["time"].to_pylist())
    keys = rows.select(["time", "machine", "sensor"]).group_by(["time", "machine", "sensor"]).aggregate([])
    assert keys.num_rows == rows.num_rows
    assert rows.equals(Slice(("m1", "m2"), 1, 2, (0, 3)).table(SMALL))


def test_no_case_loads_a_reading_twice() -> None:
    shape = Shape(machines=2, days=20)
    for name, case in backfill.cases(shape, 45).items():
        days = [
            (m, s, part.first + d)
            for part in case.slices
            for m in part.machines
            for s in part.sensors
            for d in range(part.days)
        ]
        assert days or case.creates, name
        assert len(days) == len(set(days)), name
    assert len(backfill.cases(shape, 45)["many-batches"].slices) == 45


def test_latencies_are_those_of_the_span() -> None:
    appends = [Appended(0, 9), Appended(1, 0.1, 5), Appended(2, 0.3, 2, 4), Appended(3, 9)]
    during = backfill.latencies(appends, 1.0, 3.0)
    assert (during["appends"], during["p50_s"], during["max_s"]) == (2, 0.2, 0.3)
    assert (during["rows_rewritten"], during["rollup_rows"], during["seconds"]) == (7, 4, [0.1, 0.3])
    assert during["slowest"] == appends[2]._asdict()
    assert during["maintenance_failed"] == 0
    failed = backfill.latencies([Appended(1, 60, error="lost"), Appended(2, 60, error="lost")], 1.0, 3.0)
    assert (failed["maintenance_failed"], failed["maintenance_errors"]) == (2, ["lost"])
    assert backfill.latencies(appends, 4.0, 5.0) == {"appends": 0}


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux can begin a peak anew")
def test_the_peak_is_that_of_the_phase() -> None:
    backfill.begin_peak()
    before = backfill.peak_rss_mb()
    block = bytearray(b"x") * 200_000_000
    assert backfill.peak_rss_mb() - before > 150
    del block
    backfill.begin_peak()
    assert backfill.peak_rss_mb() - before < 100


def test_rows_written_again_are_split_by_cause() -> None:
    assert backfill.split(0, 10, 100) == {"total": 0, "loaded": 0, "beside": 0, "repeated": 0}
    assert backfill.split(60, 10, 100) == {"total": 60, "loaded": 10, "beside": 50, "repeated": 0}
    assert backfill.split(330, 10, 100) == {"total": 330, "loaded": 10, "beside": 100, "repeated": 220}


@pytest.mark.parametrize("way", ["deferred", "staged"])
def test_a_load_reaches_the_rollups(tmp_path: Path, way: str) -> None:
    setup = Setup(str(tmp_path / "lake"), SMALL, way=way)
    assert set(backfill.prepare(setup)) == {"rows", *backfill.ROLLUPS}
    case = Case((Slice(("m0000-new",), 0, 3, (0, 1)),))
    out = backfill.in_process(backfill.run_case, setup, case)
    assert out["phases"]["load"]["rows"] == 2 * 3 * 12
    assert set(backfill.check(setup.root, case).values()) == {2 * 3 * 12}
    values = Slice(("m0000-new",), 0, 3, (0, 1)).table(SMALL)["value"]
    lake = backfill.open_lake(setup.root)
    stored = lake.sql("SELECT sum(sum_value) AS s FROM plant.readings_1d WHERE machine = 'm0000-new'")
    assert abs(stored["s"][0].as_py() - sum(values.to_pylist())) < 1e-6
    assert backfill.differences(setup.root) == dict.fromkeys(backfill.ROLLUPS, 0)
    bucket = "SELECT machine, sensor, bucket, sum_value + 1 AS sum_value, n, low, high FROM plant.readings_1d LIMIT 1"
    lake.table("plant.readings_1d").append(lake.sql(bucket))
    assert backfill.differences(setup.root) == {"plant.readings_1h": 0, "plant.readings_1d": 1}
