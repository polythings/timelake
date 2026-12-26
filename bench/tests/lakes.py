"""What the tests of the lakehouse formats share: a small table, and DuckDB's extensions."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import duckdb
import pyarrow as pa
import pytest
from test_harness import SCHEMA, START

from timebench.targets import Place, Target, Tuning
from timebench.workloads import TableSpec

if TYPE_CHECKING:
    from timebench.config import BenchConfig
    from timebench.systems import System


def need(*extensions: str) -> None:
    """Skips the test if these extensions of DuckDB aren't installed. CI installs them."""
    with duckdb.connect(config={"autoinstall_known_extensions": "false"}) as con:
        try:
            for extension in extensions:
                con.execute(f"LOAD {extension}")
        except duckdb.Error as error:
            message = f"DuckDB's extensions aren't installed: {error}"
            if os.environ.get("CI"):
                pytest.fail(message)
            pytest.skip(message)


def rows(*minutes: int) -> pa.Table:
    """A reading of device 1 at each of the minutes, whose value is its minute."""
    return pa.table(
        {
            "time": pa.array([START.replace(minute=m) for m in minutes], pa.timestamp("us", tz="UTC")),
            "device": pa.array([1] * len(minutes), pa.int32()),
            "value": [float(m) for m in minutes],
        },
        schema=SCHEMA,
    )


def table(kind: type[System], config: BenchConfig, tuning: Tuning = Tuning.TUNED, *, dedup: bool = False) -> System:
    """A system with an empty table of readings."""
    place = Place(Target("local"), "d", kind.name, tuning, config=config)
    system = kind(place, "tiny")
    system.reset()
    system.create(TableSpec("readings", "time", ("device",), dedup=dedup), SCHEMA)
    return system


def values(system: System) -> list[float]:
    """What a new reader finds."""
    answer = system.open_reader("duckdb", system.place, system.state())("SELECT value FROM readings ORDER BY time")
    assert isinstance(answer, pa.Table)
    return answer["value"].to_pylist()
