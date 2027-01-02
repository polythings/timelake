"""IoTDB: what its requests and answers look like on the wire, and the tables of a default and a tuned run."""

from __future__ import annotations

import datetime as dt
import struct
from typing import TYPE_CHECKING

import numpy as np
import pyarrow as pa
import pytest
from iotdb.utils.BitMap import BitMap
from iotdb.utils.IoTDBConstants import TSDataType
from iotdb.utils.NumpyTablet import NumpyTablet

from timebench.config import BenchConfig
from timebench.systems import iotdb, look
from timebench.targets import Place, Target, Tuning
from timebench.workloads import TableSpec

if TYPE_CHECKING:
    from pathlib import Path

    from timebench.systems.iotdb import Column


def test_a_request_has_the_bytes_that_iotdbs_client_makes() -> None:
    rows = pa.table(
        {
            "tag": ["a", "bä", None, "a"],
            "value": pa.array([1.5, None, 2.0, 3.0]),
            "on": pa.array([True, None, False, True]),
            "quality": pa.array([1, 2, 3, 4], pa.int16()),
        }
    )
    columns = iotdb.columns_of(rows.schema, ["tag"], describes=False)
    nulls: list[BitMap | None] = [BitMap(4), BitMap(4), BitMap(4), None]
    for bitmap, row in zip(nulls, (2, 1, 1), strict=False):
        assert bitmap
        bitmap.mark(row)
    theirs = NumpyTablet(
        "readings",
        [c.name for c in columns],
        [TSDataType(iotdb.CODES[c.type]) for c in columns],
        [
            np.array(["a", "bä", "", "a"], object),
            np.array([1.5, 0, 2, 3], ">f8"),
            np.array([1, 0, 0, 1], "?"),
            np.array([1, 2, 3, 4], ">i4"),
        ],
        np.arange(4, dtype=">i8"),
        nulls,  # ty: ignore[invalid-argument-type] (the client takes None for a column without nulls)
    )
    assert iotdb.tablet(columns, rows.to_batches()[0]) == theirs.get_binary_values()


def test_an_answer_is_read_with_its_nulls_and_repeated_values() -> None:
    nulls = bytes([1, 0b0100_0000])  # the second of three rows
    block = b"".join(
        [
            struct.pack(">i", 5) + bytes([8, 11, 0, 4, 1]) + struct.pack(">i", 3) + bytes([4, 2, 3, 0, 4, 4]),
            bytes([2, 0]) + bytes(8),  # the time column, which queries of tables leave empty
            nulls + struct.pack(">qq", 1_000, 2_000),
            nulls + struct.pack(">i1si2s", 1, b"a", 2, "ä".encode()),
            nulls + bytes([0b1000_0000]),
            bytes([2, 0]) + struct.pack(">d", 1.5),  # the same value in every row
            bytes([1, 1, 0b1000_0000]),  # and null in every row
        ]
    )
    types = ["TIMESTAMP", "STRING", "BOOLEAN", "DOUBLE", "INT32"]
    answer = iotdb.Blocks(["t", "s", "b", "v", "n", "s2"], [*types, "STRING"], [0, 1, 2, 3, 4, 1], [block])
    first, last = (dt.datetime(1970, 1, 1, second=s, tzinfo=dt.timezone.utc) for s in (1, 2))
    assert answer.arrow().to_pydict() == {
        "t": [first, None, last],
        "s": ["a", None, "ä"],
        "b": [True, None, False],
        "v": [1.5, 1.5, 1.5],
        "n": [None, None, None],
        "s2": ["a", None, "ä"],
    }
    assert look(answer).sums == [3.0, None, 1.0, 4.5, 0.0, None]
    assert iotdb.Blocks(["v"], ["DOUBLE"], [0], []).arrow().num_rows == 0


class Session:
    """Notes what a connection is asked to do."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.inserts: list[tuple[str, list[Column], pa.RecordBatch, list[int]]] = []

    def execute(self, sql: str) -> None:
        self.statements.append(sql)

    def insert(self, table: str, columns: list[Column], rows: pa.RecordBatch, times: np.ndarray) -> None:
        self.inserts.append((table, columns, rows, times.tolist()))


def written(tuning: Tuning, tmp_path: Path) -> Session:
    """What a run of ``tuning`` sends for a table of devices and two batches of readings."""
    place = Place(Target("local"), "plant", "iotdb", tuning, config=BenchConfig(lakes=tmp_path))
    system, session = iotdb.IoTDB(place, "plant"), Session()
    vars(system)["_conn"] = session
    tags = pa.table({"tag": ["a", "b"], "area": ["north", "south"], "limit": [1.5, 2.0]})
    times = [dt.datetime(2026, 1, 1, second=s, tzinfo=dt.timezone.utc) for s in (2, 1, 1)]
    at = pa.array(times, pa.timestamp("us", tz="UTC"))
    readings = pa.table({"time": at, "tag": ["b", "b", "a"], "value": [1.0, 2.0, 3.0]})
    system.create(TableSpec("tags"), tags.schema)
    system.create(TableSpec("readings", "time", ("tag",), dedup=True), readings.schema)
    for table, rows in (("tags", tags), ("readings", readings), ("readings", readings)):
        system.append(table, rows)
    return session


@pytest.mark.parametrize("tuning", [Tuning.DEFAULT, Tuning.TUNED])
def test_a_tuned_table_has_the_attributes_of_its_devices(tuning: Tuning, tmp_path: Path) -> None:
    session = written(tuning, tmp_path)
    tags, readings = session.statements
    assert tags == (
        'CREATE TABLE tags ("time" TIMESTAMP TIME, "tag" STRING TAG, "area" STRING ATTRIBUTE, "limit" DOUBLE FIELD)'
    )
    more = ', "area" STRING ATTRIBUTE, "limit" STRING ATTRIBUTE' if tuning == Tuning.TUNED else ""
    assert readings == f'CREATE TABLE readings ("time" TIMESTAMP TIME, "tag" STRING TAG, "value" DOUBLE FIELD{more})'

    devices, first, again = session.inserts
    assert devices[3] == [0, 0], "a table of devices has no time of its own"
    at = 1_767_225_600_000
    assert first[3] == again[3] == [at + 1000, at + 1000, at + 2000]
    assert first[2].column("tag").to_pylist() == ["a", "b", "b"]
    assert [c.name for c in again[1]] == ["tag", "value"], "the devices have their attributes by now"
    if tuning == Tuning.TUNED:
        assert [c.name for c in first[1]] == ["tag", "value", "area", "limit"]
        assert first[2].column("area").to_pylist() == ["north", "south", "south"]
        assert first[2].column("limit").to_pylist() == ["1.5", "2", "2"]
    else:
        assert first[1] == again[1]


@pytest.mark.parametrize("tuning", [Tuning.DEFAULT, Tuning.TUNED])
def test_every_column_of_a_series_key_is_a_tag(tuning: Tuning, tmp_path: Path) -> None:
    place = Place(Target("local"), "tenants", "iotdb", tuning, config=BenchConfig(lakes=tmp_path))
    system, session = iotdb.IoTDB(place, "tenants"), Session()
    vars(system)["_conn"] = session
    at = pa.array([dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)] * 3, pa.timestamp("us", tz="UTC"))
    rows = pa.table({"time": at, "device": ["y", "x", "x"], "customer": ["a", "b", "a"], "value": [1.0, 2.0, 3.0]})
    system.create(TableSpec("readings", "time", ("customer", "device")), rows.schema)
    system.append("readings", rows)
    assert session.statements[0].endswith(
        '("time" TIMESTAMP TIME, "customer" STRING TAG, "device" STRING TAG, "value" DOUBLE FIELD)'
    )
    assert session.inserts[0][2].column("value").to_pylist() == [3.0, 1.0, 2.0]
