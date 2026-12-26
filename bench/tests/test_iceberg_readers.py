"""PyIceberg and DuckDB read what the TypeScript client writes, alone and in turns with the engine.

They choose the files to read by the statistics in the manifests, so reads with a filter are a part of it.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb
import pyarrow as pa
import pytest
from pyiceberg.table import StaticTable

import timelake

if TYPE_CHECKING:
    from collections.abc import Callable

    Rows = list[dict[str, object]]
    Read = Callable[[Path, str], Rows]

WRITE = Path(__file__).parents[2] / "packages" / "timelake-client" / "test" / "write.ts"
START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
SCHEMA = pa.schema(
    [
        pa.field("time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("device", pa.int32()),
        pa.field("name", pa.string()),
        pa.field("value", pa.float64()),
        pa.field("ticks", pa.int64()),
        pa.field("ok", pa.bool_()),
    ]
)
# In words that PyIceberg and DuckDB both know.
FILTERS = ["", "device = 2", "name = 'pump 1'", "value > 5.5", "value IS NULL", "time >= '2026-01-03T00:00:00+00:00'"]

pytestmark = pytest.mark.skipif(shutil.which("bun") is None, reason="needs Bun")


def rows_of(commit: int) -> Rows:
    """Six rows of three devices on two days. No other commit has any of them."""
    return [
        {
            "time": START + dt.timedelta(days=i % 2 + commit % 3, minutes=commit),
            "device": i % 3,
            "name": f"pump {i % 3}",
            "value": None if i == commit else commit + i / 2,
            "ticks": 2**40 + commit,
            "ok": i % 2 == 0,
        }
        for i in range(6)
    ]


def typescript(warehouse: Path, *options: str, rows: Rows | None = None) -> dict[str, object]:
    """Runs the TypeScript writer in a process of its own. Returns its report."""
    command = ["bun", str(WRITE), warehouse.as_uri(), "iot.r", *options]
    text = json.dumps(rows, default=dt.datetime.isoformat)
    done = subprocess.run(command, input=text, capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def newest(warehouse: Path) -> str:
    """The table's newest metadata file."""
    files = (warehouse / "iot" / "r" / "metadata").glob("v*.metadata.json")
    return str(max(files, key=lambda file: int(file.name.split(".")[0][1:])))


def with_pyiceberg(warehouse: Path, where: str) -> Rows:
    table = StaticTable.from_metadata(newest(warehouse))
    return table.scan(row_filter=where or "true").to_arrow().to_pylist()


def with_duckdb(warehouse: Path, where: str) -> Rows:
    with duckdb.connect(config={"autoinstall_known_extensions": "false"}) as connection:
        try:
            connection.execute("LOAD avro; LOAD iceberg")
        except duckdb.Error as error:
            message = f"DuckDB's extensions aren't installed: {error}"
            if os.environ.get("CI"):
                pytest.fail(message)
            pytest.skip(message)
        connection.execute("SET TimeZone = 'UTC'")
        query = f"FROM iceberg_scan('{newest(warehouse)}') WHERE {where or 'true'}"
        return connection.sql(query).to_arrow_table().to_pylist()


def matches(row: dict[str, object], where: str) -> bool:
    """What the filters mean, in Python."""
    value, time = row["value"], row["time"]
    assert isinstance(time, dt.datetime)
    return {
        "": True,
        "device = 2": row["device"] == 2,
        "name = 'pump 1'": row["name"] == "pump 1",
        "value > 5.5": isinstance(value, float) and value > 5.5,
        "value IS NULL": value is None,
        "time >= '2026-01-03T00:00:00+00:00'": time >= START + dt.timedelta(days=2),
    }[where]


def in_order(rows: Rows) -> Rows:
    return sorted(rows, key=lambda row: (str(row["time"]), str(row["device"])))


@pytest.mark.parametrize("read", [with_pyiceberg, with_duckdb], ids=["PyIceberg", "DuckDB"])
@pytest.mark.parametrize("turns", [["typescript"], ["engine", "typescript"]], ids=["alone", "in turns"])
def test_others_read_what_the_typescript_client_writes(tmp_path: Path, turns: list[str], read: Read) -> None:
    lake = timelake.Lake(tmp_path.as_uri())
    # Without maintenance after each append, their files stay.
    options = {"timelake.auto-maintain": "false"}
    lake.create_table("iot.r", SCHEMA, time_column="time", series_key=["device"], ingest_time=False, properties=options)
    written: Rows = []
    for commit in range(6):
        rows = rows_of(commit)
        if turns[commit % len(turns)] == "typescript":
            typescript(tmp_path, rows=rows)
        else:
            lake.table("iot.r").append(pa.Table.from_pylist(rows, schema=SCHEMA))
        written += rows
        for where in FILTERS:
            expected = in_order([row for row in written if matches(row, where)])
            assert in_order(read(tmp_path, where)) == expected, (commit, where)
    # A compaction writes manifests that also say which files are gone.
    assert typescript(tmp_path, "--maintain")["filesRewritten"]
    assert in_order(read(tmp_path, "")) == in_order(written)
    lake.table("iot.r").maintain()
    assert in_order(read(tmp_path, "")) == in_order(written)
