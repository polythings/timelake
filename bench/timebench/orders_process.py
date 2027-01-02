"""One process that uses Timelake, driven over its standard input: a JSON list per line, answered by one line each.

``orders.py`` starts it by path, with the engine to test on ``PYTHONPATH``, so it imports nothing else of this package.
"""

from __future__ import annotations

import datetime as dt
import json
import sys
from typing import Any

import pyarrow as pa

import timelake

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
SCHEMA = pa.schema([("time", pa.timestamp("us", tz="UTC")), ("name", pa.string()), ("value", pa.float64())])
DAILY = "SELECT time_bucket(INTERVAL '1 day', time) AS time, name, count(value) AS n FROM {} GROUP BY 1, 2"


class Client:
    """A lake and the table it holds; every command is a method."""

    def __init__(self, root: str, options: dict[str, str]) -> None:
        self.root = root
        self.options = options
        self.lake = self.new_lake()
        self.table: timelake.Table | None = None

    def new_lake(self) -> timelake.Lake:
        """A lake that has read nothing yet, as in a new process."""
        return timelake.Lake(self.root, storage_options=self.options)

    @property
    def held(self) -> timelake.Table:
        """The table this process holds."""
        if self.table is None:
            msg = "no table open"
            raise RuntimeError(msg)
        return self.table

    def create(self, table: str, *, dedup: bool = False, **properties: str) -> int:
        """Creates a table, mostly without dedup, which would hide rows written twice."""
        self.table = self.lake.create_table(
            table, SCHEMA, time_column="time", series_key=["name"], dedup=dedup, properties=properties
        )
        return self.table.version

    def open(self, table: str) -> int:
        """Opens a table with a new lake."""
        self.lake = self.new_lake()
        self.table = self.lake.table(table)
        return self.table.version

    def warm(self) -> int:
        """Reads the manifests of the version held, as a first append does."""
        return self.held.info()["files"]

    def refresh(self) -> int:
        """Goes to the newest version."""
        self.held.refresh()
        return self.held.version

    def drop(self, table: str, **options: bool) -> None:
        """Drops a table. ``options``: ``keep_files``, which older releases don't know."""
        self.lake.drop_table(table, **options)

    def append(self, name: str, first: int, batch_id: str | None = None, number: int | None = None) -> int:
        """Appends one row, as the batch ``number`` of an input if there is one; returns the version."""
        row = {"time": [START + dt.timedelta(seconds=first)], "name": [name], "value": [float(first)]}
        # Older releases don't have it.
        options: dict[str, Any] = {} if number is None else {"batch_number": ("input", number)}
        return self.held.append(pa.table(row, schema=SCHEMA), batch_id=batch_id, **options)["version"]

    def many(self, name: str, first: int, commits: int) -> int:
        """Appends one row per commit; returns the last version."""
        return max(self.append(name, first + i) for i in range(commits))

    def read(self, table: str, *, new: bool = True) -> dict[str, int]:
        """How many rows of each name a lake sees: a new one, or the one held."""
        lake = self.new_lake() if new else self.lake
        rows = lake.sql(f"SELECT name, count(*) AS n FROM {table} GROUP BY name").to_pylist()
        return {row["name"]: row["n"] for row in rows}

    def load(self, table: str, name: str, first: int) -> None:
        """Loads one row as a part of history, and publishes it, as a new process."""
        self.open(table)
        row = {"time": [START + dt.timedelta(seconds=first)], "name": [name], "value": [float(first)]}
        load = self.held.load(f"{name} {first}")
        load.add("0", pa.table(row, schema=SCHEMA))
        load.publish()

    def compact(self, table: str) -> None:
        """Compacts the table, as a new process."""
        self.open(table)
        self.held.maintain(retention=False, expire=False, rollups=False, index=False)

    def index(self, table: str) -> None:
        """Builds the last-value index if there is none, as a new process."""
        self.open(table)
        self.held.maintain(retention=False, compact=False, expire=False, rollups=False)

    def configure(self, table: str, **properties: str) -> None:
        """Changes settings of a table."""
        self.new_lake().table(table).set_properties(properties)

    def retain(self, table: str) -> None:
        """Drops the partitions past the retention, as a new process."""
        self.open(table)
        self.held.maintain(compact=False, expire=False, rollups=False, index=False)

    def rollup(self, table: str, name: str) -> None:
        """Creates a rollup with a row for each day and name."""
        self.new_lake().sql(f"CREATE MATERIALIZED ROLLUP {name} AS {DAILY.format(table)}")

    def daily(self, table: str) -> dict[str, int]:
        """How many rows of each name a new lake counts by the rollup's own query of the table."""
        rows = self.new_lake().sql(DAILY.format(table)).to_pylist()
        return {row["name"]: row["n"] for row in rows}

    def recompute(self, rollup: str) -> None:
        """Refreshes a rollup, as a new process."""
        self.new_lake().sql(f"REFRESH MATERIALIZED ROLLUP {rollup}")

    def rollback(self, snapshot: int) -> None:
        """Makes an earlier snapshot the table's again."""
        self.held.refresh()
        self.held.rollback(snapshot)

    def latest(self, table: str) -> dict[str, dict[str, str]]:
        """The time of the newest row of each name as a new lake sees it: by the last-value index, and by the rows."""
        lake = self.new_lake()
        found = {
            "index": lake.latest(table).to_pylist(),
            "rows": lake.sql(f"SELECT name, time FROM {table} ORDER BY time").to_pylist(),
        }
        return {how: {row["name"]: str(row["time"]) for row in rows} for how, rows in found.items()}

    def newest(self, table: str) -> int:
        """The table's version as a new lake sees it."""
        return self.new_lake().table(table).version


def main() -> None:
    """Answers commands until the input ends."""
    client = Client(sys.argv[1], json.loads(sys.argv[2]))
    for line in sys.stdin:
        name, args, options = json.loads(line)
        try:
            answer = {"ok": getattr(client, name)(*args, **options)}
        except Exception as e:  # noqa: BLE001 (reported to the caller, which judges it)
            answer = {"error": f"{type(e).__name__}: {e}"[:400]}
        print(json.dumps(answer), flush=True)


if __name__ == "__main__":
    main()
