"""One process that uses Timelake, driven over its standard input: a JSON list per line, answered by one line each.

``orders.py`` starts it by path, with the engine to test on ``PYTHONPATH``, so it imports nothing else of this package.
"""

from __future__ import annotations

import datetime as dt
import json
import sys

import pyarrow as pa

import timelake

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
SCHEMA = pa.schema([("time", pa.timestamp("us", tz="UTC")), ("name", pa.string()), ("value", pa.float64())])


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

    def create(self, table: str, **properties: str) -> int:
        """Creates a table without dedup, which would hide rows written twice."""
        self.table = self.lake.create_table(
            table, SCHEMA, time_column="time", series_key=["name"], dedup=False, properties=properties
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

    def drop(self, table: str) -> None:
        """Drops a table."""
        self.lake.drop_table(table)

    def append(self, name: str, first: int, batch_id: str | None = None) -> int:
        """Appends one row; returns the version."""
        row = {"time": [START + dt.timedelta(seconds=first)], "name": [name], "value": [float(first)]}
        return self.held.append(pa.table(row, schema=SCHEMA), batch_id=batch_id)["version"]

    def many(self, name: str, first: int, commits: int) -> int:
        """Appends one row per commit; returns the last version."""
        return max(self.append(name, first + i) for i in range(commits))

    def read(self, table: str, *, new: bool = True) -> dict[str, int]:
        """How many rows of each name a lake sees: a new one, or the one held."""
        lake = self.new_lake() if new else self.lake
        rows = lake.sql(f"SELECT name, count(*) AS n FROM {table} GROUP BY name").to_pylist()
        return {row["name"]: row["n"] for row in rows}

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
