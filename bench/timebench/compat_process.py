"""One process that writes and reads tables of many kinds, for ``compat.py``: see ``process.py`` for how it is driven.

``compat.py`` starts it by path, with the engine to use on ``PYTHONPATH``, so it imports nothing else of this package.
"""

from __future__ import annotations

import datetime as dt
import json
import sys
from typing import Any

import pyarrow as pa

import timelake

PAIR, CHANGED = (pa.struct([("x", pa.float64()), (other, pa.float64())]) for other in "yz")
TYPES = {
    "time": pa.timestamp("us", tz="UTC"),
    "string": pa.string(),
    "double": pa.float64(),
    "real": pa.float32(),
    "long": pa.int64(),
    "bool": pa.bool_(),
    "point": pa.struct([("x", pa.float64()), ("label", pa.string())]),
    "int": pa.int32(),
    "small point": pa.struct([("x", pa.float32()), ("label", pa.string())]),
    "small point in space": pa.struct([("x", pa.float32()), ("label", pa.string()), ("z", pa.float64())]),
    "ints": pa.list_(pa.int32()),
    "longs": pa.list_(pa.int64()),
    "ints by name": pa.map_(pa.string(), pa.int32()),
    "longs by name": pa.map_(pa.string(), pa.int64()),
    "doubles": pa.list_(pa.float64()),
    "points": pa.list_(PAIR),
    "points by name": pa.map_(pa.string(), PAIR),
    "changed points": pa.list_(CHANGED),
    "changed points by name": pa.map_(pa.string(), CHANGED),
    "numbers": pa.map_(pa.int32(), pa.float64()),
}
"""The column types that ``compat.py`` names."""


def plain(value: object) -> object:
    """A value as JSON has it: a time in seconds. Python's JSON has NaN."""
    if isinstance(value, dt.datetime):
        return value.timestamp()
    if isinstance(value, dict):
        return {key: plain(v) for key, v in value.items()}
    if isinstance(value, list):
        return [plain(v) for v in value]
    return value


def rows(table: pa.Table) -> list[Any]:
    """The rows of a result."""
    return [plain(row) for row in table.to_pylist()]


class Client:
    """A lake and the table it holds; every command is a method."""

    def __init__(self, root: str, options: dict[str, str]) -> None:
        self.root = root
        self.options = options
        self.partitions: int | None = None
        self.open()

    def open(self, table: str | None = None) -> None:
        """A lake that has read nothing yet, as in a new process, and a table of it."""
        self.lake = self.new_lake()
        self.table = self.lake.table(table) if table else None

    def new_lake(self, **settings: str) -> timelake.Lake:
        """A lake with nothing in its caches."""
        lake = timelake.Lake(self.root, storage_options=self.options, settings=settings)
        if self.partitions:  # as a setting of the lake, one per core would count as not set
            lake.sql(f"SET datafusion.execution.target_partitions = {self.partitions}")
        return lake

    def use(self, partitions: int | None) -> None:
        """Sets how many partitions the queries of each new lake use; null leaves it to the engine."""
        self.partitions = partitions

    @property
    def held(self) -> timelake.Table:
        """The table this process holds."""
        if self.table is None:
            msg = "no table open"
            raise RuntimeError(msg)
        return self.table

    def create(self, table: str, columns: dict[str, str], options: dict[str, Any], rollup: str) -> None:
        """Creates a table, and a rollup of it if there is SQL for one."""
        self.open()
        schema = pa.schema([(name, TYPES[kind]) for name, kind in columns.items()])
        self.table = self.lake.create_table(table, schema, **options)
        if rollup:
            self.lake.sql(rollup)

    def recreate(self, rollup: str, definition: str) -> None:
        """Drops a rollup and creates it again."""
        self.lake.drop_table(rollup)
        self.lake.sql(definition)

    def drop(self) -> None:
        """Drops every table, a rollup before the table it is of."""
        for table in reversed(self.lake.tables()):
            self.lake.drop_table(table)

    def append(self, rows: list[dict[str, Any]], columns: dict[str, str]) -> str | None:
        """Appends rows; returns why the maintenance after it failed, if it did."""
        schema = pa.schema([(name, TYPES[kind]) for name, kind in columns.items()])
        times = [name for name, kind in columns.items() if kind == "time"]
        maps = [f.name for f in schema if pa.types.is_map(f.type)]
        for row in rows:
            row.update({name: dt.datetime.fromtimestamp(row[name], dt.timezone.utc) for name in times})
            row.update({name: [tuple(entry) for entry in row[name]] for name in maps})
        return self.held.append(pa.Table.from_pylist(rows, schema=schema)).get("maintenance_error")

    def set(self, properties: dict[str, str | None]) -> None:
        """Changes settings of the table; null removes one."""
        self.held.refresh()
        self.held.set_properties(properties)

    def maintain(self, compact: bool) -> dict[str, Any]:
        """Compacts, applies retention, refreshes rollups, and expires snapshots."""
        self.held.refresh()
        return dict(self.held.maintain(compact=compact))

    def upgrade(self) -> None:
        """Brings the table to this version's format, without rewriting its files."""
        self.held.refresh()
        self.held.upgrade(compact=False)

    def sql(self, query: str) -> list[Any]:
        """A query's rows."""
        return rows(self.lake.sql(query))

    def unrouted(self, query: str) -> list[Any]:
        """The same by a new lake that doesn't answer from rollups."""
        return rows(self.new_lake(rollup_routing="false").sql(query))

    def latest(self, table: str) -> list[Any]:
        """The newest row of every series."""
        return rows(self.lake.latest(table))


def main() -> None:
    """Answers commands until the input ends."""
    client = Client(sys.argv[1], json.loads(sys.argv[2]))
    for line in sys.stdin:
        name, args, options = json.loads(line)
        try:
            answer = {"ok": getattr(client, name)(*args, **options)}
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as e:  # noqa: BLE001 (reported to the caller, which judges it; a panic is no Exception)
            answer = {"error": f"{type(e).__name__}: {e}"[:600]}
        print(json.dumps(answer), flush=True)


if __name__ == "__main__":
    main()
