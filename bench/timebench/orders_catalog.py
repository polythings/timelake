"""One process of another engine, which creates a table with its first rows through a catalog. ``orders.py`` drives it.

It works as PyIceberg does: it asks the catalog what the table will be, which reserves the place, writes the files, and
then commits the whole table. The commands are those of ``orders_process.py``: a JSON list per line, and one line each
as the answer.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import signal
import sys
from typing import TYPE_CHECKING, TextIO

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog

if TYPE_CHECKING:
    from pyiceberg.table import CreateTableTransaction

START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
TIME = pa.field("time", pa.timestamp("us", tz="UTC"), nullable=False)
SCHEMA = pa.schema([TIME, ("name", pa.string()), ("value", pa.float64())])
SETTINGS = {"timelake.time-column": "time", "timelake.series-key": "name"}


class Client:
    """A catalog's client, and the table that it is about to create; every command is a method."""

    def __init__(self, catalog: str, files: dict[str, str]) -> None:
        self.catalog = RestCatalog("lake", uri=catalog, **files)
        self.staged: CreateTableTransaction | None = None

    @property
    def table(self) -> CreateTableTransaction:
        """The table that it is about to create."""
        if self.staged is None:
            msg = "no table staged"
            raise RuntimeError(msg)
        return self.staged

    def namespace(self, name: str) -> None:
        """Creates a namespace."""
        self.catalog.create_namespace(name)

    def stage(self, table: str) -> str:
        """Asks what the table will be; returns its ``table-uuid``."""
        self.staged = self.catalog.create_table_transaction(table, SCHEMA, properties=SETTINGS)
        return self.uuid()

    def uuid(self) -> str:
        """The ``table-uuid`` of the table staged last."""
        return str(self.table.table_metadata.table_uuid)

    def files(self) -> list[str]:
        """The manifest lists of the table staged last, which every version that has its rows refers to."""
        return [snapshot.manifest_list for snapshot in self.table.table_metadata.snapshots]

    def write(self, name: str, rows: int) -> None:
        """Writes the files of the table's first snapshot: data files, and the manifests."""
        times = [START + dt.timedelta(seconds=n) for n in range(rows)]
        columns = {"time": times, "name": [name] * rows, "value": [float(n) for n in range(rows)]}
        self.table.append(pa.table(columns, schema=SCHEMA))

    def commit(self) -> None:
        """Creates the table."""
        self.table.commit_transaction()

    def create(self, table: str, name: str, rows: int) -> None:
        """All three."""
        self.stage(table)
        self.write(name, rows)
        self.commit()


def main() -> None:
    """Answers commands until the input ends, and then ends the catalog's program, too."""
    # What a library prints isn't an answer: PyIceberg prints two schemas that differ, for one.
    with os.fdopen(os.dup(1), "w") as answers:
        os.dup2(2, 1)
        serve(Client(sys.argv[1], json.loads(sys.argv[2])), answers)
    os.kill(int(sys.argv[3]), signal.SIGTERM)


def serve(client: Client, answers: TextIO) -> None:
    """Answers commands until the input ends."""
    for line in sys.stdin:
        name, args, options = json.loads(line)
        try:
            answer = {"ok": getattr(client, name)(*args, **options)}
        except Exception as e:  # noqa: BLE001 (reported to the caller, which judges it)
            answer = {"error": f"{type(e).__name__}: {e}"[:400]}
        print(json.dumps(answer), file=answers, flush=True)


if __name__ == "__main__":
    main()
