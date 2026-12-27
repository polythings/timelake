"""What a change that is made by a machine whose clock is behind does to a table, and who can read the table then.

    python bench/scripts/clock_behind.py 0.7.0=old/timelake new=target/debug/timelake
        [--catalog target/debug/timelake-catalog] [--spark 4.1_2.13:1.12.0]

Each table is new, on local disk, with four appends of a row. Its last change is given a time two minutes ahead of this
machine's, as if another machine had made it. Then this machine changes the table with each build, and each reader
counts its rows. After that, the last build changes the tables that the others have broken. With a catalog, each other
engine adds a row through it to a table that was changed two minutes ahead. It takes pyiceberg[pyiceberg-core], duckdb,
and for Java, pyspark and a JDK (`JAVA_HOME`). Results: spec/decisions/0071-times-that-go-back.md.
"""

import argparse
import datetime as dt
import importlib
import itertools
import json
import re
import subprocess
import tempfile
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyiceberg
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.table import StaticTable

AHEAD_MS = 120_000
CHANGES = {
    "alter": ["alter", "iot.r", "--set", "read-dedup=false"],
    "maintain": ["maintain", "iot.r"],
    "maintain --no-compact": ["maintain", "iot.r", "--no-compact"],
    "rollback": ["rollback", "iot.r", "FIRST"],
    "append": ["append", "iot.r", "ROWS"],
}
ROW = "time,device,value\n2026-01-01T00:00:00Z,{device},1.0\n"


class Table:
    """The table `iot.r` in a warehouse of its own."""

    def __init__(self, warehouse: Path) -> None:
        """Takes the one in `warehouse`."""
        self.warehouse = warehouse
        self.metadata = warehouse / "iot" / "r" / "metadata"

    def run(self, timelake: str, *args: str) -> str:
        """Runs a command, and returns an empty text or the error."""
        command = [timelake, "-w", str(self.warehouse), *args]
        done = subprocess.run(command, capture_output=True, text=True, check=False)
        return "" if done.returncode == 0 else shorter(done.stderr)

    def newest(self) -> Path:
        """The newest metadata file."""
        return max(self.metadata.glob("v*.metadata.json"), key=version)

    def create(self, timelake: str) -> None:
        """Creates it, with four appends of a row."""
        columns = ["--schema", "time:timestamptz,device:long,value:double"]
        steps = [["create", "iot.r", *columns, "--time-column", "time", "--series-key", "device"]]
        steps += [["alter", "iot.r", "--set", setting] for setting in ("min-snapshots=1", "max-snapshots=3")]
        steps += [["append", "iot.r", self.rows(device), "--no-maintain"] for device in range(4)]
        for step in steps:
            if error := self.run(timelake, *step):
                raise RuntimeError(error)

    def rows(self, device: int) -> str:
        """A file with a row of `device`."""
        file = self.warehouse / f"device-{device}.csv"
        file.write_text(ROW.format(device=device))
        return str(file)

    def change_ahead(self, *, rows: bool) -> None:
        """A version by a machine whose clock is ahead. With `rows`, the last append is its own, too."""
        last = self.newest()
        metadata = json.loads(last.read_text())
        file = f"{metadata['location']}/metadata/{last.name}"
        log = metadata.setdefault("metadata-log", [])
        log.append({"timestamp-ms": metadata["last-updated-ms"], "metadata-file": file})
        metadata["last-updated-ms"] += AHEAD_MS
        for entry in [*metadata["snapshots"], *metadata["snapshot-log"]] if rows else []:
            if entry["snapshot-id"] == metadata["current-snapshot-id"]:
                entry["timestamp-ms"] = metadata["last-updated-ms"]
        (self.metadata / f"v{version(last) + 1}.metadata.json").write_text(json.dumps(metadata))

    def snapshots(self) -> list[dict[str, Any]]:
        """Its snapshots, the first one first."""
        snapshots = json.loads(self.newest().read_text())["snapshots"]
        return sorted(snapshots, key=lambda snapshot: snapshot["sequence-number"])

    def change(self, timelake: str, change: str) -> str:
        """Changes it, and returns the error."""
        given = {"FIRST": lambda: str(self.snapshots()[0]["snapshot-id"]), "ROWS": lambda: self.rows(4)}
        return self.run(timelake, *(given[arg]() if arg in given else arg for arg in CHANGES[change]))


def version(file: Path) -> int:
    """The version of a metadata file."""
    return int(file.name.removeprefix("v").split(".")[0])


def shorter(error: str) -> str:
    """The first line of an error without folders."""
    lines = [line for line in error.splitlines() if line.strip()]
    return re.sub(r"(file:)?/\S*/", "", lines[0])[:200] if lines else "failed"


class PyIceberg:
    """PyIceberg reads the newest metadata file, and writes through a catalog."""

    name = f"PyIceberg {pyiceberg.__version__}"

    def read(self, table: Table) -> object:
        """Counts the rows."""
        return StaticTable.from_metadata(table.newest().as_uri()).scan().count()

    def insert(self, uri: str) -> None:
        """Adds a row through the catalog at `uri`."""
        table = RestCatalog("lake", uri=uri).load_table("iot.r")
        now = dt.datetime.now(dt.UTC)
        row = {"time": now, "device": 9, "value": 1.0, "_ingest_ts": now}
        table.append(pa.Table.from_pylist([row], schema=schema_to_pyarrow(table.schema(), include_field_ids=False)))


class DuckDB:
    """DuckDB reads the newest metadata file, and writes through a catalog."""

    name = f"DuckDB {duckdb.__version__}"

    def __init__(self, extensions: Path) -> None:
        """Keeps DuckDB's extensions in a folder of their own."""
        self.extensions = str(extensions.absolute())

    def run(self, *statements: str) -> object:
        """The first value that the last statement gives."""
        with duckdb.connect(config={"extension_directory": self.extensions}) as connection:
            for statement in ("INSTALL iceberg", "LOAD iceberg", *statements):
                connection.execute(statement)
            return connection.fetchall()[0][0]

    def read(self, table: Table) -> object:
        """Counts the rows."""
        return self.run(f"SELECT count(*) FROM iceberg_scan('{table.newest()}')")

    def insert(self, uri: str) -> None:
        """Adds a row through the catalog at `uri`."""
        attach = f"ATTACH '' AS lake (TYPE iceberg, URI '{uri}', AUTHORIZATION_TYPE 'none')"
        self.run(attach, "INSERT INTO lake.iot.r VALUES (now(), 9, 1.0, now())")


class Spark:
    """Spark reads and writes metadata with Iceberg for Java."""

    def __init__(self, versions: str) -> None:
        """Starts it, with the versions of Spark, Scala, and Iceberg."""
        self.name = f"Iceberg for Java, Spark {versions}"
        spark, iceberg = versions.split(":")
        builder = importlib.import_module("pyspark.sql").SparkSession.builder.master("local[2]")
        package = f"org.apache.iceberg:iceberg-spark-runtime-{spark}:{iceberg}"
        builder = builder.config("spark.jars.packages", package).config("spark.ui.enabled", "false")
        self.session = builder.getOrCreate()
        self.session.sparkContext.setLogLevel("OFF")
        self.catalogs = 0

    def catalog(self, **options: str) -> str:
        """A new catalog, since one keeps the tables that it has loaded."""
        self.catalogs += 1
        name = f"lake{self.catalogs}"
        self.session.conf.set(f"spark.sql.catalog.{name}", "org.apache.iceberg.spark.SparkCatalog")
        for key, value in options.items():
            self.session.conf.set(f"spark.sql.catalog.{name}.{key}", value)
        return name

    def read(self, table: Table) -> object:
        """Counts the rows, and those of each snapshot, by its id and by its time. It goes by the directory."""
        name = self.catalog(type="hadoop", warehouse=str(table.warehouse))

        def rows(**options: str) -> int:
            return self.session.read.options(**options).table(f"{name}.iot.r").count()

        def utc(time_ms: int) -> str:
            return dt.datetime.fromtimestamp(time_ms / 1000, dt.UTC).isoformat(" ", "milliseconds")

        by_id = [rows(versionAsOf=str(snapshot["snapshot-id"])) for snapshot in table.snapshots()]
        by_time = [rows(timestampAsOf=utc(snapshot["timestamp-ms"])) for snapshot in table.snapshots()]
        return f"{rows()}, by snapshot {by_id}, by time {by_time}"

    def insert(self, uri: str) -> None:
        """Adds a row through the catalog at `uri`."""
        values = "current_timestamp(), 9, 1.0D, current_timestamp()"
        self.session.sql(f"INSERT INTO {self.catalog(type='rest', uri=uri)}.iot.r SELECT {values}")


class Timelake:
    """A build of Timelake, which reads metadata with iceberg-rust."""

    def __init__(self, name: str, program: str) -> None:
        """The build that is called `name`."""
        self.name, self.program = f"Timelake {name}", program

    def read(self, table: Table) -> object:
        """Counts the rows."""
        command = [self.program, "-w", str(table.warehouse), "sql", "--format", "csv", "SELECT count(*) FROM iot.r"]
        done = subprocess.run(command, capture_output=True, text=True, check=False)
        if done.returncode:
            raise RuntimeError(done.stderr)
        return int(done.stdout.split()[1])


def answer(action: Callable[[], object]) -> object:
    """What it returns, or its error."""
    try:
        return action()
    except Exception as error:  # noqa: BLE001  # each engine has its own
        causes = [line for line in str(error).splitlines() if "timestamp" in line]
        return f"ERROR {shorter(causes[0] if causes else str(error))}"


def through_catalog(program: str, engine: PyIceberg | DuckDB | Spark, table: Table) -> str:
    """Adds a row to the table with `engine`, through the catalog, and says what came of it."""
    command = [program, "--warehouse", str(table.warehouse), "--listen", "127.0.0.1:0"]
    before = version(table.newest())
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as server:
        try:
            told = server.stdout.readline() if server.stdout else ""
            uri = told.split(" at ")[1].split()[0]
            error = answer(lambda: engine.insert(uri))
        finally:
            server.kill()
    return f"v{before} -> v{version(table.newest())}, {error or 'done'}"


def outcome(table: Table, timelake: str, change: str) -> str:
    """Changes the table, and says what came of it."""
    before = version(table.newest())
    error = table.change(timelake, change)
    return f"v{before} -> v{version(table.newest())}, {f'refused: {error}' if error else 'done'}"


def main() -> None:
    """Prints what each build does, and who reads the table then."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("timelake", nargs="+", help="name=program of each build, the one that repairs last")
    parser.add_argument("--catalog", help="the program timelake-catalog")
    parser.add_argument("--spark", help="Spark's and Scala's version, and that of Iceberg: 4.1_2.13:1.12.0")
    parser.add_argument("--extensions", type=Path, default="target/duckdb", help="where DuckDB keeps its own")
    args = parser.parse_args()
    builds = [Timelake(*build.split("=", 1)) for build in args.timelake]
    others = [PyIceberg(), DuckDB(args.extensions), *([Spark(args.spark)] if args.spark else [])]

    def show(what: str, table: Table) -> None:
        print(f"\n{what}")
        for engine in [*builds, *others]:
            print(f"    {engine.name}: {answer(partial(engine.read, table))}", flush=True)

    with tempfile.TemporaryDirectory() as folder:

        def changed_ahead(build: Timelake, *, rows: bool) -> Table:
            table = Table(Path(tempfile.mkdtemp(dir=folder)))
            table.create(build.program)
            table.change_ahead(rows=rows)
            return table

        for build, change, rows in itertools.product(builds, CHANGES, (False, True)):
            table = changed_ahead(build, rows=rows)
            done = outcome(table, build.program, change)
            show(f"{change} by {build.name} after {'rows' if rows else 'a setting'}: {done}", table)
        *old, new = builds
        for build, change in itertools.product(old, CHANGES):
            table = changed_ahead(build, rows=False)
            table.change(build.program, "alter")
            done = outcome(table, new.program, change)
            show(f"{change} by {new.name}, of the table that `alter` by {build.name} left: {done}", table)
        for engine, rows in itertools.product(others if args.catalog else [], (False, True)):
            table = changed_ahead(new, rows=rows)
            done = through_catalog(args.catalog, engine, table)
            show(f"{engine.name} adds a row through the catalog after {'rows' if rows else 'a setting'}: {done}", table)


if __name__ == "__main__":
    main()
