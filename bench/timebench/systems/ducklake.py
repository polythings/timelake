"""DuckLake: Parquet files, with all metadata in a SQL database; written and read by DuckDB.

The catalog is a DuckDB file, a SQLite file, or a PostgreSQL server, each a system of its own. DuckLake keeps small
inserts in the catalog instead of writing a file for each ("data inlining"); a second system per catalog has that off.
"""

from __future__ import annotations

import hashlib
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any, ClassVar, override

from timebench.config import DUCKLAKE_POSTGRES_ENV, ConfigError
from timebench.systems import (
    UNKNOWN,
    Runner,
    System,
    duckdb_connection,
    duckdb_runner,
    package_versions,
    pg_execute,
    server_versions,
)
from timebench.targets import Tuning

if TYPE_CHECKING:
    import duckdb
    import psycopg
    import pyarrow as pa

    from timebench.config import BenchConfig
    from timebench.targets import Place, StorageStats, TableStats
    from timebench.workloads import TableSpec


def connect(place: Place, *extensions: str) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with DuckLake and what its catalog needs."""
    con = duckdb_connection(place.s3)
    for extension in ("ducklake", *extensions):
        con.execute(f"INSTALL {extension}; LOAD {extension}")
    return con


def literal(text: str) -> str:
    """The text as a string in SQL."""
    return "'" + text.replace("'", "''") + "'"


class DuckLake(System):
    """The catalog in a DuckDB file, which one process at a time can write to while no other reads.

    So the writer closes the file before every checkpoint; probes that run while it ingests find it locked. Tables
    whose rows may arrive twice are written with ``MERGE INTO``, as DuckLake's docs do upserts: it has no unique keys.

    Default: tables as ``CREATE TABLE`` makes them, inlining of inserts up to 10 rows, and ``CHECKPOINT`` as the
    maintenance. Tuned: partitions by day, a sort order on (series key, time), zstd, inlining of inserts up to
    ``INLINED_ROWS`` rows, a ``CHECKPOINT`` every ``ducklake_checkpoint_commits`` commits, and maintenance that also
    deletes what older snapshots used.
    """

    name = "ducklake"
    title = "DuckLake (DuckDB file)"
    readers = ("duckdb",)
    libraries = ("duckdb",)
    tunings = (Tuning.TUNED, Tuning.DEFAULT)
    extensions: ClassVar[tuple[str, ...]] = ()
    """What DuckDB needs for the catalog."""
    inlining: ClassVar[bool] = True

    INLINED_ROWS = 100_000
    """The most rows of an insert that a tuned table keeps in the catalog."""

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self._con: duckdb.DuckDBPyConnection | None = None
        self._commits = 0

    @classmethod
    def catalog(cls, place: Place) -> str:
        """The catalog as ``ATTACH`` names it."""
        return str(place.local_dir / "catalog.ducklake")

    @classmethod
    def attach(cls, place: Place, *options: str) -> duckdb.DuckDBPyConnection:
        """A connection with the lake attached as ``lake``."""
        con = connect(place, *cls.extensions)
        con.execute(f"ATTACH {literal(f'ducklake:{cls.catalog(place)}')} AS lake ({', '.join(options)})")
        return con

    @property
    def con(self) -> duckdb.DuckDBPyConnection:
        """The writer's connection, opened when it is needed (``release`` closes it)."""
        if self._con is None:
            self._con = self.attach(self.place, f"DATA_PATH {literal(f'{self.place.root}/')}")
            self._con.execute(f"CREATE SCHEMA IF NOT EXISTS lake.{self.namespace}; USE lake.{self.namespace}")
        return self._con

    def release(self) -> None:
        """Closes the writer's connection: a DuckDB file is locked as long as one is open."""
        if self._con is not None:
            self._con.close()
            self._con = None

    @override
    def reset(self) -> None:
        self.release()
        super().reset()

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        super().create(spec, schema)
        clauses, options = "", {}
        if not self.inlining:
            options["data_inlining_row_limit"] = "0"
        elif self.tuned:
            options["data_inlining_row_limit"] = str(self.INLINED_ROWS)
        if self.tuned:
            options["parquet_compression"] = "'zstd'"
            if spec.time_column:
                keys = ", ".join([*spec.series_key, spec.time_column])
                clauses = f"PARTITIONED BY (epoch_day({spec.time_column})) SORTED BY ({keys}) "
        if options:
            clauses += f"WITH ({', '.join(f'{name} = {value}' for name, value in options.items())}) "
        self.con.register("batch", schema.empty_table())
        self.con.execute(f"CREATE TABLE {spec.name} {clauses}AS FROM batch")

    @override
    def append(self, table: str, data: pa.Table) -> None:
        spec = self.specs[table]
        self.con.register("batch", data)
        if spec.dedup:
            same = " AND ".join(f"kept.{c} = arrived.{c}" for c in [*spec.series_key, spec.time_column])
            self.con.execute(
                f"MERGE INTO {table} AS kept USING (SELECT DISTINCT * FROM batch) AS arrived ON {same} "
                "WHEN NOT MATCHED THEN INSERT"
            )
        else:
            self.con.execute(f"INSERT INTO {table} FROM batch")
        self._commits += 1
        every = self.place.config.ducklake_checkpoint_commits
        if self.tuned and every and self._commits % every == 0:
            self.con.execute("CHECKPOINT lake")  # compared with 500 and none: bench/results/experiments/2026-12-26

    @override
    def maintain(self) -> None:
        self.con.execute("CHECKPOINT lake")
        if self.tuned:
            self.con.execute("CALL ducklake_expire_snapshots('lake', older_than => now())")
            self.con.execute("CALL ducklake_cleanup_old_files('lake', cleanup_all => true)")
            self.release()
            self.vacuum()

    def vacuum(self) -> None:
        """The maintenance of the catalog's own database, where it has any."""

    @override
    def state(self) -> dict[str, Any]:
        self.release()
        specs = self.saved_specs()
        return {"namespace": self.namespace, "specs": specs, "tables": {n: f"{self.namespace}.{n}" for n in specs}}

    def catalog_bytes(self) -> int:
        """What the catalog takes on its disk, rows kept in it included."""
        self.release()
        return sum(f.stat().st_size for f in self.place.local_dir.glob("catalog.ducklake*"))

    @override
    def stats(self) -> StorageStats:
        stats, catalog = super().stats(), self.catalog_bytes()
        return {**stats, "bytes": stats["bytes"] + catalog, "catalog_bytes": catalog}

    @override
    def table_stats(self) -> dict[str, TableStats]:
        out: dict[str, TableStats] = {}
        for table, files, size in self.con.execute(
            "SELECT table_name, file_count, file_size_bytes FROM ducklake_table_info('lake')"
        ).fetchall():
            count = self.con.execute(f"SELECT count(*) FROM {table}").fetchone()
            out[table] = {"files": files, "rows": count[0] if count else 0, "bytes": size}
        self.release()
        return out

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        import duckdb

        try:
            with connect(place) as con:
                found = con.execute(
                    "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'ducklake'"
                ).fetchone()
        except duckdb.Error:  # not installed, and no network
            found = None
        return {**package_versions("duckdb"), "ducklake": found[0] if found else UNKNOWN}

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        con = cls.attach(place, "READ_ONLY")
        con.execute(f"USE lake.{state['namespace']}")
        return duckdb_runner(con)


class DuckLakeFiles(DuckLake):
    """The same without inlining: every insert writes its Parquet files."""

    name = "ducklake-files"
    title = "DuckLake files (DuckDB file)"
    on_request = True
    inlining = False


class DuckLakeSqlite(DuckLake):
    """The catalog in a SQLite file, which other processes can read while one writes."""

    name = "ducklake-sqlite"
    title = "DuckLake (SQLite)"
    on_request = True
    extensions = ("sqlite",)

    @override
    @classmethod
    def catalog(cls, place: Place) -> str:
        return f"sqlite:{super().catalog(place)}"

    @override
    def vacuum(self) -> None:
        with closing(sqlite3.connect(self.place.local_dir / "catalog.ducklake")) as db:
            db.execute("VACUUM")


class DuckLakeSqliteFiles(DuckLakeSqlite):
    """The same without inlining."""

    name = "ducklake-sqlite-files"
    title = "DuckLake files (SQLite)"
    inlining = False


class DuckLakePostgres(DuckLake):
    """The catalog in a PostgreSQL server (``BENCH_DUCKLAKE_POSTGRES_DSN``), a schema per target, dataset, and tuning.

    The server runs on the machine of the run, so a commit doesn't pay a network round trip to it.
    """

    name = "ducklake-postgres"
    title = "DuckLake (PostgreSQL)"
    on_request = True
    extensions = ("postgres",)
    libraries = ("duckdb", "psycopg")
    catalog_server = "postgres"

    @classmethod
    def schema(cls, place: Place) -> str:
        """The PostgreSQL schema that holds the catalog.

        A digest, since PostgreSQL cuts names after 63 bytes: two catalogs with long names would be one.
        """
        of = "/".join((place.target.name, place.dataset, place.folder))
        return f"bench_{hashlib.sha256(of.encode()).hexdigest()[:16]}"

    @classmethod
    def dsn(cls, config: BenchConfig) -> str:
        """The server's address."""
        if not config.ducklake_postgres_dsn:
            msg = f"set {DUCKLAKE_POSTGRES_ENV} to a PostgreSQL server used only for benchmarks"
            raise ConfigError(msg)
        return config.ducklake_postgres_dsn

    @override
    @classmethod
    def catalog(cls, place: Place) -> str:
        return f"postgres:{cls.dsn(place.config)}"

    @override
    @classmethod
    def attach(cls, place: Place, *options: str) -> duckdb.DuckDBPyConnection:
        return super().attach(place, *options, f"METADATA_SCHEMA '{cls.schema(place)}'")

    @classmethod
    def server_connection(cls, config: BenchConfig) -> psycopg.Connection:
        """A connection of its own to the server."""
        import psycopg

        return psycopg.connect(cls.dsn(config), autocommit=True)

    @override
    def reset(self) -> None:
        super().reset()
        with self.server_connection(self.place.config) as conn:
            pg_execute(conn, f"DROP SCHEMA IF EXISTS {self.schema(self.place)} CASCADE")

    @override
    def vacuum(self) -> None:
        with self.server_connection(self.place.config) as conn:
            for (table,) in self.catalog_tables(conn):
                pg_execute(conn, f"VACUUM FULL ANALYZE {self.schema(self.place)}.{table}")

    def catalog_tables(self, conn: psycopg.Connection) -> list[tuple[Any, ...]]:
        """The names of the catalog's tables."""
        return pg_execute(conn, "SELECT tablename FROM pg_tables WHERE schemaname = %s", [self.schema(self.place)])

    @override
    def catalog_bytes(self) -> int:
        size = "SELECT coalesce(sum(pg_total_relation_size(format('%%I.%%I', schemaname, tablename))), 0)::bigint"
        with self.server_connection(self.place.config) as conn:
            return pg_execute(conn, f"{size} FROM pg_tables WHERE schemaname = %s", [self.schema(self.place)])[0][0]

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        import psycopg

        def ask() -> dict[str, str]:
            with cls.server_connection(place.config) as conn:
                return {"ducklake_postgres": pg_execute(conn, "SHOW server_version")[0][0].split()[0]}

        return {**super().version(place), **server_versions(ask, ("ducklake_postgres",), (psycopg.Error,))}


class DuckLakePostgresFiles(DuckLakePostgres):
    """The same without inlining."""

    name = "ducklake-postgres-files"
    title = "DuckLake files (PostgreSQL)"
    inlining = False
