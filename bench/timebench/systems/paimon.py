"""Paimon: a commit per batch through its Java API, as Flink's sink writes; read by DuckDB's ``paimon`` extension."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, override

from timebench.systems import UNKNOWN, Runner, duckdb_connection, duckdb_runner, package_versions
from timebench.systems.jvm import JvmSystem
from timebench.targets import Tuning

if TYPE_CHECKING:
    import duckdb

    from timebench.targets import Place

VERSION = "2.1.1"
"""Of the Java library (``tools/jvmwriter/pom.xml``)."""
DAY = "_day"
"""The column that tuned tables are partitioned by. The writer adds it; queries don't see it."""


def connect(place: Place) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with its Paimon reader."""
    con = duckdb_connection(place.s3)
    con.execute("INSTALL paimon FROM community; LOAD paimon")
    if place.s3:
        con.execute(
            f"CREATE SECRET (TYPE paimon, PROVIDER config, KEY_ID '{place.s3.key}', SECRET '{place.s3.secret}', "
            f"ENDPOINT '{place.s3.url}', REGION '{place.s3.region}', PATH_STYLE_ACCESS true, SCOPE '{place.root}')"
        )
    return con


class Paimon(JvmSystem):
    """Tables in a filesystem catalog, written by one JVM (``PaimonTables.java``).

    Tables whose rows may arrive twice have a primary key and one bucket. Default: append tables as they are created,
    and as maintenance the compaction of small files. Tuned: partitions by day, one bucket each whose files the
    writer keeps clustered by the series key and the time, deletion vectors where there is a primary key, and as
    maintenance a full compaction and the expiration of old snapshots.
    """

    name = "paimon"
    title = "Paimon"
    readers = ("duckdb",)
    libraries = ("duckdb",)
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    @override
    def options(self) -> dict[str, str]:
        s3 = self.place.s3
        if s3 is None:
            return {}
        return {
            "s3.endpoint": s3.url,
            "s3.access-key": s3.key,
            "s3.secret-key": s3.secret,
            "s3.path.style.access": "true",
        }

    @override
    def state(self) -> dict[str, Any]:
        specs = self.saved_specs()
        return {"specs": specs, "tables": {n: f"{self.place.root}/bench.db/{n}" for n in specs}}

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        import duckdb

        try:
            with connect(place) as con:
                found = con.execute(
                    "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'paimon'"
                ).fetchone()
        except duckdb.Error:  # not installed, and no network
            found = None
        return {**package_versions("duckdb"), "paimon": VERSION, "duckdb_paimon": found[0] if found else UNKNOWN}

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        con = connect(place)
        for table, location in state["tables"].items():
            spec = state["specs"][table]
            time = spec["time_column"]
            columns = f"* EXCLUDE ({DAY})" if place.tuning == Tuning.TUNED and time else "*"
            if spec.get("dedup"):
                # The extension fails on a filter by a time that is in the primary key ("Convert literal from row not
                # valid for schema"). An expression keeps the filter in DuckDB, which then reads all days.
                columns += f" REPLACE ({time} + INTERVAL 0 SECOND AS {time})"
            con.execute(f"CREATE VIEW {table} AS SELECT {columns} FROM paimon_scan('{location}')")
        return duckdb_runner(con)
