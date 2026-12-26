"""Hudi: a commit per batch through its Java client; read by DuckDB's ``hudi`` extension."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, override

from timebench.systems import UNKNOWN, Runner, duckdb_connection, duckdb_runner, package_versions
from timebench.systems.jvm import JvmSystem
from timebench.targets import Tuning

if TYPE_CHECKING:
    import duckdb

    from timebench.targets import Place

VERSION = "1.2.1"
"""Of the Java library (``tools/jvmwriter/pom.xml``)."""


def connect(place: Place) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with its Hudi reader."""
    con = duckdb_connection(place.s3)
    con.execute("INSTALL hudi FROM community; LOAD hudi")
    return con


def reader_options(place: Place) -> str:
    """How the extension's own object store client reaches the storage."""
    s3 = place.s3
    if s3 is None:
        return ""
    options = {
        "aws_endpoint": s3.url,
        "aws_region": s3.region,
        "aws_access_key_id": s3.key,
        "aws_secret_access_key": s3.secret,
        "aws_allow_http": "true",
        "aws_virtual_hosted_style_request": "false",
    }
    return "; ".join(f"{k}={v}" for k, v in options.items())


class Hudi(JvmSystem):
    """Tables written by one JVM (``HudiTables.java``); a record's key is its series and its time.

    Default: copy-on-write tables, inserts that fill up small files, and upserts where rows may arrive twice. Tuned:
    partitions by day; bulk inserts with clustering by the series key and the time; and where rows may arrive twice,
    merge-on-read tables with compaction. Both of these run after every 100 commits and at maintenance.
    """

    name = "hudi"
    title = "Hudi"
    readers = ("duckdb",)
    libraries = ("duckdb",)
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    @override
    def options(self) -> dict[str, str]:
        s3 = self.place.s3
        if s3 is None:
            return {}
        return {
            "fs.s3a.endpoint": s3.url,
            "fs.s3a.endpoint.region": s3.region,
            "fs.s3a.access.key": s3.key,
            "fs.s3a.secret.key": s3.secret,
            "fs.s3a.path.style.access": "true",
            "fs.s3a.connection.ssl.enabled": str(s3.url.startswith("https")).lower(),
        }

    @override
    def state(self) -> dict[str, Any]:
        specs = self.saved_specs()
        return {"specs": specs, "tables": {n: f"{self.place.root}/{n}" for n in specs}}

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        import duckdb

        try:
            with connect(place) as con:
                found = con.execute(
                    "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'hudi'"
                ).fetchone()
        except duckdb.Error:  # not installed, and no network
            found = None
        return {**package_versions("duckdb"), "hudi": VERSION, "duckdb_hudi": found[0] if found else UNKNOWN}

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        con = connect(place)
        options = reader_options(place)
        extra = f", hudi_option => '{options}'" if options else ""
        for table, location in state["tables"].items():
            con.execute(f"CREATE VIEW {table} AS SELECT COLUMNS('^[^_]') FROM hudi_scan('{location}'{extra})")
        return duckdb_runner(con)
