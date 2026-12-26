"""Delta Lake: ``write_deltalake(mode="append")`` per commit with delta-rs; read by DuckDB's ``delta`` extension."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, override

from timebench.s3 import S3Endpoint
from timebench.systems import UNKNOWN, Runner, System, duckdb_connection, duckdb_runner, package_versions, store_options
from timebench.targets import Tuning

if TYPE_CHECKING:
    import duckdb
    import pyarrow as pa
    from deltalake import DeltaTable

    from timebench.targets import Place, TableStats
    from timebench.workloads import TableSpec

DAY = "_day"
"""The column that tuned tables are partitioned by. Delta computes it from the time; queries don't see it."""


def connect(place: Place) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with its Delta reader."""
    con = duckdb_connection(place.s3)
    con.execute("INSTALL delta; LOAD delta")
    return con


class Delta(System):
    """One Delta table per table, appended to per commit, without Spark.

    Tables whose rows may arrive twice are written with a merge that inserts only the rows that aren't there.

    Default: tables as ``write_deltalake`` creates them, and no maintenance, since nothing runs any by itself. Tuned:
    partitioned by day, zstd, and as maintenance ``optimize.z_order()`` by the series key and the time, a checkpoint
    of the log, and ``vacuum()`` without a retention.
    """

    name = "delta"
    title = "Delta Lake (delta-rs)"
    readers = ("duckdb",)
    libraries = ("deltalake", "duckdb")
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self.options = store_options(place, S3Endpoint.object_store_options) or None
        self._tables: dict[str, DeltaTable] = {}

    def table(self, name: str) -> DeltaTable:
        """A table, kept open as a writer of a stream does: a commit then reads only what is new in the log."""
        from deltalake import DeltaTable

        if name not in self._tables:
            self._tables[name] = DeltaTable(self.uri(name), storage_options=self.options)
        return self._tables[name]

    def uri(self, table: str) -> str:
        """Where a table lives."""
        return f"{self.place.root}/{table}"

    def partitioned(self, spec: TableSpec) -> bool:
        """Whether a table has a partition per day."""
        return self.tuned and spec.time_column is not None

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        from deltalake import DeltaTable, Field, Schema
        from deltalake.schema import PrimitiveType

        super().create(spec, schema)
        fields = list(Schema.from_arrow(schema).fields)
        if self.partitioned(spec):
            made = {"delta.generationExpression": f"CAST({spec.time_column} AS DATE)"}
            fields.append(Field(DAY, PrimitiveType("date"), metadata=made))
        partitions = [DAY] if self.partitioned(spec) else None
        DeltaTable.create(self.uri(spec.name), Schema(fields), partition_by=partitions, storage_options=self.options)

    @override
    def append(self, table: str, data: pa.Table) -> None:
        from deltalake import write_deltalake

        spec = self.specs[table]
        if not spec.dedup:
            write_deltalake(self.table(table), data, mode="append", writer_properties=self.parquet())
            return
        # A merge inserts a row that is twice in the batch twice.
        once = data.group_by(data.column_names, use_threads=False).aggregate([])
        keys = [*spec.series_key, spec.time_column]
        same = " AND ".join(f"kept.{c} = arrived.{c}" for c in keys)
        if self.partitioned(spec):  # so that the merge reads only the days that the batch has
            same += f" AND kept.{DAY} = CAST(arrived.{spec.time_column} AS DATE)"
        (
            self.table(table)
            .merge(once, same, "arrived", "kept", writer_properties=self.parquet())
            .when_not_matched_insert({c: f"arrived.{c}" for c in data.column_names})
            .execute()
        )

    def parquet(self) -> Any:  # noqa: ANN401 (deltalake's WriterProperties, which isn't imported here)
        """How the data files are written: snappy by default."""
        from deltalake import WriterProperties

        return WriterProperties(compression="ZSTD") if self.tuned else None

    @override
    def maintain(self) -> None:
        if not self.tuned:
            return
        for name, spec in self.saved_specs().items():
            table = self.table(name)
            if spec["time_column"]:
                keys = [*spec["series_key"], spec["time_column"]]
                table.optimize.z_order(keys, writer_properties=self.parquet())
            else:
                table.optimize.compact(writer_properties=self.parquet())
            table.vacuum(0, dry_run=False, enforce_retention_duration=False)
            table.create_checkpoint()

    @override
    def table_stats(self) -> dict[str, TableStats]:
        import pyarrow as pa

        out: dict[str, TableStats] = {}
        for name in self.saved_specs():
            files = pa.table(self.table(name).get_add_actions(flatten=True)).to_pydict()
            size, rows = files["size_bytes"], files["num_records"]
            out[name] = {"files": len(size), "rows": sum(rows), "bytes": sum(size)}
        return out

    @override
    def state(self) -> dict[str, Any]:
        specs = self.saved_specs()
        return {"specs": specs, "tables": {n: self.uri(n) for n in specs}}

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        import duckdb

        try:
            with connect(place) as con:
                found = con.execute(
                    "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'delta'"
                ).fetchone()
        except duckdb.Error:  # not installed, and no network
            found = None
        return {**package_versions("deltalake", "duckdb"), "duckdb_delta": found[0] if found else UNKNOWN}

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        con = connect(place)
        for table, uri in state["tables"].items():
            con.execute(f"ATTACH '{uri}' AS {table}_lake (TYPE delta, READ_ONLY)")
            has_day = place.tuning == Tuning.TUNED and state["specs"][table]["time_column"]
            columns = f"* EXCLUDE ({DAY})" if has_day else "*"
            con.execute(f"CREATE VIEW {table} AS SELECT {columns} FROM {table}_lake")
        return duckdb_runner(con)
