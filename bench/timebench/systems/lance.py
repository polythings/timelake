"""Lance: ``write_dataset(mode="append")`` per commit; read by DuckDB and by DataFusion with Lance's scanner."""

from __future__ import annotations

import datetime as dt
import os
from typing import TYPE_CHECKING, Any, override

from timebench.s3 import S3Endpoint
from timebench.systems import (
    Exporter,
    Runner,
    System,
    datafusion_runner,
    duckdb_connection,
    duckdb_exporter,
    duckdb_runner,
    package_versions,
    store_options,
)
from timebench.targets import Tuning

if TYPE_CHECKING:
    import lance
    import pyarrow as pa

    from timebench.targets import Place


class Lance(System):
    """One Lance dataset per table, appended to per commit.

    Default: no maintenance. Tuned: maintenance is ``compact_files()`` and ``cleanup_old_versions()``, then scalar
    indexes as Lance's docs suggest for filters: a B-tree on each series-key column and a zone map on the time column.
    Their sort gets ``SORT_MEMORY``: with Lance's own limit it ended with an error at 105 million rows.
    """

    SORT_MEMORY = 4 << 30

    name = "lance"
    title = "Lance"
    readers = ("duckdb", "datafusion")
    exporters = ("duckdb",)
    libraries = ("lance", "duckdb", "datafusion")
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self.options = store_options(place, S3Endpoint.lance_options) or None
        self.created: set[str] = set()
        if self.tuned:
            os.environ.setdefault("LANCE_MEM_POOL_SIZE", str(self.SORT_MEMORY))

    def uri(self, table: str) -> str:
        """Where a table's dataset lives."""
        return f"{self.place.root}/{table}.lance"

    @override
    def append(self, table: str, data: pa.Table) -> None:
        import lance

        if not self.created and (self.place.local_dir / "state.json").exists():  # an earlier process created them
            self.created.update(self.place.load_state()["tables"])
        mode = "append" if table in self.created else "create"
        lance.write_dataset(data, self.uri(table), mode=mode, storage_options=self.options)
        self.created.add(table)

    @override
    def maintain(self) -> None:
        import lance

        if not self.tuned:
            return
        state = self.place.load_state()
        specs = self.saved_specs()
        for table in state["tables"]:
            lance.dataset(self.uri(table), storage_options=self.options).optimize.compact_files()
            ds = lance.dataset(self.uri(table), storage_options=self.options)
            ds.cleanup_old_versions(older_than=dt.timedelta(0))
            spec = specs.get(table)
            for column in spec["series_key"] if spec else []:
                ds.create_scalar_index(column, "BTREE")
            if spec and spec["time_column"]:
                ds.create_scalar_index(spec["time_column"], "ZONEMAP")

    @override
    def state(self) -> dict[str, Any]:
        tables = self.created or set(self.place.load_state()["tables"])
        return {"tables": {t: self.uri(t) for t in sorted(tables)}, "specs": self.saved_specs()}

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        return package_versions("pylance", "duckdb", "datafusion")

    @classmethod
    def datasets(cls, place: Place, state: dict[str, Any]) -> dict[str, lance.LanceDataset]:
        """The tables, opened."""
        import lance

        options = store_options(place, S3Endpoint.lance_options) or None
        return {t: lance.dataset(uri, storage_options=options) for t, uri in state["tables"].items()}

    @classmethod
    def duckdb(cls, place: Place, state: dict[str, Any]) -> Any:  # noqa: ANN401
        """A DuckDB connection that reads the tables."""
        con = duckdb_connection(place.s3)
        for t, ds in cls.datasets(place, state).items():
            con.register(t, ds)
        return con

    @override
    @classmethod
    def open_exporter(cls, reader: str, place: Place, state: dict[str, Any]) -> Exporter:
        return duckdb_exporter(cls.duckdb(place, state))

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        import lance

        if reader == "duckdb":
            return duckdb_runner(cls.duckdb(place, state))

        from datafusion import SessionContext

        ctx = SessionContext()
        for t, ds in cls.datasets(place, state).items():
            ctx.register_table(t, lance.FFILanceTableProvider(ds))
        return datafusion_runner(ctx)
