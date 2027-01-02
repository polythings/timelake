"""Timelake: ``Table.append`` per commit with inline maintenance; read by its own reader (the CLI) and plain DuckDB."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, override

from timebench.s3 import S3Endpoint
from timebench.systems import (
    Exporter,
    Runner,
    System,
    duckdb_iceberg_exporter,
    duckdb_iceberg_runner,
    package_versions,
    store_options,
)
from timebench.targets import Tuning

if TYPE_CHECKING:
    import pyarrow as pa

    import timelake
    from timebench.results import IngestRecord
    from timebench.targets import Place, StorageStats, TableStats
    from timebench.workloads import TableSpec


@dataclass(frozen=True)
class LakeReader:
    """Timelake's reader in this process."""

    lake: timelake.Lake
    namespace: str

    def __call__(self, sql: str) -> pa.Table:
        """Runs one query."""
        return self.lake.sql(sql, namespace=self.namespace)

    def cache_blocks(self) -> tuple[int, int, int] | None:
        """Blocks the cache had in memory, had on disk, and fetched."""
        stats = self.lake.cache_stats()
        return (stats["memory_hits"], stats["disk_hits"], stats["misses"]) if stats else None


class Timelake(System):
    """Timelake tables with inline auto-maintenance (size-tiered compaction and snapshot expiry on append).

    Default: the contract only (time column, series key) and default settings. Tuned: also the workload's rollups
    (``tunings/<workload>/timelake.sql``), which inline maintenance keeps fresh and the reader routes queries to.
    """

    name = "timelake"
    title = "Timelake"
    readers = ("timelake", "duckdb")
    libraries = ("timelake", "duckdb")
    exporters = ("timelake", "duckdb")
    commands = frozenset({"timelake"})
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self.inline_compactions = 0
        self.written: IngestRecord = {"written_rows": 0, "written_bytes": 0, "rewritten_rows": 0, "rewritten_bytes": 0}
        self._lake: timelake.Lake | None = None
        self.tables: dict[str, timelake.Table] = {}

    @property
    def lake(self) -> timelake.Lake:
        """The lake, opened on first use (after ``reset``)."""
        import timelake

        if self._lake is None:
            options = store_options(self.place, S3Endpoint.object_store_options) or None
            self._lake = timelake.Lake(self.place.root, storage_options=options)
        return self._lake

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        super().create(spec, schema)
        name = f"{self.namespace}.{spec.name}"
        if spec.time_column:
            table = self.lake.create_table(
                name,
                schema,
                time_column=spec.time_column,
                series_key=list(spec.series_key),
                chunk=spec.chunk,
                dedup=spec.dedup,
                properties={f"timelake.{k}": v for k, v in self.place.config.timelake_table_settings.items()},
            )
        else:
            table = self.lake.create_table(name, schema)
        self.tables[spec.name] = table

    @override
    def run_statement(self, sql: str) -> None:
        self.lake.sql(sql, namespace=self.namespace)

    @override
    def append(self, table: str, data: pa.Table) -> dict[str, float]:
        if table not in self.tables:  # an earlier process created it
            self.tables[table] = self.lake.table(f"{self.namespace}.{table}")
        done = self.tables[table].append(data)
        self.written["written_rows"] += done["rows"]
        self.written["written_bytes"] += done["bytes"]
        if "maintenance" not in done:
            return {}
        self.written["rewritten_rows"] += done["maintenance"]["rows_rewritten"]
        self.written["rewritten_bytes"] += done["maintenance"]["bytes_rewritten"]
        self.inline_compactions += done["maintenance"]["partitions_compacted"] > 0
        return {name: n for name, n in done["maintenance"].items() if isinstance(n, (int, float)) and n}

    @override
    def stats(self) -> StorageStats:
        """All files; those no snapshot uses any more wait for ``expired-file-retention``, on lists in ``metadata/``."""
        files = self.place.files()
        lists = [path for path in files if "/metadata/timelake-expired-" in path]
        waiting = [uri for path in lists for uri in json.loads(self.place.read(path))["files"]]
        paths = {*lists, *(uri.removeprefix(f"{self.lake.location}/") for uri in waiting)}
        return {**super().stats(), "expiring_bytes": sum(files.get(path, 0) for path in paths)}

    @override
    def finish_requests(self) -> float:
        """A commit returns before its version hint and head are written."""
        import timelake

        start = time.perf_counter()
        # Versions up to 0.7.0 have no such function.
        if flush := getattr(timelake, "flush", None):
            flush()
        return time.perf_counter() - start

    @override
    def partition_files(self) -> int | None:
        return max((p["files"] for t in self.tables.values() for p in t.info()["partitions"]), default=0)

    @override
    def table_stats(self) -> dict[str, TableStats]:
        names = [name for name in self.lake.tables() if name.startswith(f"{self.namespace}.")]
        infos = {name.split(".", 1)[1]: self.lake.table(name).info() for name in names}
        return {
            name: {"files": info["files"], "rows": info["rows"], "bytes": info["bytes"]} for name, info in infos.items()
        }

    @override
    def drop(self, table: str) -> None:
        if self.tuned:  # its rollup (tunings/tenants/timelake.sql)
            self.lake.drop_table(f"{self.namespace}.{table}_1d")
        self.lake.drop_table(f"{self.namespace}.{table}")

    @override
    def live_bytes(self) -> int:
        return sum(self.lake.table(f"{self.namespace}.{name}").info()["bytes"] for name in self.specs)

    @override
    def maintain(self) -> None:
        self.maintained: IngestRecord = {"rewritten_rows": 0, "rewritten_bytes": 0}
        for name in self.lake.tables():
            table = self.lake.table(name)
            done = table.maintain()
            self.maintained["rewritten_rows"] += done["rows_rewritten"]
            self.maintained["rewritten_bytes"] += done["bytes_rewritten"]
            self.tables[name.split(".", 1)[1]] = table

    @override
    def maintain_extras(self) -> IngestRecord:
        return {**self.maintained, "partition_files": self.partition_files() or 0}

    @override
    def state(self) -> dict[str, Any]:
        tables = {n.split(".", 1)[1]: self.lake.table(n).location for n in self.lake.tables()}
        return {"root": self.lake.location, "namespace": self.namespace, "tables": tables}

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        return package_versions("timelake", "duckdb")

    @override
    def ingest_extras(self) -> IngestRecord:
        return {"inline_compactions": self.inline_compactions, **self.written}

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        if reader == "timelake":
            return cls.lake_reader(place, state)
        return duckdb_iceberg_runner(place, cls.metadata_files(place, state))  # plain DuckDB over the Iceberg tables

    @classmethod
    def lake_reader(cls, place: Place, state: dict[str, Any]) -> LakeReader:
        """Timelake's reader in this process, for probes and long-lived clients; single queries run the CLI."""
        import timelake

        config = place.config
        options = {**store_options(place, S3Endpoint.object_store_options), **config.timelake_options}
        lake = timelake.Lake(state["root"], storage_options=options, settings=dict(config.timelake_settings))
        return LakeReader(lake, state["namespace"])

    @override
    @classmethod
    def open_exporter(cls, reader: str, place: Place, state: dict[str, Any]) -> Exporter:
        if reader != "timelake":
            return duckdb_iceberg_exporter(place, cls.metadata_files(place, state))
        run = cls.lake_reader(place, state)
        options = {
            "parquet": "STORED AS PARQUET OPTIONS ('format.compression' 'zstd(3)')",
            "csv": "STORED AS CSV OPTIONS ('format.has_header' 'true')",
        }

        def write(select: str, destination: str, file_format: str) -> None:
            run(f"COPY ({select}) TO '{destination}' {options[file_format]}")

        return write

    @classmethod
    def metadata_files(cls, place: Place, state: dict[str, Any]) -> dict[str, str]:
        """Each table's current metadata file, which DuckDB opens like the ones the Iceberg systems' catalogs name.

        Given a table's directory instead, DuckDB looks up the current version on every query, in three requests one
        after another for each table, which those systems' tables don't pay.
        """
        import timelake

        lake = timelake.Lake(state["root"], storage_options=store_options(place, S3Endpoint.object_store_options))
        versions = {t: lake.table(f"{state['namespace']}.{t}").version for t in state["tables"]}
        return {t: f"{state['tables'][t]}/metadata/v{v}.metadata.json" for t, v in versions.items()}

    @override
    @classmethod
    def reader_command(cls, reader: str, place: Place, state: dict[str, Any], runs: int) -> list[str]:
        config = place.config
        store = {**store_options(place, S3Endpoint.object_store_options), **config.timelake_options}
        cmd = [
            str(config.timelake_cli),
            "-w",
            state["root"],
            *(x for k, v in store.items() for x in ("-o", f"{k}={v}")),
        ]
        cmd += ["sql", "--namespace", state["namespace"], "--bench-runs", str(runs)]
        cmd += [x for k, v in config.timelake_settings.items() for x in ("--set", f"{k}={v}")]
        if place.s3:
            cmd += ["--proxy-admin", str(place.s3.admin)]
        return cmd
