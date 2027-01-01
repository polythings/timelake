"""Type stub for the native module (Rust, built with PyO3)."""

from collections.abc import Mapping, Sequence
from typing import Literal, final

import pyarrow as pa

from timelake._types import (
    AddResult,
    AppendResult,
    ArrowArrayExportable,
    ArrowSchemaExportable,
    ArrowStreamExportable,
    CacheStats,
    FlushReport,
    HasArrowSchema,
    MaintainReport,
    OpenLoad,
    PublishResult,
    QueryStats,
    RequestStats,
    TableInfo,
    UpgradeReport,
)

__all__ = ["BatchesKnownError", "ConflictError", "Lake", "Load", "RollupError", "Table", "flush"]

class BatchesKnownError(RuntimeError):
    """The table has some of an append's batches already, and others not. Nothing was written: append the others."""

    known: list[str]
    """The ids of the batches that the table has."""

class ConflictError(RuntimeError):
    """Another writer committed first and the operation could not be rebased onto its commit."""

class RollupError(RuntimeError):
    """Maintenance could not refresh a rollup, or read one before dropping partitions, and did the rest.

    ``report`` says what it did. The message says why, and which partitions past the retention stay.
    """

    report: MaintainReport

@final
class Lake:
    """A warehouse of Timelake tables on any object store or local disk."""

    def __new__(
        cls,
        location: str,
        storage_options: Mapping[str, str] | None = None,
        settings: Mapping[str, str] | None = None,
    ) -> Lake:
        """Opens a warehouse.

        Args:
            location: A local path, or an ``s3://``, ``gs://``, ``az://`` or ``file://`` URL. A ``file://`` URL can be
                percent-encoded. A prefix in a bucket is taken as it is.
            storage_options: Object store options, such as ``{"aws_region": "us-east-1"}``.
            settings: Session settings for every query, such as ``{"read_dedup": "false"}``; they override the
                tables' own. ``datafusion.*`` keys set DataFusion options.

        Raises:
            ValueError: The location, an option or a setting is invalid.

        Warns:
            UserWarning: The tables aren't in the folder ``location``, but in the one with the percent-encoded name,
                where Timelake 0.7.0 and older put them. The lake is the one there.
        """

    @property
    def location(self) -> str:
        """The warehouse URL, with its path as it is, not percent-encoded."""

    def create_table(
        self,
        name: str,
        schema: ArrowSchemaExportable | HasArrowSchema,
        time_column: str | None = None,
        series_key: Sequence[str] | None = None,
        chunk: str | None = None,
        retention: str | None = None,
        dedup: bool | None = None,
        ingest_time: bool | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> Table:
        """Creates a table.

        With ``time_column`` the table is a time-series table: partitioned by ``chunk``, sorted by
        ``(*series_key, time_column)``, with a last-value index and automatic maintenance.

        Args:
            name: ``"namespace.table"``, or ``"table"`` in the ``default`` namespace.
            schema: A pyarrow schema, or anything with a ``.schema`` such as a pyarrow Table.
            time_column: The timestamp column. Leave unset for a plain (dimension) table.
            series_key: Columns that identify a series, such as ``["device_id"]``.
            chunk: Time partition size: ``"hour"``, ``"day"`` or ``"month"``.
            retention: Drop partitions older than this duration, such as ``"90d"``.
            dedup: Keep only the latest write per ``(series_key, time)``.
            ingest_time: Add an ``_ingest_ts`` column with each row's insertion time (default: on
                for time-series tables). The latest insertion wins among rows with the same key.
            properties: Extra table properties.

        Raises:
            FileExistsError: The table already exists. If the call that created it stopped before it wrote the
                version hint, which readers that can't list need, this one has written it.
            ValueError: The name, schema, chunk, retention or a property value is invalid, or there is no table, but
                files of another program where it would be.
            RuntimeError: "commit outcome unknown": the table may have been created or not. Create it again:
                ``FileExistsError`` means that it is there.
        """

    def table(self, name: str) -> Table:
        """Opens an existing table at its latest version.

        Raises:
            KeyError: The table doesn't exist.
        """

    def tables(self) -> list[str]:
        """Names of all tables as ``"namespace.table"``, without dropped ones."""

    def drop_table(self, name: str, keep_files: bool = False) -> None:
        """Deletes a table and its files. Dropping a table that doesn't exist does nothing.

        It deletes everything in the table's directory, also what a ``DROP TABLE`` in another engine left there.

        With ``keep_files``, it deletes nothing, as such a ``DROP TABLE``: the table is gone for all readers and
        writers, and its files stay, and take up storage, until a drop without ``keep_files``. A new table under the
        name neither reads nor deletes them.

        A marker and the version hint stay in its directory. By them, a process that still writes to the table
        notices the drop, and the next table created under the name goes on from the marker's version number.
        If a drop was cut short, dropping the table again deletes the rest.

        It drops the table that has the name now. Before you repeat a drop that failed, make sure that no other
        process has created a new table under the name since: it would be dropped, with its rows.

        Raises:
            ValueError: There is no such table, but files of another program where it would be. They stay.
            ConflictError: The table changed all the time while it was being dropped; it is still there. Or it was
                dropped, but another process created a new table under the name before its files were deleted: they are
                still there, or may be. The message says which.
            RuntimeError: "commit outcome unknown": the table may have been dropped or not.
        """

    def sql(self, query: str, namespace: str = "default") -> pa.Table:
        """Runs SQL and returns the result. Unqualified table names resolve in ``namespace``.

        Besides queries, it runs ``CREATE``, ``DROP`` and ``REFRESH MATERIALIZED ROLLUP``, which return one row
        with the ``rollup``, the ``rows`` it took, the ``rows_skipped`` of the raw table that it left out, and
        ``more_to_refresh``: whether it still lacks buckets, as after ``CREATE … WITH NO DATA``.

        Raises:
            RuntimeError: The query failed to plan or run.
        """

    def sql_with_stats(self, query: str, namespace: str = "default") -> tuple[pa.Table, QueryStats]:
        """Runs SQL like ``sql``, and also returns what the query read.

        The ``scan`` counts are the query's own. The caches and the store are shared by the lake's users, so the
        other counts include what queries running at the same time did.

        Raises:
            RuntimeError: The query failed to plan or run.
        """

    def request_stats(self) -> RequestStats:
        """The requests sent to the object store since the lake was opened, by kind, with retries.

        All zero for local files.
        """

    def cache_stats(self) -> CacheStats | None:
        """What the block cache did since the lake was opened, or ``None`` with the cache off.

        The cache is on by default for object stores (``timelake_cache`` in ``storage_options``).
        """

    def latest(self, table: str) -> pa.Table:
        """The newest row of every series of a table, from its last-value index.

        Raises:
            KeyError: The table doesn't exist.
        """

@final
class Table:
    """A Timelake table. Methods that commit (``append``, ``maintain``) advance this handle to the new version.

    After "commit outcome unknown" the handle is at the table's newest version.
    """

    @property
    def name(self) -> str:
        """The full name, ``"namespace.table"``."""

    @property
    def location(self) -> str:
        """The table's root URL."""

    @property
    def version(self) -> int:
        """The version this handle is at."""

    @property
    def schema(self) -> pa.Schema:
        """The table's schema."""

    def append(
        self,
        data: ArrowArrayExportable | ArrowStreamExportable,
        batch_id: str | None = None,
        maintain: bool | None = None,
        batch_ids: Sequence[str] | None = None,
        batch_number: tuple[str, int] | None = None,
    ) -> AppendResult:
        """Appends Arrow data in one commit, all of it or nothing.

        Appends that other threads make to the table through the same ``Lake`` while they wait can go into the same
        commit (the storage option ``timelake_commit_queue``).

        Columns are matched by name and cast to the table's types; missing nullable columns become nulls.

        Args:
            data: A pyarrow RecordBatch, Table or RecordBatchReader, a polars DataFrame, or anything with
                ``__arrow_c_stream__``.
            batch_id: Idempotency key: a batch id that was already committed is skipped and reported with
                ``duplicate=True``, for as long as the table knows it (the setting ``batch-id-retention``, 7 days).
            maintain: Overrides the table's auto-maintenance setting for this append.
            batch_ids: The ids of several batches that ``data`` holds. They are committed together. If the table knows
                them all, the append is a duplicate.
            batch_number: The name of an input and the number of the batch ``batch_id`` there, for an input that numbers
                its batches and appends them in that order. The table knows the last number of each input without a
                time limit. A batch with that number or a lower one is a duplicate, also if the table never had it. So
                send the next number only after the append of the one before has succeeded: if that one fails while the
                next one is committed, its rows are left out when it is sent again.

        Raises:
            ValueError: The data doesn't fit the table schema, or there is a ``batch_number`` without a ``batch_id``.
            BatchesKnownError: The table knows some of the ``batch_ids``, its ``known``, and not the others. Nothing was
                written. Append the rows of the other batches.
            ConflictError: A concurrent commit could not be rebased.
            RuntimeError: "commit outcome unknown": the rows may be in the table or not. Append them again with the
                same batch id.
        """

    def batch_number(self, input: str) -> int | None:
        """The number of the last batch of ``input`` in this version of the table, or None if it has none.

        A rollback lowers it, as it takes the rows out of the table. Call ``refresh()`` before for the newest version.
        """

    def load(self, load_id: str, on_conflict: Literal["existing", "loaded"] = "existing") -> Load:
        """Begins a load of history in parts, which readers see all at once, or goes on with the load ``load_id``.

        Unlike appends, the parts are in no version of the table until ``Load.publish``. So live appends don't slow
        down, and each file of the table is written once, however many parts there are and in whatever order they come.

        >>> load = table.load("pump-7")
        >>> for month in months:
        ...     load.add(month.name, month.rows)
        >>> load.publish()

        A run that stopped can be started again with the same id: parts that are there are skipped. Once the load is
        published, a run with its id adds nothing, as long as the table keeps batch ids (``batch-id-retention``).

        ``on_conflict`` says which row counts if the table has one with the same series and time when the load is
        published: the ``"existing"`` one, so that history changes no value that arrived live or was corrected since, or
        the ``"loaded"`` one, for corrections. Rows that arrive after that replace loaded ones, as after any append. It
        applies to tables with ``dedup``: others keep both rows.

        Raises:
            ValueError: The id is empty, ``on_conflict`` is another word, or the store can't list objects.
        """

    def loads(self) -> list[OpenLoad]:
        """The loads that aren't published, the one that got a part last at the end.

        Their files take up storage until someone publishes them, or discards them.
        """

    def discard_loads(self, idle: str) -> list[OpenLoad]:
        """Discards the loads that got no part for ``idle``, such as ``"7d"``, and returns them.

        Those whose publishing has begun stay: publish them again to end it.
        """

    def maintain(
        self,
        compact: bool = True,
        retention: bool = True,
        expire: bool = True,
        rollups: bool = True,
        index: bool = True,
        *,
        max_refresh_values: int | None = None,
        max_refresh_time: str | None = None,
    ) -> MaintainReport:
        """Compacts (sort and dedup), applies retention, refreshes the table's rollups and expires old snapshots.

        If the table has no last-value index, because another engine committed or a program deleted it, the run builds
        one. That reads the series and time of every row: ``index=False`` skips it.

        Works on the newest version of the table, whichever one this handle has. Files that another process replaces
        meanwhile are left to it, and the run goes on with the rest.

        With a limit, the refresh of rollups stops between two steps, and ``more_to_refresh`` is true if more is left to
        do. The next run goes on there. ``rollups_unfinished`` names the rollups whose creation isn't finished, as after
        ``CREATE MATERIALIZED ROLLUP … WITH NO DATA``.

        Args:
            compact: Merge small or unsorted files.
            retention: Drop partitions older than the retention.
            expire: Expire old snapshots.
            rollups: Refresh the rollups.
            index: Build a last-value index if there is none.
            max_refresh_values: Refresh rollups until about this many values (rows times columns) are read.
            max_refresh_time: Refresh rollups for about this time, such as ``"5m"``. One step is taken in any case.

        Raises:
            ConflictError: Other processes replaced the files it was working on several times in a row, or kept
                committing first. Call it again.
            RollupError: A rollup could not be refreshed or read. The rest is done, and this handle is at the newest
                version.
            RuntimeError: "commit outcome unknown": the change may be in the table or not. Make it again.
        """

    def upgrade(self, dry_run: bool = False, compact: bool = True, keep_snapshots: str = "7d") -> UpgradeReport:
        """Brings the table to the current format: format version, last-value index, sorted and compacted files, head.

        Each step is a commit, and no snapshot expires for ``keep_snapshots`` (a duration such as ``"7d"``), so
        ``rollback(report["snapshot_before"])`` brings back the rows and files from before. The properties
        that it set stay.

        Args:
            dry_run: Only report what would change.
            compact: Rewrite unsorted or small files, as ``maintain()`` does.
            keep_snapshots: How long every snapshot is kept after the upgrade.

        Raises:
            ConflictError: A concurrent commit could not be rebased.
            RuntimeError: "commit outcome unknown": the change may be in the table or not. Make it again.
        """

    def set_properties(self, properties: Mapping[str, str | None]) -> None:
        """Changes table settings, such as ``{"read_dedup": "false"}``; ``None`` returns one to its default.

        Settings are named with or without the ``timelake.`` prefix, with dashes or underscores. Keys outside it
        are Iceberg properties. The change is one commit of new metadata, with no new snapshot. ``time_column``,
        ``series_key``, and ``ingest_time_column`` only take the names that the same columns have now, after another
        program renamed them.

        Raises:
            ValueError: An unknown setting, a bad value, or one that is fixed when the table is created.
            ConflictError: A concurrent commit could not be rebased.
            RuntimeError: "commit outcome unknown": the change may be in the table or not. Make it again.
        """

    def rollback(self, snapshot_id: int) -> None:
        """Makes an earlier snapshot current again; later snapshots stay in the history until they expire.

        Raises:
            KeyError: The table has no snapshot with this id.
            ConflictError: A concurrent commit could not be rebased.
            RuntimeError: "commit outcome unknown": the rollback may have gone through or not. ``refresh()``, and look
                at ``current_snapshot`` in ``info()`` before rolling back again: a second rollback also takes out what
                others appended after the first one.
        """

    def refresh(self) -> None:
        """Reloads the latest committed version; of the new table, if this one was dropped and created again."""

    def info(self) -> TableInfo:
        """Contract, size and layout of the current version: the fields of ``timelake info --json``."""

@final
class Load:
    """A load of history in parts, from ``Table.load``. Several processes can add parts to it at once."""

    @property
    def id(self) -> str:
        """The id it was begun with."""

    @property
    def published(self) -> bool:
        """Whether it was published already when it was opened: there is nothing left to do then."""

    def parts(self) -> list[str]:
        """The names of the parts that it has."""

    def add(self, name: str, data: ArrowArrayExportable | ArrowStreamExportable) -> AddResult:
        """Writes rows as the part ``name``, sorted and split by time. They are in the table after ``publish``.

        If there is a part of that name, nothing is written and ``duplicate`` is set. So a run that goes on after an
        earlier one has to give the same rows the same name. Of rows with the same series and time, those added last
        count, as with appends.

        Raises:
            ConflictError: The load is being published.
        """

    def publish(self) -> PublishResult:
        """Commits all parts at once and refreshes the table's rollups. Can be called again after a failure."""

    def discard(self) -> None:
        """Deletes the parts.

        Raises:
            ConflictError: Publishing has begun.
        """

def flush(timeout: float | None = None) -> FlushReport:
    """Waits until the version hints and heads of this process's commits so far are written.

    A commit returns before they are, since readers find its rows without them, with more requests. Call it before
    something stops the process, such as at the end of an AWS Lambda handler. At a normal exit it runs by itself. To
    have each commit wait instead, open the lake with the storage option ``timelake_background_writes`` set to ``off``.

    It covers all lakes of the process. A write that failed raises nothing, since the commit is safe: the report says
    so.

    Args:
        timeout: The longest wait in seconds. Writes that aren't finished by then go on. ``None``: no limit.

    Raises:
        ValueError: ``timeout`` is negative or not a finite number.
    """
