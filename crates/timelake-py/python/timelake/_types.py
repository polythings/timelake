"""Types of the values the native module takes and returns."""

from typing import Protocol, TypedDict


class ArrowSchemaExportable(Protocol):
    """An object that exports an Arrow schema through the Arrow PyCapsule interface, e.g. a ``pyarrow.Schema``."""

    def __arrow_c_schema__(self) -> object:
        """Returns a PyCapsule holding an ``ArrowSchema``."""
        ...


class HasArrowSchema(Protocol):
    """An object with an Arrow ``.schema``, e.g. a ``pyarrow.Table``."""

    @property
    def schema(self) -> ArrowSchemaExportable:
        """The object's Arrow schema."""
        ...


class ArrowArrayExportable(Protocol):
    """One batch of Arrow data, e.g. a ``pyarrow.RecordBatch``."""

    def __arrow_c_array__(self, requested_schema: object | None = None) -> tuple[object, object]:
        """Returns PyCapsules holding an ``ArrowSchema`` and an ``ArrowArray``."""
        ...


class ArrowStreamExportable(Protocol):
    """A stream of Arrow batches, e.g. a ``pyarrow.Table``, ``RecordBatchReader`` or ``polars.DataFrame``."""

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Returns a PyCapsule holding an ``ArrowArrayStream``."""
        ...


class UnfinishedRollup(TypedDict):
    """A rollup whose creation isn't finished: its raw table doesn't list it, or it lacks buckets.

    ``reason`` says what it lacks, and how to go on.
    """

    rollup: str
    reason: str


class MaintainReport(TypedDict):
    """What a maintenance run did: the fields of the Rust ``MaintainReport``, as in the TypeScript client.

    ``more_to_compact`` says compaction left files a later run merges: a group of more files than one merge reads
    was merged in parts. ``files_unmatched`` has the files compaction left alone because it can't match their columns
    with the table's for certain. ``partitions_taken_for_dropped`` names partitions that count as dropped although
    nothing says so. Either Timelake 0.7.0 or older dropped them, by what the rollups count, and rows arrived for them
    later. Or the snapshots that show who removed rows have expired: then these are the last one that can have been
    dropped, and the earlier ones that are there or that rows are known to have been deleted from.
    ``rows_dropped`` counts the rows of the files that retention dropped, also those that a later row for the same
    series and time had replaced. ``rollup_rows_by_series`` counts those of ``rollup_rows`` that were computed only for
    the series that changed. ``rollup_rows_skipped`` counts rows that rollups will never have, since retention
    dropped them or the rest of their bucket before a refresh saw them. It goes by the files, so rows that they do have
    count too once compaction has merged both. ``rows_lost`` counts rows computed for nothing, because another
    process finished the same refresh first. ``more_to_refresh`` says that the run reached a limit before all rollups
    had all rows (``inline-maintenance-values``, for maintenance after an append).
    ``rollups_unfinished`` names the rollups whose creation isn't finished, and why.
    ``objects_waiting`` counts files of expired snapshots that stay for
    running queries until ``expired-file-retention`` has passed; a later run deletes them. ``objects_kept`` counts files
    that were due for deletion but stay because the newest version uses them: listed by an expiry that was cut short or
    gave up before it published, or by a writer with an outdated version.
    ``objects_outside`` counts files no snapshot uses any more that are in another store than the table: they are left
    alone. ``batch_id_files_lost`` counts files with batch ids that another program had deleted, now replaced by empty
    ones: the batches that were in them count as new. ``times_put_in_order`` says that other engines refused the table,
    since a machine whose clock was behind had changed it, and that the run wrote a version that they read.
    ``index_built`` says that the table had no last-value index, so the run built one, and read ``index_bytes_read`` of
    data files for it. ``seconds`` is the time the run took.
    """

    partitions_compacted: int
    files_rewritten: int
    files_written: int
    rows_rewritten: int
    bytes_rewritten: int
    duplicates_removed: int
    more_to_compact: bool
    files_unmatched: list[str]
    partitions_dropped: int
    files_dropped: int
    rows_dropped: int
    partitions_taken_for_dropped: list[str]
    rollups_refreshed: int
    rollup_rows: int
    rollup_rows_by_series: int
    rollup_rows_skipped: int
    rows_lost: int
    more_to_refresh: bool
    rollups_unfinished: list[UnfinishedRollup]
    index_built: bool
    index_bytes_read: int
    snapshots_expired: int
    objects_deleted: int
    objects_waiting: int
    objects_kept: int
    objects_outside: int
    batch_id_files_lost: int
    times_put_in_order: bool
    seconds: float


class CacheStats(TypedDict):
    """What a lake's block cache did since it was opened: blocks from memory or disk, and blocks fetched."""

    memory_hits: int
    disk_hits: int
    misses: int
    bytes_fetched: int


class FlushReport(TypedDict):
    """What became of the version hints and heads that commits write in the background.

    ``complete``: all of them are written. ``unfinished`` has the URIs of those that were still being written when the
    time was up. ``failed`` has the error of each object whose last write failed, by its URI. The table's rows are
    safe, and its next commit writes the object again. Until then, engines that go by the version hint may read an older
    version.
    """

    complete: bool
    unfinished: list[str]
    failed: dict[str, str]


class RequestStats(TypedDict):
    """Requests sent to the object store by kind, retries included, and the bytes of objects they moved."""

    get: int
    head: int
    list: int
    put: int
    delete: int
    throttled: int
    bytes_read: int
    bytes_written: int


class ScanStats(TypedDict):
    """The data files a query considered, and what it read of them."""

    files: int
    files_pruned: int
    files_opened: int
    row_groups_pruned_statistics: int
    row_groups_pruned_bloom_filter: int
    row_groups_read: int
    bytes_read: int


class MetadataCacheStats(TypedDict):
    """How often table metadata was in memory when a query needed it."""

    hits: int
    misses: int


class QueryStats(TypedDict):
    """What ``Lake.sql_with_stats()`` counted. ``block_cache`` is ``None`` with the cache off."""

    scan: ScanStats
    metadata_cache: MetadataCacheStats
    block_cache: CacheStats | None
    requests: RequestStats


class UpgradeReport(TypedDict):
    """What ``Table.upgrade()`` did, or would do with ``dry_run``.

    ``steps`` is empty when the table was already current. ``Table.rollback(snapshot_before)`` undoes the upgrade
    while its snapshots are kept (until ``keep_snapshots_until_ms``, milliseconds since the epoch).
    """

    steps: list[str]
    version_before: int
    snapshot_before: int | None
    keep_snapshots_until_ms: int | None


class _AppendResult(TypedDict):
    rows: int
    files: int
    bytes: int
    version: int
    commit_ms: float
    attempts: int
    duplicate: bool
    index_deleted: bool


class AppendResult(_AppendResult, total=False):
    """Statistics of one append.

    ``version`` is the table's version after the append and its inline maintenance. ``maintenance`` is present when
    that ran; ``maintenance_error`` when it failed after the append committed (the data is in the table; run
    ``Table.maintain()`` later instead of retrying the append). Both are there when only the refresh of a rollup
    failed: ``maintenance`` says what the rest of the run did. ``version`` is the append's when maintenance failed, also
    if a part of it committed. A skipped duplicate batch reports 0 rows, files and bytes with ``duplicate`` set.
    ``index_deleted`` says that another program had deleted the table's last-value index, so queries for the newest rows
    read the data files until ``Table.maintain()`` has built one. Later appends don't report it again.
    """

    maintenance: MaintainReport
    maintenance_error: str


class AddResult(TypedDict):
    """What ``Load.add`` wrote. All 0 if the load had the part (``duplicate``)."""

    rows: int
    files: int
    bytes: int
    duplicate: bool


class OpenLoad(TypedDict):
    """A load that isn't published, from ``Table.loads``. Times are in milliseconds since the epoch.

    ``publishing`` says that publishing it has begun: only ``Load.publish`` can end it.
    """

    id: str
    parts: int
    rows: int
    bytes: int
    begun_at_ms: int
    added_at_ms: int
    publishing: bool


class PublishResult(TypedDict):
    """What ``Load.publish`` committed. 0 rows, files and bytes if an earlier run published it (``duplicate``).

    ``files_merged`` counts the parts' files that were merged first, with others or against the table's rows.
    ``rows_left_out`` counts the parts' rows that aren't in the table, since a later part, or with
    ``on_conflict="existing"`` the table, has one with the same series and time. ``maintenance`` is the refresh of the
    rollups after the commit.
    """

    rows: int
    files: int
    bytes: int
    version: int
    files_merged: int
    rows_left_out: int
    commit_ms: float
    duplicate: bool
    maintenance: MaintainReport


class ColumnInfo(TypedDict):
    """A top-level column: its Arrow ``type`` as Arrow prints it."""

    name: str
    type: str
    nullable: bool


class PartitionInfo(TypedDict):
    """The live files of one time partition, named as its chunk names it (``"2026-01-01"``)."""

    partition: str
    files: int
    rows: int
    bytes: int


class SnapshotInfo(TypedDict):
    """One snapshot, with the counts from its summary.

    ``id`` is a string, as in the CLI's JSON; ``Table.rollback(int(id))`` returns to it. ``appends`` is more than 1 if
    several appends shared the commit; a rollback to the snapshot before it takes out all of them.
    """

    id: str
    timestamp_ms: int
    operation: str
    appends: int
    added_records: int
    deleted_records: int
    added_files: int
    deleted_files: int
    total_records: int


class RollupInfo(TypedDict):
    """What a table is a rollup of: the raw table, and the bucket width such as ``"1h"``.

    Buckets that begin before ``kept_before_ms`` stay as they were computed, since the raw table has dropped rows of
    them, or can have. ``problem`` says why no query uses the rollup. The next refresh mends it if another program
    deleted or overwrote rows of the raw table, or that was rolled back. It can't if another program renamed or replaced
    a column that the rollup is made from, or one of its own, or wrote to the rollup so that nothing tells which buckets
    it has to keep, or if the raw table can't be read. If the raw table doesn't list the rollup, since its creation or
    its removal was stopped, ``problem`` says how to go on.
    """

    source: str
    bucket: str
    kept_before_ms: int | None
    problem: str | None


class TableInfo(TypedDict):
    """Contract, size and layout of a table version, as ``timelake info --json`` gives them.

    ``format_version`` is Iceberg's, ``timelake_format_version`` the table format's. ``retention`` is a duration
    such as ``"90d"``. ``partitions`` are newest first; ``snapshots`` are the newest 50, newest first, of
    ``snapshot_count``. ``warnings`` say what is wrong with the table, and what to do.
    """

    name: str
    version: int
    location: str
    format_version: int
    timelake_format_version: str
    time_column: str | None
    series_key: list[str]
    chunk: str | None
    dedup: bool
    ingest_time_column: str | None
    retention: str | None
    schema: list[ColumnInfo]
    rows: int
    files: int
    bytes: int
    manifests: int
    snapshot_count: int
    last_commit_ms: int | None
    current_snapshot: str | None
    last_value_index: str | None
    rollup: RollupInfo | None
    partitions: list[PartitionInfo]
    snapshots: list[SnapshotInfo]
    warnings: list[str]
