//! Timelake's on-disk conventions, with no I/O of its own, so the engine (`timelake`) and the
//! WebAssembly reader and writer (`timelake-wasm`) share one definition: the table contract stored
//! in `timelake.*` properties, time partition math, and Iceberg bound decoding. With the `write`
//! feature, also the write path: preparing rows, writing Parquet with Iceberg statistics,
//! manifests and table metadata, and appending and committing over a [`store::Store`],
//! [`store::Clock`], and [`store::Random`] that the caller implements (spec 13).
//!
//! ```
//! use std::collections::HashMap;
//! use timelake_format::{Chunk, Contract, property};
//!
//! let properties = HashMap::from([
//!     (property::TIME_COLUMN.to_string(), "time".to_string()),
//!     (property::CHUNK.to_string(), "day".to_string()),
//! ]);
//! let contract = Contract::from_properties(&properties)?;
//! assert_eq!(contract.chunk, Some(Chunk::Day));
//!
//! let day = Chunk::Day.value(1_767_225_600_000_000)?; // 2026-01-01T00:00:00Z in µs
//! assert_eq!(Chunk::Day.label(day), "2026-01-01");
//! # Ok::<(), timelake_format::FormatError>(())
//! ```

#![warn(missing_docs)]

#[cfg(feature = "write")]
pub mod append;
#[cfg(feature = "write")]
pub mod batch_ids;
pub mod bounds;
pub mod changed_rows;
#[cfg(feature = "write")]
pub mod columns;
#[cfg(feature = "write")]
pub mod commit;
pub mod contract;
#[cfg(feature = "write")]
pub mod error;
#[cfg(feature = "write")]
pub mod file;
#[cfg(feature = "write")]
pub mod footer;
#[cfg(feature = "head")]
pub mod head;
pub mod history;
#[cfg(feature = "write")]
pub mod iceberg;
pub mod ingest_state;
pub mod keys;
pub mod layout;
#[cfg(feature = "write")]
pub mod lvi;
#[cfg(feature = "write")]
pub mod maintain;
#[cfg(feature = "write")]
pub mod merge;
#[cfg(feature = "write")]
pub mod metadata;
pub mod name;
#[cfg(feature = "write")]
pub mod nested;
#[cfg(feature = "write")]
pub mod order;
pub mod progress;
pub mod rollup;
#[cfg(feature = "write")]
pub mod rows;
pub mod settings;
#[cfg(feature = "write")]
pub mod store;
#[cfg(feature = "write")]
pub mod table;
#[cfg(feature = "write")]
pub mod text;
pub mod times;
pub mod types;
pub mod value;
pub mod version;

pub use contract::{
    Chunk, Contract, NO_HEAD, TableOptions, duration_micros, duration_millis, format_duration, parse_duration,
    parse_duration_or_off,
};
pub use types::IcebergType;
pub use value::{
    AutoBool, AutoMaintainBy, Compression, CompressionCodec, FloatEncoding, ReadDedupStrategy, RefreshBy, SeriesOrder,
};
pub use version::FormatVersion;

/// Table property keys holding the [`Contract`].
pub mod property {
    /// The timestamp column.
    pub const TIME_COLUMN: &str = "timelake.time-column";
    /// Comma-separated series key columns.
    pub const SERIES_KEY: &str = "timelake.series-key";
    /// Time partition size: `hour`, `day` or `month`.
    pub const CHUNK: &str = "timelake.chunk-interval";
    /// `true` to drop duplicate `(series, time)` rows during compaction.
    pub const DEDUP: &str = "timelake.dedup";
    /// Data retention, e.g. `90d`.
    pub const RETENTION: &str = "timelake.retention";
    /// Target size of compacted files, in bytes.
    pub const TARGET_FILE_SIZE: &str = "timelake.target-file-size-bytes";
    /// Rows per Parquet row group.
    pub const ROW_GROUP_ROWS: &str = "timelake.row-group-rows";
    /// `false` to skip inline maintenance on append.
    pub const AUTO_MAINTAIN: &str = "timelake.auto-maintain";
    /// Which append does the maintenance that is due: `one-append` (default) or `every-append` (spec 20).
    pub const AUTO_MAINTAIN_BY: &str = "timelake.auto-maintain-by";
    /// How long to keep old snapshots, e.g. `1h`.
    pub const SNAPSHOT_RETENTION: &str = "timelake.snapshot-retention";
    /// Snapshots always kept.
    pub const MIN_SNAPSHOTS: &str = "timelake.min-snapshots";
    /// Snapshots kept at most.
    pub const MAX_SNAPSHOTS: &str = "timelake.max-snapshots";
    /// How long files only expired snapshots used are kept after the last of those snapshots was
    /// replaced, or `off` to delete them as soon as the snapshots expire.
    pub const EXPIRED_FILE_RETENTION: &str = "timelake.expired-file-retention";
    /// Files per size tier that trigger inline compaction.
    pub const COMPACT_MIN_FILES: &str = "timelake.compact-min-files";
    /// Inline maintenance rewrites a partition whole (sorted, duplicates removed) once the table
    /// holds data newer than the partition's end by this much, or `off`.
    pub const COMPACT_COLD_AFTER: &str = "timelake.compact-cold-after";
    /// Inline maintenance merges late rows into such a partition's file once they have this share of its size, in
    /// percent, or `off` for each time.
    pub const COMPACT_LATE_PERCENT: &str = "timelake.compact-late-percent";
    /// The maintenance after one append stops refreshing rollups after this many values (rows × columns) of the table,
    /// and later appends go on, or `off`.
    pub const INLINE_MAINTENANCE_VALUES: &str = "timelake.inline-maintenance-values";
    /// The column holding each row's insertion time (`_ingest_ts`), set by the writer; absent for
    /// tables without one. Among rows with the same `(series…, time)` the latest insertion wins.
    pub const INGEST_TIME_COLUMN: &str = "timelake.ingest-time-column";
    /// The Timelake reader removes copies of a `(series…, time)` when reading (default: as `dedup`).
    pub const READ_DEDUP: &str = "timelake.read-dedup";
    /// How the Timelake reader removes copies: `merge` (default) or `keys-first` (spec 12).
    pub const READ_DEDUP_STRATEGY: &str = "timelake.read-dedup-strategy";
    /// Whether the Timelake reader filters rows while decoding Parquet: `auto` (default), `true` or `false`.
    pub const FILTER_PUSHDOWN: &str = "timelake.filter-pushdown";
    /// The Timelake reader prunes row groups and pages with `IN` lists of more than 20 values.
    pub const IN_LIST_PRUNING: &str = "timelake.in-list-pruning";
    /// The Timelake reader looks up the rows of the series that a query asks for before it reads other columns.
    pub const SERIES_ROW_LOOKUP: &str = "timelake.series-row-lookup";
    /// Several partitions read the row groups of a large file that is merged with others to leave out older copies.
    pub const READ_DEDUP_IN_PARTS: &str = "timelake.read-dedup-in-parts";
    /// SQL queries that only need the newest row of each series read the last-value index.
    pub const LAST_VALUE_INDEX_QUERIES: &str = "timelake.last-value-index-queries";
    /// `ORDER BY time DESC LIMIT k` reads time partitions newest first and stops early.
    pub const NEWEST_FIRST: &str = "timelake.newest-first";
    /// How the signal aggregates get readings in time order: `auto` (default), `segments` or `merge`.
    pub const SERIES_ORDER: &str = "timelake.series-order";
    /// How data files encode float columns: `dictionary` (default) or `byte-stream-split`.
    pub const FLOAT_ENCODING: &str = "timelake.float-encoding";
    /// Windows over each series in time order read the series merged in order: `auto` (default), `true` or `false`.
    pub const WINDOW_SERIES_ORDER: &str = "timelake.window-series-order";
    /// Signal aggregates of the same readings in one query compute one state (default true).
    pub const SHARED_SIGNAL_STATE: &str = "timelake.shared-signal-state";
    /// The most memory, in bytes, a session's queries may use together (0, the default: no limit).
    pub const MEMORY_LIMIT: &str = "timelake.memory-limit";
    /// Queries at the memory limit write to temporary files instead of failing (default true).
    pub const SPILL_TO_DISK: &str = "timelake.spill-to-disk";
    /// How many of these files a query merges at once (default 256, 0: any number).
    pub const MAX_MERGED_SPILL_FILES: &str = "timelake.max-merged-spill-files";
    /// How long a query may run, or `off` (the default).
    pub const QUERY_TIMEOUT: &str = "timelake.query-timeout";
    /// The most time buckets a query may group by (0: no cap).
    pub const MAX_TIME_BUCKETS: &str = "timelake.max-time-buckets";
    /// How many levels the text and the plan of a query may have (0: no limit).
    pub const MAX_QUERY_DEPTH: &str = "timelake.max-query-depth";
    /// Format of the head object (`metadata/timelake-head`): `arrow` (default), `json`, another
    /// registered codec, or `none` to not write one.
    pub const HEAD_FORMAT: &str = "timelake.head-format";
    /// Bytes the head may spend on optional sections such as the last-value index.
    pub const HEAD_INLINE_BYTES: &str = "timelake.head-inline-bytes";
    /// The most bytes of manifests the shared write path reads for a head, if it doesn't know the table's files.
    pub const HEAD_READ_BYTES: &str = "timelake.head-read-bytes";
    /// No snapshot expires before this time (milliseconds since the epoch). Set by `timelake upgrade`
    /// so the table can be rolled back to its state before the upgrade.
    pub const KEEP_SNAPSHOTS_UNTIL: &str = "timelake.keep-snapshots-until";
    /// The Iceberg field ids of the time column, the series key, and the insertion-time column, as
    /// JSON ([`crate::keys::KeyIds`]): another program can rename a column, but its field id stays.
    pub const KEY_FIELD_IDS: &str = "timelake.key-field-ids";
    /// The table format version (see [`crate::FORMAT_VERSION`]); absent means 0.1.0.
    pub const FORMAT_VERSION: &str = "timelake.format-version";
    /// How long the table knows a batch id after its commit, or `off` for as long as its snapshot is kept.
    pub const BATCH_ID_RETENTION: &str = "timelake.batch-id-retention";
    /// Batch ids of expired snapshots kept at most.
    pub const MAX_BATCH_IDS: &str = "timelake.max-batch-ids";
    /// Location of the ids of batches whose snapshots have expired (`batch_ids`). Set by expiry.
    pub const BATCH_ID_RECORD: &str = "timelake.batch-id-record";
    /// The state of an ingestion ([`summary::INGEST_STATE`]) and the number of its snapshot, as JSON (`ingest_state`):
    /// for when all snapshots that have it have expired. Set by every commit on a table with such a state.
    pub const INGEST_STATE: &str = "timelake.ingest-state";
    /// On a raw table: its rollups, comma-separated table names (spec 27).
    pub const ROLLUPS: &str = "timelake.rollups";
    /// Retention has dropped the time partitions that ended by this time (milliseconds since the epoch). Set by the
    /// commit that drops them; it never moves back. A table with rollups that has dropped nothing has a time before all
    /// others.
    pub const DROPPED_BEFORE: &str = "timelake.dropped-before";
    /// The sequence numbers of snapshots that rollbacks took out of the table's history
    /// ([`crate::history::RolledBack`]). Set by rollbacks and expiry.
    pub const ROLLED_BACK: &str = "timelake.rolled-back";
    /// Which commits whose snapshots have expired changed or removed rows, as JSON
    /// ([`crate::changed_rows::ChangedRows`]). Set by expiry.
    pub const CHANGED_ROWS: &str = "timelake.changed-rows";
    /// `false` to stop the Timelake reader answering queries on this table from its rollups.
    pub const ROLLUP_ROUTING: &str = "timelake.rollup-routing";
    /// On a rollup: the raw table it summarises.
    pub const ROLLUP_SOURCE: &str = "timelake.rollup-source";
    /// On a rollup: the bucket width, e.g. `1m`.
    pub const ROLLUP_BUCKET: &str = "timelake.rollup-bucket";
    /// On a rollup: its aggregates, as JSON (`[{"name": "avg_value", "function": "avg", "column": "value"}]`).
    pub const ROLLUP_AGGREGATES: &str = "timelake.rollup-aggregates";
    /// On a rollup: the sequence number of the raw table's snapshot when the rollup was created, 0 if there was none.
    pub const ROLLUP_CREATED_AFTER: &str = "timelake.rollup-created-after";
    /// On a rollup: `true` once an append has refreshed only a part of it. If its snapshot lacks
    /// [`crate::summary::ROLLUP_PROGRESS`] then, a program without it has committed, and the rollup can have rows of any
    /// version of the raw table after the one that it reflects.
    pub const ROLLUP_IN_PARTS: &str = "timelake.rollup-in-parts";
    /// On a rollup: the run of `CREATE` or `REFRESH MATERIALIZED ROLLUP` that computes it for the first time. Others
    /// leave that to it until it hasn't committed for [`ROLLUP_CREATE_TIMEOUT`].
    pub const ROLLUP_CREATING: &str = "timelake.rollup-creating";
    /// On a rollup: when a refresh of it last began a long step, or failed (ms since the epoch).
    pub const ROLLUP_TRIED_AT: &str = "timelake.rollup-tried-at";
    /// On a rollup: how many refreshes in a row did that, without buckets in between. After two, other rollups come first.
    pub const ROLLUP_TRIES: &str = "timelake.rollup-tries";
    /// On a rollup: what it reflected then, and how far its refresh had come. Once its snapshot says something else, a refresh
    /// has written buckets, and the two above mean nothing.
    pub const ROLLUP_TRIED_WITH: &str = "timelake.rollup-tried-with";
    /// On a rollup: the UUID of its raw table, which another table with the same name hasn't.
    pub const ROLLUP_SOURCE_UUID: &str = "timelake.rollup-source-uuid";
    /// On a rollup: inline maintenance of the raw table refreshes the rollup once its last refresh
    /// is this old, or `off`.
    pub const ROLLUP_REFRESH_INTERVAL: &str = "timelake.rollup-refresh-interval";
    /// Rollups: whether a refresh computes the series that changed or all of them.
    pub const ROLLUP_REFRESH_BY: &str = "timelake.rollup-refresh-by";
    /// Rollups: a refresh doesn't write the rows that are stored already.
    pub const ROLLUP_SKIP_EQUAL_ROWS: &str = "timelake.rollup-skip-equal-rows";
    /// Rollups: how long the statement that creates it can go without a commit before others take it for stopped, or `off`.
    pub const ROLLUP_CREATE_TIMEOUT: &str = "timelake.rollup-create-timeout";
    /// How long the Timelake reader uses a table version without checking for a newer one.
    pub const VERSION_CHECK_INTERVAL: &str = "timelake.version-check-interval";
    /// How long a commit keeps trying while other writers commit first.
    pub const COMMIT_TIMEOUT: &str = "timelake.commit-timeout";
    /// Rows per Parquet data page in the files written.
    pub const DATA_PAGE_ROWS: &str = "timelake.data-page-rows";
    /// Iceberg's Parquet codec: `zstd` (default), `lz4`, `snappy`, `gzip`, `brotli`, or `uncompressed`.
    pub const COMPRESSION_CODEC: &str = "write.parquet.compression-codec";
    /// Iceberg's Parquet compression level, for `zstd`, `gzip` and `brotli`.
    pub const COMPRESSION_LEVEL: &str = "write.parquet.compression-level";
    /// Iceberg's count of earlier metadata files the metadata log keeps.
    pub const METADATA_PREVIOUS_VERSIONS_MAX: &str = "write.metadata.previous-versions-max";
}

/// Snapshot summary keys: Timelake's own, and the standard Iceberg counters Timelake maintains.
pub mod summary {
    /// Iceberg's snapshot operation (`append`, `replace`, `delete`).
    pub const OPERATION: &str = "operation";
    /// Location of the snapshot's last-value index.
    pub const LAST_VALUE_INDEX: &str = "timelake.last-value-index";
    /// The writer-supplied idempotency key of an append.
    pub const BATCH_ID: &str = "timelake.batch-id";
    /// On an append that does the maintenance that it finds due: `all` of it, or only that of the table's own `files`
    /// ([`crate::maintain::Maintains`]).
    pub const MAINTAINS: &str = "timelake.maintains";
    /// On such an append to a table with a time column: the newest time in its rows, in microseconds since the epoch.
    pub const NEWEST_TIME: &str = "timelake.newest-time";
    /// On a compaction that stopped at its limit: `true`. The next append goes on with what it left.
    pub const MORE_TO_COMPACT: &str = "timelake.more-to-compact";
    /// Location of an append's idempotency keys, if it has several (`batch_ids`).
    pub const BATCH_IDS: &str = "timelake.batch-ids";
    /// What the names of an ingestion's own state start with. Such state belongs to the table, not to
    /// one commit: every commit copies it from the snapshot it builds on, unless it sets a new value.
    pub const INGEST_STATE: &str = "timelake.ingest.";
    /// Such state: the number of the last batch of an input, whose name follows (`batch_ids`).
    pub const BATCH_NUMBER: &str = "timelake.ingest.batch-number.";
    /// On a rollup: the id of the raw table snapshot the rollup reflects.
    pub const ROLLUP_SOURCE_SNAPSHOT: &str = "timelake.rollup-source-snapshot";
    /// On a rollup: the sequence number of that snapshot. Data files of the raw table with a higher
    /// data sequence number hold rows the rollup doesn't reflect yet.
    pub const ROLLUP_SOURCE_SEQUENCE: &str = "timelake.rollup-source-sequence";
    /// On a rollup: the Iceberg field ids of the columns that its definition names, in the raw table and in the rollup,
    /// as JSON ([`crate::rollup::RollupFieldIds`]). A commit of Timelake 0.7.0 or older, which goes by the names, loses
    /// them: it carries over the two above and nothing else.
    pub const ROLLUP_FIELD_IDS: &str = "timelake.rollup-field-ids";
    /// On a rollup: how far the refreshes after appends have come with the next version of the raw table, as JSON
    /// ([`crate::progress::Progress`]). Queries don't go by it, only the next refresh.
    pub const ROLLUP_PROGRESS: &str = "timelake.rollup-progress";
    /// All commits after this sequence number, up to the snapshot, were made by a Timelake that finds columns by their
    /// field ids, or only added files. Each commit of such a Timelake carries it over; one of 0.7.0 or older, or of
    /// another program, leaves it out.
    pub const BY_FIELD_ID_AFTER: &str = "timelake.by-field-id-after";

    /// Data files added by the snapshot.
    pub const ADDED_DATA_FILES: &str = "added-data-files";
    /// Rows added by the snapshot.
    pub const ADDED_RECORDS: &str = "added-records";
    /// Bytes added by the snapshot.
    pub const ADDED_FILES_SIZE: &str = "added-files-size";
    /// Data files removed by the snapshot.
    pub const DELETED_DATA_FILES: &str = "deleted-data-files";
    /// Rows removed by the snapshot.
    pub const DELETED_RECORDS: &str = "deleted-records";
    /// Bytes removed by the snapshot.
    pub const REMOVED_FILES_SIZE: &str = "removed-files-size";
    /// Data files in the table after the snapshot.
    pub const TOTAL_DATA_FILES: &str = "total-data-files";
    /// Rows in the table after the snapshot.
    pub const TOTAL_RECORDS: &str = "total-records";
    /// Bytes in the table after the snapshot.
    pub const TOTAL_FILES_SIZE: &str = "total-files-size";
    /// Delete files in the table (always 0: Timelake doesn't write them).
    pub const TOTAL_DELETE_FILES: &str = "total-delete-files";
    /// Position deletes in the table (always 0).
    pub const TOTAL_POSITION_DELETES: &str = "total-position-deletes";
    /// Equality deletes in the table (always 0).
    pub const TOTAL_EQUALITY_DELETES: &str = "total-equality-deletes";
}

/// The table format this version of Timelake writes, recorded in each table as
/// `timelake.format-version`. It reads and writes older formats, and newer ones as far as
/// [`FormatVersion`] allows. `timelake upgrade` brings a table to this format.
///
/// - 0.1.0: tables written by Timelake 0.1 and 0.2 (no property).
/// - 0.2.0: the head object (`metadata/timelake-head`), from Timelake 0.3 (which wrote it as `2`).
/// - 0.3.0: an insertion-time column (`timelake.ingest-time-column`) that writers fill.
/// - 0.3.1: the field ids of the key columns (`timelake.key-field-ids`), from Timelake 0.8.
pub const FORMAT_VERSION: FormatVersion = FormatVersion::new(0, 3, 1);

/// The name of the insertion-time column of new time-series tables.
pub const INGEST_TIME_COLUMN: &str = "_ingest_ts";

/// Optional warehouse-level index of table names, for stores that cannot list (plain HTTPS).
pub const TABLES_INDEX: &str = "timelake-tables.json";

/// How many snapshots a table's description lists, newest first: `timelake info`, Python's `Table.info()` and the
/// WebAssembly reader's table info. Each also says how many there are in all.
pub const LISTED_SNAPSHOTS: usize = 50;

/// An error in Timelake's table conventions.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FormatError {
    /// An invalid setting, duration, table name or partition value, or a malformed head object.
    #[error("{0}")]
    Invalid(String),
    /// From Arrow, encoding or decoding the head object.
    #[cfg(feature = "head")]
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    /// From JSON: the head object, or a rollup's aggregates.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// Iceberg compression properties a file can't be written with.
    #[error(transparent)]
    Compression(#[from] value::CompressionError),
}

impl FormatError {
    fn new(msg: impl Into<String>) -> Self {
        Self::Invalid(msg.into())
    }
}

/// `Result` with [`FormatError`].
pub type Result<T> = std::result::Result<T, FormatError>;
