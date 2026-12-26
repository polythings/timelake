use std::convert::Infallible;

use thiserror::Error as ThisError;
use timelake_format::error::RETRY_UNKNOWN;
use timelake_format::maintain::MaintainReport;

/// `Result` with Timelake's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Errors from Timelake operations.
#[derive(Debug, ThisError)]
#[non_exhaustive]
pub enum Error {
    /// Bad storage or session configuration (unknown option, unsupported URL scheme, …).
    #[error("{0}")]
    Config(String),
    /// The table (or one of its metadata files) doesn't exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// A table with this name already exists.
    #[error("already exists: {0}")]
    AlreadyExists(String),
    /// Invalid input: a table name, schema, option, or data that doesn't fit the table.
    #[error("invalid: {0}")]
    Invalid(String),
    /// Another writer committed first and the operation could not be rebased.
    #[error("commit conflict: {0}")]
    Conflict(String),
    /// A commit whose outcome can't be told: its metadata may be in the table. Nothing it wrote
    /// was deleted. An append can be tried again with the same batch id, which is found if it was committed
    /// (for `batch-id-retention`); without one, the rows may then be there twice. Maintenance and changes
    /// of settings can just be made again. A rollback made again takes out what others appended since
    /// the first one, if that went through, so look at the current snapshot before. A table created
    /// again is [`Error::AlreadyExists`] if the first call went through.
    #[error("commit outcome unknown: {0}. {retry}", retry = RETRY_UNKNOWN)]
    CommitUnknown(String),
    /// The table has some of an append's batches already, these, and others not. Nothing was written: which rows
    /// belong to which batch, only the caller knows.
    #[error("{}", timelake_format::error::batches_known(.0))]
    BatchesKnown(Vec<String>),
    /// Somebody deleted this file, which has ids of batches in the table.
    #[error("{}", timelake_format::error::batch_ids_lost(.0))]
    BatchIdsLost(String),
    /// A query reached one of its session's limits: `memory-limit`, `query-timeout`, `max-time-buckets`, or
    /// `max-query-depth`.
    #[error("{0}")]
    LimitExceeded(String),
    /// A query was planned before another program changed a column that it reads. The same query, planned again, finds the
    /// table as it is now.
    #[error("another program changed {0}: run the query again")]
    Outdated(String),
    /// Maintenance that couldn't refresh a rollup, or read one before dropping partitions, and did the rest. The message
    /// says why, and which partitions past the retention stay.
    #[error("{message}")]
    RollupNotRefreshed {
        /// What went wrong, and what can be done.
        message: String,
        /// What the run did.
        report: Box<MaintainReport>,
        /// Why the first of the rollups wasn't refreshed or read.
        cause: Box<Error>,
    },
    /// An invalid table contract property, duration, or partition value.
    #[error(transparent)]
    Format(#[from] timelake_format::FormatError),
    /// From Iceberg metadata handling.
    #[error(transparent)]
    Iceberg(#[from] iceberg::Error),
    /// From object storage.
    #[error(transparent)]
    ObjectStore(#[from] object_store::Error),
    /// An object path that isn't valid for the store.
    #[error(transparent)]
    ObjectPath(#[from] object_store::path::Error),
    /// From Arrow compute.
    #[error(transparent)]
    Arrow(#[from] arrow::error::ArrowError),
    /// From reading or writing Parquet.
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    /// From query planning or execution.
    #[error(transparent)]
    DataFusion(datafusion::error::DataFusionError),
    /// From local file system access.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// From (de)serializing JSON metadata.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl Error {
    pub(crate) fn config(msg: impl Into<String>) -> Self {
        Self::Config(msg.into())
    }

    pub(crate) fn invalid(msg: impl Into<String>) -> Self {
        Self::Invalid(msg.into())
    }
}

impl From<timelake_format::error::WriteError> for Error {
    fn from(e: timelake_format::error::WriteError) -> Self {
        use timelake_format::error::WriteError as W;
        match e {
            W::Invalid(m) => Self::Invalid(m),
            W::Conflict(m) => Self::Conflict(m),
            W::CommitUnknown(m) => Self::CommitUnknown(m),
            W::BatchesKnown(ids) => Self::BatchesKnown(ids),
            W::BatchIdsLost(uri) => Self::BatchIdsLost(uri),
            W::NotFound(m) => Self::NotFound(m),
            W::Store(m) | W::Corrupt(m) => Self::Io(std::io::Error::other(m)),
            W::Format(e) => Self::Format(e),
            W::Arrow(e) => Self::Arrow(e),
            W::Parquet(e) => Self::Parquet(e),
        }
    }
}

/// Lets APIs that take `impl TryInto<TableName>` also accept a `TableName`.
impl From<Infallible> for Error {
    fn from(e: Infallible) -> Self {
        match e {}
    }
}

/// [`Error::LimitExceeded`] and [`Error::Outdated`] stay what they are when they come through DataFusion.
impl From<datafusion::error::DataFusionError> for Error {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        use datafusion::error::DataFusionError as D;
        let is_own = |e: &(dyn std::error::Error + Send + Sync + 'static)| {
            matches!(e.downcast_ref(), Some(Self::LimitExceeded(_) | Self::Outdated(_)))
        };
        match e {
            // The context is the name of the rule that found it.
            D::Context(_, e) if matches!(&*e, D::External(e) if is_own(&**e)) => Self::from(*e),
            D::External(e) if is_own(&*e) => e.downcast().map_or_else(|e| Self::DataFusion(D::External(e)), |e| *e),
            e => Self::DataFusion(e),
        }
    }
}

impl From<Error> for datafusion::error::DataFusionError {
    fn from(e: Error) -> Self {
        match e {
            Error::DataFusion(e) => e,
            e => Self::External(Box::new(e)),
        }
    }
}
