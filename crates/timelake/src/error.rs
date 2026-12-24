use std::convert::Infallible;
use std::sync::Arc;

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
    /// was deleted. An append can be tried again with the same batch id, which is found as long as
    /// its snapshot is kept; without one, the rows may then be there twice. Maintenance and changes
    /// of settings can just be made again. A rollback made again takes out what others appended since
    /// the first one, if that went through, so look at the current snapshot before. A table created
    /// again is [`Error::AlreadyExists`] if the first call went through.
    #[error("commit outcome unknown: {0}. {retry}", retry = RETRY_UNKNOWN)]
    CommitUnknown(String),
    /// The error of a read that several callers waited for, such as the first load of a table.
    #[error(transparent)]
    Shared(Arc<Self>),
    /// A query reached one of its session's limits: `memory-limit`, `query-timeout` or `max-time-buckets`.
    #[error("{0}")]
    LimitExceeded(String),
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

    /// The error of a read that others may have waited for too. The kinds that callers tell apart stay what they are.
    pub(crate) fn shared(e: Arc<Self>) -> Self {
        Arc::try_unwrap(e).unwrap_or_else(|e| match e.as_ref() {
            Self::NotFound(m) => Self::NotFound(m.clone()),
            Self::Invalid(m) => Self::Invalid(m.clone()),
            _ => Self::Shared(e),
        })
    }
}

impl From<timelake_format::error::WriteError> for Error {
    fn from(e: timelake_format::error::WriteError) -> Self {
        use timelake_format::error::WriteError as W;
        match e {
            W::Invalid(m) => Self::Invalid(m),
            W::Conflict(m) => Self::Conflict(m),
            W::CommitUnknown(m) => Self::CommitUnknown(m),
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

/// [`Error::LimitExceeded`] stays that error when it comes through DataFusion.
impl From<datafusion::error::DataFusionError> for Error {
    fn from(e: datafusion::error::DataFusionError) -> Self {
        use datafusion::error::DataFusionError as D;
        match e {
            D::External(e) if matches!(e.downcast_ref(), Some(Self::LimitExceeded(_))) => {
                e.downcast().map_or_else(|e| Self::DataFusion(D::External(e)), |e| *e)
            }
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
