use arrow_schema::ArrowError;
use parquet::errors::ParquetError;
use timelake_format::FormatError;
use timelake_format::error::WriteError;

/// Errors from reading a table. In JavaScript they surface as `Error` objects with this message.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Input that is well-formed but not what a Timelake table or query allows.
    #[error("{0}")]
    Invalid(String),
    /// Table metadata or a manifest that can't be read.
    #[error("{0}")]
    Table(#[from] WriteError),
    #[error("bad table contract: {0}")]
    Contract(#[from] FormatError),
    /// A table this reader can't read: a head it can't decode, or a newer table format.
    #[error(transparent)]
    Unreadable(FormatError),
    #[error("Parquet: {0}")]
    Parquet(#[from] ParquetError),
    #[error("Arrow: {0}")]
    Arrow(#[from] ArrowError),
}

impl Error {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    /// The same error with the `path` of the file it is about.
    pub(crate) fn in_file(&self, path: &str) -> Self {
        Self::Invalid(format!("{path}: {self}"))
    }
}

/// Result with this crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;
