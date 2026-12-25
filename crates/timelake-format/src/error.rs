//! Errors of the write path (feature `write`).

use arrow_schema::ArrowError;
use parquet::errors::ParquetError;

use crate::FormatError;

/// What to do about a commit whose outcome can't be told.
pub const RETRY_UNKNOWN: &str = "Repeat an append with the same batch id; without one, look for its rows first. \
                                 Repeat maintenance or a change of settings as it is. \
                                 Before repeating a rollback, look at the current snapshot: if it went through, a \
                                 second one takes out what others appended since";

/// An error writing a table without the engine.
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// The data or request doesn't fit the table (a missing required column, nulls in the time
    /// column, …).
    #[error("invalid: {0}")]
    Invalid(String),
    /// Another writer changed the table in a way this commit can't build on.
    #[error("conflict: {0}")]
    Conflict(String),
    /// A commit whose outcome can't be told: its metadata may be in the table. Nothing it wrote
    /// was deleted. An append can be tried again with the same batch id, which is found if it was committed
    /// (for `batch-id-retention`); without one, the rows may then be there twice. Maintenance and changes
    /// of settings can just be made again.
    #[error("commit outcome unknown: {0}. {retry}", retry = RETRY_UNKNOWN)]
    CommitUnknown(String),
    /// Some batch ids of an append are known already, these, and others aren't. Nothing was written: which rows
    /// belong to which batch, only the caller knows.
    #[error("{}", batches_known(.0))]
    BatchesKnown(Vec<String>),
    /// Somebody deleted this file, which has ids of batches in the table.
    #[error("{}", batch_ids_lost(.0))]
    BatchIdsLost(String),
    /// An object the table needs is missing.
    #[error("not found: {0}")]
    NotFound(String),
    /// The store failed.
    #[error("store: {0}")]
    Store(String),
    /// A file Timelake reads isn't what it expects (JSON metadata, a manifest's fields).
    #[error("unexpected file contents: {0}")]
    Corrupt(String),
    /// Table conventions.
    #[error(transparent)]
    Format(#[from] FormatError),
    /// Arrow.
    #[error(transparent)]
    Arrow(#[from] ArrowError),
    /// Parquet.
    #[error(transparent)]
    Parquet(#[from] ParquetError),
}

/// How many ids an error names.
const IDS_SHOWN: usize = 5;

/// What an append says that has some batches the table has already, `known`, and others.
pub fn batches_known(known: &[String]) -> String {
    let shown = known.iter().take(IDS_SHOWN).map(|id| format!("{id:?}")).collect::<Vec<_>>().join(", ");
    let more = known.len().saturating_sub(IDS_SHOWN);
    let more = if more == 0 { String::new() } else { format!(", and {more} more") };
    format!("nothing was written: the table has some of these batches already: {shown}{more}. Append the others alone")
}

/// What an append with a batch id says if the table's file `uri` of such ids is missing.
pub fn batch_ids_lost(uri: &str) -> String {
    format!(
        "can't tell whether the table has this batch, so nothing was written: somebody deleted {uri}, which has ids of \
         batches in the table. (Another engine that removes orphan files does so, if it isn't told to leave out \
         metadata/batch-ids-*.) Maintenance, such as `timelake maintain`, puts an empty file in its place. Then appends \
         go on, and the batches that were in it count as new"
    )
}

impl WriteError {
    /// An [`WriteError::Invalid`] with `msg`.
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::Invalid(msg.into())
    }
}

/// lakekit's errors keep their meaning: a conflict stays a conflict, an unknown commit outcome stays
/// unknown.
impl From<lakekit_core::Error> for WriteError {
    fn from(e: lakekit_core::Error) -> Self {
        use lakekit_core::Error as E;
        match e {
            E::Invalid(m) | E::Unsupported(m) => Self::Invalid(m),
            E::Conflict(m) => Self::Conflict(m),
            E::CommitUnknown(m) => Self::CommitUnknown(m),
            E::NotFound(m) => Self::NotFound(m),
            E::Store(m) => Self::Store(m),
            E::Corrupt(m) => Self::Corrupt(m),
            other => Self::Store(other.to_string()),
        }
    }
}

/// A store's errors, as lakekit reads them.
impl From<lakekit_core::StoreError> for WriteError {
    fn from(e: lakekit_core::StoreError) -> Self {
        lakekit_core::Error::from(e).into()
    }
}

/// Results of the write path.
pub type WriteResult<T> = std::result::Result<T, WriteError>;
