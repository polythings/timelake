use std::any::Any;
use std::time::Duration;

use thiserror::Error as ThisError;

/// `Result` with the crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why a pipeline couldn't be configured, opened or closed.
#[derive(Debug, ThisError)]
#[non_exhaustive]
pub enum Error {
    /// A configuration with an unknown or missing key or a value of the wrong type, or one that
    /// can't work; the message names the key.
    #[error("{0}")]
    Config(String),
    /// The configuration file can't be read.
    #[error("reading {path}")]
    Read {
        /// The file.
        path: String,
        /// Why.
        #[source]
        source: std::io::Error,
    },
    /// The configuration isn't YAML, or has a key twice.
    #[error("the configuration isn't valid YAML")]
    Yaml(#[from] yaml_serde::Error),
    /// From the engine: the lake or a table can't be opened or created.
    #[error(transparent)]
    Engine(#[from] timelake::Error),
    /// An HTTP input can't listen at its address.
    #[error("listening at {address}")]
    Listen {
        /// `listen`.
        address: std::net::SocketAddr,
        /// Why.
        #[source]
        source: std::io::Error,
    },
    /// The pipeline was closed before everything in it was committed. The batches left out were
    /// not acknowledged ([`WaitError::Stopped`]); one of them may still have been committed.
    #[error("closed after {waited:?} with {batches} batches not committed")]
    Unfinished {
        /// Batches that were accepted and not acknowledged.
        batches: usize,
        /// How long closing waited.
        waited: Duration,
    },
    /// The pipeline stopped by itself, since it couldn't go on: the table was dropped, or rows no
    /// longer fit its schema. A batch that wasn't acknowledged may still have been committed.
    #[error("the pipeline stopped: {0}")]
    Stopped(String),
}

impl Error {
    pub(crate) fn config(message: impl Into<String>) -> Self {
        Self::Config(message.into())
    }
}

/// What a panic said.
pub(crate) fn panic_message(panic: &(dyn Any + Send)) -> &str {
    let text = panic.downcast_ref::<&str>().copied();
    text.or_else(|| panic.downcast_ref::<String>().map(String::as_str)).unwrap_or("no message")
}

/// Why a batch wasn't accepted. Nothing of it was kept, so sending it again is always safe.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ThisError)]
#[non_exhaustive]
pub enum PushError {
    /// The pipeline holds as much as it may: send the batch again later.
    #[error("the pipeline is full: {held_bytes} bytes in {held_batches} batches wait to be committed")]
    Full {
        /// Bytes accepted and not committed yet.
        held_bytes: usize,
        /// Batches accepted and not committed yet.
        held_batches: usize,
    },
    /// The batch alone is over the limit, so sending it again won't help: split it.
    #[error("the batch has {bytes} bytes, and a batch has at most {limit}")]
    TooLarge {
        /// The batch's size.
        bytes: usize,
        /// `limits.max_held_bytes`, and at most 1 GiB.
        limit: usize,
    },
    /// The batch's id is empty or longer than 256 bytes.
    #[error("a batch id has 1 to 256 bytes, and this one has {bytes}")]
    BadId {
        /// The id's length.
        bytes: usize,
    },
    /// The name of the batch's part isn't one: see [`Batch::with_partition`](crate::Batch::with_partition).
    #[error("a partition's name has 1 to 128 letters, digits, `.`, `_`, and `-`, and begins with a letter or a digit")]
    BadPartition,
    /// The pipeline is closed or closing, or stopped by itself: [`crate::Pipeline::close`] says why.
    #[error("the pipeline is closed")]
    Closed,
}

/// Why a batch wasn't acknowledged. Send it again with the same id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ThisError)]
#[non_exhaustive]
pub enum WaitError {
    /// Not committed within the time given. The pipeline still has the batch and may commit it.
    #[error("not committed after {0:?}; it may still be")]
    TimedOut(Duration),
    /// Another program changed the table's schema after the batch was read, and rows of it don't fit the new one.
    /// None of them were written. The pipeline goes on, and reads the batch into the new schema when it comes again.
    #[error("the table's schema changed, and rows of the batch don't fit it any more: send the batch again")]
    SchemaChanged,
    /// The pipeline stopped first. A commit that was under way may have landed. Why it stopped is
    /// in [`Stats::failing`](crate::Stats::failing), and [`crate::Pipeline::close`] returns it.
    #[error("the pipeline stopped before the batch was acknowledged")]
    Stopped,
}
