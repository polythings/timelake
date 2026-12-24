use std::time::Duration;

use thiserror::Error as ThisError;

/// `Result` with the crate's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Why a pipeline couldn't be configured, opened or closed.
#[derive(Debug, ThisError)]
#[non_exhaustive]
pub enum Error {
    /// A configuration that can't work; the message names the key.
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
    /// The configuration isn't YAML.
    #[error("the configuration isn't valid YAML")]
    Yaml(#[from] yaml_serde::Error),
    /// The configuration is YAML with an unknown key, a missing one, or a value of the wrong type.
    #[error("the configuration has an unknown, missing or mistyped key")]
    Shape(#[from] serde_json::Error),
    /// From the engine: the lake or a table can't be opened or created.
    #[error(transparent)]
    Engine(#[from] timelake::Error),
    /// The pipeline was closed before everything in it was committed. The batches left out were
    /// not acknowledged ([`WaitError::Stopped`]).
    #[error("closed after {waited:?} with {batches} batches not committed")]
    Unfinished {
        /// Batches that were accepted and not acknowledged.
        batches: usize,
        /// How long closing waited.
        waited: Duration,
    },
}

impl Error {
    pub(crate) fn config(message: impl Into<String>) -> Self {
        Self::Config(message.into())
    }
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
    #[error("the batch has {bytes} bytes, and the pipeline holds at most {limit}")]
    TooLarge {
        /// The batch's size.
        bytes: usize,
        /// `limits.max_held_bytes`.
        limit: usize,
    },
    /// The pipeline is closed or closing.
    #[error("the pipeline is closed")]
    Closed,
}

/// Why a batch's outcome isn't known. Send the batch again with the same id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ThisError)]
#[non_exhaustive]
pub enum WaitError {
    /// Not committed within the time given. The pipeline still has the batch and may commit it.
    #[error("not committed after {0:?}; it may still be")]
    TimedOut(Duration),
    /// The pipeline stopped first. A commit that was under way may have landed.
    #[error("the pipeline stopped before the batch was acknowledged")]
    Stopped,
}
