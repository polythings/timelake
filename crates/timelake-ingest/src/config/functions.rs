//! The functions of a pipeline ([`FunctionConfig`]).

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use timelake::TableName;

use super::{duration, from_optional_text};
use crate::error::{Error, Result};

/// A function in Python that gets the rows of the output table once they are committed.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionConfig {
    /// The function's name in its program. Its events have it as their `rule`.
    pub name: String,
    /// The Python file that defines it.
    pub program: PathBuf,
    /// The interpreter (default `python3`). It needs the packages `pyarrow` and `numpy`.
    #[serde(default = "default_python")]
    pub python: PathBuf,
    /// The table for the rows that it returns, created when the pipeline starts. The default is the output table's name
    /// with `_` and the function's name added.
    #[serde(default, deserialize_with = "from_optional_text")]
    pub table: Option<TableName>,
    /// How long one call may take (default 30 s). After that, the process is ended, and the call made again.
    #[serde(default = "default_timeout", deserialize_with = "duration")]
    pub timeout: Duration,
    /// How many rows one call has (default 50,000), of as many series as that takes. Rows of a series that arrived
    /// together stay together.
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    /// How often to look for rows that other processes have written to the table (default 10 s).
    #[serde(default = "default_look_every", deserialize_with = "duration")]
    pub look_every: Duration,
    /// How long rows of other processes may take from their arrival to their commit (default 1 s). A function that has
    /// asked to be called at a time is called so much later, so that it has seen what arrived before.
    #[serde(default = "default_settle", deserialize_with = "duration")]
    pub settle: Duration,
    /// How much longer than the function needs them its last rows stay in memory (default: none), so that those that
    /// arrive late find the ones around them there and not in the table.
    #[serde(default, deserialize_with = "duration")]
    pub keep: Duration,
    /// After how long without a result of the process that runs the function another process of the same pipeline goes
    /// on with it (default 30 s). A process that starts goes on with it at once.
    #[serde(default = "default_takeover_after", deserialize_with = "duration")]
    pub takeover_after: Duration,
}

fn default_python() -> PathBuf {
    "python3".into()
}

fn default_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_max_rows() -> usize {
    50_000
}

fn default_look_every() -> Duration {
    Duration::from_secs(10)
}

fn default_settle() -> Duration {
    Duration::from_secs(1)
}

fn default_takeover_after() -> Duration {
    Duration::from_secs(30)
}

/// Checks the names, and the limits.
pub(super) fn validate(functions: &[FunctionConfig]) -> Result<()> {
    let mut names = BTreeSet::new();
    for FunctionConfig { name, timeout, max_rows, look_every, takeover_after, .. } in functions {
        let invalid = |why: &str| Err(Error::config(format!("functions: {name:?}: {why}")));
        let is_name = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !is_name {
            return invalid("not the name of a function in Python that a file can have, too");
        }
        if !names.insert(name) {
            return invalid("it is there twice");
        }
        for (key, zero) in [
            ("timeout", timeout.is_zero()),
            ("max_rows", *max_rows == 0),
            ("look_every", look_every.is_zero()),
            ("takeover_after", takeover_after.is_zero()),
        ] {
            if zero {
                return invalid(&format!("{key}: must be more than 0"));
            }
        }
    }
    Ok(())
}
