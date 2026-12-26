//! Users' functions on the rows of a table, as they arrive and over its history (spec 49).

mod engine;
mod feed;
mod follow;
mod groups;
mod journal;
mod outputs;
mod python;
mod replay;
mod shape;

use std::time::Duration;

use timelake::TableName;

use crate::config::{Config, FunctionConfig};
use crate::error::{Error, Result};

pub(crate) use self::feed::Commits;
pub(crate) use self::follow::{Follower, Inputs, Status, follow};
pub(crate) use self::journal::begin;
pub(crate) use self::outputs::Tables;
pub use self::replay::{Replay, Replayed};
pub use self::shape::Order;

/// What a function has done since the pipeline was opened, and how far it is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FunctionStats {
    /// Rows of the table that it was called with.
    pub rows: u64,
    /// Those that it wasn't called with, since they were older than its `max_age` when they arrived.
    pub late_rows: u64,
    /// Rows that weren't in memory any more, or never were, and had to be read from the table.
    pub rows_read_again: u64,
    /// Rows that it returned.
    pub results: u64,
    /// Its events and requests.
    pub events: u64,
    /// Calls to its process, each for the rows of many series.
    pub calls: u64,
    /// How often it couldn't go on, and began again from what was stored.
    pub failures: u64,
    /// The series or groups that it remembers something of.
    pub groups: usize,
    /// Commits of the table that it hasn't seen.
    pub commits_behind: usize,
    /// From the arrival of the last row to its results in their tables.
    pub delay: Option<Duration>,
    /// The time in its process.
    pub in_program: Duration,
    /// The time from new rows to the results in their tables, without waiting for rows.
    pub busy: Duration,
    /// Why it stands still, if it does.
    pub failing: Option<String>,
}

impl Tables {
    /// Those of `function` in `config`.
    pub(crate) fn of(config: &Config, function: &FunctionConfig) -> Result<Self> {
        let output = &config.outputs.table.name;
        let rows = match &function.table {
            Some(table) => table.clone(),
            None => TableName::new(output.namespace(), &format!("{}_{}", output.name(), function.name))
                .map_err(|e| Error::Engine(e.into()))?,
        };
        Ok(Self { rows, events: config.events_table()? })
    }
}
