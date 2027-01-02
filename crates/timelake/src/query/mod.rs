//! The Timelake reader (spec 21): DataFusion over Timelake tables, with Timelake's scans, optimizer
//! rules and SQL functions. The [Querying](https://timelake.dev/docs/querying) docs describe what it
//! adds.

pub(crate) mod among;
mod asof;
mod catalog;
mod changes;
mod decimal_literals;
mod dedup;
mod depth;
mod distribution;
mod exists;
mod external_files;
mod flatline;
mod functions;
mod gapfill;
mod gaps;
mod groups;
mod histogram;
mod in_list;
mod in_time_order;
mod join_keys;
mod join_waits;
mod limits;
mod lists;
mod lttb;
mod m4;
mod map_entries;
mod moments;
mod nested;
mod newest;
mod ohlc;
mod one_side_orders;
mod outside;
#[cfg(test)]
mod partitionings;
mod planning;
mod provider;
mod quantile;
mod query_stats;
#[cfg(test)]
mod renames;
mod rewrite;
mod rolling;
mod rollup;
mod route;
mod runs;
mod scan_files;
mod selection;
mod series_order;
mod series_rows;
mod session;
mod settings;
mod shared_state;
mod signal;
mod spill;
mod statement;
mod stats;
pub(crate) mod time;
mod time_zones;
mod true_keys;

pub use depth::with_stack_for;
pub use query_stats::{QueryResult, QueryStats, ScanStats};
pub(crate) use rollup::{
    all_rows, counted, has_time_in, keys_times_and, last_time_in, read_instead, readings_in, refresh_session,
    rollup_frame, rows_in, rows_older_than, stored_rows, sure_readings,
};
pub use session::{Session, plan_query};
pub use settings::{SessionSettings, session_key};
pub use statement::{RollupStatement, Statement};

/// Name of the lake's catalog in SQL.
const CATALOG: &str = "timelake";

/// How long a table version the first lookup of a query found is reused by the rest of its
/// planning, whatever `version-check-interval` says, so a query checks each table once.
const PLANNING_REUSE: std::time::Duration = std::time::Duration::from_secs(1);
