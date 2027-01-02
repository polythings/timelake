//! Timelake: the open time-series lakehouse. Tables are Apache Iceberg tables on any object
//! store, laid out for time series (partitioned by time, sorted by series and time), kept
//! compact by the writer itself, and queried with DataFusion.
//!
//! ```no_run
//! # async fn demo(batch: arrow::array::RecordBatch) -> timelake::Result<()> {
//! use timelake::{Lake, Session, TableOptions};
//!
//! let lake = Lake::open("s3://bucket/warehouse", Default::default())?;
//! let opts = TableOptions {
//!     time_column: Some("time".into()),
//!     series_key: vec!["device_id".into()],
//!     ..Default::default()
//! };
//! let table = lake.create_table("iot.readings", &batch.schema(), opts).await?;
//! let (table, result) = table.append(&[batch], Default::default()).await?;
//!
//! let session = Session::new(lake);
//! let rows = session.sql("SELECT * FROM iot.readings WHERE device_id = 7").await?.collect().await?;
//! let latest = session.latest("iot.readings").await?.collect().await?;
//! # Ok(()) }
//! ```

#![warn(missing_docs)]

mod alter;
mod append;
mod background;
mod block_cache;
mod cache;
mod changes;
mod commit;
#[doc(hidden)]
pub mod connector;
mod error;
mod external;
mod flights;
mod footer;
pub mod head;
mod info;
mod lake;
mod load;
mod lvi;
mod maintain;
mod pointers;
mod query;
mod ranges;
mod rate_limit;
mod requests;
mod rollup;
mod schema;
pub mod storage;
mod table;
#[cfg(test)]
mod testing;
mod times;
mod upgrade;
mod warehouse;
mod widen;
mod write;

pub use append::{AppendOptions, AppendResult};
pub use background::{Flushed, flush, flush_within};
pub use cache::MetadataCacheStats;
pub use commit::CommitInfo;
pub use commit::wanted::REBASED_MANIFEST_LIST;
pub use error::{Error, Result};
pub use info::{ColumnInfo, PartitionInfo, RollupInfo, SnapshotInfo, TableInfo};
pub use lake::Lake;
pub use load::{Added, Load, LoadInfo, OnConflict, Published};
pub use maintain::{Appended, MaintainOptions, MaintainReport, MaintainSteps, UnfinishedRollup};
pub use query::{
    QueryResult, QueryStats, RollupStatement, ScanStats, Session, SessionSettings, Statement, plan_query, session_key,
    with_stack_for,
};
pub use rollup::RollupRefresh;
pub use schema::parse_schema;
pub use table::{LiveEntry, Table};
pub use timelake_format::batch_ids::{BatchId, BatchNumber};
pub use timelake_format::commit::INDEX_DELETED;
pub use timelake_format::contract::{Chunk, Contract, TableOptions};
pub use timelake_format::name::{DEFAULT_NAMESPACE, TableName};
pub use timelake_format::rows::{align_batch, latest_per_series};
pub use timelake_format::{
    IcebergType, bounds, contract, format_duration, parse_duration, property, settings, summary, text,
};
pub use upgrade::{DEFAULT_KEEP_SNAPSHOTS, UpgradeOptions, UpgradeReport, UpgradeStep};
#[doc(hidden)]
pub use widen::widens;
pub use write::file_partition;
pub use {arrow, datafusion};
