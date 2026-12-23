//! Ingestion for Timelake: records in, buffered commits to a table, and a reason kept for every
//! record that doesn't fit (spec 36).
//!
//! ```no_run
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! use std::time::Duration;
//! use timelake_ingest::{Batch, Config, Payload, Pipeline};
//!
//! let pipeline = Pipeline::open(Config::read("pipeline.yaml")?).await?;
//! let records = Payload::Json(r#"{"time": "2026-01-01T00:00:00Z", "device": "a", "value": 1.5}"#.into());
//! let receipt = pipeline.push(Batch::new(records).with_id("gateway-3-000042"))?;
//! receipt.committed().await?; // the rows are in the table
//! pipeline.close(Duration::from_secs(30)).await?;
//! # Ok(()) }
//! ```
//!
//! # What is guaranteed
//!
//! This holds while one process writes to the table. **With other writers it doesn't yet:** a
//! process that held the table while others committed can lose its next append and still report it
//! as committed ([#256](https://github.com/polythings/timelake/issues/256)). Another pipeline
//! process, `timelake maintain` and any other program that writes to the table all count.
//!
//! - **An acknowledged batch is not lost.** [`Receipt::committed`] returns once the batch's rows are
//!   committed to the table and its rejected records to the dead-letter table.
//! - **A batch that isn't acknowledged may or may not be in the table.** A crash, or
//!   [`WaitError`], leaves that open. Send it again.
//! - **Sending a batch again with the same id writes nothing** if its commit is in the table's
//!   history, also after a restart. The history ends when snapshots expire (`snapshot-retention`,
//!   1 hour by default, and `max-snapshots`): a batch sent again after that is written again. On
//!   a table with `dedup` on, the copies have the same `(series key, time)` and read as one.
//! - **A batch is visible as a whole or not at all.** Batches of one flush may be in different
//!   commits.

#![warn(missing_docs)]

mod commit;
pub mod config;
mod dead_letter;
mod decode;
mod destination;
mod error;
mod gauge;
mod payload;
mod pipeline;
mod receipt;
mod stats;
mod target;
mod transform;
mod worker;

pub use config::Config;
pub use error::{Error, PushError, Result, WaitError};
pub use payload::{Batch, Payload};
pub use pipeline::{Input, Pipeline};
pub use receipt::{Committed, Receipt, Rejection};
pub use stats::Stats;
