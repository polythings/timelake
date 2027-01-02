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
//! Other processes can commit to the table too: another pipeline, maintenance from the command line or
//! a scheduled job, a rollup refresh. None of them may use Timelake 0.7.0 or older, which can delete
//! what others wrote ([#256](https://github.com/polythings/timelake/issues/256)).
//!
//! - **An acknowledged batch is not lost.** [`Receipt::committed`] returns once the batch's rows are
//!   committed to the table and its rejected records to the dead-letter table.
//! - **A batch that isn't acknowledged may or may not be in the table.** A crash, or
//!   [`WaitError`], leaves that open. Send it again.
//! - **Sending a batch again to the same input with the same id writes nothing** if the table knows
//!   the id, also after a restart. An id belongs to one input of one pipeline, so renaming either
//!   forgets its ids. The table knows an id for 7 days by default (`batch-id-retention`), and
//!   100,000 ids at most (`max-batch-ids`). A batch sent again after that is written again. On a
//!   table with `dedup` on, the copies have the same `(series key, time)` and read as one row, the
//!   one that arrived last. The same goes for a batch without an id.
//! - **A batch is visible as a whole or not at all.** Batches of one flush may be in different
//!   commits.
//!
//! The pipeline stops by itself if the table is dropped or replaced
//! ([`when_replaced`](config::TableConfig::when_replaced) can make it go on), or if the configuration
//! doesn't work with the schema another program gave the table. [`Stats::failing`] then says why, and
//! the batches that weren't acknowledged have to be sent again to a pipeline that is opened anew.
//!
//! It goes on if only rows that it holds don't fit the new schema. Their batch isn't stored, and has to
//! be sent again ([`WaitError::SchemaChanged`]).

#![warn(missing_docs)]

mod commit;
mod compression;
pub mod config;
mod dead_letter;
mod decode;
mod destination;
mod error;
mod gauge;
mod halves;
#[cfg(feature = "http")]
mod http;
#[cfg(feature = "kafka")]
mod kafka;
#[cfg(feature = "kinesis")]
mod kinesis;
mod maintenance;
mod memory;
#[cfg(feature = "mqtt")]
mod mqtt;
mod numbered;
mod payload;
mod pipeline;
mod prepare;
mod receipt;
#[cfg(feature = "_broker")]
mod relay;
mod room;
#[cfg(feature = "http")]
mod rule_http;
mod rule_sets;
mod rules;
#[cfg(feature = "http")]
mod service;
mod side_table;
mod slices;
mod stats;
mod sweeps;
mod target;
mod topic;
mod transform;
mod worker;

pub use config::{Config, RuleSet, RuleSetChange};
pub use error::{Error, PushError, Result, WaitError};
#[cfg(feature = "http")]
pub use http::HttpServer;
#[cfg(feature = "kafka")]
pub use kafka::KafkaReader;
#[cfg(feature = "kinesis")]
pub use kinesis::{KinesisReader, RecordDecoder, StreamRecord};
#[cfg(feature = "mqtt")]
pub use mqtt::MqttReader;
pub use payload::{Batch, Message, Payload};
pub use pipeline::{Input, Pipeline, Reservation, retry_rules};
pub use receipt::{Committed, Receipt, Rejection};
pub use rule_sets::{Changed, RuleSets, Version};
pub use rules::LeftOut;
#[cfg(feature = "http")]
pub use service::Service;
pub use stats::{Spent, Stats, StreamStats};
