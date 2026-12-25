//! What an input hands to the pipeline.

use bytes::Bytes;
use timelake::arrow::array::RecordBatch;

use crate::config::EpochUnit;
use crate::memory::{compact, compacted};

/// Records as they arrived.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Payload {
    /// One JSON object, or an array of them.
    Json(Bytes),
    /// JSON objects, one per line.
    Ndjson(Bytes),
    /// `InfluxDB` line protocol. The measurement goes to the column `measurement`, and the time to
    /// `time`; tags and fields go to the columns of their names. Lines with the same measurement,
    /// tags, and time make one row.
    LineProtocol {
        /// The lines.
        lines: Bytes,
        /// The unit of their times.
        unit: EpochUnit,
    },
    /// An Arrow IPC stream.
    ArrowIpc(Bytes),
    /// Arrow batches.
    Arrow(Vec<RecordBatch>),
}

impl Payload {
    /// Bytes the records take in memory while they wait: the body, or what Arrow batches hold. A few
    /// rows of a large batch would hold all of it, so they are copied once they are accepted, and
    /// take what the copy does.
    pub fn size(&self) -> usize {
        match self {
            Self::Json(b) | Self::Ndjson(b) | Self::ArrowIpc(b) | Self::LineProtocol { lines: b, .. } => b.len(),
            Self::Arrow(batches) => compacted(batches),
        }
    }

    /// The payload in the memory that its [size](Self::size) says.
    pub(crate) fn compact(self) -> Self {
        match self {
            Self::Arrow(batches) => Self::Arrow(compact(batches)),
            text => text,
        }
    }
}

/// Records sent together: they are committed and acknowledged together.
#[derive(Clone, Debug)]
pub struct Batch {
    pub(crate) payload: Payload,
    pub(crate) id: Option<String>,
    pub(crate) partition: Option<String>,
}

impl Batch {
    /// A batch without an id. Sent twice, its rows are written twice; a table with `dedup` on
    /// (the default for time series) then keeps the later copy of each `(series key, time)`.
    pub fn new(payload: Payload) -> Self {
        Self { payload, id: None, partition: None }
    }

    /// Names the batch, so that sending it again writes nothing if it was committed. An id has 1 to
    /// 256 bytes, and is the input's own: another input can use the same one for another batch.
    /// Whatever is in the batch, only its id is compared, so the same one must always mean the same
    /// records.
    #[must_use]
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Names the part of the source that the batch comes from, such as `shardId-000000000001`: 1 to
    /// 128 letters, digits, `.`, `_`, and `-`, beginning with a letter or a digit. What the
    /// [rules](crate::config::RuleConfig) remember is kept for each part by itself, so processes that
    /// share a source by its parts don't get in each other's way. All rows of a series have to come
    /// from one part.
    #[must_use]
    pub fn with_partition(mut self, partition: impl Into<String>) -> Self {
        self.partition = Some(partition.into());
        self
    }
}

impl From<Payload> for Batch {
    fn from(payload: Payload) -> Self {
        Self::new(payload)
    }
}

impl From<RecordBatch> for Batch {
    fn from(batch: RecordBatch) -> Self {
        Self::new(Payload::Arrow(vec![batch]))
    }
}
