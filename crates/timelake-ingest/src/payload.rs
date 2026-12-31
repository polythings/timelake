//! What an input hands to the pipeline.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use timelake::arrow::array::RecordBatch;

use crate::commit::Claim;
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
    /// One record, as it is, in the field `payload`: its bytes in a binary column, and its text in any
    /// other.
    Raw(Bytes),
}

impl Payload {
    /// Bytes the records take in memory while they wait: the body, or what Arrow batches hold. A few
    /// rows of a large batch would hold all of it, so they are copied once they are accepted, and
    /// take what the copy does.
    pub fn size(&self) -> usize {
        match self {
            Self::Json(b)
            | Self::Ndjson(b)
            | Self::ArrowIpc(b)
            | Self::LineProtocol { lines: b, .. }
            | Self::Raw(b) => b.len(),
            Self::Arrow(batches) => compacted(batches),
        }
    }

    /// The same kind of payload with other bytes.
    pub(crate) fn with_body(&self, body: Bytes) -> Self {
        match self {
            Self::Json(_) => Self::Json(body),
            Self::Ndjson(_) => Self::Ndjson(body),
            Self::LineProtocol { unit, .. } => Self::LineProtocol { lines: body, unit: *unit },
            Self::ArrowIpc(_) => Self::ArrowIpc(body),
            Self::Raw(_) => Self::Raw(body),
            Self::Arrow(batches) => Self::Arrow(batches.clone()),
        }
    }
}

/// Records that arrived as one piece, such as a message of a broker or the body of a request.
#[derive(Clone, Debug)]
pub struct Message {
    pub(crate) payload: Payload,
    pub(crate) source: Option<Arc<str>>,
    /// Fields every record has, unless it brings them.
    pub(crate) fields: Vec<(Arc<str>, Arc<str>)>,
    /// When its source got it (µs), if that decides which copy of a row counts, instead of when the
    /// pipeline got it.
    pub(crate) inserted: Option<i64>,
    /// Why no records can be in it: it is a dead letter as it is.
    pub(crate) unusable: Option<String>,
}

impl Message {
    /// A message of which nothing else is known.
    pub fn new(payload: Payload) -> Self {
        Self { payload, source: None, fields: vec![], inserted: None, unusable: None }
    }

    /// Says where the message is from, such as a topic. The dead-letter table keeps it.
    #[must_use]
    pub fn with_source(mut self, source: impl Into<Arc<str>>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// Gives every record the field `name`, unless it has one of its own: for what is known of the
    /// whole message, such as a device in its topic. It wins over `decode.set`.
    #[must_use]
    pub fn with_field(mut self, name: impl Into<Arc<str>>, value: impl Into<Arc<str>>) -> Self {
        self.fields.push((name.into(), value.into()));
        self
    }

    /// Bytes it takes while it waits to be decoded.
    pub(crate) fn size(&self) -> usize {
        let source = self.source.as_ref().map_or(0, |source| source.len());
        let fields: usize = self.fields.iter().map(|field| size_of_val(field) + field.0.len() + field.1.len()).sum();
        self.payload.size() + source + fields
    }
}

/// Records sent together: they are committed and acknowledged together.
#[derive(Clone, Debug)]
pub struct Batch {
    pub(crate) messages: Vec<Message>,
    pub(crate) id: Option<String>,
    pub(crate) partition: Option<String>,
    /// Which one of its input's batches it is, if that numbers them. The table has those up to the last one that it was
    /// given, so an input commits them one at a time, in the order of their numbers.
    pub(crate) number: Option<u64>,
    /// When the source got the first of its records and the last one, if the input knows.
    pub(crate) arrived: Option<(DateTime<Utc>, DateTime<Utc>)>,
    /// Asked before the batch is written.
    pub(crate) claim: Option<Arc<dyn Claim>>,
    /// Set if nothing of the batch is written, since its messages take too much memory together. Without this, those
    /// for which there is no room left are dead letters, also if they would fit alone. If there are no messages,
    /// somebody has found out before that they take too much.
    pub(crate) too_large: Option<Arc<AtomicBool>>,
}

impl Batch {
    /// A batch without an id. Sent twice, its rows are written twice; a table with `dedup` on
    /// (the default for time series) then keeps the later copy of each `(series key, time)`.
    pub fn new(payload: Payload) -> Self {
        Message::new(payload).into()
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

    /// Bytes it takes while it waits to be decoded. What a message takes besides its text only counts
    /// from the second one on: `limits.max_held_batches` is for the first.
    pub(crate) fn size(&self) -> usize {
        let more = self.messages.len().saturating_sub(1) * size_of::<Message>();
        self.messages.iter().map(Message::size).sum::<usize>() + more
    }

    /// The batch in the memory that its [size](Self::size) says.
    pub(crate) fn compact(mut self) -> Self {
        for message in &mut self.messages {
            if let Payload::Arrow(batches) = &mut message.payload {
                *batches = compact(std::mem::take(batches));
            }
        }
        self
    }
}

impl From<Message> for Batch {
    fn from(message: Message) -> Self {
        Self::from_iter([message])
    }
}

/// Small messages make a batch together: each batch has a cost of its own.
impl FromIterator<Message> for Batch {
    fn from_iter<I: IntoIterator<Item = Message>>(messages: I) -> Self {
        let messages = messages.into_iter().collect();
        Self { messages, id: None, partition: None, number: None, arrived: None, claim: None, too_large: None }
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
