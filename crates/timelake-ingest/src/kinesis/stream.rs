//! What the input needs of a stream.

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use super::positions::From;

/// A stream with shards.
#[async_trait]
pub(super) trait Stream: Send + Sync + 'static {
    /// The shards that still have records, closed ones too.
    async fn shards(&self) -> Result<Vec<Shard>, Problem>;

    /// A pointer to a place in a shard, which is good for some minutes.
    async fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem>;

    /// The records from `pointer` on. It can be none although there are more.
    async fn read(&self, pointer: &str) -> Result<Read, Problem>;

    /// Whether the shard still has the record with this sequence number. The oldest ones are deleted first, so
    /// then it has all that came after that one, too.
    async fn has(&self, shard: &str, sequence_number: &str) -> Result<bool, Problem>;

    async fn describe(&self) -> Result<Description, Problem>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Description {
    /// Tells the stream from another one that had its name before.
    pub id: String,
    pub created_at: i64,
    /// How long it keeps records now.
    pub retention: Duration,
    /// How long it keeps them at least, whatever it is told.
    pub shortest_retention: Duration,
}

pub(super) fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Shard {
    pub id: String,
    /// The shards that this one was split or merged from.
    pub parents: Vec<String>,
    /// The first and the last hash of the partition keys that belong here, if they are known.
    pub hashes: Option<(u128, u128)>,
}

impl Shard {
    /// A shard that was read before, and isn't in the list any more.
    pub(super) fn unknown(id: &str) -> Self {
        Self { id: id.into(), parents: vec![], hashes: None }
    }

    pub(super) fn is_known(&self) -> bool {
        self.hashes.is_some()
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct Read {
    pub records: Vec<Record>,
    /// Where to go on. `None` at the end of a closed shard.
    pub next: Option<String>,
    /// How far the answer is behind the end of the shard.
    pub behind: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Record {
    pub sequence_number: String,
    pub partition_key: String,
    /// When the stream got it (ms).
    pub arrived_at: i64,
    pub data: Bytes,
}

/// Why a call has no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Problem {
    /// Too much was read from the shard, by all of its readers together.
    Busy,
    /// The pointer is too old.
    PointerExpired,
    /// There is no such shard, or none any more.
    NoShard,
    Other(String),
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Busy => "the shard is read too often, or too much",
            Self::PointerExpired => "the pointer into the shard has expired",
            Self::NoShard => "there is no such shard",
            Self::Other(why) => why,
        })
    }
}
