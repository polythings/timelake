//! A stream in memory, which splits, merges, forgets, and refuses like a real one.

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::packed;
use super::positions::{Clock, From};
use super::stream::{Description, Problem, Read, Record, Shard, Stream, millis};

/// How long a pointer is good for.
const POINTER: i64 = 300_000;

/// How often it doesn't do as asked.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Faults {
    pub busy: f64,
    /// An answer without records, although there are more.
    pub empty: f64,
    pub other: f64,
    /// A pointer that expires early.
    pub expired: f64,
    /// A list that is out of date by [`State::list_age`].
    pub old_list: f64,
}

/// Which calls the permissions of a process lack.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Denied {
    pub describe: bool,
    pub list: bool,
}

#[derive(Debug)]
pub(super) struct FakeStream {
    clock: Clock,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    id: String,
    /// When each stream was made that had this name (ms), of which the last one is there.
    created: Vec<i64>,
    retention: Duration,
    /// What had arrived before this time was deleted before the retention was changed, and stays so.
    deleted: i64,
    /// The shortest retention that it can be told.
    shortest: Duration,
    /// How old a list can be (ms).
    list_age: i64,
    /// The shard into which nobody may get a pointer.
    refused: Option<String>,
    /// The calls that nobody may make.
    denied: Denied,
    /// Whether the stream is deleted, and there isn't another one yet.
    is_deleted: bool,
    shards: Vec<FakeShard>,
    /// The shards of the streams that were there before.
    before: Vec<Vec<FakeShard>>,
    /// The last sequence number, and one before the first.
    sequence: u128,
    begins: u128,
    /// The most records of an answer.
    most: usize,
    /// How often somebody asked for the list of shards.
    lists: usize,
    faults: Faults,
    random: StdRng,
}

#[derive(Debug)]
struct FakeShard {
    shard: Shard,
    opened_at: i64,
    closed_at: Option<i64>,
    records: Vec<Record>,
}

impl State {
    fn open(&mut self, hashes: (u128, u128), parents: Vec<String>, now: i64) -> String {
        let id = format!("shardId-{:012}", self.shards.len());
        let shard = Shard { id: id.clone(), parents, hashes: Some(hashes) };
        self.shards.push(FakeShard { shard, opened_at: now, closed_at: None, records: vec![] });
        id
    }

    fn close(&mut self, id: &str, now: i64) -> (u128, u128) {
        let shard = self.shards.iter_mut().find(|s| s.shard.id == id && s.closed_at.is_none()).unwrap();
        shard.closed_at = Some(now);
        shard.shard.hashes.unwrap()
    }

    fn created_at(&self) -> i64 {
        *self.created.last().unwrap()
    }

    fn kept_since(&self, now: i64) -> i64 {
        self.deleted.max(now - millis(self.retention))
    }

    fn fails(&mut self, chance: f64) -> bool {
        chance > 0.0 && self.random.random_bool(chance)
    }
}

impl FakeStream {
    pub(super) fn new(clock: Clock, shards: u32, retention: Duration, seed: u64) -> Self {
        let now = clock.now();
        let mut state = State {
            id: format!("arn/{now}"),
            created: vec![now],
            retention,
            deleted: i64::MIN,
            shortest: retention,
            refused: None,
            denied: Denied::default(),
            is_deleted: false,
            list_age: 5_000,
            shards: vec![],
            before: vec![],
            // Of different lengths, since they are numbers and no texts.
            sequence: 97,
            begins: 97,
            most: 10_000,
            lists: 0,
            faults: Faults::default(),
            random: StdRng::seed_from_u64(seed),
        };
        let width = u128::MAX / u128::from(shards);
        for n in 0..u128::from(shards) {
            let last = if n + 1 == u128::from(shards) { u128::MAX } else { (n + 1) * width - 1 };
            state.open((n * width, last), vec![], now);
        }
        Self { clock, state: Mutex::new(state) }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    pub(super) fn set(&self, most: usize, faults: Faults) {
        let mut state = self.lock();
        (state.most, state.faults) = (most, faults);
    }

    /// Says how old a list can be that is out of date.
    pub(super) fn set_list_age(&self, age: Duration) {
        self.lock().list_age = millis(age);
    }

    /// Keeps records for another time from now on. What is deleted by now doesn't come back.
    pub(super) fn set_retention(&self, retention: Duration) {
        let now = self.clock.now();
        let mut state = self.lock();
        assert!(retention >= state.shortest);
        (state.deleted, state.retention) = (state.kept_since(now), retention);
    }

    /// Allows nobody to get a pointer into `shard`.
    pub(super) fn refuse(&self, shard: Option<&str>) {
        self.lock().refused = shard.map(Into::into);
    }

    /// Allows nobody to make these calls.
    pub(super) fn deny(&self, denied: Denied) {
        self.lock().denied = denied;
    }

    /// Deletes the stream.
    pub(super) fn delete(&self) {
        self.lock().is_deleted = true;
    }

    /// Deletes the stream, and creates another one of the same name.
    pub(super) fn replace(&self) {
        let now = self.clock.now();
        let mut state = self.lock();
        let shards = state.shards.iter().filter(|s| s.closed_at.is_none()).map(|s| s.shard.hashes.unwrap());
        let shards: Vec<_> = shards.collect();
        state.id = format!("{} again", state.id);
        state.created.push(now);
        state.sequence += 1;
        (state.is_deleted, state.begins) = (false, state.sequence);
        let before = std::mem::take(&mut state.shards);
        state.before.push(before);
        for hashes in shards {
            state.open(hashes, vec![], now);
        }
    }

    pub(super) fn id(&self) -> String {
        self.lock().id.clone()
    }

    /// When each stream was made that had this name (ms), of which the last one is there.
    pub(super) fn created(&self) -> Vec<i64> {
        self.lock().created.clone()
    }

    /// The time (ms) before which everything is deleted.
    pub(super) fn kept_since(&self) -> i64 {
        self.lock().kept_since(self.clock.now())
    }

    /// Whether `shard` is `other`, or was made from it, in the stream that was made at `created_at` (ms).
    pub(super) fn comes_from(&self, created_at: i64, shard: &str, other: &str) -> bool {
        let state = self.lock();
        let mut before = vec![shard.to_string()];
        // The last one, if several were made at the same time.
        let stream = state.created.iter().rposition(|at| *at == created_at).unwrap();
        // Each is listed after those that it was made from.
        for shard in state.before.get(stream).unwrap_or(&state.shards).iter().rev() {
            if before.contains(&shard.shard.id) {
                before.extend(shard.shard.parents.clone());
            }
        }
        before.iter().any(|before| before == other)
    }

    /// Puts a record. Its time of arrival can be a little before that of the one before it.
    pub(super) fn put(&self, key: &str, data: impl Into<Bytes>) -> (String, Record) {
        let arrived_at = self.clock.now() - self.lock().random.random_range(0..20);
        self.put_at(key, data, arrived_at)
    }

    pub(super) fn put_at(&self, key: &str, data: impl Into<Bytes>, arrived_at: i64) -> (String, Record) {
        let hash = packed::hash(key);
        let mut state = self.lock();
        state.sequence += state.random.random_range(1..40);
        let sequence_number = state.sequence.to_string();
        let record = Record { sequence_number, partition_key: key.into(), arrived_at, data: data.into() };
        let shard = state.shards.iter_mut().find(|s| {
            s.closed_at.is_none() && s.shard.hashes.is_some_and(|(first, last)| (first..=last).contains(&hash))
        });
        let shard = shard.unwrap();
        shard.records.push(record.clone());
        (shard.shard.id.clone(), record)
    }

    /// The latest time at which a record of `shard` has arrived, or of those that it was made from.
    pub(super) fn latest(&self, shard: &str) -> Option<i64> {
        let state = self.lock();
        let (mut before, mut latest) = (vec![shard.to_string()], None);
        // Each is listed after those that it was made from.
        for shard in state.shards.iter().rev() {
            if before.contains(&shard.shard.id) {
                latest = latest.max(shard.records.iter().map(|record| record.arrived_at).max());
                before.extend(shard.shard.parents.clone());
            }
        }
        latest
    }

    /// Whether the records of `key` can be in `shard`.
    pub(super) fn has_key(&self, shard: &str, key: &str) -> bool {
        let (hash, state) = (packed::hash(key), self.lock());
        let hashes = state.shards.iter().find(|s| s.shard.id == shard).and_then(|s| s.shard.hashes);
        hashes.is_some_and(|(first, last)| (first..=last).contains(&hash))
    }

    /// How often somebody has asked for the list of shards.
    pub(super) fn lists(&self) -> usize {
        self.lock().lists
    }

    pub(super) fn open_shards(&self) -> Vec<Shard> {
        self.lock().shards.iter().filter(|s| s.closed_at.is_none()).map(|s| s.shard.clone()).collect()
    }

    pub(super) fn split(&self, shard: &str) {
        let now = self.clock.now();
        let mut state = self.lock();
        let (first, last) = state.close(shard, now);
        let middle = first + (last - first) / 2;
        state.open((first, middle), vec![shard.into()], now);
        state.open((middle + 1, last), vec![shard.into()], now);
    }

    /// Merges two shards that lie beside each other.
    pub(super) fn merge(&self, one: &str, other: &str) {
        let now = self.clock.now();
        let mut state = self.lock();
        let (one_range, other_range) = (state.close(one, now), state.close(other, now));
        let range = (one_range.0.min(other_range.0), one_range.1.max(other_range.1));
        state.open(range, vec![one.into(), other.into()], now);
    }

    pub(super) fn describe(&self) -> Result<Description, Problem> {
        let mut state = self.lock();
        let chance = state.faults.other;
        if state.is_deleted {
            return Err(Problem::Other("DescribeStreamSummary: ResourceNotFoundException (HTTP 400)".into()));
        }
        if state.denied.describe {
            return Err(Problem::Other("DescribeStreamSummary: AccessDeniedException (HTTP 400)".into()));
        }
        if state.fails(chance) {
            return Err(Problem::Other("an error of the service".into()));
        }
        Ok(Description {
            id: state.id.clone(),
            created_at: state.created_at(),
            retention: state.retention,
            shortest_retention: state.shortest,
        })
    }

    pub(super) fn shards(&self) -> Result<Vec<Shard>, Problem> {
        let now = self.clock.now();
        let mut state = self.lock();
        let (other, old) = (state.faults.other, state.faults.old_list);
        state.lists += 1;
        if state.is_deleted {
            return Err(Problem::Other("ListShards: ResourceNotFoundException (HTTP 400)".into()));
        }
        if state.denied.list {
            return Err(Problem::Other("ListShards: AccessDeniedException (HTTP 400)".into()));
        }
        if state.fails(other) {
            return Err(Problem::Other("an error of the service".into()));
        }
        // It has shards that are deleted by now, and doesn't have those that began since.
        let age = if state.fails(old) { state.list_age } else { 0 };
        let kept_since = state.kept_since(now) - age;
        let is_there = |s: &&FakeShard| s.closed_at.is_none_or(|at| at >= kept_since) && s.opened_at <= now - age;
        let there = state.shards.iter().filter(is_there);
        Ok(there.map(|s| s.shard.clone()).collect())
    }

    pub(super) fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem> {
        let now = self.clock.now();
        let mut state = self.lock();
        let kept_since = state.kept_since(now);
        let there = state.shards.iter().any(|s| s.shard.id == shard && s.closed_at.is_none_or(|at| at >= kept_since));
        if !there || state.is_deleted {
            return Err(Problem::NoShard);
        }
        // The place before a record is given as the number before its own.
        let numbers = state.begins..=state.sequence;
        if let From::After(last) = from
            && !numbers.contains(&last.parse().unwrap())
        {
            return Err(Problem::Other(
                "GetShardIterator: InvalidArgumentException of another stream (HTTP 400)".into(),
            ));
        }
        if state.refused.as_deref() == Some(shard) {
            return Err(Problem::Other("GetShardIterator: AccessDeniedException not authorized (HTTP 400)".into()));
        }
        let chance = state.faults.expired;
        let made = if state.fails(chance) { now - 2 * POINTER } else { now };
        Ok(format!("{made} {} {shard} {}", state.created_at(), serde_json::to_string(from).unwrap()))
    }

    pub(super) fn read(&self, pointer: &str) -> Result<Read, Problem> {
        let now = self.clock.now();
        let [made, of, id, from] = pointer.splitn(4, ' ').collect::<Vec<_>>().try_into().unwrap();
        let from: From = serde_json::from_str(from).unwrap();
        let mut state = self.lock();
        let Faults { busy, empty, other, .. } = state.faults;
        if now - made.parse::<i64>().unwrap() > POINTER {
            return Err(Problem::PointerExpired);
        }
        if state.is_deleted {
            return Err(Problem::NoShard);
        }
        if of.parse::<i64>().unwrap() != state.created_at() {
            return Err(Problem::Other("GetRecords: InvalidArgumentException of another stream (HTTP 400)".into()));
        }
        if state.fails(busy) {
            return Err(Problem::Busy);
        }
        if state.fails(other) {
            return Err(Problem::Other("an error of the service".into()));
        }
        let (kept_since, empty, most) = (state.kept_since(now), state.fails(empty), state.most);
        let shard = state.shards.iter().find(|s| s.shard.id == id).unwrap();
        let before = |record: &&Record| match &from {
            From::Oldest => false,
            From::Time(time) => record.arrived_at < *time,
            From::After(last) => record.sequence_number.parse::<u128>().unwrap() <= last.parse().unwrap(),
        };
        // The first ones are deleted together, whatever their times say exactly.
        let deleted = shard.records.iter().rposition(|r| r.arrived_at < kept_since).map_or(0, |last| last + 1);
        // Each of them is a place in the shard. What lies behind it is read, also if it arrived a little earlier.
        let mut there = shard.records[deleted..].iter().skip_while(before).peekable();
        let records: Vec<_> = if empty { vec![] } else { there.by_ref().take(most).cloned().collect() };
        let behind = there.peek().map_or(0, |next| (now - next.arrived_at).max(1));
        let ended = there.peek().is_none() && shard.closed_at.is_some();
        let from = records.last().map_or(from, |last| From::After(last.sequence_number.clone()));
        let next = (!ended).then(|| format!("{now} {of} {id} {}", serde_json::to_string(&from).unwrap()));
        Ok(Read { records, next, behind: Duration::from_millis(u64::try_from(behind).unwrap()) })
    }

    pub(super) fn has(&self, shard: &str, sequence_number: &str) -> Result<bool, Problem> {
        let now = self.clock.now();
        let mut state = self.lock();
        let Faults { busy, other, .. } = state.faults;
        if state.fails(busy) {
            return Err(Problem::Busy);
        }
        if state.fails(other) {
            return Err(Problem::Other("an error of the service".into()));
        }
        let kept_since = state.kept_since(now);
        let shard = state.shards.iter().find(|s| s.shard.id == shard).ok_or(Problem::NoShard)?;
        let of = |record: &Record| record.sequence_number == sequence_number;
        // As in `read`.
        let deleted = shard.records.iter().rposition(|r| r.arrived_at < kept_since).map_or(0, |last| last + 1);
        Ok(shard.records[deleted..].iter().any(of))
    }
}

#[async_trait]
impl Stream for FakeStream {
    async fn describe(&self) -> Result<Description, Problem> {
        self.describe()
    }

    async fn shards(&self) -> Result<Vec<Shard>, Problem> {
        self.shards()
    }

    async fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem> {
        self.pointer(shard, from)
    }

    async fn read(&self, pointer: &str) -> Result<Read, Problem> {
        self.read(pointer)
    }

    async fn has(&self, shard: &str, sequence_number: &str) -> Result<bool, Problem> {
        self.has(shard, sequence_number)
    }
}
