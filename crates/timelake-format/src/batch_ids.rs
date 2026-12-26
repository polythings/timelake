//! Which client batches a table has committed (spec 2), so that one sent again is written once.
//!
//! - An append with one id has it in its snapshot's summary (`timelake.batch-id`). One with several
//!   puts them in a file of their own beside the metadata, which the summary names
//!   (`timelake.batch-ids`): readers never load it.
//! - Expiry removes snapshots. Before it does, it adds their ids to the table's [`BatchIdRecord`], a
//!   file that a table property names (`timelake.batch-id-record`), so an id is known for longer than
//!   its snapshot is kept. The record is bounded by [`Limits`]: the oldest ids go first. An id in it counts as long as
//!   its snapshot was in the table's history until it expired ([`Sources::in_history`]): a rollback takes batches out of
//!   the table, whichever engine makes it, and leaves the record as it is.
//! - A batch can have a number, too. The table keeps the last one of each input, without a limit, as part of the
//!   ingestion's state ([`crate::ingest_state`]).
//!
//! Both files are Parquet, so `DuckDB` can say whether a batch is in a table. Iceberg's metadata doesn't name them, so
//! another engine that removes orphan files deletes them. Then nothing tells whether the table has a batch
//! ([`WriteError::BatchIdsLost`]), until maintenance puts empty files in their place ([`Lost`]).

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMillisecondType};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::contract::duration_millis;
use crate::error::{WriteError, WriteResult};
use crate::history::{Commit, RolledBack};
use crate::ingest_state::{IngestState, batch_number_key};
use crate::layout::batch_ids_uri;
use crate::store::Store;
use crate::{Contract, lvi, property, summary};

/// Column names of the files; that of one append has the first alone.
const BATCH_ID: &str = "batch_id";
const SEQUENCE_NUMBER: &str = "sequence_number";
/// In the file of a commit of several appends.
const FIRST_FILE: &str = "first_file";
const FILES: &str = "files";
const COMMITTED_AT: &str = "committed_at";

/// How many files of ids are read at once.
pub const READS_AT_ONCE: usize = 32;

/// Bytes of ids a record keeps at most: what every process that appends with batch ids loads.
const MAX_ID_BYTES: usize = 4 << 20;

/// A batch, as a table recognises it when it is sent again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchId {
    /// Its id. The table knows it for `batch-id-retention`.
    pub id: String,
    /// Its number, if its sender numbers the batches. The table knows it for good.
    pub number: Option<BatchNumber>,
}

/// The number of a batch, for an input that numbers its batches and appends them in that order.
///
/// A table keeps the last number of each input. A batch with that number or a lower one counts as known, also if the
/// table never had it. So one that is late must not be left behind: append it before those with higher numbers. Numbers
/// may be left out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchNumber {
    /// Whose batches they are: the name of the input.
    pub of: String,
    /// The number.
    pub number: u64,
}

impl From<String> for BatchId {
    fn from(id: String) -> Self {
        Self { id, number: None }
    }
}

impl From<&str> for BatchId {
    fn from(id: &str) -> Self {
        id.to_string().into()
    }
}

/// The id of a batch to look for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Wanted {
    /// The id.
    pub id: String,
    /// Whether the last number of the batch's input is a lower one. Then the table doesn't have the batch, as far as
    /// numbers can tell: only an id that is found says something else, not a file that is missing.
    pub is_next: bool,
}

/// Which of an append's batches a table has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Known {
    /// Those that it has.
    ids: Vec<String>,
    /// Whether these are all.
    all: bool,
}

impl Known {
    /// Of `batches`, those whose number the `state` has reached, and the others, to look for by their ids.
    pub fn by_number(batches: &[BatchId], state: impl FnOnce() -> IngestState) -> (Self, Vec<Wanted>) {
        let state = if batches.iter().any(|batch| batch.number.is_some()) { state() } else { IngestState::default() };
        let (mut ids, mut others) = (vec![], vec![]);
        for BatchId { id, number } in batches {
            let last = number.as_ref().and_then(|BatchNumber { of, number }| Some((state.batch_number(of)?, *number)));
            match last {
                Some((last, number)) if last >= number => ids.push(id.clone()),
                last => others.push(Wanted { id: id.clone(), is_next: last.is_some() }),
            }
        }
        (Self { ids, all: true }, others)
    }

    /// What is known of both appends, as one.
    #[must_use]
    pub fn and(mut self, other: Self) -> Self {
        self.ids.extend(other.ids);
        Self { ids: self.ids, all: self.all && other.all }
    }

    /// Of `batches`, those that the table `has`.
    fn of(batches: &[Wanted], has: impl Fn(&str) -> bool) -> Self {
        let known: Vec<String> = batches.iter().map(|batch| &batch.id).filter(|id| has(id)).cloned().collect();
        Self { all: known.len() == batches.len(), ids: known }
    }

    /// Whether the table has any of them.
    pub fn any(&self) -> bool {
        !self.ids.is_empty()
    }

    /// Whether the table has the append already, so that nothing is left to commit. An error if it has some of its
    /// batches and not the others, since the rows can't be told apart by batch.
    pub fn is_duplicate(self) -> WriteResult<bool> {
        if !self.any() {
            return Ok(false);
        }
        if self.all { Ok(true) } else { Err(WriteError::BatchesKnown(self.ids)) }
    }
}

/// The batches of an append, each once.
pub fn distinct(batches: impl IntoIterator<Item = BatchId>) -> Vec<BatchId> {
    let mut seen = HashSet::new();
    batches.into_iter().filter(|batch| seen.insert(batch.id.clone())).collect()
}

/// The last number of each input in `batches`, as the properties of the snapshot that has them.
fn numbers(batches: &[BatchId]) -> impl Iterator<Item = (String, String)> {
    let mut last: HashMap<&str, u64> = HashMap::new();
    for BatchNumber { of, number } in batches.iter().filter_map(|batch| batch.number.as_ref()) {
        let last = last.entry(of).or_default();
        *last = (*last).max(*number);
    }
    last.into_iter().map(|(of, number)| (batch_number_key(of), number.to_string()))
}

/// How a snapshot says which batches it has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Named {
    /// The summary's properties.
    pub properties: Vec<(String, String)>,
    /// The file that they name, to write with the data, if there is one.
    pub file: Option<(String, Vec<u8>)>,
}

impl Named {
    /// For an append of `batches` ([`distinct`]) to the table at `location`.
    pub fn new(batches: &[BatchId], location: &str, unique: impl Display) -> WriteResult<Self> {
        let mut properties: Vec<_> = numbers(batches).collect();
        let file = match batches {
            [] => None,
            [batch] => {
                properties.push((summary::BATCH_ID.into(), batch.id.clone()));
                None
            }
            batches => {
                let uri = batch_ids_uri(location, unique);
                properties.push((summary::BATCH_IDS.into(), uri.clone()));
                Some((uri, encode(batches.iter().map(|batch| batch.id.as_str()))?))
            }
        };
        Ok(Self { properties, file })
    }

    /// For a commit of several appends, whose `batches` are in the data files at the places `files`, as
    /// [`encode_with_files`] has them. The ids are always in a file. A single one is in the summary, too: Timelake 0.7.0
    /// and older look only there.
    pub fn of_several(
        batches: &[BatchId],
        files: Vec<Option<Range<usize>>>,
        location: &str,
        unique: impl Display,
    ) -> WriteResult<Self> {
        let mut properties: Vec<_> = numbers(batches).collect();
        if batches.is_empty() {
            return Ok(Self { properties, file: None });
        }
        if let [batch] = batches {
            properties.push((summary::BATCH_ID.into(), batch.id.clone()));
        }
        let uri = batch_ids_uri(location, unique);
        properties.push((summary::BATCH_IDS.into(), uri.clone()));
        let ids = batches.iter().map(|batch| batch.id.as_str()).zip(files);
        Ok(Self { properties, file: Some((uri, encode_with_files(ids)?)) })
    }
}

/// Where the ids a table has committed are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sources<'a> {
    /// Those in the snapshots' summaries.
    pub inline: HashSet<&'a str>,
    /// The files of the snapshots whose appends had several, newest first.
    pub files: Vec<&'a str>,
    /// The table's [`BatchIdRecord`].
    pub record: Option<&'a str>,
    /// The current snapshot and its ancestors, newest first.
    history: Vec<Commit>,
    /// What the table knows of rollbacks.
    rolled_back: &'a RolledBack,
}

impl<'a> Sources<'a> {
    /// The sources of a table with these `properties`, given its current snapshot and that one's ancestors, newest
    /// first, each with its summary. Not those of snapshots a rollback left behind: their batches aren't in the table.
    /// `rolled_back` is what the table knows of rollbacks.
    pub fn of(
        history: impl IntoIterator<Item = (Commit, &'a HashMap<String, String>)>,
        properties: &'a HashMap<String, String>,
        rolled_back: &'a RolledBack,
    ) -> Self {
        let record = properties.get(property::BATCH_ID_RECORD).map(String::as_str);
        let mut out = Self { inline: HashSet::new(), files: vec![], record, history: vec![], rolled_back };
        for (commit, summary) in history {
            out.history.push(commit);
            out.inline.extend(summary.get(summary::BATCH_ID).map(String::as_str));
            out.files.extend(summary.get(summary::BATCH_IDS).map(String::as_str));
        }
        out
    }

    /// Whether the summaries say all there is to say about `ids`, so that no file has to be read.
    pub fn suffice(&self, batches: &[Wanted]) -> bool {
        let inline = |batch: &Wanted| self.inline.contains(batch.id.as_str());
        (self.files.is_empty() && self.record.is_none()) || batches.iter().all(inline)
    }

    /// Whether the snapshot with this number is in the table's history, or was until it expired.
    pub fn in_history(&self, sequence_number: i64) -> bool {
        self.rolled_back.keeps(self.history.iter().copied(), sequence_number)
    }

    /// Which of `batches` the table has, given what the `files` and the `record` say. `None` for one that isn't there: an
    /// error if that one could have a batch.
    pub fn known(
        &self,
        batches: &[Wanted],
        files: &[Option<Arc<HashSet<String>>>],
        record: Option<&BatchIdRecord>,
    ) -> WriteResult<Known> {
        let in_file = |id: &str| files.iter().flatten().any(|file| file.contains(id));
        let recorded = |id: &str| record.is_some_and(|record| record.has(id, self));
        let has = |id: &str| self.inline.contains(id) || in_file(id) || recorded(id);
        let missing = self.files.iter().zip(files).find(|(_, ids)| ids.is_none()).map(|(uri, _)| *uri);
        if let Some(uri) = missing.or(self.record.filter(|_| record.is_none()))
            && batches.iter().any(|batch| !batch.is_next && !has(&batch.id))
        {
            return Err(WriteError::BatchIdsLost(uri.to_string()));
        }
        Ok(Known::of(batches, has))
    }
}

/// The batch ids that a table's snapshots no longer have after an expiry, for its [`BatchIdRecord`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Leaving<'a> {
    /// From the summaries.
    pub inline: Vec<(&'a str, Committed)>,
    /// The files that have more of them.
    pub files: Vec<(&'a str, Committed)>,
}

impl<'a> Leaving<'a> {
    /// Of `history`, the current snapshot and its ancestors, newest first, with the summary of each. The history
    /// ends at the first one that `expires`: an older one that stays, for a tag of it, isn't found from the current
    /// snapshot any more.
    pub fn of(
        history: impl IntoIterator<Item = (i64, Committed, &'a HashMap<String, String>)>,
        expires: impl Fn(i64) -> bool,
    ) -> Self {
        let mut out = Self::default();
        for (_, committed, summary) in history.into_iter().skip_while(|(id, ..)| !expires(*id)) {
            out.inline.extend(summary.get(summary::BATCH_ID).map(|id| (id.as_str(), committed)));
            out.files.extend(summary.get(summary::BATCH_IDS).map(|uri| (uri.as_str(), committed)));
        }
        out
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.inline.is_empty() && self.files.is_empty()
    }
}

/// When a record's id was committed: the sequence number and the time of its snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Committed {
    /// The sequence number.
    pub sequence_number: i64,
    /// Milliseconds since the epoch.
    pub timestamp_ms: i64,
}

/// How much a [`BatchIdRecord`] keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Ids.
    pub ids: usize,
    /// Bytes of ids.
    pub bytes: usize,
    /// Ids committed before this time (milliseconds since the epoch) go.
    pub since_ms: i64,
}

impl Limits {
    /// The limits of a table at `now_ms`; `None` if it keeps no record.
    pub fn of(contract: &Contract, now_ms: i64) -> Option<Self> {
        let retention = contract.batch_id_retention.filter(|_| contract.max_batch_ids > 0)?;
        let since_ms = now_ms.saturating_sub(duration_millis(retention));
        Some(Self { ids: contract.max_batch_ids, bytes: MAX_ID_BYTES, since_ms })
    }
}

/// The ids of batches whose snapshots have expired.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchIdRecord(HashMap<String, Committed>);

impl BatchIdRecord {
    /// Whether the record has batch `id`, and the table with these `sources` still has its rows.
    pub fn has(&self, id: &str, sources: &Sources<'_>) -> bool {
        self.0.get(id).is_some_and(|committed| sources.in_history(committed.sequence_number))
    }

    /// How many ids it has.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether it has no ids.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Adds the ids of snapshots that are about to expire, given what the files of `leaving` say.
    pub fn add(&mut self, leaving: &Leaving<'_>, files: &[Arc<HashSet<String>>]) {
        self.0.extend(leaving.inline.iter().map(|(id, committed)| ((*id).to_string(), *committed)));
        for ((_, committed), ids) in leaving.files.iter().zip(files) {
            self.0.extend(ids.iter().map(|id| (id.clone(), *committed)));
        }
    }

    /// Bytes of ids it has.
    pub fn id_bytes(&self) -> usize {
        self.0.keys().map(String::len).sum()
    }

    /// Drops the oldest ids beyond `limits`.
    pub fn trim(&mut self, limits: Limits) {
        self.0.retain(|_, committed| committed.timestamp_ms >= limits.since_ms);
        let mut bytes = self.id_bytes();
        if self.0.len() <= limits.ids && bytes <= limits.bytes {
            return;
        }
        let mut oldest_first: Vec<(Committed, String)> = self.0.drain().map(|(id, at)| (at, id)).collect();
        oldest_first.sort_unstable();
        let mut left = oldest_first.len();
        for (committed, id) in oldest_first {
            if left <= limits.ids && bytes <= limits.bytes {
                self.0.insert(id, committed);
            } else {
                bytes = bytes.saturating_sub(id.len());
                left = left.saturating_sub(1);
            }
        }
    }

    /// Drops the ids of batches that rollbacks took out of the table with these `sources`. Whether there were any. For
    /// an expiry: the snapshots that it removes can be all that shows a rollback by another engine.
    pub fn drop_rolled_back(&mut self, sources: &Sources<'_>) -> bool {
        let before = self.0.len();
        self.0.retain(|_, committed| sources.in_history(committed.sequence_number));
        self.0.len() != before
    }

    /// The record as a file, oldest ids first.
    pub fn encode(&self) -> WriteResult<Vec<u8>> {
        let mut rows: Vec<(Committed, &str)> = self.0.iter().map(|(id, at)| (*at, id.as_str())).collect();
        rows.sort_unstable();
        let ids: StringArray = rows.iter().map(|(_, id)| Some(*id)).collect();
        let sequence: Int64Array = rows.iter().map(|(at, _)| at.sequence_number).collect();
        let at = TimestampMillisecondArray::from_iter_values(rows.iter().map(|(at, _)| at.timestamp_ms));
        let columns: Vec<ArrayRef> = vec![Arc::new(ids), Arc::new(sequence), Arc::new(at.with_timezone("UTC"))];
        let schema = Schema::new(vec![
            Field::new(BATCH_ID, DataType::Utf8, false),
            Field::new(SEQUENCE_NUMBER, DataType::Int64, false),
            Field::new(COMMITTED_AT, DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), false),
        ]);
        lvi::encode(&RecordBatch::try_new(Arc::new(schema), columns)?)
    }

    /// Reads a record's file.
    pub fn decode(file: Bytes) -> WriteResult<Self> {
        let mut out = HashMap::new();
        for batch in ParquetRecordBatchReaderBuilder::try_new(file)?.build()? {
            let batch = batch?;
            let sequence = column(&batch, SEQUENCE_NUMBER)?.as_primitive_opt::<Int64Type>().ok_or_else(corrupt)?;
            let at = column(&batch, COMMITTED_AT)?.as_primitive_opt::<TimestampMillisecondType>();
            let at = at.ok_or_else(corrupt)?;
            for (i, id) in ids(&batch)?.iter().enumerate() {
                let committed = Committed { sequence_number: sequence.value(i), timestamp_ms: at.value(i) };
                out.insert(id.ok_or_else(corrupt)?.to_string(), committed);
            }
        }
        Ok(Self(out))
    }
}

/// What an expiry does with a table's record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NextRecord {
    /// It stays as it is.
    Same,
    /// The table has none any more.
    Gone,
    /// This one takes its place.
    New {
        /// Where it is written.
        uri: String,
        /// The record.
        record: BatchIdRecord,
    },
}

impl NextRecord {
    /// For a table at `location`, whose `record` has the ids of an expiry added. The oldest beyond the
    /// `limits` go.
    pub fn new(mut record: BatchIdRecord, limits: Limits, location: &str, unique: impl Display) -> Self {
        record.trim(limits);
        if record.is_empty() { Self::Gone } else { Self::New { uri: batch_ids_uri(location, unique), record } }
    }

    /// The file it is in, if it is a new one.
    pub fn uri(&self) -> Option<&str> {
        match self {
            Self::New { uri, .. } => Some(uri),
            Self::Same | Self::Gone => None,
        }
    }

    /// Whether the file of the record before it isn't needed any more.
    pub fn replaces(&self) -> bool {
        *self != Self::Same
    }
}

/// The files of batch ids that a writer has read. They never change.
#[derive(Clone, Debug, Default)]
pub struct IdFiles {
    appends: HashMap<String, Arc<HashSet<String>>>,
    record: Option<(String, Arc<BatchIdRecord>)>,
}

impl IdFiles {
    /// The ids in each of the files `uris`. A missing one is `None`.
    pub(crate) async fn read<S: Store>(
        &mut self,
        host: &S,
        uris: &[&str],
    ) -> WriteResult<Vec<Option<Arc<HashSet<String>>>>> {
        // Created up front, not in the stream's closure, so that the commit's future is `Send` where the store's are.
        let read: Vec<_> = uris.iter().map(|uri| ids_in(host, uri, self.appends.get(*uri))).collect();
        let ids: Vec<_> = stream::iter(read).buffered(READS_AT_ONCE).try_collect().await?;
        let found =
            uris.iter().zip(&ids).filter_map(|(uri, ids)| Some(((*uri).to_string(), Arc::clone(ids.as_ref()?))));
        self.appends.extend(found);
        Ok(ids)
    }

    /// The record at `uri`, `None` if it isn't there.
    pub(crate) async fn read_record<S: Store>(
        &mut self,
        host: &S,
        uri: &str,
    ) -> WriteResult<Option<Arc<BatchIdRecord>>> {
        if self.record.as_ref().is_none_or(|(read, _)| read != uri) {
            let Some(file) = host.get(uri).await? else { return Ok(None) };
            self.wrote(uri, BatchIdRecord::decode(file.into())?);
        }
        Ok(self.record.as_ref().map(|(_, record)| Arc::clone(record)))
    }

    /// The writer wrote `record` to `uri`.
    pub(crate) fn wrote(&mut self, uri: &str, record: BatchIdRecord) {
        self.record = Some((uri.to_string(), Arc::new(record)));
    }

    /// Which of `batches` a table with these `sources` has.
    pub(crate) async fn known<S: Store>(
        &mut self,
        host: &S,
        sources: &Sources<'_>,
        batches: &[Wanted],
    ) -> WriteResult<Known> {
        if sources.suffice(batches) {
            return sources.known(batches, &[], None);
        }
        let files = self.read(host, &sources.files).await?;
        self.appends.retain(|uri, _| sources.files.contains(&uri.as_str()));
        let record = match sources.record {
            Some(uri) => self.read_record(host, uri).await?,
            None => None,
        };
        sources.known(batches, &files, record.as_deref())
    }
}

/// The ids in the file `uri`, unless they are `known`. `None` if the file isn't there.
async fn ids_in<S: Store>(
    host: &S,
    uri: &str,
    known: Option<&Arc<HashSet<String>>>,
) -> WriteResult<Option<Arc<HashSet<String>>>> {
    match known {
        Some(ids) => Ok(Some(Arc::clone(ids))),
        None => host.get(uri).await?.map(|file| decode(file.into()).map(Arc::new)).transpose(),
    }
}

/// The files of batch ids that a table names and somebody deleted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lost(Vec<String>);

impl Lost {
    /// Those that a table names in the `summaries` of its snapshots, all that it has, or in its `properties`, and that
    /// aren't `listed`. The listing has to be from after the table was loaded, as a commit writes its file first.
    pub fn of<'a>(
        summaries: impl IntoIterator<Item = &'a HashMap<String, String>>,
        properties: &HashMap<String, String>,
        listed: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        let listed: HashSet<&str> = listed.into_iter().filter_map(|uri| uri.rsplit('/').next()).collect();
        let mut lost = named_files(summaries, properties);
        lost.retain(|uri| uri.rsplit('/').next().is_some_and(|name| !listed.contains(name)));
        Self(lost.into_iter().collect())
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Where they were.
    pub fn files(&self) -> &[String] {
        &self.0
    }

    /// Splits them: those that a newer version of the table with these `summaries` and `properties` still names, and
    /// the others, which an expiry has taken out of use since.
    pub fn split<'a>(
        self,
        summaries: impl IntoIterator<Item = &'a HashMap<String, String>>,
        properties: &HashMap<String, String>,
    ) -> (Vec<String>, Vec<String>) {
        let named = named_files(summaries, properties);
        self.0.into_iter().partition(|uri| named.contains(uri))
    }

    /// What is written in place of each: a file without ids. The table then counts the batches that were in it as new.
    /// A process that had read the file before still knows them, and is right: the table had them, and whether it still
    /// does is decided by its history, not by the file.
    pub fn replacement() -> WriteResult<Vec<u8>> {
        BatchIdRecord::default().encode()
    }
}

/// The files of batch ids that a table names in the `summaries` of its snapshots and in its `properties`.
fn named_files<'a>(
    summaries: impl IntoIterator<Item = &'a HashMap<String, String>>,
    properties: &HashMap<String, String>,
) -> HashSet<String> {
    let of_appends = summaries.into_iter().filter_map(|summary| summary.get(summary::BATCH_IDS));
    of_appends.chain(properties.get(property::BATCH_ID_RECORD)).cloned().collect()
}

/// The ids of one append, as a file.
pub fn encode<'a>(ids: impl IntoIterator<Item = &'a str>) -> WriteResult<Vec<u8>> {
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values(ids));
    let schema = Schema::new(vec![Field::new(BATCH_ID, DataType::Utf8, false)]);
    lvi::encode(&RecordBatch::try_new(Arc::new(schema), vec![ids])?)
}

/// The ids of a commit of several appends, as a file, each with the places of its rows' data files among those that the
/// commit added. `None` if its append had other batches, too: nobody can tell which rows are whose.
pub fn encode_with_files<'a>(ids: impl IntoIterator<Item = (&'a str, Option<Range<usize>>)>) -> WriteResult<Vec<u8>> {
    let (ids, files): (Vec<_>, Vec<_>) = ids.into_iter().unzip();
    let number = |of: fn(&Range<usize>) -> usize| -> ArrayRef {
        let numbers = files.iter().map(|files| i64::try_from(of(files.as_ref()?)).ok());
        Arc::new(numbers.collect::<Int64Array>())
    };
    let columns: Vec<ArrayRef> =
        vec![Arc::new(StringArray::from_iter_values(ids)), number(|files| files.start), number(ExactSizeIterator::len)];
    let schema = Schema::new(vec![
        Field::new(BATCH_ID, DataType::Utf8, false),
        Field::new(FIRST_FILE, DataType::Int64, true),
        Field::new(FILES, DataType::Int64, true),
    ]);
    lvi::encode(&RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// Reads the file of one commit's ids.
pub fn decode(file: Bytes) -> WriteResult<HashSet<String>> {
    let mut out = HashSet::new();
    for batch in ParquetRecordBatchReaderBuilder::try_new(file)?.build()? {
        for id in ids(&batch?)? {
            out.insert(id.ok_or_else(corrupt)?.to_string());
        }
    }
    Ok(out)
}

/// The places of the data files of the batch `id` among those that its commit added, from the file with the commit's
/// ids. `None` if the file doesn't say.
pub fn files_of(file: Bytes, id: &str) -> WriteResult<Option<Range<usize>>> {
    for batch in ParquetRecordBatchReaderBuilder::try_new(file)?.build()? {
        let batch = batch?;
        let Some(row) = ids(&batch)?.iter().position(|known| known == Some(id)) else { continue };
        let number = |name: &str| {
            let numbers = batch.column_by_name(name)?.as_primitive_opt::<Int64Type>()?;
            usize::try_from(numbers.is_valid(row).then(|| numbers.value(row))?).ok()
        };
        return Ok(number(FIRST_FILE).zip(number(FILES)).map(|(first, files)| first..first.saturating_add(files)));
    }
    Ok(None)
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> WriteResult<&'a ArrayRef> {
    batch.column_by_name(name).ok_or_else(corrupt)
}

fn ids(batch: &RecordBatch) -> WriteResult<&StringArray> {
    column(batch, BATCH_ID)?.as_string_opt().ok_or_else(corrupt)
}

fn corrupt() -> WriteError {
    ArrowError::ParquetError("not a file of batch ids".into()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(sequence_number: i64) -> Committed {
        Committed { sequence_number, timestamp_ms: sequence_number * 1000 }
    }

    /// `per` ids in each of the snapshots `1..=snapshots`.
    fn record(snapshots: i64, per: usize) -> BatchIdRecord {
        let mut out = BatchIdRecord::default();
        for s in 1..=snapshots {
            let ids = Arc::new((0..per).map(|i| format!("{s}-{i}")).collect());
            out.add(&Leaving { inline: vec![], files: vec![("", at(s))] }, &[ids]);
        }
        out
    }

    fn owned<const N: usize>(ids: [&str; N]) -> [String; N] {
        ids.map(str::to_string)
    }

    fn wanted(ids: &[&str]) -> Vec<Wanted> {
        ids.iter().map(|id| Wanted { id: (*id).into(), is_next: false }).collect()
    }

    const NO_LIMITS: Limits = Limits { ids: usize::MAX, bytes: usize::MAX, since_ms: i64::MIN };

    /// The snapshots with the numbers `history`, newest first, each committed on the one with the number below it.
    fn commits(history: &[i64]) -> impl Iterator<Item = Commit> {
        history.iter().map(|&n| Commit { id: n, parent: (n > 1).then_some(n - 1), sequence: n })
    }

    fn map(kv: &[(&str, &str)]) -> HashMap<String, String> {
        kv.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    /// What an append with `ids` is to a table that has the ids that begin with "old": a duplicate or not, or else the
    /// batches that it has.
    fn is_duplicate<const N: usize>(ids: [&str; N]) -> Result<bool, Vec<String>> {
        Known::of(&wanted(&ids), |id| id.starts_with("old")).is_duplicate().map_err(|e| match e {
            WriteError::BatchesKnown(ids) => ids,
            e => panic!("{e}"),
        })
    }

    #[test]
    fn an_append_is_new_known_or_in_between() {
        assert_eq!(is_duplicate([]), Ok(false));
        assert_eq!(is_duplicate(["a", "b"]), Ok(false));
        assert_eq!(is_duplicate(["old1", "old2"]), Ok(true));
        assert_eq!(is_duplicate(["old1", "a", "old2"]), Err(owned(["old1", "old2"]).into()));
    }

    /// The batch `id`, number `number` of the input `of`.
    fn numbered(id: &str, of: &str, number: u64) -> BatchId {
        BatchId { id: id.into(), number: Some(BatchNumber { of: of.into(), number }) }
    }

    /// The number tells it, whatever the id. Batches without a known number are looked for by their ids.
    #[test]
    fn a_number_that_was_reached_is_known() {
        let state = || IngestState::in_summary(&map(&[("timelake.ingest.batch-number.a", "7")]));
        let known = |batches: &[BatchId]| {
            let (known, others) = Known::by_number(batches, state);
            let ids = others.iter().map(|batch| (batch.id.clone(), batch.is_next)).collect::<Vec<_>>();
            (known.ids.clone(), ids, known.and(Known::of(&others, |id| id.starts_with("old"))).is_duplicate().ok())
        };
        let ids = |ids: &[&str]| ids.iter().map(ToString::to_string).collect::<Vec<_>>();
        // Each with whether its number says that it is new. That of the first batch of an input doesn't.
        let looked_for = |ids: &[(&str, bool)]| ids.iter().map(|(id, is_next)| ((*id).into(), *is_next)).collect();
        for (batches, reached, others, duplicate) in [
            (vec![numbered("x", "a", 7), numbered("y", "a", 1)], ids(&["x", "y"]), vec![], Some(true)),
            (
                vec![numbered("x", "a", 8), numbered("y", "b", 1)],
                vec![],
                looked_for(&[("x", true), ("y", false)]),
                Some(false),
            ),
            (
                vec![numbered("old", "a", 8), "old2".into()],
                vec![],
                looked_for(&[("old", true), ("old2", false)]),
                Some(true),
            ),
            (vec![numbered("x", "a", 7), "old".into()], ids(&["x"]), looked_for(&[("old", false)]), Some(true)),
            (vec![numbered("x", "a", 7), numbered("y", "a", 8)], ids(&["x"]), looked_for(&[("y", true)]), None),
            (vec![], vec![], vec![], Some(false)),
        ] {
            assert_eq!(known(&batches), (reached, others, duplicate), "{batches:?}");
        }
        let (_, others) = Known::by_number(&["x".into()], || panic!("nothing has a number"));
        assert_eq!(others, wanted(&["x"]));
    }

    #[test]
    fn a_snapshot_names_its_batches() {
        let named = |batches: &[BatchId]| Named::new(batches, "s3://b/t", "u").unwrap();
        assert_eq!(named(&[]), Named { properties: vec![], file: None });
        let one = named(&distinct(["a".into(), "a".into()]));
        assert_eq!(one, Named { properties: vec![(summary::BATCH_ID.into(), "a".into())], file: None });
        let batches = distinct([numbered("b", "x", 9), "a".into(), "b".into(), numbered("c", "x", 8)]);
        assert_eq!(batches.iter().map(|batch| batch.id.as_str()).collect::<Vec<_>>(), ["b", "a", "c"]);
        let several = named(&batches);
        let (uri, bytes) = several.file.unwrap();
        assert_eq!(uri, "s3://b/t/metadata/batch-ids-u.parquet");
        let last = ("timelake.ingest.batch-number.x".into(), "9".into());
        assert_eq!(several.properties, [last, (summary::BATCH_IDS.into(), uri)]);
        assert_eq!(decode(bytes.into()).unwrap(), owned(["a", "b", "c"]).into());
    }

    #[test]
    fn ids_are_looked_up_in_summaries_files_and_the_record() {
        let summaries = [map(&[(summary::BATCH_IDS, "f2")]), map(&[]), map(&[(summary::BATCH_ID, "one")])];
        let (properties, none) = (map(&[(property::BATCH_ID_RECORD, "r")]), RolledBack::default());
        let sources = Sources::of(commits(&[4, 3, 2]).zip(&summaries), &properties, &none);
        assert_eq!((&sources.inline, &sources.files, sources.record), (&["one"].into(), &vec!["f2"], Some("r")));

        let (file, record) = (Arc::new(HashSet::from(owned(["two", "three"]))), record(1, 1));
        let known = |ids: &[&str]| sources.known(&wanted(ids), &[Some(Arc::clone(&file))], Some(&record)).unwrap();
        let found = |ids: &[&str], all| Known { ids: ids.iter().map(|id| (*id).into()).collect(), all };
        assert_eq!(known(&["one", "two"]), found(&["one", "two"], true));
        assert_eq!(known(&["one", "two", "1-0"]), found(&["one", "two", "1-0"], true));
        assert_eq!(known(&["four", "three"]), found(&["three"], false));
        assert_eq!(known(&["four", "1-1"]), found(&[], false));
        assert!(sources.suffice(&wanted(&["one"])) && !sources.suffice(&wanted(&["one", "two"])));
        let no_files = HashMap::new();
        assert!(Sources::of(commits(&[2]).zip(&summaries[2..]), &no_files, &none).suffice(&wanted(&["one", "two"])));
    }

    /// Without one of the files, a batch that isn't in the others may be in that one, unless its number says no.
    #[test]
    fn a_missing_file_is_an_error_if_it_could_have_a_batch() {
        let summaries = [map(&[(summary::BATCH_IDS, "f")]), map(&[(summary::BATCH_ID, "one")])];
        let (properties, none) = (map(&[(property::BATCH_ID_RECORD, "r")]), RolledBack::default());
        let sources = Sources::of(commits(&[3, 2]).zip(&summaries), &properties, &none);
        let (file, record) = (Some(Arc::new(HashSet::from(owned(["two"])))), record(1, 1));
        let known = |batches: &[Wanted], file: &Option<_>, record: Option<&_>| {
            let known = sources.known(batches, std::slice::from_ref(file), record).map(|known| known.ids);
            known.map_err(|e| if let WriteError::BatchIdsLost(uri) = e { uri } else { panic!("{e}") })
        };
        for (ids, no_file, no_record) in [
            (&["one"][..], Ok(&["one"][..]), Ok(&["one"][..])),
            (&["one", "two"], Err("f"), Ok(&["one", "two"])),
            (&["one", "1-0"], Ok(&["one", "1-0"]), Err("r")),
            (&["new"], Err("f"), Err("r")),
        ] {
            let expected = |known: Result<&[&str], &str>| match known {
                Ok(ids) => Ok(ids.iter().map(ToString::to_string).collect()),
                Err(uri) => Err(uri.to_string()),
            };
            assert_eq!(known(&wanted(ids), &None, Some(&record)), expected(no_file), "{ids:?}");
            assert_eq!(known(&wanted(ids), &file, None), expected(no_record), "{ids:?}");
        }
        let next = |id: &str| Wanted { id: id.into(), is_next: true };
        assert_eq!(known(&[next("new"), next("two")], &None, None), Ok(vec![]));
        assert_eq!(known(&[next("new"), next("two")], &file, None), Ok(owned(["two"]).into()));
        assert_eq!(known(&[next("new"), wanted(&["x"]).remove(0)], &None, None), Err("f".into()));
    }

    /// The files that somebody deleted: of any snapshot, and the record. Meanwhile, an expiry can have taken some of them
    /// out of use.
    #[test]
    fn lost_files_are_those_that_the_table_still_names() {
        let summaries = ["a", "b", "c"].map(|name| map(&[(summary::BATCH_IDS, &format!("s3://b/t/metadata/{name}"))]));
        let properties = map(&[(property::BATCH_ID_RECORD, "s3://b/t/metadata/r")]);
        let uris =
            |names: &[&str]| names.iter().map(|name| format!("s3://b/t/metadata/{name}")).collect::<HashSet<_>>();
        let lost = |listed: &[&str]| Lost::of(&summaries, &properties, listed.iter().copied());
        assert_eq!(HashSet::from_iter(lost(&[]).0), uris(&["a", "b", "c", "r"]));
        assert!(lost(&["a", "b", "c", "r", "x"]).is_empty());
        let (still, unused) = lost(&["s3://b/t/metadata/a"]).split(&summaries[2..], &properties);
        assert_eq!((HashSet::from_iter(still), HashSet::from_iter(unused)), (uris(&["c", "r"]), uris(&["b"])));
        assert!(Lost::of(&[map(&[(summary::BATCH_ID, "x")])], &HashMap::new(), []).is_empty());
        // The file that takes their place is good for both kinds.
        let empty = || Bytes::from(Lost::replacement().unwrap());
        assert!(decode(empty()).unwrap().is_empty() && BatchIdRecord::decode(empty()).unwrap().is_empty());
    }

    /// The history ends at the first snapshot that goes, so the ids of all before it move to the record.
    #[test]
    fn ids_leave_with_their_snapshots() {
        let summaries = [
            map(&[(summary::BATCH_ID, "four")]),
            map(&[(summary::BATCH_IDS, "f3")]),
            map(&[]),
            map(&[(summary::BATCH_ID, "one")]),
        ];
        let leaving = |first: i64| {
            Leaving::of(summaries.iter().zip([4, 3, 2, 1]).map(|(summary, id)| (id, at(id), summary)), |id| id == first)
        };
        assert_eq!(leaving(3), Leaving { inline: vec![("one", at(1))], files: vec![("f3", at(3))] });
        assert_eq!(leaving(2), Leaving { inline: vec![("one", at(1))], files: vec![] });
        assert!(leaving(5).is_empty());
    }

    #[test]
    fn files_round_trip() {
        let ids = ["b", "a", "ü"];
        assert_eq!(decode(encode(ids).unwrap().into()).unwrap(), ids.map(str::to_string).into());
        // Of a commit of several appends. Who doesn't know the other columns reads the ids all the same.
        let files = [Some(0..1), None, Some(3..5)];
        let several = || Bytes::from(encode_with_files(ids.into_iter().zip(files.clone())).unwrap());
        assert_eq!(decode(several()).unwrap(), decode(encode(ids).unwrap().into()).unwrap());
        for (id, files) in ids.into_iter().zip(files.clone()) {
            assert_eq!(files_of(several(), id).unwrap(), files);
            assert_eq!(files_of(encode(ids).unwrap().into(), id).unwrap(), None);
        }
        assert_eq!(files_of(several(), "another").unwrap(), None);
        for record in [record(3, 2), BatchIdRecord::default()] {
            assert_eq!(BatchIdRecord::decode(record.encode().unwrap().into()).unwrap(), record);
        }
        assert!(decode(Bytes::from_static(b"?")).is_err());
        assert!(BatchIdRecord::decode(encode(ids).unwrap().into()).is_err(), "no times");
    }

    /// The oldest go first, whichever limit is reached.
    #[test]
    fn a_record_is_bounded() {
        let trimmed = |limits| {
            let mut r = record(5, 2);
            r.trim(limits);
            (1..=5).map(|s| (0..2).filter(|i| r.0.contains_key(&format!("{s}-{i}"))).count()).collect::<Vec<_>>()
        };
        assert_eq!(trimmed(NO_LIMITS), [2; 5]);
        assert_eq!(trimmed(Limits { ids: 4, ..NO_LIMITS }), [0, 0, 0, 2, 2]);
        assert_eq!(trimmed(Limits { ids: 0, ..NO_LIMITS }), [0; 5]);
        assert_eq!(trimmed(Limits { bytes: 3 * 6, ..NO_LIMITS }), [0, 0, 2, 2, 2]);
        assert_eq!(trimmed(Limits { since_ms: 4000, ..NO_LIMITS }), [0, 0, 0, 2, 2]);
    }

    /// Hundreds of ids an append, for a long time: the record stays small enough to load.
    #[test]
    fn a_full_record_is_a_small_file() {
        let mut r = BatchIdRecord::default();
        for s in 0..500 {
            let ids = (0..300_u64).map(|i| {
                format!("018f3c2e-7b1a-7{s:03x}-8{i:03x}-{:012x}", i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 16)
            });
            r.add(&Leaving { inline: vec![], files: vec![("", at(s))] }, &[Arc::new(ids.collect())]);
        }
        r.trim(Limits { ids: 100_000, bytes: MAX_ID_BYTES, since_ms: 0 });
        assert_eq!(r.0.len(), 100_000);
        let file = r.encode().unwrap();
        assert!(file.len() < 2 << 20, "{} bytes", file.len());
        assert_eq!(BatchIdRecord::decode(file.into()).unwrap(), r);
    }

    /// An id of the record counts if its snapshot is in the history, or was until it expired.
    #[test]
    fn a_rollback_takes_batches_out_of_the_record() {
        let (empty, properties) = (HashMap::new(), HashMap::new());
        let has = |history: &[i64], rolled_back: &str| {
            let rolled_back = if rolled_back.is_empty() { RolledBack::default() } else { rolled_back.parse().unwrap() };
            let history = commits(history).map(|commit| (commit, &empty));
            let sources = Sources::of(history, &properties, &rolled_back);
            let mut r = record(6, 1);
            let has: Vec<i64> = (1..=6).filter(|s| r.has(&format!("{s}-0"), &sources)).collect();
            // Those stay when an expiry drops the others.
            assert_eq!(r.drop_rolled_back(&sources), has.len() < 6);
            assert!(r.len() == has.len() && has.iter().all(|s| r.has(&format!("{s}-0"), &sources)));
            has
        };
        assert_eq!(has(&[8, 7], ""), [1, 2, 3, 4, 5, 6]);
        // Back to 3, and a commit since: nothing but the history says so.
        assert_eq!(has(&[3], ""), [1, 2, 3]);
        assert_eq!(has(&[8, 3], ""), [1, 2, 3]);
        // The record of rollbacks does once 3 has expired, too.
        assert_eq!(has(&[8], "4-7"), [1, 2, 3]);
        assert_eq!(has(&[], ""), [0; 0], "a table without a snapshot");
    }
}
