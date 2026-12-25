//! Which client batches a table has committed (spec 2), so that one sent again is written once.
//!
//! - An append with one id has it in its snapshot's summary (`timelake.batch-id`). One with several
//!   puts them in a file of their own beside the metadata, which the summary names
//!   (`timelake.batch-ids`): readers never load it.
//! - Expiry removes snapshots. Before it does, it adds their ids to the table's [`BatchIdRecord`], a
//!   file that a table property names (`timelake.batch-id-record`), so an id is known for longer than
//!   its snapshot is kept. The record is bounded by [`Limits`]: the oldest ids go first.
//! - A batch can have a number, too. The table keeps the last one of each input, without a limit, as part of the
//!   ingestion's state ([`crate::ingest_state`]).
//!
//! Both files are Parquet, so `DuckDB` can say whether a batch is in a table.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMillisecondType};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::contract::duration_millis;
use crate::error::{WriteError, WriteResult};
use crate::ingest_state::{IngestState, batch_number_key};
use crate::layout::batch_ids_uri;
use crate::store::Store;
use crate::{Contract, lvi, property, summary};

/// Column names of both files; a file of one append has the first alone.
const BATCH_ID: &str = "batch_id";
const SEQUENCE_NUMBER: &str = "sequence_number";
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

/// Which of an append's batches a table has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Known {
    /// Those that it has.
    ids: Vec<String>,
    /// Whether these are all.
    all: bool,
}

impl Known {
    /// Of `batches`, those whose number the `state` has reached, and the ids of the others, to look for.
    pub fn by_number(batches: &[BatchId], state: impl FnOnce() -> IngestState) -> (Self, Vec<String>) {
        if batches.iter().all(|batch| batch.number.is_none()) {
            return (Self::of(&[], |_| false), batches.iter().map(|batch| batch.id.clone()).collect());
        }
        let state = state();
        let reached = |BatchNumber { of, number }: &BatchNumber| state.batch_number(of).is_some_and(|n| n >= *number);
        let (known, others): (Vec<_>, Vec<_>) =
            batches.iter().partition(|batch| batch.number.as_ref().is_some_and(reached));
        let ids = |batches: Vec<&BatchId>| batches.into_iter().map(|batch| batch.id.clone()).collect();
        (Self { ids: ids(known), all: true }, ids(others))
    }

    /// What is known of both appends, as one.
    #[must_use]
    pub fn and(mut self, other: Self) -> Self {
        self.ids.extend(other.ids);
        Self { ids: self.ids, all: self.all && other.all }
    }

    /// Of `ids`, those that the table `has`.
    fn of(ids: &[String], has: impl Fn(&str) -> bool) -> Self {
        let known: Vec<String> = ids.iter().filter(|id| has(id)).cloned().collect();
        Self { all: known.len() == ids.len(), ids: known }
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
}

/// Where the ids a table has committed are.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sources<'a> {
    /// Those in the snapshots' summaries.
    pub inline: HashSet<&'a str>,
    /// The files of the snapshots whose appends had several, newest first.
    pub files: Vec<&'a str>,
    /// The table's [`BatchIdRecord`].
    pub record: Option<&'a str>,
}

impl<'a> Sources<'a> {
    /// The sources of a table with these `properties`, given the summaries of its current snapshot and
    /// that one's ancestors, newest first. Not those of snapshots a rollback left behind: their
    /// batches aren't in the table.
    pub fn of(
        summaries: impl IntoIterator<Item = &'a HashMap<String, String>>,
        properties: &'a HashMap<String, String>,
    ) -> Self {
        let record = properties.get(property::BATCH_ID_RECORD).map(String::as_str);
        let mut out = Self { record, ..Self::default() };
        for summary in summaries {
            out.inline.extend(summary.get(summary::BATCH_ID).map(String::as_str));
            out.files.extend(summary.get(summary::BATCH_IDS).map(String::as_str));
        }
        out
    }

    /// Whether the summaries say all there is to say about `ids`, so that no file has to be read.
    pub fn suffice(&self, ids: &[String]) -> bool {
        (self.files.is_empty() && self.record.is_none()) || ids.iter().all(|id| self.inline.contains(id.as_str()))
    }

    /// Which of `ids` the table has, given what the `files` and the `record` say.
    pub fn known(&self, ids: &[String], files: &[Arc<HashSet<String>>], record: Option<&BatchIdRecord>) -> Known {
        let in_file = |id: &str| files.iter().any(|file| file.contains(id));
        let recorded = |id: &str| record.is_some_and(|record| record.contains(id));
        Known::of(ids, |id| self.inline.contains(id) || in_file(id) || recorded(id))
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
    /// No limits, for a record that only loses ids.
    pub const NONE: Self = Self { ids: usize::MAX, bytes: usize::MAX, since_ms: i64::MIN };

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
    /// Whether the record has batch `id`.
    pub fn contains(&self, id: &str) -> bool {
        self.0.contains_key(id)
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

    /// Drops the ids of snapshots after `sequence_number`, for a rollback to that one: their rows
    /// leave the table, and may be sent again. Whether there were any.
    pub fn roll_back(&mut self, sequence_number: i64) -> bool {
        let before = self.0.len();
        self.0.retain(|_, committed| committed.sequence_number <= sequence_number);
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

    /// Which of `ids` a table with these `sources` has. A missing file is an error: the table went on without it.
    pub(crate) async fn known<S: Store>(
        &mut self,
        host: &S,
        sources: &Sources<'_>,
        ids: &[String],
    ) -> WriteResult<Known> {
        if sources.suffice(ids) {
            return Ok(sources.known(ids, &[], None));
        }
        let files = self.read(host, &sources.files).await?;
        let there = sources.files.iter().zip(files).map(|(uri, ids)| ids.ok_or_else(|| missing(uri)));
        let files: Vec<_> = there.collect::<WriteResult<_>>()?;
        self.appends.retain(|uri, _| sources.files.contains(&uri.as_str()));
        let record = match sources.record {
            Some(uri) => Some(self.read_record(host, uri).await?.ok_or_else(|| missing(uri))?),
            None => None,
        };
        Ok(sources.known(ids, &files, record.as_deref()))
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

fn missing(uri: &str) -> WriteError {
    WriteError::NotFound(format!("{uri}, batch ids of the table"))
}

/// The ids of one append, as a file.
pub fn encode<'a>(ids: impl IntoIterator<Item = &'a str>) -> WriteResult<Vec<u8>> {
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values(ids));
    let schema = Schema::new(vec![Field::new(BATCH_ID, DataType::Utf8, false)]);
    lvi::encode(&RecordBatch::try_new(Arc::new(schema), vec![ids])?)
}

/// Reads the file of one append's ids.
pub fn decode(file: Bytes) -> WriteResult<HashSet<String>> {
    let mut out = HashSet::new();
    for batch in ParquetRecordBatchReaderBuilder::try_new(file)?.build()? {
        for id in ids(&batch?)? {
            out.insert(id.ok_or_else(corrupt)?.to_string());
        }
    }
    Ok(out)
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

    fn map(kv: &[(&str, &str)]) -> HashMap<String, String> {
        kv.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
    }

    /// What an append with `ids` is to a table that has the ids that begin with "old": a duplicate or not, or else the
    /// batches that it has.
    fn is_duplicate<const N: usize>(ids: [&str; N]) -> Result<bool, Vec<String>> {
        Known::of(&owned(ids), |id| id.starts_with("old")).is_duplicate().map_err(|e| match e {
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
            let (known, ids) = Known::by_number(batches, state);
            (known.ids.clone(), ids.clone(), known.and(Known::of(&ids, |id| id.starts_with("old"))).is_duplicate().ok())
        };
        let ids = |ids: &[&str]| ids.iter().map(ToString::to_string).collect::<Vec<_>>();
        for (batches, reached, others, duplicate) in [
            (vec![numbered("x", "a", 7), numbered("y", "a", 1)], ids(&["x", "y"]), vec![], Some(true)),
            (vec![numbered("x", "a", 8), numbered("y", "b", 1)], vec![], ids(&["x", "y"]), Some(false)),
            (vec![numbered("old", "a", 8), "old2".into()], vec![], ids(&["old", "old2"]), Some(true)),
            (vec![numbered("x", "a", 7), "old".into()], ids(&["x"]), ids(&["old"]), Some(true)),
            (vec![numbered("x", "a", 7), numbered("y", "a", 8)], ids(&["x"]), ids(&["y"]), None),
            (vec![], vec![], vec![], Some(false)),
        ] {
            assert_eq!(known(&batches), (reached, others, duplicate), "{batches:?}");
        }
        let (_, ids) = Known::by_number(&["x".into()], || panic!("nothing has a number"));
        assert_eq!(ids, ["x"]);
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
        let properties = map(&[(property::BATCH_ID_RECORD, "r")]);
        let sources = Sources::of(&summaries, &properties);
        assert_eq!(sources, Sources { inline: HashSet::from(["one"]), files: vec!["f2"], record: Some("r") });
        assert_eq!(Sources::of(&[], &HashMap::new()), Sources::default());

        let (file, record) = (Arc::new(HashSet::from(owned(["two", "three"]))), record(1, 1));
        let known = |ids: &[String]| sources.known(ids, std::slice::from_ref(&file), Some(&record));
        let found = |ids: &[&str], all| Known { ids: ids.iter().map(|id| (*id).into()).collect(), all };
        assert_eq!(known(&owned(["one", "two"])), found(&["one", "two"], true));
        assert_eq!(known(&owned(["one", "two", "1-0"])), found(&["one", "two", "1-0"], true));
        assert_eq!(known(&owned(["four", "three"])), found(&["three"], false));
        assert_eq!(known(&owned(["four", "1-1"])), found(&[], false));
        assert!(sources.suffice(&owned(["one"])) && !sources.suffice(&owned(["one", "two"])));
        let no_files = HashMap::new();
        assert!(Sources::of(&summaries[2..], &no_files).suffice(&owned(["one", "two"])));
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
            (1..=5).map(|s| (0..2).filter(|i| r.contains(&format!("{s}-{i}"))).count()).collect::<Vec<_>>()
        };
        assert_eq!(trimmed(Limits::NONE), [2; 5]);
        assert_eq!(trimmed(Limits { ids: 4, ..Limits::NONE }), [0, 0, 0, 2, 2]);
        assert_eq!(trimmed(Limits { ids: 0, ..Limits::NONE }), [0; 5]);
        assert_eq!(trimmed(Limits { bytes: 3 * 6, ..Limits::NONE }), [0, 0, 2, 2, 2]);
        assert_eq!(trimmed(Limits { since_ms: 4000, ..Limits::NONE }), [0, 0, 0, 2, 2]);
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

    #[test]
    fn a_rollback_forgets_later_batches() {
        let mut r = record(3, 1);
        assert!(!r.roll_back(3));
        assert!(r.roll_back(1));
        assert!(r.contains("1-0") && !r.contains("2-0") && !r.contains("3-0"));
    }
}
