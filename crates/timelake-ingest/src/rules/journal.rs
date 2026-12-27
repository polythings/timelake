//! What the rules remember, together with the events they found last. Both are stored as one, in
//! numbered files for each part of a source, in the output table's folder. Only after that do the
//! events go to their table:
//!
//! ```text
//! state with its events → events table
//! ```
//!
//! So a process whose state is refused has told nobody what it found. One that ends between the two
//! leaves events that only the state has. The next state doesn't have them, so whoever reads a state
//! writes its events first. Events that are in their table already write nothing.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use timelake::Table;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::error::ArrowError;
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::ipc::writer::StreamWriter;
use timelake_format::layout::ingest_dir;
use tokio::sync::OwnedMutexGuard;

use super::events::batch_id;
use super::state::{State, Whole};
use crate::destination::AppendError;
use crate::numbered::{Numbered, Version, number};
use crate::stats::{Counters, add};

const EXTENSION: &str = "parquet";

/// The folder in that of a part for the rows that rules have to look at again, and how its files end.
const ROWS: &str = "rows";
const ROWS_EXTENSION: &str = ".arrows";

/// Where the events go.
#[async_trait]
pub(crate) trait EventLog: std::fmt::Debug + Send + Sync {
    /// Appends `rows` as one commit. The same `id` again writes nothing, and returns `false`.
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError>;
}

/// For whoever only reads.
#[derive(Debug)]
struct NoLog;

#[async_trait]
impl EventLog for NoLog {
    async fn append(&self, _: &str, _: &[RecordBatch]) -> Result<bool, AppendError> {
        Ok(false)
    }
}

/// The state of one part, and the file it was read from or written to.
#[derive(Debug, Default)]
pub(super) struct Known {
    pub state: State,
    version: Version,
    /// The events stored with it, unless they are known to be in their table.
    events: Vec<RecordBatch>,
}

impl Known {
    /// The number of the state's file, or 0 if there is none.
    pub(super) fn number(&self) -> u64 {
        self.version.number()
    }
}

/// A file with rows that a rule has to look at again.
#[derive(Debug)]
pub(super) struct RowsFile {
    pub part: String,
    pub name: String,
    pub written: DateTime<Utc>,
}

/// The states of a pipeline's rules for a table, and the way of their events into the log.
#[derive(Debug)]
pub(super) struct Journal {
    objects: Arc<dyn ObjectStore>,
    folder: Path,
    /// The table's id.
    table: String,
    log: Arc<dyn EventLog>,
    counters: Arc<Counters>,
    /// What this process has read or written last, by part. It counts only as long as it is the newest.
    known: Mutex<HashMap<String, Known>>,
    /// The state of each part whose events this process has written to their table last. If the state itself is
    /// forgotten, as after an error, it is read again, and these events aren't written once more: nobody knows whether
    /// their table is still the same one.
    told: Mutex<HashMap<String, Version>>,
    /// See [`Self::hold`].
    held: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl Journal {
    /// The states in `<folder>/<part>/v<number>.parquet`, for the table with the id `table`.
    pub(super) fn new(
        objects: Arc<dyn ObjectStore>,
        folder: Path,
        table: String,
        log: Arc<dyn EventLog>,
        counters: Arc<Counters>,
    ) -> Self {
        Self {
            objects,
            folder,
            table,
            log,
            counters,
            known: Mutex::default(),
            told: Mutex::default(),
            held: Mutex::default(),
        }
    }

    /// The states of `pipeline` for `table`, in `<table>/ingest/<pipeline>/rules/<table id>`. With the id, a
    /// process that still runs for a table that was dropped and created again leaves the new one's alone.
    pub(super) fn of(
        table: &Table,
        pipeline: &str,
        log: Arc<dyn EventLog>,
        counters: Arc<Counters>,
    ) -> timelake::Result<Self> {
        let storage = table.lake().storage();
        let id = table.metadata().uuid().to_string();
        let folder = storage.path(&ingest_dir(table.location(), pipeline, "rules", &id))?;
        Ok(Self::new(storage.object_store(), folder, id, log, counters))
    }

    /// Whether this is the journal for `table`, and not for one that had its name before.
    pub(super) fn is_for(&self, table: &Table) -> bool {
        self.table == table.metadata().uuid().to_string()
    }

    /// What the states of all parts have that isn't about a series, without doing anything with their events.
    pub(super) async fn wholes(table: &Table, pipeline: &str) -> Result<Vec<Whole>, AppendError> {
        let journal = Self::of(table, pipeline, Arc::new(NoLog), Arc::default())?;
        let mut wholes = vec![];
        for part in journal.parts().await?.into_keys() {
            wholes.push(journal.newest(&part).await?.state.whole);
        }
        Ok(wholes)
    }

    fn files(&self, part: &str) -> Numbered {
        Numbered::new(self.objects.clone(), self.folder.clone().join(part), EXTENSION)
    }

    /// Whoever works on the state of `part` holds it, from [`Self::read`] until it is kept or written, and others of this
    /// process wait. Without that, they would find nothing in the memory meanwhile. They would read the file again, and
    /// append its events once more, though these are in their table already.
    pub(super) async fn hold(&self, part: &str) -> OwnedMutexGuard<()> {
        let one = {
            let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
            held.retain(|_, one| Arc::strong_count(one) > 1);
            held.entry(part.into()).or_default().clone()
        };
        one.lock_owned().await
    }

    /// The newest state of `part`, whoever stored it. Its events are in their table then.
    pub(super) async fn read(&self, part: &str) -> Result<Known, AppendError> {
        let mut known = self.newest(part).await?;
        if self.told().get(part).is_some_and(|told| told.is(&known.version)) {
            known.events.clear();
        }
        if !known.events.is_empty() {
            let rows = known.events.iter().map(RecordBatch::num_rows).sum();
            let id = batch_id(&known.events).map_err(timelake::Error::from)?;
            if self.log.append(&id, &known.events).await? {
                add(&self.counters.events, rows);
            }
            self.told().insert(part.into(), known.version.clone());
            known.events.clear();
        }
        Ok(known)
    }

    /// The parts that have a state, and the number of the newest one.
    pub(super) async fn parts(&self) -> Result<BTreeMap<String, u64>, AppendError> {
        Ok(self.list().await?.0)
    }

    /// [The parts](Self::parts), and all files with rows ([`Self::put_rows`]).
    pub(super) async fn list(&self) -> Result<(BTreeMap<String, u64>, Vec<RowsFile>), AppendError> {
        let (mut parts, mut rows) = (BTreeMap::new(), vec![]);
        let mut files = self.objects.list(Some(&self.folder));
        while let Some(file) = files.try_next().await.map_err(timelake::Error::from)? {
            let path = file.location.prefix_match(&self.folder).map(Iterator::collect::<Vec<_>>);
            let (part, name) = match path.as_deref() {
                Some([part, name]) => (part, name),
                Some([part, folder, name]) if folder.as_ref() == ROWS => {
                    if let Some(name) = name.as_ref().strip_suffix(ROWS_EXTENSION) {
                        let (part, name) = (part.as_ref().to_string(), name.to_string());
                        rows.push(RowsFile { part, name, written: file.last_modified });
                    }
                    continue;
                }
                _ => continue,
            };
            let Some(number) = number(name.as_ref(), EXTENSION) else { continue };
            let newest = parts.entry(part.as_ref().to_string()).or_default();
            *newest = number.max(*newest);
        }
        Ok((parts, rows))
    }

    /// The number of the state of `part` that this process has read or written last, or 0.
    pub(super) fn number(&self, part: &str) -> u64 {
        self.known().get(part).map_or(0, Known::number)
    }

    /// Gives back the memory of the state of `part`.
    pub(super) fn forget(&self, part: &str) {
        self.known().remove(part);
    }

    async fn newest(&self, part: &str) -> Result<Known, AppendError> {
        let files = self.files(part);
        let mut known = self.known().remove(part);
        loop {
            let version = files.newest().await.map_err(timelake::Error::from)?;
            if version.is(&Version::default()) {
                // Never written, or removed: then what is known is gone, too.
                return Ok(Known::default());
            }
            if let Some(known) = known.take().filter(|known| known.version.is(&version)) {
                return Ok(Known { version, ..known });
            }
            // It is gone if others have stored two more since. Then there is a newer one.
            let Some(file) = files.read(&version).await.map_err(timelake::Error::from)? else { continue };
            let (state, events) = State::decode(file, &self.table)
                .map_err(|why| {
                    let path = files.path(&version);
                    AppendError::Never(format!(
                        "{path}, the rules' state, can't be read: {why}. Without it the rules begin anew"
                    ))
                })?
                .unwrap_or_default();
            return Ok(Known { state, version, events });
        }
    }

    /// Stores `known` as the newest state of `part`, with the `events` that led to it. [`Self::read`]
    /// writes them to their table. `false` if another process has stored a state since `known` was
    /// read: then this one doesn't count, and nobody learns of the events.
    pub(super) async fn write(&self, part: &str, known: Known, events: Vec<RecordBatch>) -> Result<bool, AppendError> {
        let Known { state, version, .. } = known;
        let file = state.encode(&self.table, &events).map_err(timelake::Error::from)?;
        let stored = self.files(part).write(version, Bytes::from(file)).await.map_err(timelake::Error::from)?;
        let Some(version) = stored else { return Ok(false) };
        self.keep(part, Known { state, version, events });
        Ok(true)
    }

    /// Writes the events of the newest state of `part` to their table, if they aren't there yet.
    pub(super) async fn publish(&self, part: &str) -> Result<(), AppendError> {
        let _held = self.hold(part).await;
        let known = self.read(part).await?;
        self.keep(part, known);
        Ok(())
    }

    fn rows_file(&self, part: &str, name: &str) -> Path {
        self.folder.clone().join(part).join(ROWS).join(format!("{name}{ROWS_EXTENSION}"))
    }

    /// Stores rows of `part` that a rule has to look at again, under a `name` that nobody else has. The table has them
    /// too, but not in the order in which they came, and not which of them came through this part.
    pub(super) async fn put_rows(&self, part: &str, name: &str, rows: &[RecordBatch]) -> Result<(), AppendError> {
        let file = encode_rows(rows).map_err(timelake::Error::from)?;
        self.objects.put(&self.rows_file(part, name), file.into()).await.map_err(timelake::Error::from)?;
        Ok(())
    }

    /// The rows under `name`, or `None` if somebody has removed them.
    pub(super) async fn rows(&self, part: &str, name: &str) -> Result<Option<Vec<RecordBatch>>, AppendError> {
        let file = match self.objects.get(&self.rows_file(part, name)).await {
            Ok(file) => file.bytes().await.map_err(timelake::Error::from)?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(timelake::Error::from(e).into()),
        };
        Ok(Some(decode_rows(&file).map_err(timelake::Error::from)?))
    }

    /// Deletes rows that no state refers to any more. If that fails, somebody does it [later](super::Rules::look_around).
    pub(super) async fn remove_rows(&self, part: &str, names: impl IntoIterator<Item = String>) {
        for name in names {
            match self.objects.delete(&self.rows_file(part, &name)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => tracing::warn!("rows that the rules have looked at can't be deleted: {e}"),
            }
        }
    }

    /// Spares the next [`Self::read`] the file.
    ///
    /// Not if another look has gone on from it meanwhile.
    pub(super) fn keep(&self, part: &str, new: Known) {
        let mut known = self.known();
        if known.get(part).is_none_or(|known| known.number() <= new.number()) {
            known.insert(part.into(), new);
        }
    }

    fn known(&self) -> MutexGuard<'_, HashMap<String, Known>> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn told(&self) -> MutexGuard<'_, HashMap<String, Version>> {
        self.told.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// `rows` as Arrow IPC streams, one for each batch: the schema of the table can have changed between two of them.
fn encode_rows(rows: &[RecordBatch]) -> Result<Vec<u8>, ArrowError> {
    let mut file = vec![];
    for rows in rows {
        let mut stream = StreamWriter::try_new(&mut file, rows.schema_ref())?;
        stream.write(rows)?;
        stream.finish()?;
    }
    Ok(file)
}

fn decode_rows(mut file: &[u8]) -> Result<Vec<RecordBatch>, ArrowError> {
    let mut rows = vec![];
    while !file.is_empty() {
        for batch in StreamReader::try_new(&mut file, None)? {
            rows.push(batch?);
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;
    use timelake::arrow::array::{Int64Array, StringArray};

    use super::super::state::Series;
    use super::*;

    /// Remembers what it is given, or fails.
    #[derive(Debug, Default)]
    struct Log(Mutex<Vec<String>>, std::sync::atomic::AtomicBool);

    #[async_trait]
    impl EventLog for Log {
        async fn append(&self, id: &str, _: &[RecordBatch]) -> Result<bool, AppendError> {
            if self.1.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(timelake::Error::Invalid("the log is down".into()).into());
            }
            let mut ids = self.0.lock().unwrap();
            let new = !ids.iter().any(|known| known == id);
            ids.extend(new.then(|| id.to_string()));
            Ok(new)
        }
    }

    fn journal(shared: &Arc<InMemory>, table: &str, log: &Arc<Log>) -> Journal {
        Journal::new(shared.clone(), Path::from("iot/r/ingest/p/rules"), table.into(), log.clone(), Arc::default())
    }

    fn event(id: &str) -> Vec<RecordBatch> {
        vec![RecordBatch::try_from_iter([("id", Arc::new(StringArray::from(vec![id])) as _)]).unwrap()]
    }

    /// Adds `series`, and an event with its name. Returns how many there are, or none if it was refused.
    async fn add_series(journal: &Journal, series: &str) -> Option<usize> {
        let mut known = journal.read("one").await.unwrap();
        known.state.series.insert(series.into(), Series::default());
        let count = known.state.series.len();
        journal.write("one", known, event(series)).await.unwrap().then_some(count)
    }

    /// Whoever takes the state and doesn't put it back, as after an error or if nobody waits for them any more, costs one
    /// more read. The events aren't written again, not even if their table is another one by now, which has none.
    #[tokio::test]
    async fn a_state_that_was_taken_and_lost_does_not_write_its_events_again() {
        let (shared, log) = (Arc::new(InMemory::new()), Arc::new(Log::default()));
        let journal = journal(&shared, "t", &log);
        assert_eq!(add_series(&journal, "a").await, Some(1));
        journal.publish("one").await.unwrap();
        assert_eq!(std::mem::take(&mut *log.0.lock().unwrap()).len(), 1);
        for _ in 0..2 {
            assert_eq!(journal.read("one").await.unwrap().state.series.len(), 1);
            assert_eq!(*log.0.lock().unwrap(), [""; 0]);
        }
        // Those of the next state are written.
        assert_eq!(add_series(&journal, "b").await, Some(2));
        drop(journal.read("one").await.unwrap());
        assert_eq!(*log.0.lock().unwrap(), [batch_id(&event("b")).unwrap()]);
    }

    /// Of two processes with the same part, the one that comes second starts again from what the first
    /// one stored, so nothing of it is overwritten.
    #[tokio::test]
    async fn a_state_that_another_process_wrote_is_not_overwritten() {
        let (shared, log) = (Arc::new(InMemory::new()), Arc::new(Log::default()));
        let (one, two) = (journal(&shared, "t", &log), journal(&shared, "t", &log));
        // Both find nothing.
        let mut late = two.read("one").await.unwrap();
        late.state.series.insert("late".into(), Series::default());
        assert_eq!(add_series(&one, "a").await, Some(1));
        assert!(!two.write("one", late, event("late")).await.unwrap());
        assert_eq!(add_series(&two, "b").await, Some(2));
        // What the first one knows is old by now, both to read and to write.
        let mut old = Known { version: one.known()["one"].version.clone(), ..Known::default() };
        assert_eq!(add_series(&one, "c").await, Some(3));
        old.state.series.insert("old".into(), Series::default());
        assert!(!one.write("one", old, event("old")).await.unwrap());
        assert_eq!(two.read("one").await.unwrap().state.series.len(), 3);
        // Nobody has heard of the two events whose state was refused, and of the others once.
        let id = |name: &str| batch_id(&event(name)).unwrap();
        assert_eq!(*log.0.lock().unwrap(), [id("a"), id("b"), id("c")]);
        // Another part has files of its own, and another table begins anew.
        assert_eq!(one.read("two").await.unwrap().state.series.len(), 0);
        let created_again = journal(&shared, "created again", &log);
        assert_eq!(created_again.read("one").await.unwrap().state.series.len(), 0);
        // Without the files, what a process knows doesn't count either.
        for n in 1..=3 {
            shared.delete(&Path::from(format!("iot/r/ingest/p/rules/one/v{n}.parquet"))).await.unwrap();
        }
        assert_eq!(add_series(&two, "d").await, Some(1));
    }

    #[tokio::test]
    async fn rows_come_back_as_they_were_until_they_are_removed() {
        let journal = journal(&Arc::new(InMemory::new()), "t", &Arc::default());
        let other = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![2, 1])) as _)]).unwrap();
        let rows = [event("a"), vec![other], event("b")].concat();
        for (name, rows) in [("some", &rows[..]), ("none", &[])] {
            journal.put_rows("one", name, rows).await.unwrap();
            assert_eq!(journal.rows("one", name).await.unwrap().unwrap(), rows);
        }
        assert_eq!(journal.parts().await.unwrap(), BTreeMap::new());
        journal.remove_rows("one", ["some".to_string()]).await;
        assert_eq!(journal.rows("one", "some").await.unwrap(), None);
    }

    /// The next state doesn't have them, so there is none before they are written, by whomever.
    #[tokio::test]
    async fn events_that_could_not_be_written_are_not_forgotten() {
        let (shared, log) = (Arc::new(InMemory::new()), Arc::new(Log::default()));
        let (one, two) = (journal(&shared, "t", &log), journal(&shared, "t", &log));
        assert_eq!(add_series(&one, "a").await, Some(1));
        log.1.store(true, std::sync::atomic::Ordering::SeqCst);
        for journal in [&one, &two, &one] {
            assert!(matches!(journal.read("one").await, Err(AppendError::Retry(_))));
        }
        log.1.store(false, std::sync::atomic::Ordering::SeqCst);
        two.read("one").await.unwrap();
        one.read("one").await.unwrap();
        assert_eq!(*log.0.lock().unwrap(), [batch_id(&event("a")).unwrap()]);
        // Only the one that wrote it counts it.
        let counted = |journal: &Journal| journal.counters.snapshot().events;
        assert_eq!((counted(&one), counted(&two)), (0, 1));
    }
}
