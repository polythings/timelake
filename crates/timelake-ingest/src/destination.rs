//! Appending to the output table, each client batch at most once. This is the only place that
//! knows how the engine recognises a batch it has already committed.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use timelake::arrow::array::RecordBatch;
use timelake::{AppendOptions, BatchId, BatchNumber, INDEX_DELETED, Table};
use tokio::time::Instant;

use crate::config::WhenReplaced;
use crate::error::Error;
use crate::maintenance::Newest;
use crate::stats::{Counters, add};
use crate::target::{Target, without_dropped};

/// The rows of one client batch, or of all the batches without an id in a flush.
#[derive(Clone, Debug)]
pub(crate) struct Part {
    pub id: BatchId,
    pub rows: Vec<RecordBatch>,
}

/// What an append did with its parts. It writes all of them or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Appended {
    /// Every part is in the table now, from this table version on.
    Written(u64),
    /// Every part was in the table already, so nothing was written.
    AllKnown(u64),
    /// These parts were in the table already, and nothing was written: append the others again.
    SomeKnown(Vec<String>),
    /// Some rows don't fit the schema that the table has by now, and nothing was written.
    Unfit,
}

/// Why an append failed.
#[derive(Debug)]
pub(crate) enum AppendError {
    /// It may work the next time.
    Retry(timelake::Error),
    /// It never will, and this is why.
    Never(String),
}

impl From<AppendError> for Error {
    fn from(e: AppendError) -> Self {
        match e {
            AppendError::Retry(e) => Self::Engine(e),
            AppendError::Never(why) => Self::Config(why),
        }
    }
}

impl From<timelake::Error> for AppendError {
    fn from(e: timelake::Error) -> Self {
        Self::Retry(e)
    }
}

/// A table that remembers the ids of the parts it holds.
#[async_trait]
pub(crate) trait Destination: fmt::Debug + Send + Sync {
    /// How many parts one append takes.
    fn parts_per_append(&self) -> usize;

    /// Waits until the table may have another commit, since its maintenance keeps up.
    async fn keeps_up(&self) {}

    /// Appends `parts` in one commit, unless some are in the table already.
    async fn append(&self, parts: &[Part]) -> Result<Appended, AppendError>;

    /// Which of the parts `ids` the newest version of the table has.
    async fn known(&self, ids: &[BatchId]) -> Result<Vec<bool>, AppendError>;

    /// The number of the last batch of the input `of` that the newest version of the table has, 0 if there is none.
    #[cfg(feature = "kinesis")]
    async fn last_number(&self, of: &str) -> Result<u64, AppendError>;

    /// The rows of a part that is in the table, with the values they have there. `None` if they can't be told from
    /// others: its append had other parts, too, or the table's history doesn't have that commit any more.
    async fn rows(&self, id: &str) -> Result<Option<Vec<RecordBatch>>, AppendError>;

    /// Finds out what others have changed in the table since the last append. If that fails, the next append does.
    async fn look_again(&self) {}

    /// The table as this was last seen, if it is one.
    fn table(&self) -> Option<Table>;
}

/// How many batch ids one append to a Timelake table takes: a file of 100 kB with ids of 100 bytes.
const PARTS_PER_APPEND: usize = 1000;

/// A Timelake table. The engine commits the ids of the parts with their rows, and looks for them on every
/// attempt to commit, also for some time after their snapshots expired (`batch-id-retention`).
#[derive(Debug)]
pub(crate) struct LakeTable {
    /// What to commit on top of.
    table: Arc<Newest>,
    when_replaced: WhenReplaced,
    counters: Arc<Counters>,
}

impl LakeTable {
    pub(crate) fn new(table: Table, when_replaced: WhenReplaced, counters: Arc<Counters>) -> Self {
        Self { table: Arc::new(Newest::new(table)), when_replaced, counters }
    }

    /// The newest version of the table. `None` if it is another one with the name: the next append says what to do
    /// about that.
    async fn newest(&self) -> Result<Option<Table>, AppendError> {
        let known = self.table.get();
        let newest = match known.refresh().await {
            Ok(newest) => newest,
            Err(e) => return Err(self.judge(e).await),
        };
        if newest.metadata().uuid() != known.metadata().uuid() {
            return Ok(None);
        }
        self.table.set(newest.clone());
        Ok(Some(newest))
    }

    /// What `error` means. The engine doesn't say whether the table was changed meanwhile, so this looks. The next
    /// append goes on from what it finds: from a version far behind, it could end the same way.
    async fn judge(&self, error: timelake::Error) -> AppendError {
        let known = self.table.get();
        let name = known.name();
        let found = match known.refresh().await {
            Ok(found) => found,
            Err(timelake::Error::NotFound(_)) => return AppendError::Never(format!("{name} was dropped")),
            // The store may be down, which `error` says too.
            Err(_) => return AppendError::Retry(error),
        };
        if found.metadata().uuid() != known.metadata().uuid() {
            match self.when_replaced {
                WhenReplaced::Stop => return AppendError::Never(format!("{name} was dropped and created again")),
                WhenReplaced::Continue => tracing::warn!(table = %name, "going on with the table created again"),
            }
        }
        self.table.set(found);
        AppendError::Retry(error)
    }
}

#[async_trait]
impl Destination for LakeTable {
    fn parts_per_append(&self) -> usize {
        PARTS_PER_APPEND
    }

    async fn keeps_up(&self) {
        let began = Instant::now();
        self.counters.maintenance.keeps_up(&self.table).await;
        self.counters.waiting.add(began.elapsed());
    }

    async fn append(&self, parts: &[Part]) -> Result<Appended, AppendError> {
        let table = self.table.get();
        let batch_ids = parts.iter().map(|part| part.id.clone()).collect();
        // Checked when they were read. Since then the setting can be another one, or the clock was set back, and one row
        // would fail this append for good.
        let options =
            AppendOptions { batch_ids, maintain_later: true, times_checked: true, ..AppendOptions::default() };
        let schema = table.schema();
        let rows = parts.iter().flat_map(|part| &part.rows).map(|rows| without_dropped(rows, &schema));
        let rows = rows.collect::<Result<Vec<_>, _>>().map_err(|e| AppendError::Never(e.to_string()))?;
        let began = Instant::now();
        let (table, result) = match table.append(&rows, options).await {
            Ok(done) => done,
            Err(timelake::Error::BatchesKnown(ids)) => {
                // Its files were written, and the rest of the batches is written anew.
                self.counters.writing.add(began.elapsed());
                return Ok(Appended::SomeKnown(ids));
            }
            Err(e) => {
                let error = self.judge(e).await;
                // One that may have landed is reported as that. The next attempt finds that the rows don't fit, too.
                let is_unwritten =
                    matches!(&error, AppendError::Retry(e) if !matches!(e, timelake::Error::CommitUnknown(_)));
                let target = Target::new(&self.table.get());
                let mut rows = parts.iter().flat_map(|part| &part.rows);
                let is_unfit = is_unwritten && rows.any(|rows| target.takes(rows).is_err());
                if !is_unfit {
                    return Err(error);
                }
                self.counters.writing.add(began.elapsed());
                return Ok(Appended::Unfit);
            }
        };
        if result.commit.index_deleted {
            tracing::warn!(table = %table.name(), "{INDEX_DELETED}");
        }
        let committing = result.commit.duration;
        self.counters.writing.add(began.elapsed().saturating_sub(committing));
        self.counters.committing.add(committing);
        if !result.commit.duplicate {
            add(&self.counters.attempts, result.commit.attempts);
        }
        let version = table.version();
        self.table.set(table);
        self.counters.maintenance.after(&self.table, result.appended);
        Ok(if result.commit.duplicate { Appended::AllKnown(version) } else { Appended::Written(version) })
    }

    async fn known(&self, ids: &[BatchId]) -> Result<Vec<bool>, AppendError> {
        let Some(newest) = self.newest().await? else { return Ok(vec![false; ids.len()]) };
        // The number of an input's last batch says all about its others, also if a file of ids was deleted.
        let by_number = |id: &BatchId| {
            let BatchNumber { of, number } = id.number.as_ref()?;
            newest.batch_number(of).map(|last| last >= *number)
        };
        let names: Vec<_> = ids.iter().filter(|id| by_number(id).is_none()).map(|id| id.id.clone()).collect();
        match newest.find_batches(&names).await {
            Ok(found) => Ok(ids.iter().map(|id| by_number(id).unwrap_or_else(|| found.contains_key(&id.id))).collect()),
            Err(e) => Err(self.judge(e).await),
        }
    }

    #[cfg(feature = "kinesis")]
    async fn last_number(&self, of: &str) -> Result<u64, AppendError> {
        Ok(self.newest().await?.and_then(|table| table.batch_number(of)).unwrap_or(0))
    }

    async fn rows(&self, id: &str) -> Result<Option<Vec<RecordBatch>>, AppendError> {
        match self.table.get().rows_of_batch(id).await {
            Ok(rows) => Ok(rows),
            // The snapshot may have expired since, with its files.
            Err(e) => Err(self.judge(e).await),
        }
    }

    async fn look_again(&self) {
        let _ = self.newest().await;
    }

    fn table(&self) -> Option<Table> {
        Some(self.table.get())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tempfile::TempDir;
    use timelake::arrow::array::{StringArray, TimestampMicrosecondArray};
    use timelake::{Lake, TableOptions};

    use super::*;
    use crate::side_table::{Needs, SideTable};

    /// A failure that isn't about the table is tried again. The rows of a dropped table have
    /// nowhere to go, and one created again under its name may be for something else.
    #[tokio::test]
    async fn an_append_to_a_dropped_table_is_not_tried_again() {
        let when = [
            (WhenReplaced::Stop, "never: iot.r was dropped and created again"),
            (WhenReplaced::Continue, "retry: commit conflict: lost"),
        ];
        for (when, replaced) in when {
            let dir = TempDir::new().unwrap();
            let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
            let schema = timelake::parse_schema("device:string, value:double").unwrap();
            let table = lake.create_table("iot.r", &schema, TableOptions::default()).await.unwrap();
            let table = LakeTable::new(table, when, Arc::default());
            let judge = async || match table.judge(timelake::Error::Conflict("lost".into())).await {
                AppendError::Retry(e) => format!("retry: {e}"),
                AppendError::Never(why) => format!("never: {why}"),
            };
            assert_eq!(judge().await, "retry: commit conflict: lost");
            lake.drop_table("iot.r").await.unwrap();
            assert_eq!(judge().await, "never: iot.r was dropped");
            lake.create_table("iot.r", &schema, TableOptions::default()).await.unwrap();
            assert_eq!(judge().await, replaced);
        }
    }

    /// The table forgets the ids of old batches, but not the number of an input's last one.
    #[cfg(feature = "kinesis")]
    #[tokio::test]
    async fn a_batch_is_known_by_its_id_or_by_its_number() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let schema = timelake::parse_schema("device:string").unwrap();
        let table = lake.create_table("iot.r", &schema, TableOptions::default()).await.unwrap();
        let table = LakeTable::new(table, WhenReplaced::Stop, Arc::default());
        let id =
            |id: &str, of: &str, number| BatchId { id: id.into(), number: Some(BatchNumber { of: of.into(), number }) };
        let part = |id| Part {
            id,
            rows: vec![RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["a"]))]).unwrap()],
        };
        assert_eq!(table.last_number("p/a").await.unwrap(), 0);
        let parts = [part(id("1", "p/a", 7)), part(id("2", "p/b", 1)), part("3".into())];
        assert!(matches!(table.append(&parts).await.unwrap(), Appended::Written(_)));
        assert_eq!([table.last_number("p/a").await.unwrap(), table.last_number("p/b").await.unwrap()], [7, 1]);

        let ids = [id("other", "p/a", 7), id("other", "p/a", 8), id("other", "p/b", 2), "2".into(), "4".into()];
        assert_eq!(table.known(&ids).await.unwrap(), [true, false, false, true, false]);
        let again = table.append(&[part(id("before", "p/a", 6)), part(id("next", "p/b", 2))]).await.unwrap();
        assert_eq!(again, Appended::SomeKnown(vec!["before".into()]));
        assert!(matches!(table.append(&[part(id("other", "p/a", 7))]).await.unwrap(), Appended::AllKnown(_)));
    }

    /// An append whose outcome isn't known is made again on top of what others have committed since.
    #[tokio::test]
    async fn the_next_append_goes_on_from_the_newest_version() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let schema = timelake::parse_schema("device:string").unwrap();
        let table = lake.create_table("iot.r", &schema, TableOptions::default()).await.unwrap();
        let known = LakeTable::new(table.clone(), WhenReplaced::Stop, Arc::default());
        let mut newest = table;
        for device in ["a", "b"] {
            let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec![device]))]).unwrap();
            newest = newest.append(&[rows], AppendOptions::default()).await.unwrap().0;
        }
        let error = known.judge(timelake::Error::CommitUnknown("the connection broke".into())).await;
        assert!(matches!(error, AppendError::Retry(timelake::Error::CommitUnknown(_))), "{error:?}");
        assert_eq!(known.table().unwrap().version(), newest.version());
    }

    /// The time of a row is checked when it is read. By its append, the table's limit can be a new one, and the clock can
    /// have been set back: an append that refused the row then would do so each time (#532).
    #[tokio::test]
    async fn an_append_refuses_no_row_for_its_time() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let schema = timelake::parse_schema("time:timestamptz, device:string").unwrap();
        let options = || {
            let time_column = Some("time".into());
            let mut options = TableOptions { time_column, dedup: Some(false), ..TableOptions::default() };
            options.properties.insert("timelake.max-time-ahead".into(), "1h".into());
            options
        };
        let in_a_century = chrono::Utc::now().timestamp_micros() + 100 * 365 * 86_400_000_000;
        let time = TimestampMicrosecondArray::from(vec![in_a_century]).with_timezone("UTC");
        let device = StringArray::from(vec!["a"]);
        let columns =
            vec![timelake::arrow::compute::cast(&time, schema.field(0).data_type()).unwrap(), Arc::new(device)];
        let rows = vec![RecordBatch::try_new(schema.clone(), columns).unwrap()];

        let table = lake.create_table("iot.r", &schema, options()).await.unwrap();
        table.append(&rows, AppendOptions::default()).await.unwrap_err();
        let output = LakeTable::new(table, WhenReplaced::Stop, Arc::default());
        output.append(&[Part { id: "one".into(), rows: rows.clone() }]).await.unwrap();

        let name = "iot.r_dead_letter".parse().unwrap();
        lake.create_table(&name, &schema, options()).await.unwrap();
        let (optional, dedup) = (vec![], "");
        let needs = Needs { key: "", schema, optional, options: options(), follows: false, dedup };
        assert!(SideTable::new(lake, name, needs, Arc::default()).append("one", &rows).await.unwrap());
    }
}
