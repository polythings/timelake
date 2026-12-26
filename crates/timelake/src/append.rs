//! Appending data, with inline auto-maintenance: the writer keeps the table healthy as it goes
//! (spec 20), so no separate compaction job is needed.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::TimestampMicrosecondType;
use futures::StreamExt;
use iceberg::spec::{DataFile, ManifestStatus, Snapshot};

use crate::commit::{self, APPENDS, Append, CommitInfo, batch_ids, rebase, rows_writable};
use crate::error::{Error, Result};
use crate::maintain::{Appended, MaintainOptions, MaintainReport};
use crate::query::all_rows;
use crate::storage::Uploads;
use crate::summary;
use crate::table::{LiveEntry, Table};
use timelake_format::AutoMaintainBy;
use timelake_format::batch_ids::{BatchId, distinct};
use timelake_format::maintain::{Maintains, PastCommit};
use timelake_format::rows::{PartitionRows, latest_of_sorted, newest_time, sort_and_split};

use crate::write::{row_groups, write_partition, writer_properties};

#[cfg(test)]
mod turns;

/// How many partitions an append writes at once.
const CONCURRENT_PARTITION_WRITES: usize = 8;

/// Options for [`Table::append`].
#[derive(Clone, Debug, Default)]
pub struct AppendOptions {
    /// Idempotency key: appending the same batch id twice commits once, as long as the table knows the id
    /// (`batch-id-retention`).
    pub batch_id: Option<String>,
    /// The ids of several batches, appended as one. They are committed with the rows, all or none. If the table
    /// knows them all, nothing is written; if it knows some of them only, that is an [`Error::BatchesKnown`], and
    /// nothing is written either.
    ///
    /// Batches can have numbers beside their ids ([`BatchId::number`]). The table knows those without a time limit, and
    /// an input has to append its batches in the order of their numbers: the next one only when the append of the one
    /// before has succeeded. If that one failed while the next one is committed, it counts as a duplicate when it is sent
    /// again, and its rows are left out.
    pub batch_ids: Vec<BatchId>,
    /// Override the table's `timelake.auto-maintain`.
    pub maintain: Option<bool>,
    /// Leave the inline maintenance, if this append is to have any, to a later [`Table::maintain_after`]. Other writers
    /// count on it, as they do if the append runs the maintenance itself.
    pub maintain_later: bool,
    /// Extra snapshot summary properties. Those whose names start with `timelake.ingest.` are the state of an
    /// ingestion: every later snapshot has them, too, until an append sets a new value.
    pub properties: HashMap<String, String>,
}

/// What [`Table::append`] did.
#[derive(Debug)]
pub struct AppendResult {
    /// Rows committed by this call, after removing rows with the same `(series…, time)` within the
    /// call when dedup is on: 0 if the batch id was already committed (`commit.duplicate`).
    pub rows: usize,
    /// Data files committed by this call.
    pub files: usize,
    /// Bytes of data files committed by this call.
    pub bytes: u64,
    /// The commit itself.
    pub commit: CommitInfo,
    /// Inline maintenance after the commit: `None` if it didn't run or had nothing to do. An error
    /// here means the append is committed but maintenance failed: don't retry the append (without
    /// a batch id it would write the rows twice); run [`Table::maintain`] later instead.
    pub maintenance: Option<Result<MaintainReport>>,
    /// What [`Table::maintain_after`] has to know of this append. Empty if it's one without maintenance.
    pub appended: Appended,
}

impl AppendResult {
    fn nothing(commit: CommitInfo) -> Self {
        Self { rows: 0, files: 0, bytes: 0, commit, maintenance: None, appended: Appended::default() }
    }
}

/// The insertion times that these rows have in `column` (µs since the epoch), the time of the append or those that they
/// brought. `None` if there are more than a thousand.
fn insertion_times(column: &str, partitions: &[PartitionRows]) -> Option<HashSet<i64>> {
    let (mut times, mut last) = (HashSet::new(), None);
    for rows in partitions.iter().flat_map(|(_, rows)| rows) {
        for &time in rows.column_by_name(column)?.as_primitive_opt::<TimestampMicrosecondType>()?.values() {
            if last.replace(time) != Some(time) && times.insert(time) && times.len() > 1_000 {
                return None;
            }
        }
    }
    Some(times)
}

impl Table {
    /// Appends Arrow data in one commit, all of it or nothing. Rows are aligned to the table schema, sorted by
    /// `(series_key…, time)` (the last of equal keys kept when dedup is on), and written to one file
    /// per time partition. Returns the new table version.
    ///
    /// Appends that one lake makes to the table while they wait for each other go into one commit
    /// ([`crate::storage::COMMIT_QUEUE_OPTION`]). Each then returns the same version and snapshot, with the number of its
    /// own rows and files. An append whose caller doesn't wait for the end can still be committed: with a batch id
    /// ([`AppendOptions::batch_ids`]), it can be sent again.
    pub async fn append(&self, batches: &[RecordBatch], opts: AppendOptions) -> Result<(Table, AppendResult)> {
        rows_writable(self)?;
        let now = chrono::Utc::now().timestamp_micros();
        let partitions = sort_and_split(&self.schema(), self.contract(), batches, now)?;
        let rows = partitions.iter().flat_map(|(_, b)| b).map(RecordBatch::num_rows).sum();
        let touched = partitions.iter().map(|(p, _)| *p).collect();
        // Each partition is sorted: its last row per series is its newest (no second sort).
        let latest = latest_of_sorted(&self.schema(), self.contract(), &partitions)?;
        let newest = newest_time(self.contract(), latest.as_ref())?;
        let inserted = self.contract().ingest_time_column.as_ref().and_then(|c| insertion_times(c, &partitions));
        let uploads = Uploads::default();
        let files = match self.write_partitions(partitions, &uploads).await {
            Ok(files) => files,
            Err(e) => {
                uploads.abort().await;
                return Err(e);
            }
        };
        if files.is_empty() {
            let commit = CommitInfo { version: self.version(), ..CommitInfo::default() };
            return Ok((self.clone(), AppendResult::nothing(commit)));
        }
        let (n_files, bytes) = (files.len(), files.iter().map(DataFile::file_size_in_bytes).sum());
        let paths: Vec<String> = files.iter().map(|f| f.file_path().to_string()).collect();
        let append = Append {
            files,
            latest,
            newest,
            inserted,
            partitions: touched,
            batch_ids: distinct(opts.batch_id.into_iter().map(BatchId::from).chain(opts.batch_ids)),
            properties: opts.properties,
            maintains: opts.maintain.unwrap_or(self.contract().auto_maintain),
        };
        let committed = commit::append(self, append, &uploads).await;
        uploads.abort().await;
        if !matches!(&committed, Ok(done) if !done.info.duplicate) && !matches!(committed, Err(Error::CommitUnknown(_)))
        {
            // Nothing references the data files: a failed cleanup only wastes space, and the
            // commit's own outcome is what the caller needs to see.
            let _ = self.lake().storage().delete_many(paths).await;
        }
        let commit::Appended { table, info, maintains } = committed?;
        if info.duplicate {
            return Ok((table, AppendResult::nothing(info)));
        }

        let own = table.metadata().snapshot_by_id(info.snapshot_id).map_or(0, |s| s.sequence_number());
        let appended = maintains.map_or_else(Appended::default, |partitions| Appended::new(own, partitions));
        let mut result = AppendResult { rows, files: n_files, bytes, commit: info, maintenance: None, appended };
        if result.appended.is_empty() || opts.maintain_later {
            return Ok((table, result));
        }
        match table.maintain_what_is_due(result.appended.clone()).await {
            Ok((maintained, report)) => {
                result.maintenance = (!report.is_noop()).then_some(Ok(report));
                Ok((maintained, result))
            }
            Err(e) => {
                result.maintenance = Some(Err(e));
                Ok((table, result))
            }
        }
    }

    /// Runs the maintenance after appends that were made with [`AppendOptions::maintain_later`], on the table's newest
    /// version: what each of them would have done itself. If the appends of several writers find the same due, one does
    /// it (`timelake.auto-maintain-by`), so there is often nothing to do. Returns the new version. After an error, it can
    /// be called again with the same `appended`, also joined with later ones.
    pub async fn maintain_after(&self, appended: &Appended) -> Result<(Table, MaintainReport)> {
        if appended.is_empty() {
            return Ok((self.clone(), MaintainReport::default()));
        }
        rebase(self, None).await?.maintain_what_is_due(appended.clone()).await
    }

    /// What the snapshot of a commit with rows up to `newest_time` says for the other writers, if the maintenance that is
    /// due follows it.
    pub(crate) fn says_it_maintains(&self, newest_time: Option<i64>) -> impl Iterator<Item = (String, String)> + use<> {
        let one_append = self.contract().auto_maintain_by == AutoMaintainBy::OneAppend;
        one_append.then(|| Maintains::All.summary(newest_time)).into_iter().flatten()
    }

    /// [`Table::maintain_after`], on this version.
    pub(crate) async fn maintain_what_is_due(&self, appended: Appended) -> Result<(Table, MaintainReport)> {
        let snapshots = self.metadata().snapshots();
        let commits = snapshots
            .map(|s| PastCommit::new(s.sequence_number(), s.timestamp_ms(), &s.summary().additional_properties));
        let now_ms = chrono::Utc::now().timestamp_millis();
        self.maintain_this(MaintainOptions::inline(self.contract(), commits, appended, now_ms)).await
    }

    /// Writes `rows` to new data files as an append does, without a commit. Returns the newest row per series too.
    pub(crate) async fn write_files(
        &self,
        rows: &[RecordBatch],
        uploads: &Uploads,
    ) -> Result<(Vec<DataFile>, Option<RecordBatch>)> {
        let (schema, now) = (self.schema(), chrono::Utc::now().timestamp_micros());
        let partitions = sort_and_split(&schema, self.contract(), rows, now)?;
        let latest = timelake_format::rows::latest_of_sorted(&schema, self.contract(), &partitions)?;
        Ok((self.write_partitions(partitions, uploads).await?, latest))
    }

    /// Which of the batches `ids` ([`AppendOptions::batch_ids`]) this version of the table has, as an append looks for
    /// them. Each comes with the snapshot of its append, the same one for all batches of one append, or with `None` if
    /// that snapshot has expired.
    pub async fn find_batches(&self, ids: &[String]) -> Result<HashMap<String, Option<i64>>> {
        batch_ids::find(self, ids).await
    }

    /// The number of the last batch of the input `of` that this version of the table has
    /// ([`timelake_format::batch_ids::BatchNumber`]), `None` if it has none. A batch with this number or a lower one is
    /// a duplicate. After a rollback, the number is lower, as the rows are gone: they can be appended again. Another
    /// writer may have committed since ([`Table::refresh`]).
    pub fn batch_number(&self, of: &str) -> Option<u64> {
        batch_ids::ingest_state(self).batch_number(of)
    }

    /// The rows that the append with the snapshot `snapshot_id` wrote, in the table's present schema and in no
    /// particular order: also those that were replaced by later ones, or dropped since. They come from the files that
    /// it wrote, which the table keeps as long as the snapshot, also after a compaction. `None` if the table doesn't
    /// have the snapshot, or it has expired and its files are gone. Also `None` if several appends went into the commit
    /// ([`Table::append`]): the table doesn't tell their rows apart.
    pub async fn rows_of_append(&self, snapshot_id: i64) -> Result<Option<Vec<RecordBatch>>> {
        let Some(snapshot) = self.metadata().snapshot_by_id(snapshot_id) else { return Ok(None) };
        if snapshot.summary().additional_properties.contains_key(APPENDS) {
            return Ok(None);
        }
        match self.rows_added_by(snapshot).await {
            // This version of the table can be from before the snapshot expired.
            Err(e) if is_about_a_missing_file(&e) => Ok(None),
            rows => rows.map(Some),
        }
    }

    /// The rows of the batch `id`, as [`Table::rows_of_append`] returns them. `None` if nobody can tell which these are:
    /// - The table doesn't know the batch, or its snapshot has expired.
    /// - Its append had other batches, too, or its commit other appends, and the table doesn't tell their rows apart. The
    ///   snapshot says so, and no data file is read for that. [`Table::find_batches`] has the snapshot, for the rows of
    ///   the whole append.
    pub async fn rows_of_batch(&self, id: &str) -> Result<Option<Vec<RecordBatch>>> {
        let found = match self.find_batches(&[id.to_string()]).await {
            Err(Error::BatchIdsLost(_)) => return Ok(None),
            found => found?,
        };
        let Some(Some(snapshot)) = found.get(id) else { return Ok(None) };
        let summary = self.metadata().snapshot_by_id(*snapshot).map(|snapshot| snapshot.summary());
        if summary.is_some_and(|summary| summary.additional_properties.contains_key(summary::BATCH_IDS)) {
            return Ok(None);
        }
        self.rows_of_append(*snapshot).await
    }

    async fn rows_added_by(&self, snapshot: &Snapshot) -> Result<Vec<RecordBatch>> {
        let id = snapshot.snapshot_id();
        let format = self.metadata().format_version();
        let manifests = self.lake().manifest_list(snapshot.manifest_list(), format).await?;
        let own = manifests.iter().filter(|manifest| manifest.added_snapshot_id == id);
        let entries = futures::future::try_join_all(own.map(|manifest| self.lake().manifest(manifest))).await?;
        let added = |entry: &&LiveEntry| entry.status == ManifestStatus::Added && entry.snapshot_id == id;
        let files = entries.iter().flat_map(|entries| entries.iter()).filter(added).cloned().collect();
        all_rows(&self.clone().without_check().with_files(Arc::new(files))).await
    }

    /// Writes each partition's rows to Parquet, a few partitions at a time. Every partition's write
    /// runs to its end, so one that fails doesn't drop the others halfway with their uploads open.
    pub(crate) async fn write_partitions(
        &self,
        partitions: Vec<PartitionRows>,
        uploads: &Uploads,
    ) -> Result<Vec<DataFile>> {
        let props = writer_properties(self)?;
        let rows_per_group = self.contract().row_group_rows;
        // The futures are created up front (not in a stream closure) so the returned future stays
        // `Send` and callers can spawn it.
        let writes: Vec<_> = partitions
            .into_iter()
            .map(|(partition, batches)| {
                let groups = batches.into_iter().flat_map(move |rows| row_groups(rows, rows_per_group));
                write_partition(self, partition, groups, &props, uploads)
            })
            .collect();
        let files: Vec<Result<Vec<DataFile>>> =
            futures::stream::iter(writes).buffered(CONCURRENT_PARTITION_WRITES).collect().await;
        Ok(files.into_iter().collect::<Result<Vec<_>>>()?.into_iter().flatten().collect())
    }
}

/// Whether `error` is that a file isn't there, or was caused by that.
fn is_about_a_missing_file(error: &Error) -> bool {
    use object_store::Error::NotFound;
    let caused = || std::iter::successors(std::error::Error::source(error), |e| e.source());
    matches!(error, Error::ObjectStore(NotFound { .. }))
        || caused().any(|e| matches!(e.downcast_ref(), Some(NotFound { .. })))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use object_store::ObjectStoreExt as _;
    use timelake_format::layout::metadata_uri;

    use super::*;
    use crate::testing::{FaultyStore, Op, T0, batch, faulty_lake, no_maintenance, opts, schema};

    /// A failure in inline maintenance after the append committed is reported, not returned as an
    /// error: a caller retrying the "failed" append would write the rows twice.
    #[tokio::test]
    async fn failed_maintenance_keeps_the_committed_append() {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(crate::property::COMPACT_MIN_FILES.into(), "2".into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let (t, r) = t.append(&[batch(&[(T0, 1, 1.0)])], AppendOptions::default()).await.unwrap();
        assert!(r.maintenance.is_none());

        // The second small file triggers compaction, which can't read the data files.
        store.fail(Op::Get, "/data/");
        let (t2, r) = t.append(&[batch(&[(T0 + 1, 1, 2.0)])], AppendOptions::default()).await.unwrap();
        assert!(matches!(r.maintenance, Some(Err(_))), "{:?}", r.maintenance);
        assert_eq!((t2.version(), r.rows), (t.version() + 1, 1));
        store.heal();
        assert_eq!(lake.table("iot.r").await.unwrap().files().await.unwrap().len(), 2);

        // Maintenance can simply run again later.
        let (t3, report) = t2.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(report.files_rewritten, 2);
        assert_eq!(t3.files().await.unwrap().len(), 1);
    }

    /// Another writer commits between an append and the commit of its inline compaction. The compaction
    /// goes on from an append. If the other one compacted the same files, it has nothing left to do: it leaves no file
    /// behind, and the append returns its own version. The rows are there once either way.
    #[tokio::test]
    async fn inline_compaction_loses_a_race() {
        for other_compacts in [false, true] {
            let (lake, store) = faulty_lake();
            let mut o = opts();
            o.properties.insert(crate::property::COMPACT_MIN_FILES.into(), "2".into());
            let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
            let made = t.version() + 1;
            let mut held = store.hold(Op::Put, &metadata_uri("", made + 1));
            let append =
                tokio::spawn(async move { t.append(&[batch(&[(T0 + 1, 1, 2.0)])], AppendOptions::default()).await });
            held.arrived().await;
            let other = crate::testing::reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(other.version(), made);
            let compact = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
            let other = if other_compacts {
                other.maintain(compact).await.unwrap().0
            } else {
                other.append(&[batch(&[(T0 + 2, 1, 3.0)])], no_maintenance()).await.unwrap().0
            };
            assert_eq!(other.version(), made + 1);
            held.release();

            let (t, result) = append.await.unwrap().unwrap();
            assert_eq!((result.commit.version, result.rows), (made, 1));
            let rows = if other_compacts {
                assert!(result.maintenance.is_none(), "{:?}", result.maintenance);
                assert_eq!(t.version(), made);
                vec![1.0, 2.0]
            } else {
                assert_eq!(result.maintenance.unwrap().unwrap().files_rewritten, 2);
                assert_eq!(t.version(), made + 2);
                vec![1.0, 2.0, 3.0]
            };
            assert_eq!(values(&lake, "SELECT value FROM iot.r ORDER BY time").await, rows);
            // Two or three files of appends, and those of one compaction.
            let written = store.paths().await.into_iter().filter(|p| p.contains("/data/")).count();
            assert_eq!(written, rows.len() + 1, "other_compacts: {other_compacts}");
        }
    }

    /// Appends a row, with its maintenance in the append or `later`, while another process commits first each time that
    /// maintenance tries to. Returns how the maintenance ended, and how long all of it took.
    async fn append_while_others_commit(store: &Arc<FaultyStore>, later: bool) -> (Result<MaintainReport>, Duration) {
        let t = crate::testing::reopen(store).table("iot.r").await.unwrap();
        let mut version = t.version() + 2;
        let mut held = store.hold(Op::Put, &metadata_uri("", version));
        let started = tokio::time::Instant::now();
        let mut append = tokio::spawn(async move {
            let opts = AppendOptions { maintain_later: later, ..AppendOptions::default() };
            let (t, result) = t.append(&[batch(&[(T0 + 1, 1, 1.0)])], opts).await.unwrap();
            if later {
                t.maintain_after(&result.appended).await.map(|(_, report)| report)
            } else {
                result.maintenance.unwrap()
            }
        });
        loop {
            tokio::select! {
                maintained = &mut append => return (maintained.unwrap(), started.elapsed()),
                _ = held.arrived() => {}
            }
            let other = crate::testing::reopen(store).table("iot.r").await.unwrap();
            other.append(&[batch(&[(T0 + 1, 2, 1.0)])], no_maintenance()).await.unwrap();
            version += 1;
            std::mem::replace(&mut held, store.hold(Op::Put, &metadata_uri("", version))).release();
        }
    }

    /// #707: an append doesn't wait a minute for maintenance that another writer always beats to the commit. The rows are
    /// there, the result says why maintenance gave up, nothing of it is left, and the next append does the work.
    #[tokio::test(start_paused = true)]
    async fn maintenance_that_keeps_losing_leaves_the_work_to_the_next_append() {
        let cases = [
            ("2s", false, 2, "(inline-commit-timeout)"),
            ("2s", true, 2, "(inline-commit-timeout)"),
            ("off", false, 20, "(commit-timeout)"),
        ];
        for (inline, later, limit, setting) in cases {
            let (lake, store) = faulty_lake();
            let mut o = opts();
            let settings = [
                (crate::property::COMPACT_MIN_FILES, "2"),
                (crate::property::INLINE_COMMIT_TIMEOUT, inline),
                (crate::property::COMMIT_TIMEOUT, "20s"),
                (crate::property::MIN_SNAPSHOTS, "1"),
                (crate::property::SNAPSHOT_RETENTION, "0s"),
            ];
            o.properties.extend(settings.map(|(name, value)| (name.to_string(), value.to_string())));
            let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap();
            crate::flush().await;

            let (maintenance, took) = append_while_others_commit(&store, later).await;
            let error = maintenance.unwrap_err().to_string();
            assert!(error.contains(setting), "{error}");
            // Without the limit, each step has the whole time: compaction, and an expiry if it is due.
            let steps = if inline == "off" { 2 } else { 1 };
            let expected = Duration::from_secs(limit)..Duration::from_secs(limit * steps + 3);
            assert!(expected.contains(&took), "{inline}: {took:?}");
            crate::flush().await;
            let t = crate::testing::reopen(&store).table("iot.r").await.unwrap();
            let live = t.files().await.unwrap().len();
            let written = store.paths().await.into_iter().filter(|p| p.contains("/data/")).count();
            assert_eq!(live, written, "{inline}: the merged files are gone");

            // Another one may have to merge the rest, or to expire snapshots: with several writers, each does a part.
            let (mut t, mut merged, mut expired, mut appends) = (t, 0, 0, 0);
            while merged < live || expired == 0 {
                appends += 1;
                assert!(appends <= 20, "{inline}: {merged} files merged of {live}, {expired} snapshots expired");
                let (next, result) =
                    t.append(&[batch(&[(T0 + 1 + appends, 1, 1.0)])], AppendOptions::default()).await.unwrap();
                let report = result.maintenance.unwrap().unwrap();
                merged += report.files_rewritten;
                expired += report.snapshots_expired;
                t = next;
            }
        }
    }

    /// A batch id that is already committed appends nothing, and the result says so.
    #[tokio::test]
    async fn duplicate_batch_reports_nothing_appended() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let opts = AppendOptions { batch_id: Some("b1".into()), ..Default::default() };
        let rows = batch(&[(T0, 1, 1.0), (T0, 2, 2.0)]);
        let (t1, first) = t.append(std::slice::from_ref(&rows), opts.clone()).await.unwrap();
        assert_eq!((first.rows, first.files, first.commit.duplicate), (2, 1, false));
        let objects = store.paths().await;

        let (t2, second) = t1.append(&[rows], opts).await.unwrap();
        assert!(second.commit.duplicate);
        assert_eq!((second.rows, second.files, second.bytes), (0, 0, 0));
        assert!(second.maintenance.is_none());
        assert_eq!(t2.version(), t1.version());
        // The data files written before the duplicate was detected are gone again.
        assert_eq!(store.paths().await, objects);
    }

    /// Rows with the same `(series, time)` in one append keep only the last (dedup on), so every
    /// file is free of duplicates; with dedup off, all are kept.
    #[tokio::test]
    async fn one_append_keeps_the_last_of_equal_keys() {
        let (lake, _store) = faulty_lake();
        let rows = batch(&[(T0, 1, 1.0), (T0, 2, 2.0), (T0, 1, 3.0)]);
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (_, r) = t.append(std::slice::from_ref(&rows), AppendOptions::default()).await.unwrap();
        assert_eq!(r.rows, 2);
        let values = crate::Session::new(lake.clone())
            .sql("SELECT value FROM iot.r WHERE device = 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values = values[0].column(0).as_any().downcast_ref::<arrow::array::Float64Array>().unwrap();
        assert_eq!(values.values().as_ref(), [3.0]);

        let keep_all = crate::TableOptions { dedup: Some(false), ..opts() };
        let t = lake.create_table("iot.all", &schema(), keep_all).await.unwrap();
        let (_, r) = t.append(&[rows], AppendOptions::default()).await.unwrap();
        assert_eq!(r.rows, 3);
    }

    /// `(time, device, value, _ingest_ts)` rows: an input that brings its own insertion times.
    fn with_ingest(rows: &[(i64, i32, f64, i64)]) -> RecordBatch {
        use std::sync::Arc;

        use arrow::array::{Float64Array, Int32Array, TimestampMicrosecondArray};
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(arrow::datatypes::Field::new(
            "_ingest_ts",
            arrow::datatypes::DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())),
            false,
        )));
        let column = |f: fn(&(i64, i32, f64, i64)) -> i64| {
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(f)).with_timezone("UTC")
        };
        RecordBatch::try_new(
            Arc::new(arrow::datatypes::Schema::new(fields)),
            vec![
                Arc::new(column(|r| r.0)),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(column(|r| r.3)),
            ],
        )
        .unwrap()
    }

    async fn values(lake: &crate::Lake, sql: &str) -> Vec<f64> {
        let out = crate::Session::new(lake.clone()).sql(sql).await.unwrap().collect().await.unwrap();
        out.iter()
            .flat_map(|b| b.column(0).as_any().downcast_ref::<arrow::array::Float64Array>().unwrap().values().to_vec())
            .collect()
    }

    /// A time-series table gets an insertion-time column the writer fills; `ingest_time = false`
    /// leaves it out.
    #[tokio::test]
    async fn appends_record_their_insertion_time() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        assert_eq!(t.contract().ingest_time_column.as_deref(), Some("_ingest_ts"));
        let before = chrono::Utc::now().timestamp_micros();
        t.append(&[batch(&[(T0, 1, 1.0)])], AppendOptions::default()).await.unwrap();
        let sql = "SELECT CAST(to_unixtime(_ingest_ts) * 1000000 AS DOUBLE) FROM iot.r";
        let stamped = values(&lake, sql).await[0];
        assert!(stamped >= before as f64 - 1e6, "{stamped} vs {before}");

        let plain = crate::TableOptions { ingest_time: Some(false), ..opts() };
        let t = lake.create_table("iot.plain", &schema(), plain).await.unwrap();
        assert!(t.contract().ingest_time_column.is_none());
        assert_eq!(t.schema().fields().len(), 3);
    }

    /// The latest insertion wins over commit order: within one append, on read and in compaction.
    #[tokio::test]
    async fn the_latest_insertion_time_wins() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        // One append: the row inserted later (2) wins though it comes first.
        let (t, r) = t.append(&[with_ingest(&[(T0, 1, 2.0, 20), (T0, 1, 1.0, 10)])], no_maintenance()).await.unwrap();
        assert_eq!(r.rows, 1);
        // A later commit carrying an older insertion time loses.
        let (t, _) = t.append(&[with_ingest(&[(T0, 1, 3.0, 15)])], no_maintenance()).await.unwrap();
        let sql = "SELECT value FROM iot.r WHERE device = 1";
        assert_eq!(values(&lake, sql).await, [2.0]);
        t.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(values(&lake, sql).await, [2.0]);
    }

    /// Two days of readings whose values don't compress: tens of 1 KiB parts per file.
    fn two_days() -> RecordBatch {
        const DAY: i64 = 86_400_000_000;
        let rows: Vec<(i64, i32, f64)> =
            (0..6000).map(|i: i32| (T0 + i64::from(i % 2) * DAY + i64::from(i), i % 7, f64::from(i).sin())).collect();
        batch(&rows)
    }

    /// A failed append leaves no multipart upload open and no data file behind, whether a part of
    /// a file fails, or starting the upload of the second partition's file.
    #[tokio::test]
    async fn a_failed_append_aborts_its_uploads() {
        for op in [Op::PutPart, Op::Put] {
            let (lake, store) = crate::testing::faulty_lake_multipart();
            let mut o = opts();
            // Row groups of 100 rows: a failed part shows while the file is written.
            o.properties.insert(crate::property::ROW_GROUP_ROWS.into(), "100".into());
            let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
            store.fail(op, "time_day=2026-01-02");
            assert!(t.append(&[two_days()], AppendOptions::default()).await.is_err(), "{op:?}");
            assert_eq!(store.open_uploads(), 0, "{op:?}");
            assert!(store.paths().await.iter().all(|p| !p.contains("/data/")), "{op:?}");
        }
    }

    /// When completing one file's upload fails, the others aren't left half done.
    #[tokio::test(start_paused = true)]
    async fn a_failed_upload_leaves_the_others_complete_or_aborted() {
        let (lake, store) = crate::testing::faulty_lake_multipart();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        store.set_latency(std::time::Duration::from_millis(100));
        store.fail(Op::Complete, "time_day=2026-01-02");
        assert!(t.append(&[two_days()], AppendOptions::default()).await.is_err());
        assert_eq!(store.open_uploads(), 0);
        assert!(store.paths().await.iter().all(|p| !p.contains("/data/")));
    }

    /// They stay what they were when others replaced one of them and their files were compacted.
    #[tokio::test]
    async fn the_rows_of_a_batch_are_those_that_its_append_wrote() {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(crate::property::COMPACT_MIN_FILES.into(), "2".into());
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let named = |id: &str| AppendOptions { batch_id: Some(id.into()), ..no_maintenance() };
        let next_day = T0 + 86_400_000_000;
        let (t, _) = t.append(&[batch(&[(next_day, 2, 3.0), (T0, 1, 1.0)])], named("one")).await.unwrap();
        let (t, _) = t.append(&[batch(&[(T0, 1, 9.0), (T0, 3, 4.0)])], named("two")).await.unwrap();
        let (t, report) = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
        assert_eq!(report.files_rewritten, 2);

        let known = async |t: &Table| {
            let ids = ["one", "two", "three"].map(String::from);
            let mut known: Vec<_> = t.find_batches(&ids).await.unwrap().into_keys().collect();
            known.sort();
            known
        };
        let rows = async |t: &Table, id: &str| {
            let rows = t.rows_of_batch(id).await.unwrap()?;
            let rows = arrow::compute::concat_batches(&t.schema(), &rows).unwrap();
            let line = |row| {
                let column = |i| arrow::util::display::array_value_to_string(rows.column(i), row).unwrap();
                format!("{} {} {}", column(0), column(1), column(2))
            };
            let mut lines: Vec<String> = (0..rows.num_rows()).map(line).collect();
            lines.sort();
            Some(lines)
        };
        let reopened = crate::testing::reopen(&store).table("iot.r").await.unwrap();
        for t in [&t, &reopened] {
            assert_eq!(rows(t, "one").await.unwrap(), ["2026-01-01T00:00:00Z 1 1.0", "2026-01-02T00:00:00Z 2 3.0"]);
            assert_eq!(rows(t, "two").await.unwrap(), ["2026-01-01T00:00:00Z 1 9.0", "2026-01-01T00:00:00Z 3 4.0"]);
            assert!(rows(t, "three").await.is_none());
            assert_eq!(known(t).await, ["one", "two"]);
        }

        // At most the manifest list and the manifest, and of each of its two files the end and the rows.
        let reopened = crate::testing::reopen(&store).table("iot.r").await.unwrap();
        let before = store.gets();
        rows(&reopened, "one").await.unwrap();
        let gets = store.gets() - before;
        assert!(gets <= 6, "{gets}");

        // A store that doesn't answer says nothing about the rows.
        store.fail(Op::Get, "/data/");
        let reopened = crate::testing::reopen(&store).table("iot.r").await.unwrap();
        let error = reopened.rows_of_batch("one").await.unwrap_err();
        assert!(!is_about_a_missing_file(&error), "{error:?}");
        store.heal();
        assert!(rows(&reopened, "one").await.is_some());
        // The files of an expired snapshot are deleted, also if this is a version from before that. It knows that the
        // table has the batch, and that isn't written again.
        let stale = crate::testing::reopen(&store).table("iot.r").await.unwrap();
        let live: Vec<_> = stale.files().await.unwrap().iter().map(|f| f.data_file.file_path().to_string()).collect();
        for path in store.paths().await {
            if path.contains("/data/") && !live.iter().any(|file| file.ends_with(&path)) {
                store.delete(&path.as_str().into()).await.unwrap();
            }
        }
        assert_eq!((rows(&stale, "one").await, known(&stale).await), (None, ["one", "two"].map(String::from).to_vec()));
        let (_, again) = stale.append(&[batch(&[(T0, 1, 1.0)])], named("one")).await.unwrap();
        assert!(again.commit.duplicate);
    }

    #[tokio::test]
    async fn empty_append_commits_nothing() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let (t2, r) = t.append(&[batch(&[])], AppendOptions::default()).await.unwrap();
        assert_eq!((t2.version(), r.rows, r.files, r.commit.attempts), (t.version(), 0, 0, 0));
    }

    #[tokio::test]
    async fn out_of_range_time_is_an_error() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        assert!(t.append(&[batch(&[(i64::MAX, 1, 1.0)])], AppendOptions::default()).await.is_err());
    }

    /// The append future can be spawned onto a multi-threaded runtime.
    #[tokio::test]
    async fn append_future_is_send() {
        fn assert_send<T: Send>(_: &T) {}
        let (lake, _store) = faulty_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        assert_send(&table.append(&[], AppendOptions::default()));
    }
}
