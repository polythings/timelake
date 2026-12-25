//! Bringing a table to the current format (`timelake upgrade`), and back to an earlier snapshot (`rollback`).
//!
//! Every step is an ordinary commit, so nothing is lost: the previous snapshots stay readable, and the upgrade first
//! sets `timelake.keep-snapshots-until` so none of them expires for a while ([`DEFAULT_KEEP_SNAPSHOTS`] unless told
//! otherwise). Within that time, [`Table::rollback`] returns the table to the snapshot it had before the upgrade. Its
//! properties stay as the upgrade set them.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use iceberg::spec::{MAIN_BRANCH, Operation, SnapshotReference, SnapshotRetention};
use timelake_format::commit::MAX_ATTEMPTS;
use timelake_format::rows::{align_batch, latest_per_series, merge_latest};
use timelake_format::{FORMAT_VERSION, FormatVersion, duration_millis};

use crate::alter::update_properties;
use crate::commit::{
    Outcome, back_off, batch_ids, commit_index, gave_up, has_expired, operations_since, publish_retrying, rebase,
    rows_writable,
};
use crate::error::{Error, Result};
use crate::maintain::{MaintainOptions, compaction_plan};
use crate::ranges::FAR;
use crate::rollup::{RollupRefresh, begin_record, first_record, rolled_back};
use crate::table::Table;
use crate::{Session, head, property, summary};

/// How long an upgrade keeps every snapshot unless told otherwise: [`UpgradeOptions::keep_snapshots`].
pub const DEFAULT_KEEP_SNAPSHOTS: Duration = Duration::from_hours(7 * 24);

/// Options for [`Table::upgrade`].
#[derive(Clone, Debug)]
pub struct UpgradeOptions {
    /// Only work out what would change.
    pub dry_run: bool,
    /// Rewrite files that are unsorted or small, as `maintain` does.
    pub compact: bool,
    /// How long no snapshot may expire, so the upgrade can be rolled back.
    pub keep_snapshots: Duration,
}

impl Default for UpgradeOptions {
    fn default() -> Self {
        Self { dry_run: false, compact: true, keep_snapshots: DEFAULT_KEEP_SNAPSHOTS }
    }
}

/// One change an upgrade makes, in the order it makes them.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpgradeStep {
    /// Record the table format version, and keep every snapshot until `keep_until_ms`.
    SetFormatVersion {
        /// The format before.
        from: FormatVersion,
        /// The format after: [`FORMAT_VERSION`].
        to: FormatVersion,
    },
    /// Record how far retention dropped partitions of a table with rollups, by what these have, since Timelake 0.7.0
    /// and older kept no record. Without it, a refresh could take a late reading for a bucket to compute again.
    RecordDropped {
        /// The partitions before this time (µs since the epoch) were dropped. `None`: none were.
        before: Option<i64>,
        /// Those of them that are there, since rows arrived for them later.
        refilled: Vec<String>,
    },
    /// Build the last-value index the table lacks (a time-series table written by another engine).
    BuildLastValueIndex,
    /// Rewrite unsorted or small files.
    Compact {
        /// Partitions rewritten.
        partitions: usize,
        /// Data files replaced.
        files: usize,
    },
    /// Write the head object of the final version.
    WriteHead,
}

impl fmt::Display for UpgradeStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SetFormatVersion { from, to } => write!(f, "set table format {from} → {to}"),
            Self::RecordDropped { before: None, .. } => f.write_str("record that retention dropped nothing"),
            Self::RecordDropped { before: Some(before), refilled } => {
                let time = chrono::DateTime::from_timestamp_micros(*before).map(|t| t.format("%Y-%m-%dT%H:%M:%SZ"));
                let time = time.map_or_else(|| before.to_string(), |t| t.to_string());
                write!(f, "record that retention dropped the partitions before {time}")?;
                if !refilled.is_empty() {
                    write!(f, ", also {}: rows arrived there later, fewer than rollups count", refilled.join(", "))?;
                }
                Ok(())
            }
            Self::BuildLastValueIndex => f.write_str("build the last-value index"),
            Self::Compact { partitions, files } => {
                write!(f, "rewrite {files} unsorted or small files in {partitions} partitions")
            }
            Self::WriteHead => f.write_str("write the head object"),
        }
    }
}

/// What [`Table::upgrade`] did (or, with `dry_run`, would do).
#[derive(Clone, Debug)]
pub struct UpgradeReport {
    /// The steps, in order; empty if the table was already current.
    pub steps: Vec<UpgradeStep>,
    /// The version before the upgrade.
    pub version_before: u64,
    /// The snapshot before the upgrade: [`Table::rollback`] to it brings back the table's rows and files.
    pub snapshot_before: Option<i64>,
    /// No snapshot expires before this time (milliseconds since the epoch), unless the upgrade
    /// had nothing to do.
    pub keep_snapshots_until_ms: Option<i64>,
}

impl Table {
    /// Brings the table to the current format ([`FORMAT_VERSION`]) and layout, without losing
    /// data: every step is a commit, and no snapshot expires for `opts.keep_snapshots`, so
    /// [`Table::rollback`] to `report.snapshot_before` brings back the rows and files from before. The properties that
    /// it set stay, such as the record of what retention dropped: that is true of the earlier snapshot, too. Returns
    /// the new version.
    pub async fn upgrade(&self, opts: &UpgradeOptions) -> Result<(Table, UpgradeReport)> {
        let table = self.refresh().await?;
        rows_writable(&table)?;
        let steps = plan(&table, opts).await?;
        let mut report = UpgradeReport {
            steps,
            version_before: table.version(),
            snapshot_before: table.metadata().current_snapshot_id(),
            keep_snapshots_until_ms: None,
        };
        if opts.dry_run || report.steps.is_empty() {
            return Ok((table, report));
        }
        if report.steps == [UpgradeStep::WriteHead] {
            head::write(&table).await?;
            return Ok((table, report));
        }
        let until = chrono::Utc::now().timestamp_millis().saturating_add(duration_millis(opts.keep_snapshots));
        report.keep_snapshots_until_ms = Some(until);

        // Protect the snapshots before anything else commits, and record the format.
        let mut table = update_properties(&table, |base| {
            // The key can have been changed, and set back, since the steps were planned.
            rows_writable(base)?;
            let mut set = vec![
                (property::FORMAT_VERSION.into(), FORMAT_VERSION.to_string()),
                (property::KEEP_SNAPSHOTS_UNTIL.into(), until.to_string()),
            ];
            set.extend(base.contract().key_ids.iter().map(|ids| (property::KEY_FIELD_IDS.into(), ids.to_string())));
            Ok((set, vec![]))
        })
        .await?;
        for step in std::mem::take(&mut report.steps) {
            let (next, done) = take(table, step).await?;
            table = next;
            report.steps.extend(done);
        }
        if report.steps.contains(&UpgradeStep::WriteHead) {
            head::write(&table).await?;
        }
        Ok((table, report))
    }

    /// Makes `snapshot_id`, an earlier snapshot of this table, current again: a new version whose
    /// data is that snapshot's. Later snapshots stay in the history until they expire, so a
    /// rollback can be rolled back too. Returns the new version.
    pub async fn rollback(&self, snapshot_id: i64) -> Result<Table> {
        Ok(publish_retrying(&self.refresh().await?, |base| {
            Box::pin(async move {
                let snapshot = base.metadata().snapshot_by_id(snapshot_id);
                let snapshot =
                    snapshot.ok_or_else(|| Error::NotFound(format!("{}: snapshot {snapshot_id}", base.name())))?;
                let reference = SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None));
                let next = base.next_metadata().set_ref(MAIN_BRANCH, reference)?;
                let next = next.set_properties(rolled_back(base, Some(snapshot_id)))?;
                let next = batch_ids::roll_back_state(base, next, snapshot)?;
                Ok(Some((next.build()?.metadata, None, ())))
            })
        })
        .await?
        .0)
    }
}

/// Takes a planned `step`, but for the head's, which comes last. Returns the new version, and what was done. Others can
/// have written since the plan: then the record holds something else, or there is nothing to record any more.
async fn take(mut table: Table, step: UpgradeStep) -> Result<(Table, Option<UpgradeStep>)> {
    match step {
        UpgradeStep::RecordDropped { .. } => {
            let mut refilled = vec![];
            if let Some(recorded) = begin_record(&table).await? {
                (table, refilled) = (recorded.table, recorded.refilled);
            }
            let record = table.contract().dropped_before.map(|end| {
                let before = Some(end).filter(|end| *end > -FAR);
                UpgradeStep::RecordDropped { before, refilled }
            });
            return Ok((table, record));
        }
        UpgradeStep::BuildLastValueIndex => table = build_index(&table).await?.0,
        UpgradeStep::Compact { .. } => table = compact(table).await?,
        UpgradeStep::SetFormatVersion { .. } | UpgradeStep::WriteHead => {}
    }
    Ok((table, Some(step)))
}

/// Compacts `table` until no run has more to merge (a group of more files than one merge takes is
/// merged in parts).
async fn compact(mut table: Table) -> Result<Table> {
    loop {
        let o = MaintainOptions {
            retention: false,
            rollups: RollupRefresh::Never,
            index: false,
            expire: false,
            ..MaintainOptions::default()
        };
        let (compacted, report) = table.maintain(o).await?;
        table = compacted;
        if !report.more_to_compact || report.files_rewritten == 0 {
            return Ok(table);
        }
    }
}

/// The steps `table` needs.
async fn plan(table: &Table, opts: &UpgradeOptions) -> Result<Vec<UpgradeStep>> {
    let c = table.contract();
    let mut steps = vec![];
    if c.format_version < FORMAT_VERSION {
        steps.push(UpgradeStep::SetFormatVersion { from: c.format_version, to: FORMAT_VERSION });
    }
    // Before the steps that change data: once a rollup is refreshed, it may not show any more what was dropped.
    if let Some((before, refilled)) = first_record(table).await? {
        steps.push(UpgradeStep::RecordDropped { before, refilled });
    }
    if lacks_index(table).await? {
        steps.push(UpgradeStep::BuildLastValueIndex);
    }
    if opts.compact {
        let o = MaintainOptions { retention: false, expire: false, ..Default::default() };
        // With the footers, or a group that compaction leaves alone would be a step each time.
        let compaction = compaction_plan(table, &o, true).await?.groups;
        if !compaction.is_empty() {
            let files = compaction.iter().map(|(_, files)| files.len()).sum();
            let partitions = compaction.iter().map(|(p, _)| p).collect::<HashSet<_>>().len();
            steps.push(UpgradeStep::Compact { partitions, files });
        }
    }
    let head_current = head::stored_version(table).await? == Some(table.version());
    if c.head_format.is_some() && (!steps.is_empty() || !head_current) {
        steps.push(UpgradeStep::WriteHead);
    }
    Ok(steps)
}

/// Whether the last-value index has to be built from the data: the table has rows, and no index, as after a commit by
/// another engine, or the file is gone. Appends start none then, as it would lack the series that aren't in them.
pub(crate) async fn lacks_index(table: &Table) -> Result<bool> {
    if !table.contract().is_time_series() {
        return Ok(false);
    }
    if let Some(index) = table.last_value_index() {
        return Ok(!table.lake().storage().exists(&index).await?);
    }
    let has_rows = |s: HashMap<String, String>| s.get(summary::TOTAL_RECORDS).is_none_or(|rows| rows != "0");
    Ok(table.summary().await?.is_some_and(has_rows))
}

/// Builds the last-value index from the data and commits it. Rows that others append meanwhile are read as well, and
/// everything once more if others took rows out, or if files expired before they were read. Returns the new version, and
/// the bytes of data files read.
pub(crate) async fn build_index(table: &Table) -> Result<(Table, u64)> {
    let mut table = table.clone();
    // The newest rows but for those of the files `unread`.
    let (mut known, mut unread) = (None, table.clone());
    let mut bytes = 0;
    for attempt in 1..=MAX_ATTEMPTS {
        let rows = match newest_rows(&unread).await {
            Ok((rows, read)) => {
                bytes += read;
                rows
            }
            Err(e) => {
                let newest = has_expired(&table, e).await?;
                table = rebase(&table, newest).await?;
                (known, unread) = (None, table.clone());
                back_off(attempt).await;
                continue;
            }
        };
        let latest = match known {
            Some(known) => merge_latest(&table.schema(), table.contract(), &[known, rows.clone()])?.unwrap_or(rows),
            None => rows,
        };
        let newer = match commit_index(&table, latest.clone()).await? {
            Outcome::Committed(table, _) => return Ok((table, bytes)),
            Outcome::Outdated(newer) => newer,
        };
        (known, unread) = match appended_since(&table, &newer).await? {
            Some(appended) => (Some(latest), appended),
            None => (None, newer.clone()),
        };
        table = newer;
        back_off(attempt).await;
    }
    Err(gave_up(table.name()))
}

/// The newest row of every series among the files of `table`, sorted as an index is. Of a row that was written twice it
/// takes the later write, as appends and compaction do, also if queries on the table see both. And the bytes read.
async fn newest_rows(table: &Table) -> Result<(RecordBatch, u64)> {
    let Some(time_column) = &table.contract().time_column else {
        return Err(Error::invalid(format!("{} has no time column", table.name())));
    };
    let session = Session::new(table.lake().clone());
    let found = session.read_newest_rows(table.clone().without_index().deduplicated(), time_column).await?;
    let schema = table.schema();
    let rows = found.batches.iter().map(|b| align_batch(b, &schema)).collect::<Result<Vec<_>, _>>()?;
    let latest = latest_per_series(&schema, table.contract(), &rows)?;
    Ok((latest.unwrap_or_else(|| RecordBatch::new_empty(schema)), found.stats.scan.bytes_read))
}

/// `newer` with only the files that can have rows that `table` doesn't have. `None` if rows may be missing in it.
async fn appended_since(table: &Table, newer: &Table) -> Result<Option<Table>> {
    let only_added = |o: &Operation| matches!(o, Operation::Append | Operation::Replace);
    if !operations_since(table, newer).is_some_and(|since| since.iter().all(only_added)) {
        return Ok(None);
    }
    let known = table.current_snapshot().map_or(0, |s| s.sequence_number());
    let files = newer.files().await?.iter().filter(|f| f.sequence_number > known).cloned().collect();
    Ok(Some(newer.clone().with_files(Arc::new(files))))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::AsArray;
    use arrow::datatypes::{Float64Type, Int32Type};

    use super::*;
    use crate::testing::{
        FaultyStore, Op, T0, append_inserted_at, append_without_index, batch, faulty_lake, no_maintenance, opts,
        reopen, write_properties,
    };
    use crate::{AppendOptions, MaintainOptions};

    fn rows(t: &Table) -> u64 {
        t.summary_value(summary::TOTAL_RECORDS).and_then(|v| v.parse().ok()).unwrap_or(0)
    }

    /// A table as an older Timelake or another engine leaves it: format 0.1.0, no last-value index,
    /// no head, small files.
    async fn old_table() -> (crate::Lake, Table) {
        let (lake, _, table) = old_table_on().await;
        (lake, table)
    }

    async fn old_table_on() -> (crate::Lake, Arc<FaultyStore>, Table) {
        old_table_with(opts()).await
    }

    async fn old_table_with(mut o: crate::TableOptions) -> (crate::Lake, Arc<FaultyStore>, Table) {
        let (lake, store) = faulty_lake();
        o.properties.insert(property::HEAD_FORMAT.into(), timelake_format::NO_HEAD.into());
        let t = lake.create_table("iot.r", &crate::testing::schema(), o).await.unwrap();
        let unversioned = [(property::FORMAT_VERSION.into(), FormatVersion::UNVERSIONED.to_string())];
        let t = write_properties(&t, &unversioned, &[]).await.unwrap();
        let t = append_without_index(&t, &[batch(&[(T0, 1, 1.0), (T0 + 1, 2, 2.0)])]).await;
        let t = append_without_index(&t, &[batch(&[(T0 + 2, 1, 3.0)])]).await;
        // Writers from now on write heads, as a current Timelake does by default.
        let props = [(property::HEAD_FORMAT.into(), "arrow".to_string())];
        let t = write_properties(&t, &props, &[]).await.unwrap();
        crate::flush().await;
        lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
        (lake, store, t)
    }

    #[tokio::test]
    async fn upgrade_brings_a_table_to_the_current_format_and_rolls_back() {
        let (_lake, t) = old_table().await;
        let dry = UpgradeOptions { dry_run: true, ..Default::default() };
        let (same, plan) = t.upgrade(&dry).await.unwrap();
        assert_eq!(
            plan.steps,
            [
                UpgradeStep::SetFormatVersion { from: FormatVersion::UNVERSIONED, to: FORMAT_VERSION },
                UpgradeStep::BuildLastValueIndex,
                UpgradeStep::Compact { partitions: 1, files: 2 },
                UpgradeStep::WriteHead,
            ]
        );
        assert_eq!(same.version(), t.version(), "a dry run commits nothing");

        let (up, report) = t.upgrade(&UpgradeOptions::default()).await.unwrap();
        assert_eq!(report.steps, plan.steps);
        assert_eq!(up.contract().format_version, FORMAT_VERSION);
        assert!(up.last_value_index().is_some());
        assert_eq!((up.files().await.unwrap().len(), rows(&up)), (1, 3));
        assert_eq!(head::stored_version(&up).await.unwrap(), Some(up.version()));
        assert!(up.contract().keep_snapshots_until.is_some());

        // Protected snapshots don't expire, so the rollback finds the old files.
        let (up, m) = up.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!(m.snapshots_expired, 0);
        let back = up.rollback(report.snapshot_before.unwrap()).await.unwrap();
        assert_eq!((back.files().await.unwrap().len(), rows(&back)), (2, 3));
        assert!(back.last_value_index().is_none());

        // Upgrading again redoes the work; a current table needs nothing.
        let (again, _) = back.upgrade(&UpgradeOptions::default()).await.unwrap();
        let (_, nothing) = again.upgrade(&UpgradeOptions::default()).await.unwrap();
        assert!(nothing.steps.is_empty(), "{:?}", nothing.steps);
    }

    /// The newest value of every device, from the last-value index, as a new process finds it.
    async fn latest(store: &Arc<FaultyStore>) -> Vec<(i32, f64)> {
        crate::flush().await;
        assert!(reopen(store).table("iot.r").await.unwrap().last_value_index().is_some());
        let rows = Session::new(reopen(store)).latest("iot.r").await.unwrap().collect().await.unwrap();
        let mut latest: Vec<(i32, f64)> = vec![];
        for rows in rows {
            let (devices, values) =
                (rows["device"].as_primitive::<Int32Type>(), rows["value"].as_primitive::<Float64Type>());
            latest.extend(devices.values().iter().copied().zip(values.values().iter().copied()));
        }
        latest.sort_by_key(|row| row.0);
        latest
    }

    /// What another process does to the table while the index is built.
    #[derive(Clone, Copy, Debug)]
    enum Meanwhile {
        /// Newer rows of one device, and the first ones of another.
        Append,
        Compact,
        AppendAndCompact,
        /// Back to the first of the table's two snapshots.
        Rollback,
        /// Other rows on top of the first snapshot.
        RollbackAndAppend,
        /// A row of today, and the partition with all the others is past the retention.
        Drop,
    }

    impl Meanwhile {
        async fn make(self, store: &Arc<FaultyStore>, i: i32) {
            let mut t = reopen(store).table("iot.r").await.unwrap();
            if matches!(self, Self::Rollback | Self::RollbackAndAppend) {
                let first = t.metadata().snapshots().min_by_key(|s| s.sequence_number()).unwrap().snapshot_id();
                t = t.rollback(first).await.unwrap();
            }
            if matches!(self, Self::Append | Self::AppendAndCompact | Self::RollbackAndAppend) {
                let time = T0 + 9 + i64::from(i);
                let rows = [batch(&[(time, 1, 9.0 + f64::from(i)), (time, 3 + i, 9.0)])];
                t = t.append(&rows, no_maintenance()).await.unwrap().0;
            }
            if matches!(self, Self::Compact | Self::AppendAndCompact) {
                compact(t).await.unwrap();
            } else if matches!(self, Self::Drop) {
                let today = [batch(&[(chrono::Utc::now().timestamp_micros(), 3 + i, 9.0)])];
                let t = t.append(&today, no_maintenance()).await.unwrap().0;
                let t = t.set_properties(&[("retention", Some("7d"))]).await.unwrap();
                let report = t.maintain(MaintainOptions::default()).await.unwrap().1;
                assert_eq!(report.partitions_dropped, 1);
            }
            crate::flush().await;
        }
    }

    /// #308: other processes change the table between the reading of its rows and the commit of the index, once or
    /// twice. The index has the newest rows of the version that it is committed on.
    #[tokio::test]
    async fn the_index_has_what_changed_while_it_was_built() {
        use Meanwhile::{Append, AppendAndCompact, Compact, Drop, Rollback, RollbackAndAppend};
        for (meanwhile, expected) in [
            (vec![Append], vec![(1, 9.0), (2, 2.0), (3, 9.0)]),
            (vec![Append, Append], vec![(1, 10.0), (2, 2.0), (3, 9.0), (4, 9.0)]),
            (vec![Compact], vec![(1, 3.0), (2, 2.0)]),
            (vec![AppendAndCompact], vec![(1, 9.0), (2, 2.0), (3, 9.0)]),
            (vec![Rollback], vec![(1, 1.0), (2, 2.0)]),
            (vec![RollbackAndAppend], vec![(1, 9.0), (2, 2.0), (3, 9.0)]),
            (vec![Drop], vec![(3, 9.0)]),
            (vec![Append, Rollback], vec![(1, 1.0), (2, 2.0)]),
        ] {
            let (_, store, t) = old_table_on().await;
            let options = UpgradeOptions { compact: false, ..Default::default() };
            let mut held = store.hold(Op::Put, &format!("/v{}.metadata.json", t.version() + 2));
            let (upgraded, ()) = tokio::join!(t.upgrade(&options), async {
                for (i, other) in meanwhile.iter().enumerate() {
                    held.arrived().await;
                    other.make(&store, i32::try_from(i).unwrap()).await;
                    let next = reopen(&store).table("iot.r").await.unwrap().version() + 1;
                    let next = store.hold(Op::Put, &format!("/v{next}.metadata.json"));
                    std::mem::replace(&mut held, next).release();
                }
                held.release();
            });
            upgraded.unwrap();
            assert_eq!(latest(&store).await, expected, "{meanwhile:?}");
        }
    }

    /// The files with the rows expire before they are read: others have merged them. The newest version has the rows too.
    #[tokio::test]
    async fn the_index_is_built_from_the_newest_version_once_files_have_expired() {
        let (_, store, t) = old_table_on().await;
        let settings = [
            (property::MIN_SNAPSHOTS.into(), "1".to_string()),
            (property::MAX_SNAPSHOTS.into(), "1".to_string()),
            (property::EXPIRED_FILE_RETENTION.into(), "off".to_string()),
        ];
        let t = write_properties(&t, &settings, &[]).await.unwrap();
        let only_index =
            MaintainOptions { compact: false, retention: false, expire: false, ..MaintainOptions::default() };
        let mut held = store.hold(Op::Get, ".parquet");
        let (built, ()) = tokio::join!(t.maintain(only_index), async {
            held.arrived().await;
            let other = reopen(&store).table("iot.r").await.unwrap();
            let other = append_without_index(&other, &[batch(&[(T0 + 9, 3, 9.0)])]).await;
            let report = other.maintain(MaintainOptions { index: false, ..Default::default() }).await.unwrap().1;
            assert_eq!((report.files_rewritten, report.index_built), (3, false));
            assert!(report.objects_deleted >= 3, "{report:?}");
            crate::flush().await;
            held.release();
        });
        assert!(built.unwrap().1.index_built);
        assert_eq!(latest(&store).await, [(1, 3.0), (2, 2.0), (3, 9.0)]);
    }

    /// Of a row that was written twice, the index has the later insertion, and without an insertion time the later
    /// commit, also in a table whose queries see both. Here the later insertion is committed first.
    #[tokio::test]
    async fn the_index_has_the_later_write_of_a_row() {
        for (dedup, read_dedup) in [(true, true), (true, false), (false, true)] {
            for ingest_time in [true, false] {
                let properties = HashMap::from([(property::READ_DEDUP.into(), read_dedup.to_string())]);
                let o = opts();
                let o = crate::TableOptions { dedup: Some(dedup), ingest_time: Some(ingest_time), properties, ..o };
                let (_, store, mut t) = old_table_with(o).await;
                for (value, inserted) in [(1.0, 2), (2.0, 1)] {
                    let rows: Vec<_> = (100..300).map(|d| (T0 + 5, d, value)).collect();
                    t = append_inserted_at(&t, &[batch(&rows)], inserted).await;
                }
                t.upgrade(&UpgradeOptions { compact: false, ..Default::default() }).await.unwrap();
                let later = if ingest_time { 1.0 } else { 2.0 };
                let expected: Vec<_> = [(1, 3.0), (2, 2.0)].into_iter().chain((100..300).map(|d| (d, later))).collect();
                let case = format!("dedup: {dedup}, on read: {read_dedup}, insertion time: {ingest_time}");
                assert_eq!(latest(&store).await, expected, "{case}");
            }
        }
    }

    /// The index that an upgrade builds is extended by the next appends like any other: each series is in it once,
    /// with its newest row.
    #[tokio::test]
    async fn appends_extend_an_index_that_an_upgrade_built() {
        let (_, store, t) = old_table_on().await;
        let devices = 100..1000;
        let rows: Vec<_> = devices.clone().map(|d| (T0 + 5, d, 0.0)).collect();
        let t = append_without_index(&t, &[batch(&rows)]).await;
        let (mut t, _) = t.upgrade(&UpgradeOptions::default()).await.unwrap();
        for round in 1..=3 {
            let rows: Vec<_> = devices.clone().map(|d| (T0 + 5 + i64::from(round), d, f64::from(round))).collect();
            t = t.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
            let expected = [(1, 3.0), (2, 2.0)].into_iter().chain(devices.clone().map(|d| (d, f64::from(round))));
            assert_eq!(latest(&store).await, expected.collect::<Vec<_>>(), "round {round}");
        }
    }

    /// Up to 0.7.0 an upgrade built an index that wasn't sorted, and an append to it could leave a series in it twice.
    /// The next append puts it right.
    #[tokio::test]
    async fn an_append_repairs_an_index_that_an_old_upgrade_built() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
        let rows = [(T0 + 5, 4, 4.0), (T0 + 1, 3, 0.0), (T0 + 2, 2, 2.0), (T0 + 5, 3, 3.0), (T0 + 3, 1, 3.0)];
        let (t, _) = t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        crate::flush().await;
        let index = timelake_format::rows::with_ingest_time(&batch(&rows), "_ingest_ts", T0).unwrap();
        let index = timelake_format::lvi::encode(&index).unwrap();
        lake.storage().write(&t.last_value_index().unwrap(), index.into()).await.unwrap();
        lake.storage().delete(&timelake_format::layout::head_uri(t.location())).await.unwrap();
        let before = [(1, 3.0), (2, 2.0), (3, 0.0), (3, 3.0), (4, 4.0)];
        assert_eq!(latest(&store).await, before);
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.append(&[batch(&[(T0 + 6, 2, 5.0)])], no_maintenance()).await.unwrap();
        assert_eq!(latest(&store).await, [(1, 3.0), (2, 5.0), (3, 3.0), (4, 4.0)]);
    }

    /// After a rollback, a batch from the abandoned snapshots is no longer a duplicate.
    #[tokio::test]
    async fn rolled_back_batches_can_be_appended_again() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
        let o = |id: &str| AppendOptions { batch_id: Some(id.into()), ..no_maintenance() };
        let (t, _) = t.append(&[batch(&[(T0, 1, 1.0)])], o("a")).await.unwrap();
        let before = t.metadata().current_snapshot_id().unwrap();
        let (t, _) = t.append(&[batch(&[(T0 + 1, 1, 2.0)])], o("b")).await.unwrap();
        let t = t.rollback(before).await.unwrap();
        let (t, r) = t.append(&[batch(&[(T0 + 1, 1, 2.0)])], o("b")).await.unwrap();
        assert_eq!((r.rows, rows(&t)), (1, 2));
        let (_, r) = t.append(&[batch(&[(T0, 1, 1.0)])], o("a")).await.unwrap();
        assert!(r.commit.duplicate);
    }
}
