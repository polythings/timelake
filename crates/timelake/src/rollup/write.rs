//! What a refresh writes to its rollup, all in one commit: files with the computed buckets come, files with buckets
//! that have to go leave, and the record says what the rollup reflects now. So readers see the rollup from before the
//! refresh or from after it, and a refresh that stops leaves only files that belong to no version.
//!
//! The newest copy of a bucket counts, so a bucket that only got new rows is computed and added. That can't take out
//! the bucket of a series whose rows are gone: the files with such buckets go, and their other buckets are written
//! again.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::RecordBatch;
use futures::StreamExt;
use iceberg::spec::DataFile;
use timelake_format::commit::MAX_ATTEMPTS;
use timelake_format::maintain::Appended;
use timelake_format::rows::{merge_latest, newest_time};

use super::compare::Compared;
use super::plan::Buckets;
use super::{Computed, Reflects, Work};
use crate::commit::{Change, Outcome, Wanted, back_off, commit_if_it_holds, commit_index, gave_up};
use crate::error::{Error, Result};
use crate::property;
use crate::ranges::{FAR, merge, subtract};
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::upgrade::newest_rows;
use crate::write::file_partition;

/// What [`write`] did.
pub(super) struct Written {
    /// Rows computed.
    pub rows: u64,
    /// Those that were computed only for the series that changed.
    pub by_series: u64,
    /// Whether files left the rollup.
    pub replaced: bool,
    /// Whether that was in vain: another refresh has written meanwhile. It began at the same record, so what is left to
    /// do is another question.
    pub lost: bool,
    /// Otherwise the rollup as it is then, and what its own maintenance has to know.
    pub committed: Option<(Table, Appended)>,
}

/// Computes `buckets` and commits them to `rollup` with `record`, what it reflects then.
pub(super) async fn write(
    work: &Work<'_>,
    rollup: &Table,
    buckets: &Buckets,
    record: &HashMap<String, String>,
) -> Result<Written> {
    let mut new = New::default();
    let committed = new.commit(work, rollup, buckets, record).await;
    new.uploads.abort().await;
    if !matches!(committed, Ok(Some(_)) | Err(Error::CommitUnknown(_))) {
        delete(rollup, new.computed.written.iter().chain(&new.kept.written)).await;
    }
    let rows = new.computed.rows;
    let Some((table, replaced)) = committed? else {
        return Ok(Written { rows, by_series: 0, replaced: false, lost: true, committed: None });
    };
    let table = with_index(rollup, table).await;
    let own = table.current_snapshot().map_or(0, |s| s.sequence_number());
    let appended = Appended::new(own, new.touched());
    Ok(Written { rows, by_series: new.by_series, replaced, lost: false, committed: Some((table, appended)) })
}

/// `table`, a new version of `before`, with a last-value index if that one had one. New rows are added to the one from
/// before, and another program can have deleted its file. If it can't be made, a later maintenance does it.
async fn with_index(before: &Table, table: Table) -> Table {
    if before.last_value_index().is_none() || table.last_value_index().is_some() {
        return table;
    }
    let made = async { commit_index(&table, newest_rows(&table).await?.0, &Wanted::default()).await };
    match made.await {
        Ok(Outcome::Committed(table, _)) => table,
        _ => table,
    }
}

/// Deletes files that belong to no version. If that fails, they only take up space.
async fn delete(rollup: &Table, files: impl Iterator<Item = &DataFile>) {
    let paths = files.map(|f| f.file_path().to_string()).collect();
    let _ = rollup.lake().storage().delete_many(paths).await;
}

/// From the first bucket in file `f` of `rollup` to right after the start of the last.
fn bucket_starts(rollup: &Table, f: &LiveEntry) -> Range<i64> {
    match rollup.time_field_id().map(|id| f.time_bounds(id)) {
        Some((Some(first), Some(last))) => first..last.saturating_add(1),
        _ => -FAR..FAR,
    }
}

/// The new files of a rollup.
#[derive(Default)]
struct New {
    uploads: Uploads,
    /// With buckets computed from the raw table.
    computed: Files,
    /// The rows in them that were computed only for the series that changed.
    by_series: u64,
    /// With buckets that were in files that go.
    kept: Files,
    /// Which stored rows don't stay, once everything is computed.
    compared: Option<Compared>,
}

/// Files, as they are written.
#[derive(Default)]
struct Files {
    written: Vec<DataFile>,
    rows: u64,
    /// The newest row per series in them.
    latest: Option<RecordBatch>,
    /// Rows for the next files.
    pending: Vec<RecordBatch>,
}

impl Files {
    async fn add(&mut self, work: &Work<'_>, rollup: &Table, uploads: &Uploads, rows: RecordBatch) -> Result<()> {
        self.pending.push(rows);
        if self.pending.iter().map(RecordBatch::num_rows).sum::<usize>() >= work.rows_at_once {
            self.write(rollup, uploads).await?;
        }
        Ok(())
    }

    async fn write(&mut self, rollup: &Table, uploads: &Uploads) -> Result<()> {
        let rows = std::mem::take(&mut self.pending);
        if rows.iter().all(|batch| batch.num_rows() == 0) {
            return Ok(());
        }
        if !self.written.is_empty() {
            // The end of each file waits in memory for the commit. With one part of many, that's too much.
            uploads.send().await?;
        }
        let (files, latest) = rollup.write_files(&rows, uploads).await?;
        self.rows += files.iter().map(DataFile::record_count).sum::<u64>();
        self.written.extend(files);
        let parts: Vec<_> = self.latest.take().into_iter().chain(latest).collect();
        self.latest = merge_latest(&rollup.schema(), rollup.contract(), &parts)?;
        Ok(())
    }
}

impl New {
    /// The partitions with new files.
    fn touched(&self) -> HashSet<Option<i32>> {
        self.computed.written.iter().chain(&self.kept.written).map(file_partition).collect()
    }

    /// The new version, and whether files left the rollup. `None` if another refresh has written meanwhile.
    async fn commit(
        &mut self,
        work: &Work<'_>,
        rollup: &Table,
        buckets: &Buckets,
        record: &HashMap<String, String>,
    ) -> Result<Option<(Table, bool)>> {
        let begun = rollup;
        let mut rollup = begun.clone();
        if !buckets.computed.is_empty() {
            rollup = work.fitted(begun).await?;
            if !Reflects::same_progress(begun, &rollup) {
                return Ok(None);
            }
        }
        // Outdated buckets leave the rollup, also those that would be the same as before.
        let skip_equal = rollup.contract().rollup_skip_equal_rows && buckets.outdated.is_empty();
        let mut compared = Compared::new(work.raw, work.def, buckets.gone, skip_equal)?;
        let mut parts: VecDeque<_> = buckets.computed.iter().cloned().collect();
        while let Some(part) = parts.pop_front() {
            let computed = match work.compute(&part).await? {
                Computed::Rows(rows) => rows,
                Computed::TooMany(first, others) => {
                    parts.push_front(others);
                    parts.push_front(first);
                    continue;
                }
            };
            let rows = compared.new_rows(&rollup, &part, computed).await?;
            if part.among.is_some() {
                self.by_series += rows.iter().map(|batch| batch.num_rows() as u64).sum::<u64>();
            }
            for rows in rows {
                self.computed.add(work, &rollup, &self.uploads, rows).await?;
            }
        }
        self.computed.write(&rollup, &self.uploads).await?;
        self.compared = Some(compared);
        for attempt in 1..=MAX_ATTEMPTS {
            let (change, replaced) = self.change(work, &rollup, buckets).await?;
            let summary = self.summary(&rollup, buckets, record)?;
            let newest = match commit_if_it_holds(&rollup, &change, &summary, &self.uploads).await? {
                Outcome::Committed(table, _) => return Ok(Some((table, replaced))),
                Outcome::Outdated(newest) => newest,
            };
            if !Reflects::same_progress(begun, &newest) {
                return Ok(None);
            }
            // Others compacted it, so other files have to go. What is computed stays right.
            self.uploads.send().await?;
            delete(&rollup, std::mem::take(&mut self.kept).written.iter()).await;
            rollup = newest;
            back_off(attempt + 1).await;
        }
        Err(gave_up(rollup.name()))
    }

    /// What the snapshot says: `record`, how far the refresh has come, and that maintenance follows, as after an append.
    fn summary(
        &self,
        rollup: &Table,
        buckets: &Buckets,
        record: &HashMap<String, String>,
    ) -> Result<HashMap<String, String>> {
        let mut summary = record.clone();
        if rollup.metadata().properties().contains_key(property::ROLLUP_IN_PARTS) {
            summary.insert(crate::summary::ROLLUP_PROGRESS.into(), buckets.progress.to_string());
        }
        if rollup.contract().auto_maintain {
            let newest = |files: &Files| newest_time(rollup.contract(), files.latest.as_ref());
            summary.extend(rollup.says_it_maintains(newest(&self.computed)?.max(newest(&self.kept)?)));
        }
        Ok(summary)
    }

    /// The change that brings the computed buckets to this version of `rollup`, and whether it takes out files.
    async fn change(&mut self, work: &Work<'_>, rollup: &Table, buckets: &Buckets) -> Result<(Change, bool)> {
        let files = rollup.files().await?;
        let gone = self.compared.as_ref().map_or_default(|compared| compared.gone.times());
        let has_outdated = |f: &LiveEntry| {
            let hull = bucket_starts(rollup, f);
            buckets.outdated.iter().chain(&gone).any(|r| r.start < hull.end && hull.start < r.end)
        };
        let (removed, stay): (Vec<_>, Vec<_>) = files.iter().cloned().partition(has_outdated);
        let mut added = self.computed.written.clone();
        if removed.is_empty() {
            let latest = self.computed.latest.clone();
            let nothing = Change::Delete { removed, lvi_cutoff: None, dropped_before: None };
            return Ok((
                if added.is_empty() { nothing } else { Change::Append { files: added, latest, batch_ids: vec![] } },
                false,
            ));
        }

        let hulls = merge(removed.iter().map(|f| bucket_starts(rollup, f)).collect());
        // Of buckets that were compared, some rows can have to stay.
        let by_rows = self.compared.as_ref().is_some_and(Compared::by_rows);
        let dropped = if by_rows { buckets.outdated.clone() } else { buckets.dropped() };
        for range in subtract(&hulls, &dropped) {
            // From all files, since a newer one can have another copy of a bucket.
            let mut rows = crate::query::rows_in(rollup, range).await?;
            while let Some(rows) = rows.next().await {
                let rows = rows?;
                let rows = self.compared.as_ref().map_or_else(|| Ok(rows.clone()), |of| of.to_keep(&rows))?;
                self.kept.add(work, rollup, &self.uploads, rows).await?;
            }
        }
        self.kept.write(rollup, &self.uploads).await?;
        added.extend(self.kept.written.iter().cloned());

        // The index goes by the files that are there afterwards: a series can have lost its newest bucket.
        let mut parts = vec![];
        if !stay.is_empty() {
            parts.push(newest_rows(&rollup.clone().with_files(Arc::new(stay))).await?.0);
        }
        parts.extend(self.kept.latest.iter().chain(&self.computed.latest).cloned());
        let latest = merge_latest(&rollup.schema(), rollup.contract(), &parts)?;
        Ok((Change::Overwrite { added, removed, latest }, true))
    }
}
