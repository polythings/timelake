//! What a refresh writes to its rollup, all in one commit: files with the computed buckets come, files with buckets
//! that have to go leave, and the record says what the rollup reflects now. So readers see the rollup from before the
//! refresh or from after it, and a refresh that stops leaves only files that belong to no version.
//!
//! The newest copy of a bucket counts, so a bucket that only got new rows is computed and added. That can't take out
//! the bucket of a series whose rows are gone: the files with such buckets go, and their other buckets are written
//! again.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::RecordBatch;
use futures::StreamExt;
use iceberg::spec::DataFile;
use timelake_format::commit::MAX_ATTEMPTS;
use timelake_format::maintain::Appended;
use timelake_format::rows::{merge_latest, newest_time};

use super::{Reflects, Work};
use crate::commit::{Change, Outcome, back_off, commit_if_it_holds, gave_up};
use crate::error::{Error, Result};
use crate::ranges::{FAR, Ranges, merge, subtract};
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::upgrade::newest_rows;
use crate::write::file_partition;

/// The buckets that a refresh takes out of a rollup, and those that it computes.
pub(super) struct Buckets {
    /// Rows of them can be gone from the raw table.
    pub outdated: Ranges,
    /// The times to compute, with one query for each (`None` for all).
    pub computed: Vec<Option<Range<i64>>>,
}

impl Buckets {
    /// The buckets that files which leave the rollup have for nothing: they are gone, or computed again.
    fn dropped(&self) -> Ranges {
        let computed = self.computed.iter().map(|range| range.clone().unwrap_or(-FAR..FAR));
        merge(self.outdated.iter().cloned().chain(computed).collect())
    }
}

/// What [`write`] did.
pub(super) struct Written {
    /// Rows computed.
    pub rows: u64,
    /// Whether files left the rollup.
    pub replaced: bool,
}

/// Computes `buckets` and commits them to `rollup` with `record`, what it reflects then. `None` if another refresh has
/// finished meanwhile: it began at the same record, so what is left to do is another question.
pub(super) async fn write(
    work: &Work<'_>,
    rollup: &Table,
    buckets: &Buckets,
    record: &HashMap<String, String>,
) -> Result<Option<Written>> {
    let mut new = New::default();
    let committed = new.commit(work, rollup, buckets, record).await;
    new.uploads.abort().await;
    if !matches!(committed, Ok(Some(_)) | Err(Error::CommitUnknown(_))) {
        delete(rollup, new.computed.written.iter().chain(&new.kept.written)).await;
    }
    let Some((table, replaced)) = committed? else { return Ok(None) };
    if table.contract().auto_maintain {
        let own = table.current_snapshot().map_or(0, |s| s.sequence_number());
        // If it fails, a later refresh does it.
        let _ = table.maintain_what_is_due(Appended::new(own, new.touched())).await;
    }
    Ok(Some(Written { rows: new.computed.rows, replaced }))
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
    /// With buckets that were in files that go.
    kept: Files,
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

    /// The new version, and whether files left the rollup. `None` if another refresh has finished meanwhile.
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
            if !Reflects::same(begun, &rollup) {
                return Ok(None);
            }
        }
        for range in &buckets.computed {
            let ranges = range.clone().map(|range| vec![range]);
            for rows in work.compute(ranges.as_deref()).await? {
                self.computed.add(work, &rollup, &self.uploads, rows).await?;
            }
        }
        self.computed.write(&rollup, &self.uploads).await?;
        for attempt in 1..=MAX_ATTEMPTS {
            let (change, replaced) = self.change(work, &rollup, buckets).await?;
            let summary = self.summary(&rollup, record)?;
            let newest = match commit_if_it_holds(&rollup, &change, &summary, &self.uploads).await? {
                Outcome::Committed(table, _) => return Ok(Some((table, replaced))),
                Outcome::Outdated(newest) => newest,
            };
            if !Reflects::same(&rollup, &newest) {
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

    /// What the snapshot says: `record`, and that maintenance follows, as after an append.
    fn summary(&self, rollup: &Table, record: &HashMap<String, String>) -> Result<HashMap<String, String>> {
        let mut summary = record.clone();
        if rollup.contract().auto_maintain {
            let newest = |files: &Files| newest_time(rollup.contract(), files.latest.as_ref());
            summary.extend(rollup.says_it_maintains(newest(&self.computed)?.max(newest(&self.kept)?)));
        }
        Ok(summary)
    }

    /// The change that brings the computed buckets to this version of `rollup`, and whether it takes out files.
    async fn change(&mut self, work: &Work<'_>, rollup: &Table, buckets: &Buckets) -> Result<(Change, bool)> {
        let files = rollup.files().await?;
        let has_outdated = |f: &LiveEntry| {
            let hull = bucket_starts(rollup, f);
            buckets.outdated.iter().any(|r| r.start < hull.end && hull.start < r.end)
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
        for range in subtract(&hulls, &buckets.dropped()) {
            // From all files, since a newer one can have another copy of a bucket.
            let mut rows = crate::query::rows_in(rollup, range).await?;
            while let Some(rows) = rows.next().await {
                self.kept.add(work, rollup, &self.uploads, rows?).await?;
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
