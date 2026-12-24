//! Puts newly computed buckets of a rollup in the place of those it has. A refresh for added rows only appends: the
//! newest copy of a bucket counts. That can't take out the bucket of a series whose rows are gone, so here the files
//! with the old buckets go in the commit that brings the new ones.
//!
//! Each commit does this for one partition of the rollup. A reader sees all old buckets of it or all new ones.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use arrow::array::RecordBatch;
use futures::StreamExt;
use iceberg::spec::DataFile;

use super::{ROWS_PER_COMMIT, Work, changed, partition_times, windows};
use crate::commit::{Change, Outcome, back_off, commit_if_same_files, gave_up};
use crate::error::{Error, Result};
use crate::ranges::{FAR, Ranges, ceil, complement, merge, subtract};
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::upgrade::build_index;
use crate::write::file_partition;

/// How often a partition is computed again because another process wrote to it meanwhile.
const MAX_ATTEMPTS: usize = 5;

/// Files of one partition of a rollup, and the buckets to compute again there.
struct Piece {
    files: Vec<LiveEntry>,
    buckets: Ranges,
}

/// What [`buckets`] did.
pub(super) struct Replaced {
    /// The rollup's new version.
    pub rollup: Table,
    /// The buckets that are done. For the others, the rollup had no file.
    pub buckets: Ranges,
    /// Rows written for them.
    pub rows: u64,
}

/// Computes the `outdated` buckets of `rollup` again, wherever it has files, and replaces them. Each commit has
/// `record`, what the rollup reflects until it's all done.
///
/// These commits take the last-value index. It is built again at the end, also if an earlier run stopped before that.
pub(super) async fn buckets(
    work: &Work<'_>,
    rollup: &Table,
    outdated: &[Range<i64>],
    record: &HashMap<String, String>,
) -> Result<Replaced> {
    let (mut left, mut done, mut rows, mut lost) = (outdated.to_vec(), vec![], 0, 0);
    let mut rollup = rollup.clone();
    loop {
        let files = rollup.files().await?;
        let Some(piece) = next_piece(&rollup, &files, &left, work.def.width) else {
            break;
        };
        match piece.replace(work, &rollup, record).await? {
            (Outcome::Committed(next, _), written) => {
                (rollup, rows) = (next, rows + written);
                left = subtract(&left, &piece.buckets);
                done.extend(piece.buckets);
                lost = 0;
            }
            // Computed again, from the files that are there now.
            (Outcome::Outdated(newest), _) => {
                lost += 1;
                if lost == MAX_ATTEMPTS {
                    return Err(gave_up(&rollup));
                }
                rollup = newest;
                back_off(lost + 1).await;
            }
        }
    }
    let without_index = rollup.last_value_index().is_none() && rollup.current_snapshot().is_some();
    if without_index && !outdated.is_empty() {
        rollup = build_index(&rollup).await?;
    }
    Ok(Replaced { rollup, buckets: merge(done), rows })
}

/// The oldest partition of `rollup` that has files with buckets that are `left` to compute.
fn next_piece(rollup: &Table, files: &[LiveEntry], left: &[Range<i64>], width: i64) -> Option<Piece> {
    let mut partitions: BTreeMap<_, Vec<&LiveEntry>> = BTreeMap::new();
    for f in files {
        partitions.entry(file_partition(&f.data_file)).or_default().push(f);
    }
    if partitions.contains_key(&None) {
        // A file that is in none can have any bucket, so all go at once.
        partitions = BTreeMap::from([(None, files.iter().collect())]);
    }
    partitions.into_iter().find_map(|(partition, files)| {
        // A bucket is in the partition that it starts in.
        let time = partition.and_then(|p| partition_times(rollup, p)).unwrap_or(-FAR..FAR);
        let inside = left.iter().map(|r| ceil(r.start.max(time.start), width)..ceil(r.end.min(time.end), width));
        let buckets: Ranges = inside.filter(|r| !r.is_empty()).collect();
        let reaches = |f: &&LiveEntry| {
            let hull = bucket_starts(rollup, f);
            buckets.iter().any(|r| r.start < hull.end && hull.start < r.end)
        };
        let files: Vec<_> = files.into_iter().filter(reaches).cloned().collect();
        (!files.is_empty()).then_some(Piece { files, buckets })
    })
}

/// From the first bucket in file `f` of `rollup` to right after the start of the last.
fn bucket_starts(rollup: &Table, f: &LiveEntry) -> Range<i64> {
    match rollup.time_field_id().map(|id| f.time_bounds(id)) {
        Some((Some(first), Some(last))) => first..last.saturating_add(1),
        _ => -FAR..FAR,
    }
}

/// The new files of a [`Piece`], as they are written.
#[derive(Default)]
struct NewFiles {
    files: Vec<DataFile>,
    uploads: Uploads,
    /// Rows for the next file.
    pending: Vec<RecordBatch>,
}

impl NewFiles {
    async fn add(&mut self, rollup: &Table, rows: RecordBatch) -> Result<()> {
        self.pending.push(rows);
        if self.pending.iter().map(RecordBatch::num_rows).sum::<usize>() >= ROWS_PER_COMMIT {
            self.write(rollup).await?;
        }
        Ok(())
    }

    async fn write(&mut self, rollup: &Table) -> Result<()> {
        let rows = std::mem::take(&mut self.pending);
        self.files.extend(rollup.write_files(&rows, &self.uploads).await?);
        Ok(())
    }
}

impl Piece {
    /// Commits new files in the place of these files of `rollup`. Returns the number of rows computed too.
    async fn replace(
        &self,
        work: &Work<'_>,
        rollup: &Table,
        record: &HashMap<String, String>,
    ) -> Result<(Outcome, u64)> {
        let mut new = NewFiles::default();
        let written = self.write(work, rollup, &mut new).await;
        let paths: Vec<String> = new.files.iter().map(|f| f.file_path().to_string()).collect();
        let result = match written {
            Ok(rows) => {
                let change = Change::Overwrite { added: new.files, removed: self.files.clone() };
                commit_if_same_files(rollup, &change, record, &new.uploads).await.map(|outcome| (outcome, rows))
            }
            Err(e) => Err(e),
        };
        new.uploads.abort().await;
        if !matches!(result, Ok((Outcome::Committed(..), _)) | Err(Error::CommitUnknown(_))) {
            // Nothing references them: a failed cleanup only wastes space.
            let _ = rollup.lake().storage().delete_many(paths).await;
        }
        result
    }

    /// Writes its buckets, computed from the raw table, and the others that its files have.
    async fn write(&self, work: &Work<'_>, rollup: &Table, new: &mut NewFiles) -> Result<u64> {
        let width = work.def.width;
        // Where the raw table has rows. Without time bounds on each file, that's one query for the whole piece.
        let queries: Vec<Ranges> = match changed(work.raw, &work.raw.files().await?, None, width) {
            Some(there) => {
                let empty = subtract(&self.buckets, &there);
                windows(&subtract(&self.buckets, &empty), width).into_iter().map(|w| vec![w]).collect()
            }
            None => vec![self.buckets.clone()],
        };
        let mut rows = 0;
        for (i, ranges) in queries.iter().enumerate() {
            for batch in work.compute(rollup, Some(ranges), i == 0).await? {
                rows += u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
                new.add(rollup, batch).await?;
            }
        }
        let hulls = self.files.iter().map(|f| bucket_starts(rollup, f));
        let span = hulls.reduce(|a, b| a.start.min(b.start)..a.end.max(b.end)).unwrap_or(0..0);
        for kept in complement(&self.buckets, span.start, span.end) {
            // From all files, since a newer one can have another copy of a bucket.
            let mut buckets = crate::query::rows_in(rollup, kept).await?;
            while let Some(batch) = buckets.next().await {
                new.add(rollup, batch?).await?;
            }
        }
        new.write(rollup).await?;
        Ok(rows)
    }
}
