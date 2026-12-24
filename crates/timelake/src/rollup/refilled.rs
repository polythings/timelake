//! Partitions that an earlier release dropped without a record, and that late readings have begun again. Such a
//! partition is there, so its rollups' buckets look like ones to compute again. What gives it away is that a rollup
//! counts more rows there than the table has. The files don't: compaction, and other programs, change which are older.
//!
//! Rows that another program deleted look the same. If its snapshot is still there and came after the rollup's last
//! refresh, it tells. If not, the partition can be taken for a dropped one: queries on the raw table read its rows
//! then, and the bucket stays as it was.

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;

use iceberg::spec::{Operation, SnapshotRef};
use timelake_format::settings::PREFIX;

use super::{Definition, RollupFunction, partition_times, partitions};
use crate::Chunk;
use crate::commit::history;
use crate::error::Result;
use crate::ranges::Ranges;
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;

/// From here on, retention has dropped nothing of `raw`, whose live files are `files`: the first partition that has a row
/// from before its end, or the one that is open now. Retention only drops partitions that have ended, all their rows
/// at once, and the oldest first. So a row that came in time shows that no drop has reached it. That goes by the
/// insertion times. `None` if the table has no partitions.
pub(super) fn kept_since(raw: &Table, files: &[LiveEntry]) -> Option<i64> {
    let chunk = raw.contract().chunk?;
    let open = chunk.start_micros(chunk.value(chrono::Utc::now().timestamp_micros()).ok()?).ok()?;
    let Some(inserted) = raw.ingest_time_field_id() else { return Some(open) };
    let in_time = |f: &LiveEntry| {
        let Range { start, end } = partition_times(raw, file_partition(&f.data_file)?)?;
        // A device's clock can be ahead. But a time long before isn't one that Timelake has written.
        f.time_bounds(inserted).0.filter(|first| (start - (end - start)..=end).contains(first)).map(|_| start)
    };
    Some(files.iter().filter_map(in_time).fold(open, i64::min))
}

/// The names of the partitions that `files` of `raw` are in and that begin before `end`.
pub(super) fn labels(raw: &Table, files: &[LiveEntry], end: i64) -> Vec<String> {
    let Some(chunk) = raw.contract().chunk else { return vec![] };
    let mut values: Vec<_> = files.iter().filter_map(|f| file_partition(&f.data_file)).collect();
    values.sort_unstable();
    values.dedup();
    let before = values.into_iter().filter(|value| chunk.start_micros(*value).is_ok_and(|start| start < end));
    before.map(|value| chunk.label(value)).collect()
}

/// The rows that a table has, to compare with those that its rollups count.
pub(super) struct Rows<'a> {
    raw: &'a Table,
    files: &'a [LiveEntry],
    /// The time of the partition that each of `files` is in.
    times: Ranges,
    /// How many rows of each of `files` are sure to be readings that no other one has.
    sure: Vec<u64>,
    chunk: Chunk,
    /// [`kept_since`].
    kept: i64,
}

impl<'a> Rows<'a> {
    /// Those of `raw`, whose live files are `files`. `None` if nothing can be compared: a file is in no partition.
    pub(super) fn of(raw: &'a Table, files: &'a [LiveEntry]) -> Result<Option<Self>> {
        let (Some(chunk), Some(kept)) = (raw.contract().chunk, kept_since(raw, files)) else { return Ok(None) };
        let times = files.iter().map(|f| partition_times(raw, file_partition(&f.data_file)?));
        let Some(times) = times.collect::<Option<Ranges>>() else { return Ok(None) };
        Ok(Some(Self { raw, files, times, sure: crate::query::sure_readings(raw, files)?, chunk, kept }))
    }

    /// The newest time that `rollup`, up to date with commit `after`, counts more rows of than there are: up to where
    /// a drop ended. That is a partition, or a bucket if those are longer.
    ///
    /// Retention drops the oldest partitions first. So if no missing partition shows that some were dropped (up to
    /// `shown`), the first time that the rollup has rows of decides: if they are all there, none was. Then rows that
    /// are missing later were deleted by another program.
    pub(super) async fn dropped(
        &self,
        (rollup, def): (&Table, &Definition),
        after: i64,
        shown: Option<i64>,
    ) -> Result<Option<Range<i64>>> {
        let counted = self.counted(rollup, def).await?;
        let mut counted: Vec<_> = counted.into_iter().map(|((start, end), rows)| (start..end, rows)).collect();
        counted.retain(|(time, _)| shown.is_none_or(|end| end <= time.start));
        let mut found = None;
        if shown.is_none() && !counted.is_empty() {
            let (first, rows) = counted.remove(0);
            if !self.lacks(&first, rows, after).await? {
                return Ok(None);
            }
            found = Some(first);
        }
        for (time, rows) in counted.into_iter().rev() {
            if self.lacks(&time, rows, after).await? {
                found = Some(time);
                break;
            }
        }
        Ok(found.map(|time| time.start..time.end.min(self.kept)))
    }

    /// How many rows `rollup` counts in each partition that can have been dropped, or in each bucket that begins with
    /// one if buckets are longer. A bucket that reaches into the next partition is left out.
    async fn counted(&self, rollup: &Table, def: &Definition) -> Result<BTreeMap<(i64, i64), u64>> {
        let counts = def.aggregates.iter().filter(|a| a.function == RollupFunction::Count).map(|a| a.name.as_str());
        let buckets = crate::query::counted(rollup, &counts.collect::<Vec<_>>(), self.kept).await?;
        let mut counted = BTreeMap::new();
        for (start, rows) in buckets {
            let end = start.saturating_add(def.width);
            let Some(partition) = self.chunk.value(start).ok().and_then(|value| partition_times(self.raw, value))
            else {
                continue;
            };
            if def.width > partition.end - partition.start {
                counted.insert((start, end), rows);
            } else if end <= partition.end {
                *counted.entry((partition.start, partition.end)).or_insert(0) += rows;
            }
        }
        Ok(counted)
    }

    /// Whether the partitions that reach into `time` have fewer than `counted` readings, those that a rollup up to date
    /// with commit `after` had, and no snapshot shows that another program deleted some.
    async fn lacks(&self, time: &Range<i64>, counted: u64, after: i64) -> Result<bool> {
        let inside =
            || (0..self.files.len()).filter(|&i| self.times[i].start < time.end && time.start < self.times[i].end);
        let rows = |i: usize| self.files[i].data_file.record_count();
        if inside().map(rows).sum::<u64>() >= counted {
            // Copies of readings count once in a rollup. There are none if its files had as many rows as it counts.
            let seen = inside().filter(|&i| self.files[i].sequence_number <= after).map(rows).sum::<u64>();
            if seen == counted || inside().map(|i| self.sure[i]).sum::<u64>() >= counted {
                return Ok(false);
            }
            let start = inside().map(|i| self.times[i].start).min().unwrap_or(time.start);
            let end = inside().map(|i| self.times[i].end).max().unwrap_or(time.end);
            if crate::query::readings_in(self.raw, start..end).await? >= counted {
                return Ok(false);
            }
        }
        Ok(!deleted(self.raw, after, time).await?)
    }
}

/// Whether a snapshot from after commit `after` of `raw` shows that another program took files of `time` out. Such a
/// program doesn't carry on what Timelake writes into the summary of each snapshot. `false` if nothing tells.
async fn deleted(raw: &Table, after: i64, time: &Range<i64>) -> Result<bool> {
    let since: Vec<_> = history(raw).take_while(|s| s.sequence_number() > after).collect();
    for snapshot in since {
        let parent = snapshot.parent_snapshot_id().and_then(|id| raw.metadata().snapshot_by_id(id));
        let Some(parent) = parent else { return Ok(false) };
        // After a snapshot without Timelake's entries, those of 0.7.0 have none either, also if its retention wrote
        // them.
        let by_another = !by_timelake(snapshot) && by_timelake(parent);
        if !by_another || matches!(snapshot.summary().operation, Operation::Append | Operation::Replace) {
            continue;
        }
        let left = raw.files_at(snapshot).await?;
        let left: HashSet<_> = left.iter().map(|f| f.data_file.file_path()).collect();
        let before = raw.files_at(parent).await?;
        let gone: Vec<_> = before.iter().filter(|f| !left.contains(f.data_file.file_path())).cloned().collect();
        if partitions(raw, &gone).is_none_or(|p| p.iter().any(|p| p.start < time.end && time.start < p.end)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the summary of `snapshot` has an entry that only Timelake writes.
fn by_timelake(snapshot: &SnapshotRef) -> bool {
    snapshot.summary().additional_properties.keys().any(|key| key.starts_with(PREFIX))
}
