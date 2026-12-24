//! Partitions that an earlier release dropped without a record, and that late readings have begun again. Such a
//! partition is there, so its rollups' buckets look like ones to compute again. What gives it away is that a rollup
//! counts more rows there than the table has.
//!
//! Rows that another program deleted look the same. If its snapshot is still there and came after the rollup's last
//! refresh, it tells. If not, the partition is taken for a dropped one: queries on the raw table read its rows then,
//! and the bucket stays as it was.

use std::collections::HashSet;
use std::ops::Range;

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use futures::StreamExt;
use iceberg::spec::{Operation, SnapshotRef};
use timelake_format::settings::PREFIX;

use super::{Definition, RollupFunction, oldest_files, partition_times, partitions};
use crate::commit::history;
use crate::error::Result;
use crate::ranges::{Ranges, ceil, floor};
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;

/// The first partitions of a table, as far as each has only files from after one of a later time. Retention drops the
/// oldest partitions, so it can have dropped these, and rows for them can have arrived since.
#[derive(Debug, Default)]
pub(super) struct Refilled {
    /// Their times, oldest first.
    partitions: Ranges,
    /// The start of the partition after them. That one has older files, so nothing was dropped from there on.
    until: i64,
}

impl Refilled {
    /// Those of `raw`, whose live files are `files`.
    pub(super) fn of(raw: &Table, files: &[LiveEntry]) -> Self {
        let Some(partitions) = oldest_files(files) else { return Self::default() };
        let young = partitions.iter().take_while(|p| p.first > p.later).count();
        let times: Option<Ranges> = partitions.iter().take(young + 1).map(|p| partition_times(raw, p.value)).collect();
        // The last one of a table is never among them.
        match times.map(|mut times| (times.pop(), times)) {
            Some((Some(next), partitions)) => Self { partitions, until: next.start },
            _ => Self::default(),
        }
    }

    /// Where the last of them ends, if there are any.
    pub(super) fn end(&self) -> Option<i64> {
        self.partitions.last().map(|p| p.end)
    }

    /// The names of those that begin before `end`.
    pub(super) fn labels(&self, raw: &Table, end: i64) -> Vec<String> {
        let Some(chunk) = raw.contract().chunk else { return vec![] };
        let dropped = self.partitions.iter().take_while(|p| p.start < end);
        dropped.filter_map(|p| Some(chunk.label(chunk.value(p.start).ok()?))).collect()
    }

    /// The newest of these partitions that `rollup`, up to date with commit `after` of `raw`, counts more rows of than
    /// there are: up to where the drop may have ended. For buckets wider than a partition, this goes by the bucket.
    ///
    /// Retention drops the oldest partitions first. So if none is missing before these, by the buckets that rollups
    /// still have (up to `shown`), and the first of them has all its rows, none was dropped, and the others aren't
    /// looked at.
    pub(super) async fn dropped(
        &self,
        raw: &Table,
        files: &[LiveEntry],
        (rollup, def): (&Table, &Definition),
        after: i64,
        shown: Option<i64>,
    ) -> Result<Option<Range<i64>>> {
        let mut units: Ranges = self.partitions.iter().map(|p| unit(p, def.width)).collect();
        units.dedup();
        let short = async |unit: &Range<i64>| {
            let fewer = counted(rollup, def, unit).await? > rows_in_partitions(raw, files, unit);
            Ok::<_, crate::Error>(fewer && !deleted(raw, after, unit).await?)
        };
        let Some(first) = units.first() else { return Ok(None) };
        if shown.is_none() && !short(first).await? {
            return Ok(None);
        }
        for unit in units.iter().rev().filter(|unit| shown.is_none_or(|end| end < unit.end)) {
            if short(unit).await? {
                return Ok(Some(unit.start..unit.end.min(self.until)));
            }
        }
        Ok(None)
    }
}

/// The time to compare the rows of for a `partition` and buckets of `width`: the longer of the two.
fn unit(partition: &Range<i64>, width: i64) -> Range<i64> {
    if width <= partition.end - partition.start {
        return partition.clone();
    }
    let start = floor(partition.start, width);
    start..start.saturating_add(width)
}

/// The rows of the partitions of `raw` that reach into `time`.
fn rows_in_partitions(raw: &Table, files: &[LiveEntry], time: &Range<i64>) -> u64 {
    let times = |f: &LiveEntry| partition_times(raw, file_partition(&f.data_file)?);
    let inside = files.iter().filter(|f| times(f).is_none_or(|p| p.start < time.end && time.start < p.end));
    inside.map(|f| f.data_file.record_count()).sum()
}

/// At least how many rows the buckets of `rollup` in `time` were computed from: what its counts say, and one for a
/// bucket without a count.
async fn counted(rollup: &Table, def: &Definition, time: &Range<i64>) -> Result<u64> {
    let whole = ceil(time.start, def.width)..floor(time.end, def.width);
    if whole.is_empty() {
        return Ok(0);
    }
    let counts = def.aggregates.iter().filter(|a| a.function == RollupFunction::Count).map(|a| a.name.as_str());
    let counts: Vec<_> = counts.collect();
    let (mut rows, mut buckets) = (0, crate::query::rows_in(rollup, whole).await?);
    while let Some(batch) = buckets.next().await {
        let batch = batch?;
        let columns: Vec<_> = counts.iter().filter_map(|name| batch.column_by_name(name)).collect();
        let columns: Vec<_> = columns.iter().filter_map(|c| c.as_primitive_opt::<Int64Type>()).collect();
        for row in 0..batch.num_rows() {
            let most = columns.iter().map(|c| u64::try_from(c.value(row)).unwrap_or(0)).max();
            rows += most.unwrap_or(0).max(1);
        }
    }
    Ok(rows)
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
