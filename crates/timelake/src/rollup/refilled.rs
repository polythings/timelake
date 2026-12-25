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

use super::columns::field_ids;
use super::{Aggregate, Definition, RollupFunction, partition_times, partitions};
use crate::Chunk;
use crate::commit::history;
use crate::error::Result;
use crate::ranges::Ranges;
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;

/// From here on, retention has dropped nothing of `raw`, whose live files are `files`: the first partition that has a
/// row from before its end, or the one that is open now. Retention only drops partitions that have ended, all their
/// rows at once, and the oldest first. So a row that came in time shows that no drop has reached it. That goes by the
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

/// What a rollup counts of some time: the rows, and for each of its [`Values`] how many there were.
type Counts = Vec<u64>;

/// A column of the raw table that can be null, whose values a rollup counts. A few rows with a value there can be as
/// many as it counts, so rows don't compare with that.
struct Values {
    /// The place of the count among those of the rollup.
    count: usize,
    column: String,
    id: i32,
}

impl Values {
    /// Those that `rollup` counts. A column that isn't what it was tells nothing.
    fn of(raw: &Table, (rollup, def): (&Table, &Definition)) -> Vec<Self> {
        let Ok(ids) = field_ids(def, raw, rollup) else { return vec![] };
        let schema = raw.schema();
        let nullable = |name: &str| {
            schema.field_with_name(name).is_ok_and(arrow::datatypes::Field::is_nullable)
                && raw.contract().time_column.as_deref() != Some(name)
        };
        let counts = def.aggregates.iter().zip(&ids.source.aggregates).filter(|(a, _)| is_count(a)).enumerate();
        let values = counts.filter_map(|(count, (a, id))| {
            let column = a.column.clone().filter(|name| nullable(name))?;
            Some(Self { count, column, id: (*id)? })
        });
        values.collect()
    }
}

fn is_count(aggregate: &Aggregate) -> bool {
    aggregate.function == RollupFunction::Count
}

/// The rows that a table has, to compare with those that its rollups count.
pub(super) struct Rows<'a> {
    raw: &'a Table,
    files: &'a [LiveEntry],
    /// The time of the partition that each of `files` is in.
    times: Ranges,
    chunk: Chunk,
    /// [`kept_since`].
    kept: i64,
}

impl<'a> Rows<'a> {
    /// Those of `raw`, whose live files are `files`. `None` if nothing can be compared: a file is in no partition.
    pub(super) fn of(raw: &'a Table, files: &'a [LiveEntry]) -> Option<Self> {
        let (chunk, kept) = (raw.contract().chunk?, kept_since(raw, files)?);
        let times = files.iter().map(|f| partition_times(raw, file_partition(&f.data_file)?));
        Some(Self { raw, files, times: times.collect::<Option<Ranges>>()?, chunk, kept })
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
        let values = Values::of(self.raw, (rollup, def));
        let mut found = None;
        if shown.is_none() {
            // Most often, that's the answer, and nothing else is read. A table that gets no record for another reason
            // comes here again and again.
            let mut first = self.counted((rollup, def), &values, self.end_of_first(rollup, def).await?).await?;
            if first.is_empty() {
                first = self.counted((rollup, def), &values, self.kept).await?;
            }
            let Some((first, counts)) = first.into_iter().next() else { return Ok(None) };
            if !self.lacks(&first, (&counts, &values), after).await? {
                return Ok(None);
            }
            found = Some(first);
        }
        let mut counted = self.counted((rollup, def), &values, self.kept).await?;
        let after_that = shown.or_else(|| found.as_ref().map(|first| first.end));
        counted.retain(|(time, _)| after_that.is_none_or(|end| end <= time.start));
        for (time, counts) in counted.into_iter().rev() {
            if self.lacks(&time, (&counts, &values), after).await? {
                found = Some(time);
                break;
            }
        }
        Ok(found.map(|time| time.start..time.end.min(self.kept)))
    }

    /// Where the first partition ends that `rollup` has rows of, or the first bucket if those are longer. That is
    /// `kept` if a bucket reaches into the next partition, or if the time bounds of its files don't tell.
    async fn end_of_first(&self, rollup: &Table, def: &Definition) -> Result<i64> {
        let Some(id) = rollup.time_field_id() else { return Ok(self.kept) };
        let first = rollup.files().await?.iter().map(|f| f.time_bounds(id).0).min().flatten();
        let end = first.and_then(|first| {
            let partition = partition_times(self.raw, self.chunk.value(first).ok()?)?;
            let bucket = first.saturating_add(def.width);
            let whole = partition.contains(&(bucket - 1)) || def.width > partition.end - partition.start;
            whole.then_some(partition.end.max(bucket))
        });
        Ok(end.map_or(self.kept, |end| end.min(self.kept)))
    }

    /// What `rollup` counts in each partition that begins before `until` and can have been dropped, or in each bucket
    /// that begins with one if buckets are longer. A bucket that reaches into the next partition is left out.
    async fn counted(
        &self,
        (rollup, def): (&Table, &Definition),
        values: &[Values],
        until: i64,
    ) -> Result<Vec<(Range<i64>, Counts)>> {
        let counts: Vec<_> = def.aggregates.iter().filter(|a| is_count(a)).map(|a| a.name.as_str()).collect();
        let buckets = crate::query::counted(rollup, &counts, until).await?;
        let mut counted = BTreeMap::<_, Counts>::new();
        for (start, counts) in buckets {
            let end = start.saturating_add(def.width);
            let Some(partition) = self.chunk.value(start).ok().and_then(|value| partition_times(self.raw, value))
            else {
                continue;
            };
            let time = if def.width > partition.end - partition.start {
                (start, end)
            } else if end <= partition.end {
                (partition.start, partition.end)
            } else {
                continue;
            };
            let sums = counted.entry(time).or_insert_with(|| vec![0; values.len() + 1]);
            // The first are the rows.
            for (sum, i) in sums.iter_mut().zip(std::iter::once(0).chain(values.iter().map(|v| v.count + 1))) {
                *sum += counts[i];
            }
        }
        Ok(counted.into_iter().map(|((start, end), counts)| (start..end, counts)).collect())
    }

    /// Whether the partitions that reach into `time` have fewer readings than `counts`, those that a rollup up to date
    /// with commit `after` had, or fewer with one of `values`, and no snapshot shows that another program deleted some.
    async fn lacks(&self, time: &Range<i64>, (counts, values): (&Counts, &[Values]), after: i64) -> Result<bool> {
        for (counted, values) in counts.iter().zip(std::iter::once(None).chain(values.iter().map(Some))) {
            if self.has_fewer(time, *counted, values, after).await? {
                return Ok(!deleted(self.raw, after, time).await?);
            }
        }
        Ok(false)
    }

    async fn has_fewer(&self, time: &Range<i64>, counted: u64, values: Option<&Values>, after: i64) -> Result<bool> {
        let inside: Vec<_> = (0..self.files.len())
            .filter(|&i| self.times[i].start < time.end && time.start < self.times[i].end)
            .collect();
        let files: Vec<_> = inside.iter().map(|&i| self.files[i].clone()).collect();
        let id = values.map(|v| v.id);
        let most = |f: &LiveEntry| f.values(id).unwrap_or(f.data_file.record_count());
        if files.iter().map(most).sum::<u64>() < counted {
            return Ok(true);
        }
        // Copies of readings count once in a rollup. There are none if its files had as many rows as it counts.
        let seen: Option<u64> = files.iter().filter(|f| f.sequence_number <= after).map(|f| f.values(id)).sum();
        if seen == Some(counted) || crate::query::sure_readings(self.raw, &files, id).await? >= counted {
            return Ok(false);
        }
        let start = inside.iter().map(|&i| self.times[i].start).min().unwrap_or(time.start);
        let end = inside.iter().map(|&i| self.times[i].end).max().unwrap_or(time.end);
        Ok(crate::query::readings_in(self.raw, start..end, values.map(|v| v.column.as_str())).await? < counted)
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
