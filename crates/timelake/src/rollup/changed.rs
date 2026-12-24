//! Which buckets of a rollup are wrong because rows of its raw table were deleted or overwritten since its last refresh.
//! Added rows show by their files. These don't: the files that are left can all be older than the refresh. The raw
//! table's snapshots tell, and once they have expired, the record that expiry keeps
//! ([`timelake_format::changed_rows`]).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;

use arrow::array::AsArray;
use arrow::datatypes::{Int64Type, TimestampMicrosecondType};
use futures::StreamExt;
use iceberg::spec::{DataContentType, ManifestFile, ManifestStatus, SnapshotRef};
use timelake_format::changed_rows::{ChangedRows, OldRows, Since, changed_times};
use timelake_format::history::Commit;

use super::refilled::unit;
use super::{Definition, Reflects, RollupFunction, partition_times, partitions};
use crate::error::{Error, Result};
use crate::maintain::is_not_found;
use crate::ranges::{FAR, Ranges, ceil, floor, merge};
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;
use crate::{property, summary};

/// The current snapshot of `table` and those before it, newest first, and what each did to the rows that were there.
fn past_commits(table: &Table) -> impl Iterator<Item = (Commit, OldRows)> {
    let metadata = table.metadata();
    crate::commit::history(table).map(|s| {
        let parent = s.parent_snapshot_id().and_then(|id| metadata.snapshot_by_id(id));
        let parent = parent.map(|p| &p.summary().additional_properties);
        let rows = OldRows::after(s.summary().operation.as_str(), &s.summary().additional_properties, parent);
        (Commit { id: s.snapshot_id(), parent: s.parent_snapshot_id(), sequence: s.sequence_number() }, rows)
    })
}

/// What happened to the rows of `raw` that `rollup` was computed from.
pub(crate) fn since_refresh(raw: &Table, rollup: &Table) -> Since {
    let Some(Reflects::Snapshot { id, sequence }) = Reflects::of(rollup) else { return Since::default() };
    // Timelake 0.7.0 and older write no field ids, and refresh a rollup as if all rows were still there. So whatever
    // happened before such a refresh counts, too.
    let checked = rollup.summary_value(summary::ROLLUP_FIELD_IDS).is_some();
    let after = if checked { (Some(id), sequence) } else { (None, 0) };
    Since::commit(after, past_commits(raw), raw.contract().changed_rows.as_ref())
}

/// The first record of what other programs do to the rows of `table`, unless it has one. Without it, their expiry would
/// leave no gap to see.
pub(super) fn first_changes(table: &Table) -> Option<(String, String)> {
    let first = || ChangedRows::begin(&past_commits(table).collect::<Vec<_>>());
    let missing = table.contract().changed_rows.is_none();
    missing.then(|| (property::CHANGED_ROWS.to_string(), first().to_string()))
}

/// The property that records what the snapshots `expired` of `table` did to its rows, for the commit that removes them.
/// Their manifests are read, as expiry does anyway.
pub(crate) async fn record_of_changes(table: &Table, expired: &[i64]) -> Result<HashMap<String, String>> {
    let (known, history) = (table.contract().changed_rows.as_ref(), past_commits(table).collect::<Vec<_>>());
    let expired: HashSet<i64> = expired.iter().copied().collect();
    let mut times = HashMap::new();
    for (id, rows) in ChangedRows::needed(known, &history, &expired) {
        let Some(snapshot) = table.metadata().snapshot_by_id(id) else { continue };
        if let Some(changed) = times_changed_by(table, snapshot, rows).await? {
            times.insert(id, changed);
        }
    }
    let record = ChangedRows::updated(known, &history, &expired, &times);
    Ok(record.map(|r| (property::CHANGED_ROWS.to_string(), r.to_string())).into_iter().collect())
}

/// The time of the rows that `snapshot` of `table` changed, which did `rows`, by the files that its own manifests list
/// as added or removed: none if it changed none, `None` if it can't be told.
async fn times_changed_by(table: &Table, snapshot: &SnapshotRef, rows: OldRows) -> Result<Option<Ranges>> {
    let lake = table.lake();
    let manifests = match lake.manifest_list(snapshot.manifest_list(), table.metadata().format_version()).await {
        Err(e) if is_not_found(&e) => return Ok(None),
        manifests => manifests?,
    };
    let loaded = futures::future::join_all(manifests.iter().map(|m| lake.manifest(m))).await;
    let (mut files, mut first) = (vec![], None::<i64>);
    for (manifest, entries) in manifests.iter().zip(loaded) {
        let entries = match entries {
            Err(e) if is_not_found(&e) => return Ok(None),
            entries => entries?,
        };
        if manifest.added_snapshot_id == snapshot.snapshot_id() {
            let own = entries.iter().filter(|e| e.status != ManifestStatus::Existing);
            files.extend(own.map(|e| time_of_rows(table, manifest, e)));
        }
        let live = entries.iter().filter(|e| e.status != ManifestStatus::Deleted);
        let oldest = live.filter_map(|e| Some(partition_of(table, manifest, e)?.start)).min();
        first = first.into_iter().chain(oldest).min();
    }
    Ok(changed_times(rows, files, first))
}

/// The time of the partition that a file of `manifest` is in.
fn partition_of(table: &Table, manifest: &ManifestFile, file: &LiveEntry) -> Option<Range<i64>> {
    let of_table = manifest.partition_spec_id == table.metadata().default_partition_spec_id();
    partition_times(table, file_partition(&file.data_file).filter(|_| of_table)?)
}

/// The time of the rows in a file of `manifest`. One with deletes applies to the rows of its partition.
fn time_of_rows(table: &Table, manifest: &ManifestFile, file: &LiveEntry) -> Option<Range<i64>> {
    let bounds = table.time_field_id().map(|id| file.time_bounds(id));
    match bounds {
        Some((Some(oldest), Some(newest))) if file.data_file.content_type() == DataContentType::Data => {
            Some(oldest..newest.saturating_add(1))
        }
        _ => partition_of(table, manifest, file),
    }
}

/// The buckets of `width` that `times` reach into.
pub(super) fn buckets_of(times: impl IntoIterator<Item = Range<i64>>, width: i64) -> Ranges {
    merge(times.into_iter().map(|t| floor(t.start, width)..ceil(t.end, width)).collect())
}

/// The buckets of `width` that snapshots from after commit `after` of `raw` changed rows of, by what they say
/// themselves. Only those of another program for certain.
pub(super) async fn told_by_snapshots(raw: &Table, after: i64, width: i64) -> Result<Ranges> {
    let mut times = vec![];
    for (commit, rows) in past_commits(raw).take_while(|(commit, _)| commit.sequence > after) {
        let Some(snapshot) = raw.metadata().snapshot_by_id(commit.id).filter(|_| rows == OldRows::Changed) else {
            continue;
        };
        times.extend(times_changed_by(raw, snapshot, rows).await?.unwrap_or_default());
    }
    Ok(buckets_of(times, width))
}

/// The buckets of `rollup` that rows of `raw`, whose live files are `files`, were deleted from or overwritten in since
/// its last refresh. `None` if those can be any.
pub(super) async fn outdated_buckets(
    raw: &Table,
    files: &[LiveEntry],
    (rollup, def): (&Table, &Definition),
) -> Result<Option<Ranges>> {
    let since = since_refresh(raw, rollup);
    let mut times = vec![];
    for (id, rows) in &since.snapshots {
        let Some(snapshot) = raw.metadata().snapshot_by_id(*id) else { return Ok(None) };
        let Some(changed) = times_changed_by(raw, snapshot, *rows).await? else { return Ok(None) };
        times.extend(changed);
    }
    for time in since.expired {
        let Some(time) = time else { return Ok(None) };
        times.push(time.start.saturating_mul(1000)..time.end.saturating_mul(1000));
    }
    let after = Reflects::of(rollup).and_then(Reflects::sequence);
    if let (true, Some(after)) = (since.unrecorded, after) {
        times.extend(miscounted(raw, files, (rollup, def), after).await?);
    }
    Ok(Some(buckets_of(times, def.width)))
}

/// The partitions of `raw`, or the buckets of `rollup` if those are wider, of which the rollup counts other rows than
/// were there at commit `after`, the one it reflects. For a table from a release that kept no record. None if the
/// rollup has no `count(*)`, or a file is in no partition: nothing tells then. Files with several copies of a reading
/// have more rows than the rollup counts, so those partitions are computed again without need.
async fn miscounted(
    raw: &Table,
    files: &[LiveEntry],
    (rollup, def): (&Table, &Definition),
    after: i64,
) -> Result<Ranges> {
    let counts = def.aggregates.iter().find(|a| a.function == RollupFunction::Count && a.column.is_none());
    let (Some(counts), Some(chunk), Some(whole)) = (counts, raw.contract().chunk, partitions(raw, files)) else {
        return Ok(vec![]);
    };
    // What the raw table has nothing of before its first partition may have been dropped.
    let Some(from) = whole.first().map(|first| ceil(first.start, def.width)) else { return Ok(vec![]) };
    let unit_of = |partition: i32| Some(unit(&partition_times(raw, partition)?, def.width));
    let mut rows: BTreeMap<i64, (i64, i64, i64)> = BTreeMap::new();
    for f in files.iter().filter(|f| f.sequence_number <= after) {
        if let Some(unit) = file_partition(&f.data_file).and_then(unit_of) {
            let count = i64::try_from(f.data_file.record_count()).unwrap_or(i64::MAX);
            rows.entry(unit.start).or_insert((unit.end, 0, 0)).1 += count;
        }
    }
    let mut buckets = crate::query::rows_in(rollup, from..FAR).await?;
    while let Some(batch) = buckets.next().await {
        let batch = batch?;
        let column = |name: &str| {
            batch.column_by_name(name).ok_or_else(|| Error::invalid(format!("{} has no {name}", rollup.name())))
        };
        let times = column(&def.bucket)?.as_primitive::<TimestampMicrosecondType>();
        let counts = column(&counts.name)?.as_primitive::<Int64Type>();
        for (time, count) in times.values().iter().zip(counts.values()) {
            if let Some(unit) = chunk.value(*time).ok().and_then(unit_of) {
                rows.entry(unit.start).or_insert((unit.end, 0, 0)).2 += count;
            }
        }
    }
    let other = rows.into_iter().filter(|(start, (_, there, counted))| *start >= from && there != counted);
    Ok(other.map(|(start, (end, ..))| start..end).collect())
}
