//! Which buckets of a rollup are wrong because rows of its raw table were deleted or overwritten since its last refresh.
//! Added rows show by their files. These don't: the files that are left can all be older than the refresh. The raw
//! table's snapshots tell, and once they have expired, the record that expiry keeps
//! ([`timelake_format::changed_rows`]).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;

use iceberg::spec::{DataContentType, ManifestFile, ManifestStatus, SnapshotRef};
use timelake_format::changed_rows::{ChangedRows, OldRows, Since, changed_times, oldest_left};
use timelake_format::history::Commit;

use super::{Definition, Found, Goal, Reflects, RollupFunction, partition_times, partitions};
use crate::changes::Rewrite;
use crate::error::Result;
use crate::maintain::is_not_found;
use crate::query::time::DAY_MICROS;
use crate::ranges::{FAR, Ranges, ceil, floor, merge};
use crate::table::{LiveEntry, Table};
use crate::{Chunk, property, summary};

/// The current snapshot of `table` and those before it, newest first, and what each did to the rows that were there.
fn past_commits(table: &Table) -> impl Iterator<Item = (Commit, OldRows)> {
    past_commits_from(table, table.metadata().current_snapshot())
}

/// The same for `snapshot`, one of `table`, and those before it.
fn past_commits_from<'a>(
    table: &'a Table,
    snapshot: Option<&'a SnapshotRef>,
) -> impl Iterator<Item = (Commit, OldRows)> {
    let metadata = table.metadata();
    crate::commit::history_of(table, snapshot).map(|s| {
        let parent = s.parent_snapshot_id().and_then(|id| metadata.snapshot_by_id(id));
        let parent = parent.map(|p| &p.summary().additional_properties);
        let rows = OldRows::after(s.summary().operation.as_str(), &s.summary().additional_properties, parent);
        (Commit { id: s.snapshot_id(), parent: s.parent_snapshot_id(), sequence: s.sequence_number() }, rows)
    })
}

/// What happened to the rows of `raw` that `rollup` was computed from.
pub(crate) fn since_refresh(raw: &Table, rollup: &Table) -> Since {
    Reflects::of(rollup).map_or_else(Since::default, |reflects| since(raw, rollup, reflects))
}

/// What happened to those of them that were there in what a part of the rollup `reflects`.
pub(super) fn since(raw: &Table, rollup: &Table, reflects: Reflects) -> Since {
    let Reflects::Snapshot { id, sequence } = reflects else { return Since::default() };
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
/// `newest` is the newest one that is still in the history then: the current one, unless that commit goes back to an
/// earlier one, too. Their manifests are read, as expiry does anyway.
pub(crate) async fn record_of_changes(
    table: &Table,
    newest: Option<&SnapshotRef>,
    expired: &[i64],
) -> Result<HashMap<String, String>> {
    let known = table.contract().changed_rows.as_ref();
    let history: Vec<_> = past_commits_from(table, newest).collect();
    let expired: HashSet<i64> = expired.iter().copied().collect();
    let mut times = HashMap::new();
    for (id, rows) in ChangedRows::needed(&history, &expired) {
        let Some(snapshot) = table.metadata().snapshot_by_id(id) else { continue };
        if let Some(files) = FilesOf::commit(table, snapshot, rows == OldRows::Removed).await? {
            times.extend(files.times(rows).map(|times| (id, times)));
        }
    }
    let record = ChangedRows::updated(known, &history, &expired, &times);
    Ok(record.map(|r| (property::CHANGED_ROWS.to_string(), r.to_string())).into_iter().collect())
}

/// A data file that a commit added or removed, or one with deletes.
struct FileOf {
    entry: LiveEntry,
    /// The time of its rows, `None` if it isn't known.
    rows: Option<Range<i64>>,
    /// That of its partition.
    partition: Option<Range<i64>>,
    sequence: i64,
}

/// What a commit did to a table's files, by its manifests.
struct FilesOf {
    own: Vec<FileOf>,
    /// The files that it left as they were. Empty if nobody asked for what it left.
    stayed: Vec<LiveEntry>,
    /// The start of the partition of each file that the table has afterwards, with its sequence number. Empty if nobody
    /// asked for it.
    left: Vec<(i64, i64)>,
}

impl FilesOf {
    /// The files of the commit that made `snapshot` of `table`, and with `left` the ones it left. `None` if a manifest
    /// is gone.
    async fn commit(table: &Table, snapshot: &SnapshotRef, left: bool) -> Result<Option<Self>> {
        let lake = table.lake();
        let mut manifests = match lake.manifest_list(snapshot.manifest_list(), table.metadata().format_version()).await
        {
            Err(e) if is_not_found(&e) => return Ok(None),
            manifests => manifests?.to_vec(),
        };
        let is_own = |m: &ManifestFile| m.added_snapshot_id == snapshot.snapshot_id();
        manifests.retain(|m| left || is_own(m));
        let loaded = futures::future::join_all(manifests.iter().map(|m| lake.manifest(m))).await;
        let mut files = Self { own: vec![], stayed: vec![], left: vec![] };
        for (manifest, entries) in manifests.iter().zip(loaded) {
            let entries = match entries {
                Err(e) if is_not_found(&e) => return Ok(None),
                entries => entries?,
            };
            if is_own(manifest) {
                files.own.extend(entries.iter().filter(|e| e.status != ManifestStatus::Existing).map(|e| FileOf {
                    entry: e.clone(),
                    rows: time_of_rows(table, manifest, e),
                    partition: partition_of(table, manifest, e),
                    sequence: e.sequence_number,
                }));
            }
            if left {
                let stayed = |e: &&LiveEntry| e.status == ManifestStatus::Existing || !is_own(manifest);
                let live = entries.iter().filter(|e| e.status != ManifestStatus::Deleted);
                files.stayed.extend(live.filter(stayed).cloned());
            }
            let live = entries.iter().filter(|e| e.status != ManifestStatus::Deleted);
            files.left.extend(live.filter_map(|e| Some((partition_of(table, manifest, e)?.start, e.sequence_number))));
        }
        Ok(Some(files))
    }

    /// The files to compare. Those of partitions that were dropped aren't among them.
    fn rewrite(self) -> Rewrite {
        Rewrite { own: self.own.into_iter().map(|f| f.entry).collect(), stayed: self.stayed }
    }

    /// The time of the rows that the commit changed, which did `rows`. `None` if it can't be told.
    fn times(&self, rows: OldRows) -> Option<Ranges> {
        changed_times(rows, self.own.iter().map(|f| (f.rows.clone(), f.sequence)), self.left.iter().copied())
    }

    /// Takes out the files of partitions that count as dropped by a retention which kept no record, and returns up to
    /// where that dropped: all if the commit is known to be one. If nothing tells who made it, those from before
    /// [`oldest_left`].
    fn without_dropped(&mut self, rows: OldRows) -> Option<i64> {
        let first = match rows {
            OldRows::Kept | OldRows::Changed => return None,
            OldRows::Dropped => i64::MAX,
            OldRows::Removed => {
                oldest_left(self.own.iter().map(|f| f.sequence), self.left.iter().copied()).unwrap_or(i64::MAX)
            }
        };
        let is_dropped = |f: &mut FileOf| f.partition.as_ref().is_some_and(|partition| partition.start < first);
        self.own.extract_if(.., is_dropped).filter_map(|f| Some(f.partition?.end)).max()
    }
}

/// Whether the retention of Timelake 0.7.0 can have made `snapshot` of `raw`, which removed files and doesn't say who did
/// (`commit` is what it did). That retention takes all files that its partitions have in the version it begins from, and
/// fails if one of them is gone by its commit. It leaves those that came later. So one of the versions before has to
/// have had exactly the removed files up to the end of their partitions. Also `true` if the snapshots that would tell
/// are gone.
async fn can_be_retention(raw: &Table, snapshot: &SnapshotRef, commit: &FilesOf) -> Result<bool> {
    let ends: Option<Vec<_>> = commit.own.iter().map(|f| Some(f.partition.as_ref()?.end)).collect();
    let Some(end) = ends.and_then(|ends| ends.into_iter().max()) else { return Ok(true) };
    // It can only have begun before a file came that it left.
    let left = commit.left.iter().filter(|(start, _)| *start < end);
    let Some(mut before) = left.map(|(_, sequence)| *sequence).min() else { return Ok(true) };
    if commit.own.iter().any(|f| f.entry.status != ManifestStatus::Deleted) {
        return Ok(false);
    }
    let gone: HashSet<_> = commit.own.iter().map(|f| f.entry.data_file.file_path()).collect();
    let newest = commit.own.iter().map(|f| f.sequence).max().unwrap_or(0);
    let metadata = raw.metadata();
    let mut parent = snapshot.parent_snapshot_id();
    while before > newest {
        let Some(version) = parent.and_then(|id| metadata.snapshot_by_id(id)) else { return Ok(true) };
        if version.sequence_number() < newest {
            break;
        }
        parent = version.parent_snapshot_id();
        if version.sequence_number() >= before {
            continue;
        }
        let files = match raw.data_files_at(version).await {
            Err(e) if is_not_found(&e) => return Ok(true),
            files => files?,
        };
        let is_there = |f: &&LiveEntry| {
            raw.partition_of(f).and_then(|p| partition_times(raw, p)).is_some_and(|times| times.start < end)
        };
        let (taken, left): (Vec<_>, Vec<_>) =
            files.iter().filter(is_there).partition(|f| gone.contains(f.data_file.file_path()));
        let left = left.iter().map(|f| f.sequence_number).min();
        if left.is_none() && taken.len() == gone.len() {
            return Ok(true);
        }
        before = before.min(left.unwrap_or(i64::MAX));
    }
    Ok(false)
}

/// The time of the partition that a file of `manifest` is in.
fn partition_of(table: &Table, manifest: &ManifestFile, file: &LiveEntry) -> Option<Range<i64>> {
    let of_table = manifest.partition_spec_id == table.metadata().default_partition_spec_id();
    partition_times(table, table.partition_of(file).filter(|_| of_table)?)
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

/// What a refresh has to know of the rows that its raw table had and doesn't have any more.
#[derive(Debug, Default)]
pub(super) struct WhatChanged {
    /// The buckets that rows of any series can have been deleted from or overwritten in. `None` if those can be any.
    pub(super) buckets: Option<Ranges>,
    /// Commits changed rows of the series and times that [`outdated`] added to the changes.
    pub(super) by_series: bool,
    /// The partitions in which rows are known to have been deleted or overwritten.
    pub(super) deleted: Ranges,
    /// Up to where a retention dropped partitions without a record, or can have, by the snapshots that are there.
    pub(super) dropped: Option<i64>,
}

/// What happened to the rows of `raw`, whose live files are `files`, that `rollup` had at its last refresh. The
/// series and times that a commit changed are added to `found`, if it goes by them and the commit's files tell.
pub(super) async fn outdated(
    raw: &Table,
    files: &[LiveEntry],
    (rollup, def): (&Table, &Definition),
    found: &mut Found<'_>,
) -> Result<WhatChanged> {
    let since = since_refresh(raw, rollup);
    let (mut times, mut deleted, mut dropped, mut by_series) = (Some(vec![]), vec![], None, false);
    for (id, rows) in &since.snapshots {
        let (snapshot, mut rows) = (raw.metadata().snapshot_by_id(*id), *rows);
        let mut commit = match snapshot {
            Some(snapshot) => FilesOf::commit(raw, snapshot, found.by_series || rows == OldRows::Removed).await?,
            None => None,
        };
        if let (OldRows::Removed, Some(snapshot), Some(files)) = (rows, snapshot, &commit)
            && !can_be_retention(raw, snapshot, files).await?
        {
            rows = OldRows::Changed;
        }
        let mut is_whole = true;
        let changed = commit.as_mut().and_then(|files| {
            let end = files.without_dropped(rows);
            (dropped, is_whole) = (dropped.max(end), end.is_none());
            if end.is_some() && files.own.is_empty() { Some(vec![]) } else { files.times(OldRows::Changed) }
        });
        deleted.extend(changed.iter().flatten().cloned());
        let compared = match commit {
            Some(files) if found.by_series && changed.is_some() => {
                found.add_rewrite(*id, &files.rewrite(), is_whole).await?
            }
            _ => false,
        };
        by_series |= compared;
        times = both(times, if compared { Some(vec![]) } else { changed });
    }
    for time in since.expired {
        let time = time.map(|time| time.start.saturating_mul(1000)..time.end.saturating_mul(1000));
        deleted.extend(time.clone());
        times = both(times, time.map(|time| vec![time]));
    }
    let after = Reflects::of(rollup).and_then(Reflects::sequence);
    if let (true, Some(after), true) = (since.unrecorded, after, times.is_some()) {
        times = both(times, miscounted(raw, files, (rollup, def), after).await?);
    }
    let deleted = merge(deleted.into_iter().filter_map(|time| whole_partitions(raw, &time)).collect());
    Ok(WhatChanged { buckets: times.map(|times| buckets_of(times, def.width)), by_series, deleted, dropped })
}

/// The partitions in which rows are known to have been deleted or overwritten that were in `raw` at the `goal` of a
/// refresh of `rollup`, which has buckets with them. For one that counts as computed for nothing else yet.
pub(super) async fn deleted_since(raw: &Table, rollup: &Table, goal: &Goal) -> Result<Ranges> {
    let since = since(raw, rollup, Reflects::Snapshot { id: goal.id, sequence: goal.sequence });
    let mut deleted = vec![];
    for (id, rows) in &since.snapshots {
        let Some(snapshot) = raw.metadata().snapshot_by_id(*id) else { continue };
        let Some(mut files) = FilesOf::commit(raw, snapshot, *rows == OldRows::Removed).await? else { continue };
        let is_deletion = *rows == OldRows::Removed && !can_be_retention(raw, snapshot, &files).await?;
        files.without_dropped(if is_deletion { OldRows::Changed } else { *rows });
        deleted.extend(files.times(OldRows::Changed).into_iter().flatten());
    }
    let expired = since.expired.into_iter().flatten();
    deleted.extend(expired.map(|time| time.start.saturating_mul(1000)..time.end.saturating_mul(1000)));
    Ok(merge(deleted.iter().filter_map(|time| whole_partitions(raw, time)).collect()))
}

/// The time of the partitions of `table` that `time` reaches into.
fn whole_partitions(table: &Table, time: &Range<i64>) -> Option<Range<i64>> {
    let of = |time: i64| partition_times(table, table.contract().chunk?.value(time).ok()?);
    Some(of(time.start)?.start..of(time.end.saturating_sub(1))?.end)
}

/// The times of both, or `None` if one can be any.
fn both(times: Option<Ranges>, more: Option<Ranges>) -> Option<Ranges> {
    times.zip(more).map(|(mut times, more)| {
        times.extend(more);
        times
    })
}

/// The times of which `rollup` counts other rows than were in `raw` at commit `after`, the one it reflects: a partition,
/// a bucket, or several, as [`unit`] says. For a table from a release that kept no record. Empty if the rollup has no
/// `count(*)`, or a file is in no partition: nothing tells then. `None` if it can be any time. Files with several copies
/// of a reading have more rows than the rollup counts, so those times are computed again without need.
async fn miscounted(
    raw: &Table,
    files: &[LiveEntry],
    (rollup, def): (&Table, &Definition),
    after: i64,
) -> Result<Option<Ranges>> {
    let counts = def.aggregates.iter().find(|a| a.function == RollupFunction::Count && a.column.is_none());
    let (Some(counts), Some(chunk), Some(whole)) = (counts, raw.contract().chunk, partitions(raw, files)) else {
        return Ok(Some(vec![]));
    };
    // What the raw table has nothing of before its first partition may have been dropped.
    let Some(from) = whole.first().map(|first| ceil(first.start, def.width)) else { return Ok(Some(vec![])) };
    if whole.first().is_some_and(|first| unit(chunk, first, def.width).is_none()) {
        return Ok(None);
    }
    let unit_of = |partition: i32| unit(chunk, &partition_times(raw, partition)?, def.width);
    // The end of each, how many rows it has, and how many the rollup counts.
    let mut rows: BTreeMap<i64, (i64, u64, u64)> = BTreeMap::new();
    for f in files.iter().filter(|f| f.sequence_number <= after) {
        if let Some(unit) = raw.partition_of(f).and_then(unit_of) {
            rows.entry(unit.start).or_insert((unit.end, 0, 0)).1 += f.data_file.record_count();
        }
    }
    for (bucket, counted) in crate::query::counted(rollup, &[&counts.name], FAR).await? {
        if let Some(unit) = chunk.value(bucket).ok().and_then(unit_of) {
            rows.entry(unit.start).or_insert((unit.end, 0, 0)).2 += counted[0];
        }
    }
    let other = rows.into_iter().filter(|(_, (_, there, counted))| there != counted);
    let other = other.map(|(start, (end, ..))| start.max(from)..end).filter(|time| !time.is_empty());
    Ok(Some(other.collect()))
}

/// The shortest time around `partition` that whole partitions of `chunk` and whole buckets of `width` make up, so that
/// both have the same rows: a day with daily partitions and buckets of an hour, a week with buckets of a week, and three
/// days with buckets of 36 hours. None if there is none, as with months and weeks.
fn unit(chunk: Chunk, partition: &Range<i64>, width: i64) -> Option<Range<i64>> {
    if chunk == Chunk::Month {
        return (DAY_MICROS % width == 0).then(|| partition.clone());
    }
    let length = partition.end - partition.start;
    let (mut divisor, mut rest) = (length, width);
    while rest != 0 {
        (divisor, rest) = (rest, divisor % rest);
    }
    let both = (length / divisor).checked_mul(width)?;
    let start = floor(partition.start, both);
    Some(start..start.saturating_add(both))
}
