//! Finds what changed in a table by its data files: nothing has to be recorded for it.
//!
//! - Rows that came: the keys and times of the files that appends brought. A compaction puts them into files that look
//!   new as a whole, but its snapshot names the files it took, and those are read as long as it is there. After that,
//!   the merged file counts as new with all its rows.
//! - Rows that another program deleted, corrected, or moved: the files that its commit removed are compared with those
//!   it added.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::datatypes::Field;
use datafusion::common::hash_utils::{QualityRandomState, create_hashes};
use datafusion::common::utils::normalize_float_zero;
use futures::StreamExt;
use iceberg::spec::{DataContentType, ManifestStatus, Operation, SnapshotRef};
use tokio::sync::Mutex;

use super::{Changes, Sums};
use crate::commit::history;
use crate::error::Result;
use crate::maintain::is_not_found;
use crate::ranges::{Ranges, floor, merge};
use crate::summary;
use crate::table::{LiveEntry, Table};

/// For how many series and buckets the rows of a rewrite are compared at once, at most. With more rows than that, the
/// buckets are wider.
const MAX_SUMS: u64 = 1 << 22;
/// Among how many rows that a rewrite wrote copies of a reading are looked for at once, at most: 8 bytes for each. Tests
/// have few rows, and need more than one pass too, but measurements, which are optimized, don't.
const MAX_READINGS: u64 = if cfg!(all(test, debug_assertions)) { 512 } else { 1 << 25 };
/// In how many passes over the rows. With more rows than that, all of them count as copies.
const MAX_PASSES: u64 = 4;

/// If at least one of this many rows in the buckets of a file is new, all series of these buckets count as changed. So a
/// bucket that is computed without need has at most about this many rows for each new one.
const ONE_OF: u64 = 4;

/// What was found, for all that is derived from one table: its rollups mostly need the same, by coarser buckets.
pub(crate) struct Search {
    /// The keys by which it looks, in the table's order, and the width of the buckets.
    keys: Vec<Field>,
    width: i64,
    /// The columns that matter, besides the keys and the time.
    values: Vec<String>,
    known: Mutex<HashMap<Question, Option<Arc<Changes>>>>,
}

/// What a search looks for.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Question {
    /// The rows that came after sequence number `after`, up to `snapshot`. Those that the `compared` snapshots wrote
    /// again aren't new, and of files only the `read` ones are looked at. In buckets of `width`.
    New { snapshot: Option<i64>, after: i64, compared: Vec<i64>, read: Vec<String>, width: i64 },
    /// The rows that `snapshot` changed by that many of its files: those of dropped partitions are left out.
    Rewritten { snapshot: i64, files: usize },
}

impl Search {
    /// Nothing found yet in `raw`, for tables that are made of the columns `keys` and `values` and of buckets of `width`.
    pub(crate) fn new<'a>(
        raw: &Table,
        keys: impl IntoIterator<Item = &'a String>,
        values: impl IntoIterator<Item = &'a String>,
        width: i64,
    ) -> Self {
        let keys: HashSet<&String> = keys.into_iter().collect();
        let schema = raw.schema();
        let keys = schema.fields().iter().filter(|f| keys.contains(f.name())).map(|f| f.as_ref().clone()).collect();
        let values: BTreeSet<String> = values.into_iter().cloned().collect();
        Self { keys, width, values: values.into_iter().collect(), known: Mutex::default() }
    }

    /// Whether what it finds in `raw` tells what changed in a table made of these.
    pub(crate) fn is_for(&self, raw: &Table, keys: &[String], values: &[String], width: i64) -> bool {
        let schema = raw.schema();
        let same = self.keys.iter().all(|k| schema.field_with_name(k.name()).is_ok_and(|f| f == k));
        let has_keys = keys.iter().all(|k| self.keys.iter().any(|f| f.name() == k));
        same && has_keys && values.iter().all(|v| self.values.contains(v)) && width % self.width == 0
    }

    fn nothing(&self) -> Result<Changes> {
        Changes::new(self.keys.clone(), self.width)
    }
}

/// Finds what changed in `raw`.
pub(crate) struct Finder<'a> {
    pub raw: &'a Table,
    pub search: &'a Search,
}

/// The files of a commit.
pub(crate) struct Rewrite {
    /// Those that it removed or added.
    pub own: Vec<LiveEntry>,
    /// Those that it left as they were.
    pub stayed: Vec<LiveEntry>,
}

/// The readings that a rewrite wrote, by a hash of what two copies of a reading have in common. Looks at a part of all
/// hashes in each pass over the rows, so that they fit into memory.
struct Readings {
    passes: u64,
    pass: u64,
    seen: Vec<u64>,
    /// Those of which there are several copies.
    several: HashSet<u64>,
}

/// The files that a rewrite removed, or those that it added, with the readings in them if copies matter.
enum Side<'a> {
    Removed,
    Added(Option<&'a mut Readings>),
}

/// The rows of a rewrite, added up by series and by buckets of `width`.
struct Summed<'a> {
    changes: &'a Changes,
    width: i64,
    sums: Sums,
}

/// The files that appends brought, and the commits of other programs that replaced files.
#[derive(Default)]
struct New {
    files: Vec<LiveEntry>,
    rewrites: Vec<Rewrite>,
}

impl Finder<'_> {
    /// The rows that came after sequence number `after`: `files` are the live ones, and `compared` the snapshots whose
    /// changes were looked for by [`Self::rewritten`]. This is for buckets of `width`. If they `can_be_whole`, files with
    /// much of what their buckets have aren't read, and the time of these buckets is returned, too.
    pub(crate) async fn new_rows(
        &self,
        files: &[LiveEntry],
        after: i64,
        compared: &BTreeSet<i64>,
        (width, can_be_whole): (i64, bool),
    ) -> Result<(Arc<Changes>, Ranges)> {
        let snapshot = self.raw.metadata().current_snapshot_id();
        let mut new = self.brought(files, after, compared).await?;
        let whole = if can_be_whole { self.mostly_new(&mut new.files, files, width) } else { vec![] };
        let mut read: Vec<_> = new.files.iter().map(|f| f.data_file.file_path().to_string()).collect();
        read.sort_unstable();
        let compared: Vec<i64> = compared.iter().copied().collect();
        let in_buckets =
            |width| Question::New { snapshot, after, compared: compared.clone(), read: read.clone(), width };
        let mut known = self.search.known.lock().await;
        for width in [self.search.width, width] {
            if let Some(Some(changes)) = known.get(&in_buckets(width)) {
                return Ok((Arc::clone(changes), whole));
            }
        }
        // The finest buckets are for all that is derived. But if something has asked already, it needed other files, as
        // others will, and wider buckets are less work.
        let is_first = !known.keys().any(|question| matches!(question, Question::New { .. }));
        let width = if is_first { self.search.width } else { width };
        let question = in_buckets(width);
        let mut changes = Changes::new(self.search.keys.clone(), width)?;
        match self.add_brought(new, &mut changes).await {
            // Another program can have expired a snapshot, and its files, since the metadata was read.
            Err(e) if is_not_found(&e) => {
                let new = files.iter().filter(|f| f.sequence_number > after).cloned().collect();
                self.add_rows(new, &mut changes).await?;
            }
            done => done?,
        }
        let changes = Arc::new(changes);
        known.insert(question, Some(Arc::clone(&changes)));
        Ok((changes, whole))
    }

    /// Takes those of the `new` files out in whose buckets of `width` many rows are new, by the bounds and the number of
    /// rows of all `live` files, and returns the time of these buckets. To read which series they have would cost more
    /// than it saves, most often: many series changed then, or nothing tells which rows of a merged file are new.
    fn mostly_new(&self, new: &mut Vec<LiveEntry>, live: &[LiveEntry], width: i64) -> Ranges {
        let Some(time) = self.raw.time_field_id() else { return vec![] };
        let (all, added) = (rows_by_time(live, time), rows_by_time(new, time));
        let mut known: HashMap<Range<i64>, bool> = HashMap::new();
        let mut is_whole = |buckets: &Range<i64>| {
            *known.entry(buckets.clone()).or_insert_with(|| {
                rows_in(&added, buckets, false).saturating_mul(ONE_OF) >= rows_in(&all, buckets, true)
            })
        };
        let taken = new.extract_if(.., |f| {
            let buckets = buckets_of(f, time, width);
            f.data_file.content_type() == DataContentType::Data && buckets.is_some_and(|b| is_whole(&b))
        });
        merge(taken.filter_map(|f| buckets_of(&f, time, width)).collect())
    }

    /// Whether `rewrite` deleted rows from files with much of what their buckets of `width` have. To find out of which
    /// series, all rows of these files would be read twice. And the refresh writes most rows of the rollup's files for
    /// that time again in any case, since buckets can only leave it with their files.
    pub(crate) fn deletes_from_much(&self, rewrite: &Rewrite, width: i64) -> bool {
        let Some(time) = self.raw.time_field_id() else { return false };
        let (removed, added): (Vec<_>, Vec<_>) =
            rewrite.own.iter().cloned().partition(|f| f.status == ManifestStatus::Deleted);
        let rows = |files: &[LiveEntry]| files.iter().map(|f| f.data_file.record_count()).sum::<u64>();
        if rows(&added) >= rows(&removed) {
            return false;
        }
        let buckets = removed.iter().map(|f| buckets_of(f, time, width));
        let Some(Some(buckets)) =
            buckets.reduce(|a, b| Some(a.as_ref()?.start.min(b.as_ref()?.start)..a?.end.max(b?.end)))
        else {
            return false;
        };
        let (removed, stayed) = (rows_by_time(&removed, time), rows_by_time(&rewrite.stayed, time));
        let gone = rows_in(&removed, &buckets, false);
        gone.saturating_mul(ONE_OF) >= gone.saturating_add(rows_in(&stayed, &buckets, true))
    }

    /// The buckets in which `rewrite`, the commit of `snapshot`, changed rows. `None` if its files don't tell.
    pub(crate) async fn rewritten(&self, snapshot: i64, rewrite: &Rewrite) -> Result<Option<Arc<Changes>>> {
        let question = Question::Rewritten { snapshot, files: rewrite.own.len() };
        let mut known = self.search.known.lock().await;
        if let Some(changes) = known.get(&question) {
            return Ok(changes.clone());
        }
        let mut changes = self.search.nothing()?;
        let tells = match self.add_rewritten(rewrite, &mut changes).await {
            Err(e) if is_not_found(&e) => false,
            tells => tells?,
        };
        let changes = tells.then(|| Arc::new(changes));
        known.insert(question, changes.clone());
        Ok(changes)
    }

    async fn add_brought(&self, new: New, changes: &mut Changes) -> Result<()> {
        self.add_rows(new.files, changes).await?;
        for rewrite in new.rewrites {
            if !self.add_rewritten(&rewrite, changes).await? {
                self.add_rows(rewrite.own, changes).await?;
            }
        }
        Ok(())
    }

    /// The files with rows from after sequence number `after`, as they were before compactions.
    async fn brought(&self, files: &[LiveEntry], after: i64, compared: &BTreeSet<i64>) -> Result<New> {
        let snapshots: HashMap<i64, &SnapshotRef> = history(self.raw).map(|s| (s.sequence_number(), s)).collect();
        let mut open: Vec<LiveEntry> = files.iter().filter(|f| f.sequence_number > after).cloned().collect();
        let (mut new, mut seen, mut read) = (New::default(), HashSet::new(), HashSet::new());
        while let Some(file) = open.pop() {
            if !seen.insert(file.data_file.file_path().to_string()) {
                continue;
            }
            // Later copies of a file's entry keep the number of the commit that added the file.
            let by = snapshots.get(&file.file_sequence_number);
            // The files that a compared commit wrote hold mostly old rows. New are only those from the files it took.
            let is_rewrite =
                |s: &&&SnapshotRef| s.summary().operation == Operation::Replace || compared.contains(&s.snapshot_id());
            let Some(snapshot) = by.filter(is_rewrite) else {
                new.files.push(file);
                continue;
            };
            if read.contains(&snapshot.snapshot_id()) {
                continue;
            }
            let Some(rewrite) = Rewrite::by(self.raw, snapshot).await? else {
                new.files.push(file);
                continue;
            };
            read.insert(snapshot.snapshot_id());
            let removed = rewrite.own.iter().filter(|f| f.status == ManifestStatus::Deleted);
            open.extend(removed.filter(|f| f.sequence_number > after).cloned());
            let is_ours = snapshot.summary().additional_properties.contains_key(summary::BY_FIELD_ID_AFTER);
            if !is_ours && !compared.contains(&snapshot.snapshot_id()) {
                new.rewrites.push(rewrite);
            }
        }
        Ok(new)
    }

    /// Adds the rows of `files`, without those that hold deletes.
    async fn add_rows(&self, mut files: Vec<LiveEntry>, changes: &mut Changes) -> Result<()> {
        files.retain(|f| f.data_file.content_type() == DataContentType::Data);
        if files.is_empty() {
            return Ok(());
        }
        let of = self.raw.clone().without_check().with_files(Arc::new(files));
        let keys: Vec<&str> = changes.keys().collect();
        let mut rows = crate::query::keys_times_and(&of, &keys, &[]).await?;
        while let Some(rows) = rows.next().await {
            changes.add(&rows?)?;
        }
        Ok(())
    }

    /// Adds the buckets in which `rewrite` changed rows. A row that it wrote as it was can change a bucket too: it counts
    /// as written later now, so it can win against a copy of the same reading in a file that stayed. And copies that it
    /// wrote together were from different commits before, so another one of them can win. Returns whether that can be
    /// told: not from files with deletes.
    async fn add_rewritten(&self, rewrite: &Rewrite, changes: &mut Changes) -> Result<bool> {
        let Rewrite { own, stayed } = rewrite;
        if own.iter().any(|f| f.data_file.content_type() != DataContentType::Data) {
            return Ok(false);
        }
        let rows: u64 = own.iter().map(|f| f.data_file.record_count()).sum();
        let times = i64::try_from(rows.div_ceil(MAX_SUMS).max(1)).unwrap_or(i64::MAX);
        let width = changes.width().saturating_mul(times);
        let (removed, added): (Vec<_>, Vec<_>) = own.iter().cloned().partition(|f| f.status == ManifestStatus::Deleted);
        let mut readings = Readings::new(added.iter().map(|f| f.data_file.record_count()).sum());
        let mut summed = Summed { changes, width, sums: Sums::new() };
        self.sum(removed, Side::Removed, &mut summed).await?;
        let dedup = self.raw.contract().dedup;
        self.sum(added.clone(), Side::Added(dedup.then_some(&mut readings)), &mut summed).await?;
        let sums = summed.sums;
        let mut can_tie = changes.none()?;
        if dedup {
            self.add_copies(added, readings, &mut can_tie).await?;
            let files = stayed.iter().filter(|f| own.iter().any(|of| self.can_tie(f, of))).cloned().collect();
            self.add_rows(files, &mut can_tie).await?;
        }
        changes.add_differing(&sums, width, &can_tie);
        changes.add_everywhere(can_tie.everywhere());
        Ok(true)
    }

    /// Adds the rows in `files` of which there are several copies, with nothing but their order to tell them apart. The
    /// first pass over their `readings` is done.
    async fn add_copies(&self, files: Vec<LiveEntry>, mut readings: Readings, copies: &mut Changes) -> Result<()> {
        if readings.passes > MAX_PASSES {
            return self.add_rows(files, copies).await;
        }
        let of = self.raw.clone().without_check().with_files(Arc::new(files));
        let keys: Vec<&str> = copies.keys().collect();
        // What two copies have in common begins with the time.
        let hashed = |rows: &RecordBatch| reading_hashes(rows.columns()[keys.len()..].iter());
        while readings.next_pass() {
            let mut rows = crate::query::keys_times_and(&of, &keys, &self.same_in_copies()).await?;
            while let Some(rows) = rows.next().await {
                readings.add(&hashed(&rows?)?);
            }
        }
        if readings.several.is_empty() {
            return Ok(());
        }
        let mut found = copies.none()?;
        let mut rows = crate::query::keys_times_and(&of, &keys, &self.same_in_copies()).await?;
        while let Some(rows) = rows.next().await {
            let rows = rows?;
            let is_copy: BooleanArray =
                hashed(&rows)?.iter().map(|hash| Some(readings.several.contains(hash))).collect();
            found.add(&filter_record_batch(&rows, &is_copy)?.project(&(0..=keys.len()).collect::<Vec<_>>())?)?;
        }
        copies.add_all(&found)
    }

    /// The columns besides the time that are the same in two copies of a reading which only their order tells apart.
    fn same_in_copies(&self) -> Vec<&str> {
        let contract = self.raw.contract();
        contract.series_key.iter().chain(&contract.ingest_time_column).map(String::as_str).collect()
    }

    async fn sum(&self, files: Vec<LiveEntry>, mut side: Side<'_>, to: &mut Summed<'_>) -> Result<()> {
        if files.is_empty() {
            return Ok(());
        }
        let time = to.changes.keys().count();
        let keys: Vec<&str> = to.changes.keys().collect();
        let of = self.raw.clone().without_check().with_files(Arc::new(files));
        let inserted = self.raw.contract().ingest_time_column.iter();
        let mut columns: Vec<&str> = self.search.values.iter().chain(inserted).map(String::as_str).collect();
        let summed = time + 1 + columns.len();
        if let Side::Added(Some(_)) = side {
            columns.extend(self.same_in_copies());
        }
        let mut rows = crate::query::keys_times_and(&of, &keys, &columns).await?;
        while let Some(rows) = rows.next().await {
            let rows = rows?;
            let columns = rows.columns();
            let hashed = hashes(&columns[..summed])?;
            to.changes.sum(&columns[..=time], &hashed, matches!(side, Side::Removed), to.width, &mut to.sums)?;
            if let Side::Added(Some(readings)) = &mut side {
                readings.add(&reading_hashes(columns[time..=time].iter().chain(&columns[summed..]))?);
            }
        }
        Ok(())
    }

    /// Whether two files can have copies of a reading that only the order of their commits tells apart.
    fn can_tie(&self, a: &LiveEntry, b: &LiveEntry) -> bool {
        let schema = self.raw.metadata().current_schema();
        let inserted = self.raw.contract().ingest_time_column.as_ref();
        let columns = [self.raw.time_field_id(), inserted.and_then(|name| Some(schema.field_by_name(name)?.id))];
        columns.into_iter().flatten().all(|id| match (a.time_bounds(id), b.time_bounds(id)) {
            ((Some(a0), Some(a1)), (Some(b0), Some(b1))) => a0 <= b1 && b0 <= a1,
            _ => true,
        })
    }
}

/// The buckets of `width` that `file` has rows in, from the first to the last.
fn buckets_of(file: &LiveEntry, time: i32, width: i64) -> Option<Range<i64>> {
    let (first, last) = file.time_bounds(time);
    Some(floor(first?, width)..floor(last?, width).saturating_add(width))
}

/// The time that each of `files` has rows of, and how many. Those with deletes don't count.
fn rows_by_time(files: &[LiveEntry], time: i32) -> Vec<(Option<Range<i64>>, u64)> {
    let files = files.iter().filter(|f| f.data_file.content_type() == DataContentType::Data);
    let times = |f: &LiveEntry| Some(f.time_bounds(time).0?..f.time_bounds(time).1?.saturating_add(1));
    files.map(|f| (times(f), f.data_file.record_count())).collect()
}

/// About how many rows files have in `range`, by the time that each has rows of and how many, as if these were spread
/// evenly. A file without a time counts in full, or not at all.
fn rows_in(files: &[(Option<Range<i64>>, u64)], range: &Range<i64>, unknown: bool) -> u64 {
    let rows = files.iter().map(|(times, rows)| {
        let Some(times) = times else { return if unknown { *rows } else { 0 } };
        let shared = times.end.min(range.end).saturating_sub(times.start.max(range.start)).max(0);
        let share = i128::from(*rows) * i128::from(shared) / i128::from(times.end.saturating_sub(times.start).max(1));
        u64::try_from(share).unwrap_or(u64::MAX)
    });
    rows.fold(0, u64::saturating_add)
}

impl Readings {
    fn new(rows: u64) -> Self {
        Self { passes: rows.div_ceil(MAX_READINGS).max(1), pass: 0, seen: vec![], several: HashSet::new() }
    }

    fn add(&mut self, hashes: &[u64]) {
        if self.passes <= MAX_PASSES {
            self.seen.extend(hashes.iter().filter(|hash| **hash % self.passes == self.pass));
        }
    }

    /// Ends a pass over the rows. Returns whether there has to be another one.
    fn next_pass(&mut self) -> bool {
        self.seen.sort_unstable();
        self.several.extend(self.seen.windows(2).filter(|two| two[0] == two[1]).map(|two| two[0]));
        self.pass += 1;
        let goes_on = self.pass < self.passes;
        self.seen.clear();
        if !goes_on {
            self.seen.shrink_to_fit();
        }
        goes_on
    }
}

impl Rewrite {
    /// What the commit of `snapshot` did. `None` if a manifest is gone.
    async fn by(raw: &Table, snapshot: &SnapshotRef) -> Result<Option<Self>> {
        let (lake, version) = (raw.lake(), raw.metadata().format_version());
        let list = match lake.manifest_list(snapshot.manifest_list(), version).await {
            Err(e) if is_not_found(&e) => return Ok(None),
            list => list?,
        };
        let loaded = futures::future::join_all(list.iter().map(|m| lake.manifest(m))).await;
        let mut out = Self { own: vec![], stayed: vec![] };
        for (manifest, entries) in list.iter().zip(loaded) {
            let entries = match entries {
                Err(e) if is_not_found(&e) => return Ok(None),
                entries => entries?,
            };
            let is_own = manifest.added_snapshot_id == snapshot.snapshot_id();
            for entry in entries.iter() {
                match entry.status {
                    ManifestStatus::Added | ManifestStatus::Deleted if is_own => out.own.push(entry.clone()),
                    ManifestStatus::Deleted => {}
                    _ => out.stayed.push(entry.clone()),
                }
            }
        }
        Ok(Some(out))
    }
}

/// A hash of the time and the series of each row. The two zeros of floats are the same series.
fn reading_hashes<'a>(columns: impl Iterator<Item = &'a ArrayRef>) -> Result<Vec<u64>> {
    hashes(&columns.map(normalize_float_zero).collect::<Vec<_>>())
}

/// A hash of each row that tells the columns apart, so that a value which moved to another column is a change.
fn hashes(columns: &[ArrayRef]) -> Result<Vec<u64>> {
    let rows = columns.first().map_or(0, Array::len);
    let mut all = vec![0u64; rows];
    for (column, seed) in columns.iter().zip(1..) {
        let mut of = vec![0u64; rows];
        create_hashes([column], &QualityRandomState::with_seed(seed), &mut of)?;
        for (all, of) in all.iter_mut().zip(of) {
            *all = all.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(23) ^ of;
        }
    }
    Ok(all)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_counted_by_the_time_of_files() {
        let files = [(Some(0..100), 1000), (Some(90..91), 5), (None, 7)];
        assert_eq!(rows_in(&files, &(50..100), true), 500 + 5 + 7);
        assert_eq!(rows_in(&files, &(50..100), false), 500 + 5);
        assert_eq!(rows_in(&files, &(200..300), false), 0);
    }

    #[test]
    fn copies_are_found_in_each_pass() {
        let rows: Vec<u64> = (0..3 * MAX_READINGS).chain([5, 6, 7, 5]).collect();
        let mut readings = Readings::new(rows.len() as u64);
        assert_eq!(readings.passes, 4);
        readings.add(&rows);
        while readings.next_pass() {
            assert_eq!(readings.seen, [] as [u64; 0]);
            readings.add(&rows);
        }
        assert_eq!(readings.several, HashSet::from([5, 6, 7]));
    }
}
