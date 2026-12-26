//! Whether other programs took out the readings that a table lacks. 0.7.0 doesn't notice that rows are gone, so a
//! rollup still counts them, as it does those of a partition that 0.7.0 dropped.
//!
//! The snapshots that are still there can tell: what the table had just before such a commit, with what it has now, is
//! as many readings as the rollup counts, and none of the commits can be a drop. What came after the commit counts,
//! too: a refresh computes the buckets of the series that are there, and leaves those of a series that is gone. It
//! doesn't matter how many rows a commit took out. That would be hard to say: rows can have copies, a program can write
//! files anew without them, or it writes delete files, whose rows go when the next compaction says that it changes
//! none.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use iceberg::spec::{Operation, SnapshotRef};
use timelake_format::changed_rows::{OldRows, oldest_left};
use timelake_format::settings::PREFIX;
use tokio::sync::{Mutex, OnceCell};

use super::partition_times;
use crate::commit::history;
use crate::error::Result;
use crate::maintain::is_not_found;
use crate::ranges::Ranges;
use crate::table::{LiveEntry, Table};

/// A column of the raw table: its field id, and its name.
pub(super) type Column<'a> = (i32, &'a str);

/// How many readings the files of a partition have, by their paths, the field id of the column that has to have a
/// value, and the time that the readings have to be in.
type Readings = HashMap<(Vec<String>, Option<i32>, Option<Range<i64>>), u64>;

/// The commits that took files out of a table's old partitions, as far as its snapshots tell.
pub(super) struct Taken<'a> {
    raw: &'a Table,
    /// Its live files.
    files: &'a [LiveEntry],
    /// Old partitions begin before this.
    until: i64,
    /// Read once they are needed.
    commits: OnceCell<Vec<Commit>>,
    /// Several rollups can count the same ones.
    readings: Mutex<Readings>,
}

struct Commit {
    /// The times of the partitions that it took files out of.
    times: Ranges,
    /// Whether a retention can have made it.
    can_be_drop: bool,
    /// The files of all old partitions before it.
    before: Vec<LiveEntry>,
}

impl<'a> Taken<'a> {
    pub(super) fn of(raw: &'a Table, files: &'a [LiveEntry], until: i64) -> Self {
        Self { raw, files, until, commits: OnceCell::new(), readings: Mutex::default() }
    }

    /// Whether `files`, data files of the table, have `counted` readings in `time`: copies of a reading count once.
    /// With a `column`, as many with a value there. Reads the rows of partitions in which some can be copies, or have
    /// another time, each once, if that makes the difference.
    pub(super) async fn have(
        &self,
        mut files: Vec<LiveEntry>,
        time: &Range<i64>,
        counted: u64,
        column: Option<Column<'_>>,
    ) -> Result<bool> {
        let (id, time_id) = (column.map(|(id, _)| id), self.raw.time_field_id());
        files.retain(|f| f.is_within(time_id, time) != Some(false));
        let rows = |files: &[LiveEntry]| -> u64 {
            files.iter().map(|f| f.values(id).unwrap_or(f.data_file.record_count())).sum()
        };
        if rows(&files) < counted {
            return Ok(false);
        }
        // Copies are in the same partition, unless another program partitioned the table in another way.
        let apart = self.raw.partitions_tell_times();
        let mut partitions = BTreeMap::<_, Vec<_>>::new();
        for f in files {
            partitions.entry(apart.then(|| self.raw.partition_of(&f))).or_default().push(f);
        }
        let (mut readings, mut unsure) = (0, vec![]);
        for files in partitions.into_values() {
            // All rows of a partition that begins and ends in `time` are in it. Of another one, the bounds can tell.
            let is_whole = |f: &LiveEntry| {
                let is_inside = |times: Range<i64>| time.start <= times.start && times.end <= time.end;
                times(self.raw, f).is_some_and(is_inside) || f.is_within(time_id, time) == Some(true)
            };
            let within = (!files.iter().all(is_whole)).then_some(time);
            let sure = crate::query::sure_readings(self.raw, &files, id, within).await?;
            readings += sure;
            if sure < rows(&files) {
                unsure.push((files, within, sure));
            }
        }
        for (files, within, sure) in unsure {
            if readings >= counted {
                break;
            }
            readings += self.readings_in(files, within, column).await?.saturating_sub(sure);
        }
        Ok(readings >= counted)
    }

    /// How many readings `files` of one partition have, or how many `within` a time. With a `column`, how many of them
    /// have a value there.
    async fn readings_in(
        &self,
        files: Vec<LiveEntry>,
        within: Option<&Range<i64>>,
        column: Option<Column<'_>>,
    ) -> Result<u64> {
        let mut paths: Vec<_> = files.iter().map(|f| f.data_file.file_path().to_owned()).collect();
        paths.sort_unstable();
        let of = (paths, column.map(|(id, _)| id), within.cloned());
        let mut known = self.readings.lock().await;
        if let Some(readings) = known.get(&of) {
            return Ok(*readings);
        }
        let raw = self.raw.clone().with_files(Arc::new(files));
        let readings = crate::query::readings_in(&raw, column.map(|(_, name)| name), within).await?;
        known.insert(of, readings);
        Ok(readings)
    }

    /// Whether the table has `counted` readings in `time`, or with a `column` as many with a value there, together with
    /// those that it had before one of the commits: in files that a rollup up to date with commit `after` reflects.
    /// `false` if one of the commits that took files out of the partitions there can be a drop.
    pub(super) async fn had(
        &self,
        time: &Range<i64>,
        counted: u64,
        column: Option<Column<'_>>,
        after: i64,
    ) -> Result<bool> {
        let reaches = |times: &Range<i64>| times.start < time.end && time.start < times.end;
        let commits = self.commits.get_or_try_init(|| self.read()).await?;
        let commits: Vec<_> = commits.iter().filter(|commit| commit.times.iter().any(reaches)).collect();
        if commits.iter().any(|commit| commit.can_be_drop) {
            return Ok(false);
        }
        let reflected = |f: &&LiveEntry| f.sequence_number <= after && times(self.raw, f).is_some_and(|t| reaches(&t));
        let now: Vec<_> = self.files.iter().filter(reflected).collect();
        let still_there: HashSet<_> = now.iter().map(|f| f.data_file.file_path()).collect();
        for commit in commits {
            let before = commit.before.iter().filter(reflected);
            let gone = before.filter(|f| !still_there.contains(f.data_file.file_path()));
            let files = now.iter().copied().chain(gone).cloned().collect();
            match self.have(files, time, counted, column).await {
                // Another program can have deleted files that only old snapshots have. Then this one tells nothing.
                Err(e) if is_not_found(&e) => {}
                had => {
                    if had? {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Reads the list of manifests of each snapshot since the oldest that matters, and of the one before it, and the
    /// manifests that aren't cached. Nothing if no other program can have taken rows out.
    async fn read(&self) -> Result<Vec<Commit>> {
        let snapshots: Vec<_> = history(self.raw).collect();
        let by_another = |s: &SnapshotRef| !by_timelake(s) && s.summary().operation != Operation::Append;
        if !snapshots.iter().any(|s| by_another(s)) {
            return Ok(vec![]);
        }
        let oldest = snapshots.iter().rposition(|s| by_another(s) || s.summary().operation == Operation::Delete);
        let read = &snapshots[..snapshots.len().min(oldest.unwrap_or(0) + 2)];
        let (mut commits, mut files) = (vec![], self.raw.data_files_at(read[0]).await?);
        for pair in read.windows(2) {
            let before = match self.raw.data_files_at(pair[1]).await {
                // Nothing tells what came before.
                Err(e) if is_not_found(&e) => break,
                before => before?,
            };
            commits.extend(self.commit((pair[1], &before), (pair[0], &files)));
            files = before;
        }
        Ok(commits)
    }

    /// The commit that made `snapshot`, with its `files`, from `parent`, with those `before`. `None` if it took no file
    /// out of an old partition, or replaced some with the same rows, as Timelake's compaction does.
    fn commit(
        &self,
        (parent, before): (&SnapshotRef, &[LiveEntry]),
        (snapshot, files): (&SnapshotRef, &[LiveEntry]),
    ) -> Option<Commit> {
        let operation = &snapshot.summary().operation;
        let left: HashSet<_> = files.iter().map(|f| f.data_file.file_path()).collect();
        let old = before.iter().filter_map(|f| Some((f, times(self.raw, f).filter(|t| t.start < self.until)?)));
        let old: Vec<_> = old.collect();
        let gone = old.iter().filter(|(f, _)| !left.contains(f.data_file.file_path()));
        let gone: Vec<_> = gone.cloned().collect();
        if gone.is_empty() || *operation == Operation::Replace && by_timelake(snapshot) {
            return None;
        }
        Some(Commit {
            can_be_drop: *operation == Operation::Delete && !self.is_by_another(parent, &gone, (snapshot, files)),
            times: gone.into_iter().map(|(_, times)| times).collect(),
            before: old.into_iter().map(|(f, _)| f.clone()).collect(),
        })
    }

    /// Whether another program than Timelake made `snapshot`, with its `files`, from `parent`, by a delete that took
    /// out `gone`: its summary says so, or it left a file that a retention would have taken as well ([`oldest_left`]).
    fn is_by_another(
        &self,
        parent: &SnapshotRef,
        gone: &[(&LiveEntry, Range<i64>)],
        (snapshot, files): (&SnapshotRef, &[LiveEntry]),
    ) -> bool {
        let (said, before) = (snapshot.summary(), &parent.summary().additional_properties);
        match OldRows::after(said.operation.as_str(), &said.additional_properties, Some(before)) {
            OldRows::Kept | OldRows::Dropped => false,
            OldRows::Changed => true,
            OldRows::Removed => {
                let last = gone.iter().map(|(_, times)| times.start).max();
                let left = files.iter().filter_map(|f| Some((times(self.raw, f)?.start, f.sequence_number)));
                oldest_left(gone.iter().map(|(f, _)| f.sequence_number), left).is_some_and(|first| Some(first) <= last)
            }
        }
    }
}

/// The time of the partition that `file` of `raw` is in.
fn times(raw: &Table, file: &LiveEntry) -> Option<Range<i64>> {
    partition_times(raw, raw.partition_of(file)?)
}

/// Whether the summary of `snapshot` has an entry that only Timelake writes. Other programs don't carry them on.
fn by_timelake(snapshot: &SnapshotRef) -> bool {
    snapshot.summary().additional_properties.keys().any(|key| key.starts_with(PREFIX))
}

#[cfg(test)]
pub(super) mod tests {
    use arrow::record_batch::RecordBatch;
    use arrow::util::pretty::pretty_format_batches;
    use serde_json::{Value, json};
    use timelake_format::iceberg::{ManifestContent, ManifestFile, read_manifest_list, write_manifest_list};
    use timelake_format::{property, summary};

    use super::super::Reflects;
    use super::super::tests::{
        DAY, create_rollup, day_number, days, days_ago, maintain, maintain_with, stored, without_record,
    };
    use super::*;
    use crate::commit::{Change, commit};
    use crate::ranges::FAR;
    use crate::storage::Uploads;
    use crate::testing::{
        FaultyStore, answer, change_metadata, faulty_lake, made_once, new_files, no_maintenance, opts, reopen, schema,
    };
    use crate::write::file_partition;
    use crate::{MaintainOptions, Session, TableOptions};

    pub(in super::super) const OLD: i64 = 12;

    /// Table `iot.r` with two rollups that are up to date, and a file for each of `rows`.
    async fn refreshed_table(rows: &[RecordBatch]) -> Arc<FaultyStore> {
        refreshed_rollups(&[("r_day", "1 day"), ("r_week", "7 days")], rows).await
    }

    /// The same with these `rollups`.
    pub(in super::super) async fn refreshed_rollups(
        rollups: &[(&str, &str)],
        rows: &[RecordBatch],
    ) -> Arc<FaultyStore> {
        let key = rows.iter().map(|rows| pretty_format_batches(std::slice::from_ref(rows)).unwrap().to_string());
        let key = format!("refreshed_rollups {rollups:?} {}", key.collect::<Vec<_>>().join("\n"));
        made_once(key, Box::pin(make_refreshed_rollups(rollups, rows))).await
    }

    async fn make_refreshed_rollups(rollups: &[(&str, &str)], rows: &[RecordBatch]) -> Arc<FaultyStore> {
        let (lake, store) = faulty_lake();
        let options = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
        let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
        let session = Session::new(lake);
        for (name, width) in rollups {
            answer(&session, &create_rollup(name, width)).await.unwrap();
        }
        t = t.refresh().await.unwrap();
        for rows in rows {
            t = t.append(std::slice::from_ref(rows), no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        refresh(&store).await;
        store
    }

    /// The same without a record of what was dropped.
    async fn table(rows: &[RecordBatch]) -> Arc<FaultyStore> {
        let store = refreshed_table(rows).await;
        without_record(&store).await;
        store
    }

    /// 0.7.0 refreshes the rollups, and doesn't notice that rows are gone. So for as long, all snapshots say that they
    /// only append, and records say that those that have expired did, and that nothing was dropped. The files of the
    /// table stay as they are.
    ///
    /// The real 0.7.0 leaves buckets alone after an expiry, too, as long as the oldest snapshot left still names its
    /// parent. PyIceberg takes that name away. Then 0.7.0 computes everything again, as after a rollback.
    ///
    /// Without new files it commits nothing, so a rollup still reflects what it did.
    pub(in super::super) async fn refresh(store: &Arc<FaultyStore>) {
        let raw = reopen(store).table("iot.r").await.unwrap();
        let (files, mut has_new) = (raw.files().await.unwrap(), false);
        for name in &raw.contract().rollups {
            let rollup = raw.lake().table(name).await.unwrap();
            let after = Reflects::of(&rollup).and_then(Reflects::sequence);
            has_new |= files.iter().any(|f| Some(f.sequence_number) > after);
        }
        if !has_new {
            return;
        }
        let mut operations: HashMap<i64, Value> = HashMap::new();
        let mut records = [(property::CHANGED_ROWS, None), (property::DROPPED_BEFORE, None)];
        for restore in [false, true] {
            let t = reopen(store).table("iot.r").await.unwrap();
            change_metadata(&t, |metadata| {
                if !restore {
                    let changed = json!({ "from": 0, "to": i64::MAX, "snapshot": last_expired(metadata) });
                    let dropped = (-FAR).div_euclid(1000);
                    (records[0].1, records[1].1) = (Some(json!(changed.to_string())), Some(json!(dropped.to_string())));
                }
                let properties = metadata["properties"].as_object_mut().unwrap();
                for (name, record) in &mut records {
                    *record = match record.take() {
                        Some(record) => properties.insert(name.to_string(), record),
                        None => properties.remove(*name),
                    };
                }
                for snapshot in metadata["snapshots"].as_array_mut().into_iter().flatten() {
                    let id = snapshot["snapshot-id"].as_i64().unwrap();
                    let said = &mut snapshot["summary"]["operation"];
                    if let (true, Some(operation)) = (restore, operations.remove(&id)) {
                        *said = operation;
                    } else {
                        operations.insert(id, std::mem::replace(said, json!("append")));
                    }
                }
            })
            .await;
            crate::flush().await;
            if !restore {
                maintain_with(store, MaintainOptions { compact: false, index: false, ..Default::default() })
                    .await
                    .unwrap();
            }
        }
    }

    /// The snapshot that the oldest one left of the current one's history came from, or -1 if it names none.
    fn last_expired(metadata: &Value) -> i64 {
        let id = |snapshot: &Value, name: &str| snapshot[name].as_i64();
        let snapshots = metadata["snapshots"].as_array().into_iter().flatten();
        let parents: HashMap<_, _> = snapshots.map(|s| (id(s, "snapshot-id"), id(s, "parent-snapshot-id"))).collect();
        let mut last = id(metadata, "current-snapshot-id");
        while let Some(parent) = parents.get(&last) {
            last = *parent;
        }
        last.unwrap_or(-1)
    }

    pub(in super::super) async fn append(store: &Arc<FaultyStore>, rows: RecordBatch) {
        let t = reopen(store).table("iot.r").await.unwrap();
        t.append(&[rows], no_maintenance()).await.unwrap();
        crate::flush().await;
    }

    /// A program that doesn't write Timelake's entries into its snapshots replaces those files of the day [`OLD`] days
    /// ago that `takes` says, by their number, with `rest`.
    async fn replace(store: &Arc<FaultyStore>, operation: &str, takes: impl Fn(usize) -> bool, rest: &[RecordBatch]) {
        replace_as(store, &[OLD], (operation, false), takes, rest).await;
    }

    /// 0.7.0 drops the files of the oldest day that `takes` says. It keeps the last-value index if there is one.
    async fn drop_files(store: &Arc<FaultyStore>, takes: impl Fn(usize) -> bool) {
        replace_as(store, &[OLD], ("delete", true), takes, &[]).await;
    }

    async fn drop_day(store: &Arc<FaultyStore>) {
        drop_files(store, |_| true).await;
    }

    /// 0.7.0 compacts the files of the oldest day that `takes` says, or another day, into one with the readings `rest`.
    /// Its engine keeps the last-value index, its shared writer doesn't.
    async fn compact(store: &Arc<FaultyStore>, keeps_index: bool, takes: impl Fn(usize) -> bool, rest: &[RecordBatch]) {
        replace_as(store, &[OLD], ("replace", keeps_index), takes, rest).await;
    }

    /// A commit without an entry of Timelake, but for the last-value index if it `keeps_index`. It replaces files of
    /// the days `ages`. The new ones of a "replace" get the sequence number of the newest that it takes.
    pub(in super::super) async fn replace_as(
        store: &Arc<FaultyStore>,
        ages: &[i64],
        (operation, keeps_index): (&str, bool),
        takes: impl Fn(usize) -> bool,
        rest: &[RecordBatch],
    ) {
        let t = reopen(store).table("iot.r").await.unwrap();
        let files = t.files().await.unwrap();
        let of_days = |f: &&LiveEntry| ages.iter().any(|age| file_partition(&f.data_file) == Some(day_number(*age)));
        let mut removed: Vec<_> = files.iter().filter(of_days).cloned().collect();
        removed.sort_by_key(|f| (f.sequence_number, file_partition(&f.data_file)));
        let removed: Vec<_> = removed.into_iter().enumerate().filter(|(i, _)| takes(*i)).map(|(_, f)| f).collect();
        assert!(operation == "replace" || !removed.is_empty());
        let uploads = Uploads::default();
        let mut added = vec![];
        for rows in rest {
            added.extend(new_files(&t, std::slice::from_ref(rows), 0, &uploads).await);
        }
        let newest = removed.iter().map(|f| f.sequence_number).max().filter(|_| operation == "replace");
        let sequence_number = newest.unwrap_or(t.metadata().last_sequence_number() + 1);
        let sequence_numbers = vec![sequence_number; added.len()];
        let change = Change::Replace { removed, added, sequence_numbers };
        let (t, _) = commit(&t, change, HashMap::new(), uploads).await.unwrap();
        change_metadata(&t, |metadata| {
            let id = metadata["current-snapshot-id"].clone();
            let mut snapshots = metadata["snapshots"].as_array_mut().unwrap().iter_mut();
            let entries = snapshots.find(|s| s["snapshot-id"] == id).unwrap()["summary"].as_object_mut().unwrap();
            entries.retain(|key, _| !key.starts_with(PREFIX) || keeps_index && key == summary::LAST_VALUE_INDEX);
            entries.insert("operation".into(), json!(operation));
        })
        .await;
        crate::flush().await;
    }

    /// Whether maintenance takes the oldest day for a dropped one. If so, the rollups' buckets stay as they were.
    async fn is_taken_for_dropped(store: &Arc<FaultyStore>) -> bool {
        is_taken(store, &["r_day", "r_week"]).await
    }

    /// The same with these `rollups`.
    pub(in super::super) async fn is_taken(store: &Arc<FaultyStore>, rollups: &[&str]) -> bool {
        let all = async || {
            let mut all = vec![];
            for name in rollups {
                all.push(stored(store, name).await);
            }
            all
        };
        let before = all().await;
        let report = maintain(store).await.unwrap();
        let after = all().await;
        let taken = !report.partitions_taken_for_dropped.is_empty();
        assert_eq!(before == after, taken, "{before:?} {after:?}");
        taken
    }

    fn day(devices: &[i32]) -> RecordBatch {
        days(&[OLD], 0, devices)
    }

    /// 0.7.0 refreshes a rollup after another program deleted a file, and doesn't notice. So the rollup has rows too
    /// many, though it reflects the delete's snapshot.
    #[tokio::test]
    async fn rows_deleted_before_the_last_refresh_are_not_taken_for_dropped() {
        let store = table(&[days(&[OLD, 0], 0, &[1, 2]), days(&[OLD, 0], 0, &[3, 4])]).await;
        replace(&store, "delete", |i| i == 0, &[]).await;
        append(&store, days(&[0], 1, &[3])).await;
        refresh(&store).await;
        without_record(&store).await;
        append(&store, days(&[OLD], 1, &[9])).await;
        assert!(!is_taken_for_dropped(&store).await);
    }

    /// Another program deletes a device, and new readings of the others come in before 0.7.0 refreshes a rollup. It
    /// keeps the bucket of that device, and computes those of the others again. So the table never had as many readings
    /// at once as the rollup counts.
    #[tokio::test]
    async fn new_readings_after_a_delete_make_no_day_a_dropped_one() {
        for operation in ["delete", "overwrite"] {
            let devices: [&[i32]; 2] = if operation == "delete" { [&[1, 4, 5], &[2]] } else { [&[1, 2, 4, 5], &[]] };
            let files = devices.iter().filter(|d| !d.is_empty()).map(|d| days(&[OLD, 0], 0, d));
            let store = table(&files.collect::<Vec<_>>()).await;
            let rest = if operation == "delete" { vec![] } else { vec![day(&[2])] };
            replace(&store, operation, |i| i == 0, &rest).await;
            append(&store, days(&[OLD], 1, &[2, 3])).await;
            refresh(&store).await;
            without_record(&store).await;
            append(&store, days(&[OLD], 2, &[2])).await;
            assert!(!is_taken_for_dropped(&store).await, "{operation}");
        }
    }

    /// 0.7.0 dropped a day, and late readings of one device were sent three times. Then there are as many rows as the
    /// rollup counts, with those that it has left of the other devices. The day was dropped all the same.
    #[tokio::test]
    async fn late_readings_sent_again_make_no_day_whole() {
        let store = refreshed_table(&[days(&[OLD, 0], 0, &[1, 2, 3])]).await;
        drop_day(&store).await;
        for _ in 0..3 {
            append(&store, days(&[OLD], 1, &[1])).await;
        }
        refresh(&store).await;
        without_record(&store).await;
        append(&store, days(&[OLD], 2, &[1])).await;
        assert!(is_taken_for_dropped(&store).await);
    }

    /// A delete doesn't explain that a day is short of rows if a drop came after it, or before it.
    #[tokio::test]
    async fn a_dropped_day_is_found_beside_deletes() {
        for (case, want) in [("deletes", false), ("deletes, drop", true), ("drop, late rows, delete", true)] {
            let store = table(&[days(&[OLD, 0], 0, &[1, 2, 3, 4, 5, 6])]).await;
            if case == "drop, late rows, delete" {
                drop_day(&store).await;
                append(&store, days(&[OLD], 1, &[1, 2, 3])).await;
                replace(&store, "overwrite", |_| true, &[days(&[OLD], 1, &[2, 3])]).await;
            } else {
                replace(&store, "overwrite", |_| true, &[day(&[2, 3, 4, 5, 6])]).await;
                // The next commit of the same program: the one before it isn't Timelake's.
                replace(&store, "overwrite", |_| true, &[day(&[3, 4, 5, 6])]).await;
            }
            if case == "deletes, drop" {
                drop_day(&store).await;
            }
            append(&store, days(&[OLD], 2, &[9])).await;
            assert_eq!(is_taken_for_dropped(&store).await, want, "{case}");
        }
    }

    /// 0.7.0 begins to drop two days, and late readings are committed before it has. It tries again with the same
    /// files. So the late ones are left, in one of these days, perhaps merged by a compaction. Another program that
    /// leaves a file as old as the ones it takes did no such thing.
    #[tokio::test]
    async fn a_drop_can_leave_later_files() {
        type Files = fn(usize) -> bool;
        let cases: [(&str, Files, bool); 5] = [
            ("late in the day", |i| i < 2, true),
            ("late in the day before", |_| true, true),
            ("late, and compacted", |i| i < 2, true),
            ("another program leaves an older file", |i| i == 1, false),
            ("another program leaves a file of the same age", |i| i < 2, false),
        ];
        for (case, takes, want) in cases {
            let store = table(&[days(&[OLD, 0], 0, &[1, 2, 3]), days(&[OLD, 0], 0, &[4, 5, 6])]).await;
            compact(&store, false, |_| false, &[]).await;
            match case {
                "late in the day" => append(&store, days(&[OLD], 1, &[1, 2, 3, 4])).await,
                "late in the day before" => append(&store, days(&[OLD + 1], 1, &[1])).await,
                "late, and compacted" => {
                    append(&store, days(&[OLD], 1, &[1, 2])).await;
                    append(&store, days(&[OLD], 1, &[3, 4])).await;
                    compact(&store, false, |i| i >= 2, &[days(&[OLD], 1, &[1, 2, 3, 4])]).await;
                }
                "another program leaves a file of the same age" => {
                    compact(&store, false, |i| i == 1, &[day(&[4]), day(&[5, 6])]).await;
                }
                _ => {}
            }
            drop_files(&store, takes).await;
            let t = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(t.last_value_index(), None, "{case}");
            append(&store, days(&[OLD], 2, &[9])).await;
            assert_eq!(is_taken_for_dropped(&store).await, want, "{case}");
        }
    }

    /// Another program deleted a file that only an old snapshot has, but not the snapshot. Then maintenance goes on,
    /// and that snapshot tells nothing.
    #[tokio::test]
    async fn a_missing_file_of_an_old_snapshot_tells_nothing() {
        // For the first, the footers tell how many readings there were. For the second, their times are needed.
        for others in [[1, 2, 3, 4], [3, 4, 5, 6]] {
            for missing in [false, true] {
                let store = table(&[days(&[OLD, 0], 0, &[1, 2, 3, 4]), days(&[OLD, 0], 0, &others)]).await;
                let t = reopen(&store).table("iot.r").await.unwrap();
                let files = t.files().await.unwrap();
                let old = files.iter().find(|f| file_partition(&f.data_file) == Some(day_number(OLD))).unwrap();
                replace(&store, "overwrite", |_| true, &[day(&[3, 4])]).await;
                append(&store, days(&[OLD], 1, &[9])).await;
                if missing {
                    t.lake().storage().delete_once(&[old.data_file.file_path().to_owned()]).await.unwrap();
                }
                assert_eq!(is_taken_for_dropped(&store).await, missing, "{others:?}, missing: {missing}");
            }
        }
    }

    /// A reading that is there several times counts once in a rollup. So its copies don't make a day whole, and it
    /// doesn't matter how many rows a program takes out.
    #[tokio::test]
    async fn copies_of_readings_make_no_day_whole() {
        for dropped in [false, true] {
            let store = table(&vec![days(&[OLD, 0], 0, &[1, 2, 3, 4]); 5]).await;
            if dropped {
                drop_day(&store).await;
                expire_to(&store, 1).await;
                for _ in 0..5 {
                    append(&store, days(&[OLD], 1, &[1])).await;
                }
                replace(&store, "overwrite", |_| true, &[]).await;
                refresh(&store).await;
                without_record(&store).await;
            } else {
                replace(&store, "overwrite", |_| true, &[day(&[3, 4])]).await;
            }
            append(&store, days(&[OLD], 2, &[9])).await;
            assert_eq!(is_taken_for_dropped(&store).await, dropped, "dropped: {dropped}");
        }
    }

    /// All snapshots of the table expire but the newest `n`.
    pub(in super::super) async fn expire_to(store: &Arc<FaultyStore>, n: usize) {
        let t = reopen(store).table("iot.r").await.unwrap();
        let kept: Vec<_> = history(&t).take(n).map(|s| s.snapshot_id()).collect();
        change_metadata(&t, |metadata| {
            let kept = |s: &Value| s["snapshot-id"].as_i64().is_some_and(|id| kept.contains(&id));
            metadata["snapshots"].as_array_mut().unwrap().retain(kept);
        })
        .await;
        crate::flush().await;
    }

    /// Changes the manifest list of the snapshot before the newest: `None` takes it away.
    async fn change_list(store: &Arc<FaultyStore>, change: Option<fn(&mut Vec<ManifestFile>)>) {
        let t = reopen(store).table("iot.r").await.unwrap();
        let snapshot = Arc::clone(history(&t).nth(1).unwrap());
        let storage = t.lake().storage();
        let Some(change) = change else {
            return storage.delete_once(&[snapshot.manifest_list().to_owned()]).await.unwrap();
        };
        let mut manifests = read_manifest_list(&storage.read(snapshot.manifest_list()).await.unwrap()).unwrap();
        change(&mut manifests);
        let parent = snapshot.parent_snapshot_id();
        let list = write_manifest_list(&manifests, snapshot.snapshot_id(), parent, snapshot.sequence_number()).unwrap();
        storage.write(snapshot.manifest_list(), list.into()).await.unwrap();
    }

    /// A delete with delete files leaves the data files as they are. The compaction that applies them says it deletes
    /// no row, but the day had all of them before it. A snapshot whose files are gone tells nothing.
    #[tokio::test]
    async fn delete_files_are_no_drop() {
        let with_deletes: fn(&mut Vec<ManifestFile>) = |manifests| {
            let deletes = ManifestFile {
                path: format!("{}-deletes", manifests[0].path),
                content: ManifestContent::Deletes,
                ..manifests[0].clone()
            };
            manifests.push(deletes);
        };
        for change in [Some(with_deletes), None] {
            let store = table(&[days(&[OLD, 0], 0, &[1, 2, 3, 4])]).await;
            // A commit that changes no rows.
            replace(&store, "overwrite", |_| true, &[day(&[1, 2, 3, 4])]).await;
            replace(&store, "replace", |_| true, &[day(&[3, 4])]).await;
            change_list(&store, change).await;
            append(&store, days(&[OLD], 1, &[9])).await;
            assert_eq!(is_taken_for_dropped(&store).await, change.is_none());
        }
    }

    /// Rows are only read of files that have some in the time in question, and others. What was read counts for that time
    /// alone.
    #[tokio::test]
    async fn rows_are_read_for_a_part_of_a_partition() {
        let (morning, afternoon) = (days(&[OLD], 0, &[1, 2, 3]), days(&[OLD], 13 * 60, &[1, 2, 3, 4, 5]));
        let both = arrow::compute::concat_batches(&morning.schema(), [&morning, &afternoon]).unwrap();
        for (rows, reads) in [(vec![both], 4), (vec![morning, afternoon], 0)] {
            let store = refreshed_table(&rows).await;
            let t = reopen(&store).table("iot.r").await.unwrap();
            let files = t.files().await.unwrap();
            let (start, noon) = (days_ago(OLD), days_ago(OLD) + DAY / 2);
            let taken = Taken::of(&t, &files, FAR);
            let value = Some((t.metadata().current_schema().field_id_by_name("value").unwrap(), "value"));
            for (time, there) in
                [(start..start + DAY, 8), (start..noon, 3), (noon..start + DAY, 5), (start - DAY..start, 0)]
            {
                for column in [None, value] {
                    assert!(taken.have(files.to_vec(), &time, there, column).await.unwrap(), "{there}");
                    assert!(!taken.have(files.to_vec(), &time, there + 1, column).await.unwrap(), "{there}");
                }
            }
            let read = taken.readings.lock().await;
            let parts = read.keys().filter(|(_, _, within)| within.is_some());
            assert_eq!(parts.count(), reads, "{:?}", read.keys());
        }
    }

    /// It takes one request for each snapshot back to the oldest delete, one more, and one for each manifest. Without a
    /// delete, nothing is read.
    #[tokio::test]
    async fn the_look_behind_a_delete_reads_each_snapshot_once() {
        for deleted in [false, true] {
            let store = table(&[days(&[OLD, 0], 0, &[1, 2, 3])]).await;
            if deleted {
                replace(&store, "overwrite", |_| true, &[day(&[2, 3])]).await;
            }
            for minute in 1..=5 {
                append(&store, days(&[0], minute, &[1])).await;
            }
            let t = reopen(&store).table("iot.r").await.unwrap();
            let files = t.files().await.unwrap();
            let read = store.read().len();
            let taken = Taken::of(&t, &files, FAR);
            for _ in 0..2 {
                assert!(!taken.had(&(-FAR..FAR), 100, None, FAR).await.unwrap());
            }
            let read = store.read().split_off(read);
            let lists = read.iter().filter(|path| path.contains("/snap-")).count();
            assert_eq!(lists, if deleted { 7 } else { 0 }, "{read:?}");
            assert_eq!(read.len(), read.iter().collect::<HashSet<_>>().len(), "{read:?}");
            assert!(read.iter().all(|path| path.contains("iot/r/metadata/")), "{read:?}");
        }
    }
}
