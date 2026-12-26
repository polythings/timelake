//! Which commits changed or removed rows that a table had ([`property::CHANGED_ROWS`]).
//!
//! A rollup has the rows that its raw table had at one commit (spec 27). Rows that were added since show by their
//! files. That another program deleted or overwrote rows doesn't: the files that are left can be old ones. The
//! snapshots tell, as long as they are there. So expiry writes down what it takes away with them.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::ops::Range;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::history::Commit;
use crate::settings::PREFIX;
use crate::{FormatError, Result, property, summary};

/// The most changes a table's record lists. The oldest become one: a rollup that reflects a commit before them is then
/// computed again for all the time in between.
const MAX_CHANGES: usize = 16;

/// Summary entries that Iceberg's libraries write, and no release of Timelake.
const OF_OTHERS: [&str; 3] = ["changed-partition-count", "engine-name", "iceberg-version"];

/// What a commit did to the rows that a table had before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OldRows {
    /// They are all there, perhaps in other files, or retention dropped partitions and recorded that. A rollup keeps
    /// the buckets of those.
    Kept,
    /// Some were deleted or overwritten, or it can't be told.
    Changed,
    /// The retention of Timelake 0.7.0 dropped partitions. It keeps no record of that.
    Dropped,
    /// It removed files, and nothing tells whether that was the retention of Timelake 0.7.0 or older, or another
    /// program.
    Removed,
}

impl OldRows {
    /// Judges a snapshot by its `operation`, its `summary`, and that of its `parent`, if it's still there.
    ///
    /// Only retention commits a `delete` in Timelake. A release after 0.7.0 says up to where other releases wrote to the
    /// table. 0.7.0 only keeps the last-value index of the snapshot before, if that has one, and no other program does.
    /// There is often none: a commit of another program loses it, as does a compaction by the shared writer of 0.7.0,
    /// and later appends don't make a new one.
    pub fn after<S: BuildHasher, T: BuildHasher>(
        operation: &str,
        summary: &HashMap<String, String, S>,
        parent: Option<&HashMap<String, String, T>>,
    ) -> Self {
        match operation {
            "append" | "replace" => Self::Kept,
            "delete" if summary.contains_key(summary::BY_FIELD_ID_AFTER) => Self::Kept,
            "delete" if summary.keys().any(|key| key.starts_with(PREFIX)) => Self::Dropped,
            "delete" if OF_OTHERS.iter().any(|key| summary.contains_key(*key)) => Self::Changed,
            "delete" if parent.is_some_and(|parent| parent.contains_key(summary::LAST_VALUE_INDEX)) => Self::Changed,
            "delete" => Self::Removed,
            _ => Self::Changed,
        }
    }
}

/// The start of the oldest partition that a retention would have dropped as well, had it dropped later ones: one that
/// has a file which was there when the retention began. `gone` has the sequence numbers of the files that a commit
/// removed, and `left` the start of the partition of each file that the table has afterwards, with its sequence number.
///
/// Timelake 0.7.0 takes all files that the partitions past the retention have when it begins. If another commit comes
/// first, it tries again with the same ones. So it can leave files that are newer than all it takes, but none that is
/// as old as one of them. Compaction doesn't change that: it gives a file the sequence number of the newest that it
/// replaces, and if it replaces one that the retention is to take, the retention fails.
pub fn oldest_left(gone: impl IntoIterator<Item = i64>, left: impl IntoIterator<Item = (i64, i64)>) -> Option<i64> {
    let newest = gone.into_iter().max()?;
    left.into_iter().filter(|(_, sequence)| *sequence <= newest).map(|(start, _)| start).min()
}

/// The time (µs since the epoch) of the rows that a commit changed, which did `rows`. `None` if it can't be told.
/// `files` is the time of the rows in each file it added or removed (`None` if it isn't known), and the file's sequence
/// number. `left` has the start of the partition of each file that the table has afterwards, and its sequence number.
///
/// If nothing tells who removed files, it was another program if a retention would have dropped more: a partition that
/// is still there ([`oldest_left`]) before them all.
pub fn changed_times(
    rows: OldRows,
    files: impl IntoIterator<Item = (Option<Range<i64>>, i64)>,
    left: impl IntoIterator<Item = (i64, i64)>,
) -> Option<Vec<Range<i64>>> {
    let (times, sequences): (Vec<_>, Vec<_>) = files.into_iter().unzip();
    let times = times.into_iter().collect::<Option<Vec<_>>>().filter(|times| !times.is_empty())?;
    let can_be_dropped = |first: i64| times.iter().any(|t| t.start < first);
    if rows == OldRows::Removed && can_be_dropped(oldest_left(sequences, left).unwrap_or(i64::MAX)) {
        return None;
    }
    Some(times)
}

/// Rows that a commit changed. One that changed rows of several times has several of these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Change {
    /// The commit's sequence number.
    commit: i64,
    /// It only counts for what reflects a commit after this one: such a commit isn't in the history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<i64>,
    /// The time of the rows (ms since the epoch); `None` if it isn't known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time: Option<Range<i64>>,
}

impl Change {
    /// Nothing tells what happened before `oldest`, the oldest commit that is left.
    fn gap(oldest: &Commit) -> Self {
        Self { commit: oldest.sequence, after: None, time: None }
    }
}

/// What a table's metadata says of commits whose snapshots have expired: which of them changed rows.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangedRows {
    /// The first sequence number this tells of. What an older commit did isn't known.
    from: i64,
    /// The newest commit of the history that had expired: its sequence number, and its snapshot.
    to: i64,
    snapshot: i64,
    /// The commits that changed rows, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    changes: Vec<Change>,
}

impl ChangedRows {
    /// The first record of a table, from before anything expires: once it's there, a gap shows. It tells of nothing yet
    /// but of where the `history` begins (newest first, up to where a parent is missing).
    pub fn begin(history: &[(Commit, OldRows)]) -> Self {
        let Some((oldest, _)) = history.last().filter(|(oldest, _)| !oldest.is_first()) else {
            return Self { from: 0, to: 0, snapshot: 0, changes: vec![] };
        };
        // Only another program takes away the name of the parent.
        let changes = if oldest.parent.is_none() { vec![Change::gap(oldest)] } else { vec![] };
        Self { from: oldest.sequence, to: oldest.sequence - 1, snapshot: oldest.parent.unwrap_or(0), changes }
    }

    /// The snapshots whose [`changed_times`] the record needs before `expired` go: of the `history`, those that changed
    /// rows, or can have. The history is newest first, from the current snapshot up to where a parent is missing.
    pub fn needed<S: BuildHasher>(history: &[(Commit, OldRows)], expired: &HashSet<i64, S>) -> Vec<(i64, OldRows)> {
        let changed = gone(history, expired).filter(|(_, rows)| matches!(rows, OldRows::Changed | OldRows::Removed));
        changed.map(|(c, rows)| (c.id, *rows)).collect()
    }

    /// The record `known` once the snapshots `expired` are gone, with the `times` of those [`Self::needed`]. What isn't
    /// among them can have changed rows of any time.
    pub fn updated<S: BuildHasher, T: BuildHasher>(
        known: Option<&Self>,
        history: &[(Commit, OldRows)],
        expired: &HashSet<i64, S>,
        times: &HashMap<i64, Vec<Range<i64>>, T>,
    ) -> Option<Self> {
        let Some((newest, _)) = gone(history, expired).next() else { return known.cloned() };
        let (oldest, _) = history.last()?;
        let mut next = known.map_or_else(|| Self::begin(history), Self::clone);
        if !next.reaches(oldest) {
            next.changes.push(Change::gap(oldest));
        } else if !oldest.is_first() && next.to + 1 < oldest.sequence {
            // The numbers between belong to commits that aren't in the history. If one of them was once current, only
            // this shows that it isn't any more.
            next.changes.push(Change { after: Some(next.to), ..Change::gap(oldest) });
        }
        for (commit, _) in gone(history, expired).filter(|(_, rows)| *rows != OldRows::Kept) {
            let times =
                times.get(&commit.id).map_or_else(|| vec![None], |t| whole_millis(t).into_iter().map(Some).collect());
            next.changes.extend(times.into_iter().map(|time| Change { commit: commit.sequence, after: None, time }));
        }
        // After a rollback, the history can have older commits than the record.
        next.changes.sort_by_key(|change| change.commit);
        while next.changes.len() > MAX_CHANGES {
            let oldest = next.changes.remove(0);
            let joined = &mut next.changes[0];
            joined.after = joined.after.zip(oldest.after).map(|(a, b)| a.min(b));
            joined.time = oldest.time.zip(joined.time.take()).map(|(a, b)| a.start.min(b.start)..a.end.max(b.end));
        }
        (next.to, next.snapshot) = (newest.sequence, newest.id);
        Some(next)
    }

    /// Whether this tells of every commit before `oldest`, the oldest of a history that is left, back to
    /// [`Self::from`]. If not, another program has expired snapshots and written down nothing. It can also have taken
    /// away the name of the parent. So only the snapshot that this ends with shows it, not the numbers, and not that no
    /// parent is named.
    fn reaches(&self, oldest: &Commit) -> bool {
        oldest.is_first()
            || match oldest.parent {
                Some(parent) => parent == self.snapshot,
                // As it was when this began.
                None => self.snapshot == 0 && oldest.sequence == self.to + 1,
            }
    }
}

/// The commits of `history` that a record tells of once the snapshots `expired` are gone, newest first: from the newest
/// of them back. Nothing leads to the older ones any more.
fn gone<'a, S: BuildHasher>(
    history: &'a [(Commit, OldRows)],
    expired: &HashSet<i64, S>,
) -> impl Iterator<Item = &'a (Commit, OldRows)> {
    history.iter().skip_while(|(commit, _)| !expired.contains(&commit.id))
}

/// `times` (µs) in whole milliseconds, sorted, with those that meet as one.
fn whole_millis(times: &[Range<i64>]) -> Vec<Range<i64>> {
    let whole = |t: &Range<i64>| t.start.div_euclid(1000)..t.end.saturating_add(999).div_euclid(1000);
    let mut times: Vec<_> = times.iter().map(whole).collect();
    times.sort_unstable_by_key(|t| (t.start, t.end));
    times.dedup_by(|next, last| {
        let meet = next.start <= last.end;
        last.end = if meet { last.end.max(next.end) } else { last.end };
        meet
    });
    times
}

/// Which rows of a table changed after a commit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Since {
    /// The snapshots in the metadata that changed some, or dropped some without a record, newest first.
    pub snapshots: Vec<(i64, OldRows)>,
    /// The time (ms since the epoch) in which those that have expired did: `None` if it can't be told.
    pub expired: Vec<Option<Range<i64>>>,
    /// A later commit is from before there was a record, so nothing tells what it did.
    pub unrecorded: bool,
}

impl Since {
    /// What happened after the commit with snapshot `id` and number `sequence`, by the `history` (newest first, up to
    /// where a parent is missing) and the record `known`.
    pub fn commit(
        (id, sequence): (Option<i64>, i64),
        history: impl IntoIterator<Item = (Commit, OldRows)>,
        known: Option<&ChangedRows>,
    ) -> Self {
        let (mut since, mut oldest) = (Self::default(), None);
        for (commit, rows) in history {
            if commit.sequence <= sequence {
                return since;
            }
            if rows != OldRows::Kept {
                since.snapshots.push((commit.id, rows));
            }
            oldest = Some(commit);
        }
        // The first commit of all, the next one after `id`, or none, is no gap.
        let is_next = |c: &Commit| c.is_first() || c.parent.is_some() && c.parent == id;
        let Some(oldest) = oldest.filter(|c| !is_next(c)) else { return since };
        match known {
            // Only another program takes away the name of the parent.
            None if oldest.parent.is_none() => since.expired.push(None),
            None => since.unrecorded = true,
            Some(known) => {
                let later = known.changes.iter().filter(|c| c.commit > sequence);
                let later = later.filter(|c| c.after.is_none_or(|after| sequence > after));
                since.expired.extend(later.map(|c| c.time.clone()));
                // Without a gap, a commit after the last that expired isn't in the history.
                if !known.reaches(&oldest) || sequence > known.to {
                    since.expired.push(None);
                }
                since.unrecorded = sequence.saturating_add(1) < known.from;
            }
        }
        since
    }

    /// Whether rows are known to have changed, or can have.
    pub fn changed(&self) -> bool {
        self.snapshots.iter().any(|(_, rows)| *rows != OldRows::Dropped) || !self.expired.is_empty()
    }
}

impl fmt::Display for ChangedRows {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&serde_json::to_string(self).map_err(|_| fmt::Error)?)
    }
}

impl FromStr for ChangedRows {
    type Err = FormatError;

    fn from_str(s: &str) -> Result<Self> {
        serde_json::from_str(s).map_err(|e| FormatError::new(format!("{} can't be read ({e})", property::CHANGED_ROWS)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;

    /// Commits `(number, number of the parent, what it did)`, newest first, with the numbers as ids.
    fn history(list: &[(i64, i64, OldRows)]) -> Vec<(Commit, OldRows)> {
        let commit = |&(n, parent, rows)| (Commit { id: n, parent: (parent > 0).then_some(parent), sequence: n }, rows);
        list.iter().map(commit).collect()
    }

    /// Appends up to `newest` from `oldest` on, of which `changed` deleted rows.
    fn commits(newest: i64, oldest: i64, changed: &[i64]) -> Vec<(Commit, OldRows)> {
        let rows = |n| if changed.contains(&n) { OldRows::Changed } else { OldRows::Kept };
        history(&(oldest..=newest).rev().map(|n| (n, n - 1, rows(n))).collect::<Vec<_>>())
    }

    /// The record after the snapshots of `history` up to `expired` have gone. Commit `n` changed rows of day `n`.
    fn expire(known: Option<&ChangedRows>, history: &[(Commit, OldRows)], expired: i64) -> Option<ChangedRows> {
        let expired: HashSet<i64> = history.iter().map(|(c, _)| c.id).filter(|id| *id <= expired).collect();
        let known_times =
            ChangedRows::needed(history, &expired).into_iter().filter(|(_, rows)| *rows == OldRows::Changed);
        let times: HashMap<_, _> = known_times
            .map(|(id, _)| (id, std::iter::once(id * DAY * 1000..(id + 1) * DAY * 1000).collect()))
            .collect();
        ChangedRows::updated(known, history, &expired, &times)
    }

    fn since(n: i64, history: &[(Commit, OldRows)], known: Option<&ChangedRows>) -> Since {
        Since::commit((Some(n), n), history.iter().copied(), known)
    }

    fn day(n: i64) -> Range<i64> {
        n * DAY..(n + 1) * DAY
    }

    #[test]
    fn a_snapshot_tells_what_its_commit_did() {
        let summary = |keys: &[&str]| -> HashMap<String, String> {
            keys.iter().map(|k| ((*k).to_string(), "1".to_string())).collect()
        };
        let (index, by_ids) = (summary::LAST_VALUE_INDEX, summary::BY_FIELD_ID_AFTER);
        for (operation, own, parent, want) in [
            ("append", &[][..], Some(&[index][..]), OldRows::Kept),
            ("replace", &["engine-name"], Some(&[index]), OldRows::Kept),
            ("overwrite", &[index], Some(&[index]), OldRows::Changed),
            ("", &[index], Some(&[index]), OldRows::Changed),
            // The retention of Timelake.
            ("delete", &[index, by_ids], Some(&[index]), OldRows::Kept),
            ("delete", &[by_ids], None, OldRows::Kept),
            // That of 0.7.0.
            ("delete", &[index], Some(&[index]), OldRows::Dropped),
            // Another program.
            ("delete", &["deleted-records"], Some(&[index]), OldRows::Changed),
            ("delete", &["deleted-records", "changed-partition-count"], Some(&[]), OldRows::Changed),
            ("delete", &["iceberg-version"], None, OldRows::Changed),
            // 0.7.0 on a table without an index, or another program.
            ("delete", &["deleted-records"], Some(&[by_ids]), OldRows::Removed),
            ("delete", &["deleted-records"], None, OldRows::Removed),
        ] {
            let parent = parent.map(summary);
            let rows = OldRows::after(operation, &summary(own), parent.as_ref());
            assert_eq!(rows, want, "{operation} {own:?} after {parent:?}");
        }
    }

    #[test]
    fn a_retention_leaves_nothing_as_old_as_what_it_takes() {
        let first = |left: &[(i64, i64)]| oldest_left([1, 3], left.iter().copied());
        assert_eq!(first(&[(20, 1)]), Some(20));
        assert_eq!(first(&[(50, 1), (20, 3)]), Some(20));
        assert_eq!(first(&[]), None);
        // Late rows, committed during the drop, don't make it a deletion.
        assert_eq!(first(&[(10, 4), (0, 5), (45, 1)]), Some(45));
        assert_eq!(oldest_left([], [(20, 1)]), None);
    }

    #[test]
    fn times_are_only_known_if_all_are() {
        let files = [(Some(10..31), 1), (Some(40..45), 3)];
        let known = Some(vec![10..31, 40..45]);
        assert_eq!(changed_times(OldRows::Changed, files.clone(), []), known);
        assert_eq!(changed_times(OldRows::Changed, [(Some(10..31), 1), (None, 3)], []), None);
        // Nothing says which files it was.
        assert_eq!(changed_times(OldRows::Changed, [], []), None);
        // A retention would have dropped the partition from 0 on, too, and not only that from 20 on.
        assert_eq!(changed_times(OldRows::Removed, files.clone(), [(0, 3), (20, 1)]), known);
        assert_eq!(changed_times(OldRows::Removed, files.clone(), [(0, 4), (20, 1)]), None);
        assert_eq!(changed_times(OldRows::Removed, files, []), None);
        assert_eq!(whole_millis(&[4_000..5_000, 1_500..2_001]), [1..3, 4..5]);
        assert_eq!(whole_millis(&[600..1_001, -1..500, 200..300]), std::iter::once(-1..2).collect::<Vec<_>>());
    }

    #[test]
    fn expiry_writes_down_what_it_takes_away() {
        let all = commits(10, 1, &[3, 6, 9]);
        assert_eq!(expire(None, &all, 0), None);
        let first = expire(None, &all, 4).unwrap();
        assert_eq!((first.from, first.to, first.snapshot), (0, 4, 4));
        assert_eq!(first.changes, [Change { commit: 3, after: None, time: Some(day(3)) }]);

        // The snapshots that are left tell of 6 and 9.
        let left = commits(10, 5, &[6, 9]);
        let seen = |list: &[i64]| list.iter().map(|n| (*n, OldRows::Changed)).collect::<Vec<_>>();
        assert_eq!(since(9, &left, Some(&first)), Since::default());
        assert_eq!(since(6, &left, Some(&first)).snapshots, seen(&[9]));
        let older = since(2, &left, Some(&first));
        assert_eq!((older.snapshots, older.expired, older.unrecorded), (seen(&[9, 6]), vec![Some(day(3))], false));
        assert_eq!(since(3, &left, Some(&first)).expired, []);

        let second = expire(Some(&first), &left, 9).unwrap();
        assert_eq!((second.from, second.to), (0, 9));
        let now = commits(10, 10, &[]);
        assert_eq!(since(2, &now, Some(&second)).expired, [Some(day(3)), Some(day(6)), Some(day(9))]);
        assert_eq!(since(6, &now, Some(&second)).expired, [Some(day(9))]);
        assert!(!since(9, &now, Some(&second)).changed());
    }

    /// An overwrite can move a reading to another day. The record has both days, and not those between.
    #[test]
    fn each_time_that_a_commit_changed_is_recorded() {
        let expired: HashSet<i64> = (1..=4).collect();
        let changed = [day(9), day(2), day(3)].map(|t| t.start * 1000..t.end * 1000);
        let times = HashMap::from([(3, changed.to_vec())]);
        let known = ChangedRows::updated(None, &commits(6, 1, &[3]), &expired, &times).unwrap();
        let now = commits(6, 5, &[]);
        assert_eq!(since(1, &now, Some(&known)).expired, [Some(2 * DAY..4 * DAY), Some(day(9))]);
        assert_eq!(since(3, &now, Some(&known)), Since::default());
    }

    #[test]
    fn what_another_program_expired_is_a_gap() {
        let known = expire(None, &commits(10, 1, &[2]), 4).unwrap();
        // It took 5 to 7, and kept the property.
        let left = commits(12, 8, &[]);
        assert_eq!(since(10, &left, Some(&known)), Since::default());
        assert_eq!(since(7, &left, Some(&known)), Since::default());
        assert_eq!(since(6, &left, Some(&known)).expired, [None]);
        assert_eq!(since(3, &left, Some(&known)).expired, [None]);
        // The next record has it as a change of unknown time.
        let next = expire(Some(&known), &left, 9).unwrap();
        assert_eq!((next.from, next.to), (0, 9));
        let now = commits(12, 10, &[]);
        assert_eq!(since(8, &now, Some(&next)), Since::default());
        // The number 7 can also be one that isn't in the history.
        assert_eq!(since(7, &now, Some(&next)).expired, [None]);
        assert_eq!(since(1, &now, Some(&next)).expired, [Some(day(2)), None]);
    }

    #[test]
    fn nothing_tells_of_the_time_before_there_was_a_record() {
        let left = commits(12, 8, &[9]);
        let unknown = since(5, &left, None);
        assert_eq!((unknown.snapshots, unknown.unrecorded), (vec![(9, OldRows::Changed)], true));
        assert!(!since(9, &left, None).unrecorded);
        let known = expire(None, &left, 10).unwrap();
        assert_eq!((known.from, known.to), (8, 10));
        // 8 is the first one that is known. A rollup that reflects 7 lacks nothing before it.
        let now = commits(12, 11, &[]);
        assert!(!since(7, &now, Some(&known)).unrecorded);
        let older = since(6, &now, Some(&known));
        assert_eq!((older.expired, older.unrecorded), (vec![Some(day(9))], true));
    }

    /// A record from before anything expired: whatever another program expires then is a gap.
    #[test]
    fn a_first_record_shows_the_first_gap() {
        for (begun, missed) in [(commits(6, 1, &[]), 0), (commits(6, 5, &[3]), 4), (vec![], 0)] {
            let first = ChangedRows::begin(&begun);
            assert_eq!(first.from, if missed == 0 { 0 } else { missed + 1 });
            assert_eq!(since(6, &commits(9, 7, &[]), Some(&first)), Since::default());
            assert_eq!(since(4, &commits(9, 8, &[]), Some(&first)).expired, [None]);
            assert_eq!(since(1, &begun, Some(&first)).unrecorded, missed > 0);
            // Timelake's own expiry goes on from it.
            let all = if begun.is_empty() { commits(6, 1, &[]) } else { begun };
            let next = expire(Some(&first), &all, 5).unwrap();
            assert_eq!((next.from, next.to, next.changes.len()), (first.from, 5, 0));
        }
    }

    /// PyIceberg takes the name of the parent away from the oldest snapshot that it leaves. That one isn't the table's
    /// first, so it is a gap. What was recorded before stays.
    #[test]
    fn a_snapshot_that_names_no_parent_is_no_first_one() {
        let known = expire(None, &commits(10, 1, &[2]), 4).unwrap();
        let k = OldRows::Kept;
        for known in [Some(&known), None] {
            let left = history(&[(12, 11, k), (11, 10, k), (10, 0, k)]);
            assert_eq!(since(7, &left, known).expired, [None]);
            assert_eq!(since(10, &left, known), Since::default());
            // A record that begins then, and one after an expiry of Timelake's.
            let begun = known.cloned().unwrap_or_else(|| ChangedRows::begin(&left));
            let next = expire(known, &left, 11).unwrap();
            for (left, record) in [(&left[..], &begun), (&left[..1], &next)] {
                assert_eq!(since(1, left, Some(record)).expired.last(), Some(&None), "{record}");
                assert_eq!(since(9, left, Some(record)).expired, [None], "{record}");
                assert_eq!(since(10, left, Some(record)), Since::default(), "{record}");
            }
            if known.is_some() {
                assert_eq!(since(1, &left[..1], Some(&next)).expired, [Some(day(2)), None]);
            }
        }
        // The first snapshot of a table is no gap.
        let first = commits(3, 1, &[]);
        assert_eq!(since(0, &first, None), Since::default());
        assert_eq!(expire(None, &first, 2).unwrap().changes, []);
    }

    /// Numbers that aren't in the history, of branches and after a rollback, are no gap for what reflects others.
    #[test]
    fn numbers_can_be_missing() {
        let k = OldRows::Kept;
        let list = history(&[(9, 5, k), (5, 3, k), (3, 2, k), (2, 1, k), (1, 0, k)]);
        let known = expire(None, &list, 5).unwrap();
        assert_eq!((known.to, known.snapshot), (5, 5));
        let left = history(&[(10, 9, k), (9, 5, k)]);
        assert_eq!(since(4, &left, Some(&known)), Since::default());
        assert_eq!(since(4, &history(&[(9, 6, k)]), Some(&known)).expired, [None]);
        // If something reflects 7, another program rolled that back.
        assert_eq!(since(7, &left, Some(&known)).expired, [None]);
        let next = expire(Some(&known), &left, 9).unwrap();
        assert_eq!(since(7, &left[..1], Some(&next)).expired, [None]);
        assert_eq!([3, 5, 9].map(|n| since(n, &left[..1], Some(&next)).changed()), [false; 3]);
    }

    /// Another program makes an older snapshot the current one, or a branch from there. A record of the snapshots after
    /// it says nothing of those that led to it, and nothing of the branch.
    #[test]
    fn a_history_that_the_record_does_not_lead_to_is_a_gap() {
        let (k, known) = (OldRows::Kept, expire(None, &commits(21, 1, &[]), 20).unwrap());
        for changed in [vec![], history(&[(15, 3, OldRows::Changed)])] {
            let parent = changed.last().map_or(3, |(c, _)| c.sequence);
            let list = [history(&[(23, 22, k), (22, parent, k)]), changed.clone(), history(&[(3, 2, k)])].concat();
            assert_eq!(since(3, &list, Some(&known)).changed(), !changed.is_empty());
            assert_eq!(since(1, &list, Some(&known)).expired, [None]);
            let next = expire(Some(&known), &list, 22).unwrap();
            assert_eq!((next.to, next.snapshot), (22, 22));
            let times = if changed.is_empty() { vec![] } else { vec![Some(day(15))] };
            assert_eq!(since(3, &list[..1], Some(&next)).expired, times);
            assert_eq!(since(1, &list[..1], Some(&next)).expired, [vec![None], times].concat());
        }
    }

    /// 0.7.0 keeps no record of what its retention dropped. Once such a snapshot has expired, nothing tells which
    /// partitions those were.
    #[test]
    fn a_retention_without_a_record_is_a_gap_once_it_has_expired() {
        for rows in [OldRows::Dropped, OldRows::Removed] {
            let list = history(&[(4, 3, OldRows::Kept), (3, 2, rows), (2, 1, OldRows::Kept), (1, 0, OldRows::Kept)]);
            let there = since(2, &list, None);
            assert_eq!((there.changed(), there.snapshots), (rows == OldRows::Removed, vec![(3, rows)]));
            let known = expire(None, &list, 3).unwrap();
            assert_eq!(since(2, &list[..1], Some(&known)).expired, [None]);
            assert!(!since(3, &list[..1], Some(&known)).changed());
        }
    }

    #[test]
    fn the_oldest_changes_become_one() {
        let all: Vec<i64> = (1..=20).collect();
        let known = expire(None, &commits(21, 1, &all), 20).unwrap();
        assert_eq!(known.changes.len(), MAX_CHANGES);
        assert_eq!(known.changes[0], Change { commit: 5, after: None, time: Some(DAY..6 * DAY) });
        let now = commits(21, 21, &[]);
        assert_eq!(since(2, &now, Some(&known)).expired[0], Some(DAY..6 * DAY));
        assert_eq!(since(5, &now, Some(&known)).expired[0], Some(day(6)));
        // One of an unknown time makes the time of both unknown.
        let mut some = known.clone();
        some.changes[0].time = None;
        let next = expire(Some(&some), &commits(22, 21, &[21]), 21).unwrap();
        assert_eq!((next.changes.len(), &next.changes[0].time), (MAX_CHANGES, &None));
        // It counts for whatever one of them counted for.
        for (first, second, both) in
            [(Some(3), Some(2), Some(2)), (Some(2), Some(3), Some(2)), (Some(3), None, None), (None, Some(3), None)]
        {
            (some.changes[0].after, some.changes[1].after) = (first, second);
            let next = expire(Some(&some), &commits(22, 21, &[21]), 21).unwrap();
            assert_eq!((next.changes.len(), next.changes[0].after), (MAX_CHANGES, both));
        }
    }

    #[test]
    fn the_record_is_read_as_written() {
        let known = expire(None, &commits(10, 1, &[3]), 4).unwrap();
        let text = known.to_string();
        let json =
            r#"{"from":0,"to":4,"snapshot":4,"changes":[{"commit":3,"time":{"start":259200000,"end":345600000}}]}"#;
        assert_eq!(text, json);
        assert_eq!(text.parse::<ChangedRows>().unwrap(), known);
        let quiet = r#"{"from":8,"to":10,"snapshot":10}"#;
        assert_eq!(quiet.parse::<ChangedRows>().unwrap().to_string(), quiet);
        assert!("8-10".parse::<ChangedRows>().unwrap_err().to_string().contains(property::CHANGED_ROWS));
    }
}
