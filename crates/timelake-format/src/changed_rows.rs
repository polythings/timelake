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
    /// They are all there, perhaps in other files, or retention dropped partitions. A rollup keeps the buckets of
    /// those.
    Kept,
    /// Some were deleted or overwritten, or it can't be told.
    Changed,
    /// It removed files, and nothing tells whether that was the retention of Timelake 0.7.0 or older, or another
    /// program.
    Removed,
}

impl OldRows {
    /// Judges a snapshot by its `operation`, its `summary`, and that of its `parent`, if it's still there.
    ///
    /// Only retention commits a `delete` in Timelake. A release after 0.7.0 leaves an entry of its own in each
    /// snapshot. 0.7.0 does if the snapshot before has a last-value index, which it keeps, and no other program does.
    /// There is often none: a commit of another program loses it, as does a compaction by the shared writer of 0.7.0,
    /// and later appends don't make a new one.
    pub fn after<S: BuildHasher, T: BuildHasher>(
        operation: &str,
        summary: &HashMap<String, String, S>,
        parent: Option<&HashMap<String, String, T>>,
    ) -> Self {
        match operation {
            "append" | "replace" => Self::Kept,
            "delete" if summary.keys().any(|key| key.starts_with(PREFIX)) => Self::Kept,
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

/// The time (µs since the epoch) of the rows that a commit changed, which did `rows`: none if it changed none, `None`
/// if it can't be told. `files` is the time of the rows in each file it added or removed (`None` if it isn't known),
/// and the file's sequence number. `left` has the start of the partition of each file that the table has afterwards,
/// and its sequence number: of each partition, the lowest is enough.
///
/// If nothing tells who removed files, what was before [`oldest_left`] counts as dropped by retention.
pub fn changed_times(
    rows: OldRows,
    files: impl IntoIterator<Item = (Option<Range<i64>>, i64)>,
    left: impl IntoIterator<Item = (i64, i64)>,
) -> Option<Vec<Range<i64>>> {
    if rows == OldRows::Kept {
        return Some(vec![]);
    }
    let (times, sequences): (Vec<_>, Vec<_>) = files.into_iter().unzip();
    let mut times = times.into_iter().collect::<Option<Vec<_>>>()?;
    if times.is_empty() {
        return None;
    }
    if rows == OldRows::Removed {
        let first = oldest_left(sequences, left).unwrap_or(i64::MAX);
        for t in &mut times {
            t.start = t.start.max(first);
        }
        times.retain(|t| !t.is_empty());
    }
    Some(times)
}

/// Rows that a commit changed. One that changed rows of several times has several of these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Change {
    /// The commit's sequence number.
    commit: i64,
    /// The time of the rows (ms since the epoch); `None` if it isn't known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    time: Option<Range<i64>>,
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
        let (from, before) = match history.last() {
            Some((Commit { sequence, parent: Some(parent), .. }, _)) => (*sequence, (sequence - 1, *parent)),
            _ => (0, (0, 0)),
        };
        Self { from, to: before.0, snapshot: before.1, changes: vec![] }
    }

    /// The snapshots whose [`changed_times`] the record needs before `expired` go: of the `history`, those that changed
    /// rows and that `known` doesn't tell of. The history is newest first, from the current snapshot up to where a
    /// parent is missing.
    pub fn needed<S: BuildHasher>(
        known: Option<&Self>,
        history: &[(Commit, OldRows)],
        expired: &HashSet<i64, S>,
    ) -> Vec<(i64, OldRows)> {
        let before = known.filter(|k| k.reaches(history)).map_or(0, |k| k.to);
        let gone = history.iter().skip_while(|(c, _)| !expired.contains(&c.id));
        let new = gone.filter(|(c, rows)| c.sequence > before && *rows != OldRows::Kept);
        new.map(|(c, rows)| (c.id, *rows)).collect()
    }

    /// The record `known` once the snapshots `expired` are gone, with the `times` of those [`Self::needed`]. What isn't
    /// among them can have changed rows of any time.
    pub fn updated<S: BuildHasher, T: BuildHasher>(
        known: Option<&Self>,
        history: &[(Commit, OldRows)],
        expired: &HashSet<i64, S>,
        times: &HashMap<i64, Vec<Range<i64>>, T>,
    ) -> Option<Self> {
        let Some((newest, _)) = history.iter().find(|(c, _)| expired.contains(&c.id)) else { return known.cloned() };
        let (oldest, _) = history.last()?;
        let mut next = match known {
            Some(known) if known.reaches(history) => known.clone(),
            // Another program expired snapshots, and nothing tells what they did.
            Some(known) if oldest.parent.is_some() => {
                let mut next = known.clone();
                next.changes.push(Change { commit: oldest.sequence - 1, time: None });
                next
            }
            _ => Self::begin(history),
        };
        let sequences: HashMap<i64, i64> = history.iter().map(|(c, _)| (c.id, c.sequence)).collect();
        for (id, _) in Self::needed(known, history, expired).into_iter().rev() {
            let times = times.get(&id).map_or_else(|| vec![None], |t| whole_millis(t).into_iter().map(Some).collect());
            next.changes.extend(times.into_iter().map(|time| Change { commit: sequences[&id], time }));
        }
        while next.changes.len() > MAX_CHANGES {
            let oldest = next.changes.remove(0);
            let joined = &mut next.changes[0];
            joined.time = oldest.time.zip(joined.time.take()).map(|(a, b)| a.start.min(b.start)..a.end.max(b.end));
        }
        if newest.sequence > next.to {
            (next.to, next.snapshot) = (newest.sequence, newest.id);
        }
        Some(next)
    }

    /// Whether this tells of every commit before the oldest of `history`, back to [`Self::from`]. If not, another
    /// program has expired snapshots and written down nothing.
    fn reaches(&self, history: &[(Commit, OldRows)]) -> bool {
        history.last().is_some_and(|(oldest, _)| oldest.sequence <= self.to || oldest.parent == Some(self.snapshot))
    }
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
    /// The snapshots in the metadata that changed some, newest first.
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
            oldest = Some((commit, rows));
        }
        // The first commit of all, the next one after `id`, or none, is no gap.
        let Some(oldest) = oldest.filter(|(c, _)| c.parent.is_some() && c.parent != id) else { return since };
        match known {
            None => since.unrecorded = true,
            Some(known) if !known.reaches(&[oldest]) => since.expired.push(None),
            Some(known) => {
                let later = known.changes.iter().filter(|c| c.commit > sequence);
                since.expired.extend(later.map(|c| c.time.clone()));
                since.unrecorded = sequence.saturating_add(1) < known.from;
            }
        }
        since
    }

    /// Whether rows are known to have changed.
    pub fn changed(&self) -> bool {
        !self.snapshots.is_empty() || !self.expired.is_empty()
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
        let needed = ChangedRows::needed(known, history, &expired);
        let times: HashMap<_, _> = needed
            .into_iter()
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
            ("delete", &[index], Some(&[index]), OldRows::Kept),
            ("delete", &[by_ids], None, OldRows::Kept),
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
    fn dropped_partitions_are_no_change_if_nothing_tells() {
        let files = [(Some(10..31), 1), (Some(40..45), 3)];
        let of = |rows, left: &[(i64, i64)]| changed_times(rows, files.clone(), left.iter().copied());
        let all = || Some(vec![10..31, 40..45]);
        assert_eq!(of(OldRows::Changed, &[(20, 1)]), all());
        assert_eq!(of(OldRows::Changed, &[]), all());
        assert_eq!(of(OldRows::Kept, &[(20, 1)]), Some(vec![]));
        assert_eq!(of(OldRows::Removed, &[(50, 1), (20, 3)]), Some(vec![20..31, 40..45]));
        assert_eq!(of(OldRows::Removed, &[(40, 2)]), Some(std::iter::once(40..45).collect()));
        assert_eq!(of(OldRows::Removed, &[(45, 1)]), Some(vec![]));
        assert_eq!(of(OldRows::Removed, &[]), Some(vec![]));
        // Late rows, committed during the drop, don't make it a deletion.
        assert_eq!(of(OldRows::Removed, &[(10, 4), (0, 5), (45, 1)]), Some(vec![]));
        assert_eq!(changed_times(OldRows::Changed, [(Some(10..31), 1), (None, 1)], []), None);
        // Nothing says which files it was.
        assert_eq!(changed_times(OldRows::Changed, [], []), None);
        assert_eq!(whole_millis(&[4_000..5_000, 1_500..2_001]), [1..3, 4..5]);
        assert_eq!(whole_millis(&[600..1_001, -1..500, 200..300]), std::iter::once(-1..2).collect::<Vec<_>>());
    }

    #[test]
    fn expiry_writes_down_what_it_takes_away() {
        let all = commits(10, 1, &[3, 6, 9]);
        assert_eq!(expire(None, &all, 0), None);
        let first = expire(None, &all, 4).unwrap();
        assert_eq!((first.from, first.to, first.snapshot), (0, 4, 4));
        assert_eq!(first.changes, [Change { commit: 3, time: Some(day(3)) }]);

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
        assert_eq!(since(6, &left, Some(&known)).expired, [None]);
        assert_eq!(since(3, &left, Some(&known)).expired, [None]);
        // The next record has it as a change of unknown time.
        let next = expire(Some(&known), &left, 9).unwrap();
        assert_eq!((next.from, next.to), (0, 9));
        let now = commits(12, 10, &[]);
        assert_eq!(since(7, &now, Some(&next)), Since::default());
        assert_eq!(since(6, &now, Some(&next)).expired, [None]);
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

    /// Numbers that aren't in the history, of branches and after a rollback, are no gap.
    #[test]
    fn numbers_can_be_missing() {
        let k = OldRows::Kept;
        let list = history(&[(9, 5, k), (5, 3, k), (3, 2, k), (2, 1, k), (1, 0, k)]);
        let known = expire(None, &list, 5).unwrap();
        assert_eq!((known.to, known.snapshot), (5, 5));
        assert_eq!(since(4, &history(&[(9, 5, k)]), Some(&known)), Since::default());
        assert_eq!(since(4, &history(&[(9, 6, k)]), Some(&known)).expired, [None]);
        // Back to 3, which a tag kept.
        let tagged = history(&[(10, 3, k), (3, 2, k)]);
        assert_eq!(since(1, &tagged, Some(&known)), Since::default());
        assert_eq!(expire(Some(&known), &tagged, 3), Some(known));
    }

    #[test]
    fn the_oldest_changes_become_one() {
        let all: Vec<i64> = (1..=20).collect();
        let known = expire(None, &commits(21, 1, &all), 20).unwrap();
        assert_eq!(known.changes.len(), MAX_CHANGES);
        assert_eq!(known.changes[0], Change { commit: 5, time: Some(DAY..6 * DAY) });
        let now = commits(21, 21, &[]);
        assert_eq!(since(2, &now, Some(&known)).expired[0], Some(DAY..6 * DAY));
        assert_eq!(since(5, &now, Some(&known)).expired[0], Some(day(6)));
        // One of an unknown time makes the time of both unknown.
        let mut some = known.clone();
        some.changes[0].time = None;
        let next = expire(Some(&some), &commits(22, 21, &[21]), 21).unwrap();
        assert_eq!((next.changes.len(), &next.changes[0].time), (MAX_CHANGES, &None));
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
