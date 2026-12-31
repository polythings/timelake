//! Which snapshots rollbacks took out of a table's history ([`property::ROLLED_BACK`]).
//!
//! A rollup reflects a snapshot of its raw table (spec 27). Whether that one is still in the history shows by going
//! back from the current snapshot, parent by parent, until expiry removes one on the way. So both a rollback and expiry
//! write down what the metadata shows at that time.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::ops::RangeInclusive;
use std::str::FromStr;

use crate::property;
use crate::{FormatError, Result};

/// A snapshot in a table's metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Commit {
    /// Its id.
    pub id: i64,
    /// The snapshot it was committed on.
    pub parent: Option<i64>,
    /// Its sequence number. A later commit has a higher one, whatever it was committed on.
    pub sequence: i64,
}

impl Commit {
    /// Whether it is the first commit of its table. That it has no parent doesn't say so: PyIceberg takes the name of
    /// the parent away once that has expired.
    pub fn is_first(&self) -> bool {
        self.parent.is_none() && self.sequence == 1
    }
}

/// The sequence numbers that rollbacks took out of a table's history, as ranges: `9-10,15-20`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RolledBack(Vec<RangeInclusive<i64>>);

impl RolledBack {
    /// Whether the snapshot with this number was taken out.
    pub fn contains(&self, sequence: i64) -> bool {
        self.0.iter().any(|r| r.contains(&sequence))
    }

    /// Whether one of the snapshots with these numbers was taken out.
    pub fn any_of(&self, sequences: &RangeInclusive<i64>) -> bool {
        !sequences.is_empty() && self.0.iter().any(|r| r.start() <= sequences.end() && sequences.start() <= r.end())
    }

    /// Whether the snapshot with the number `sequence` is in the history of a table, or was until it expired. `history`
    /// is the current snapshot and its ancestors, newest first, as far as the table still has them.
    pub fn keeps(&self, history: impl IntoIterator<Item = Commit>, sequence: i64) -> bool {
        let mut had_more = false;
        for commit in history {
            if commit.sequence <= sequence {
                return commit.sequence == sequence;
            }
            had_more = commit.parent.is_some();
        }
        // Nothing was before the first snapshot. Below one whose parent has expired, only the record tells.
        had_more && !self.contains(sequence)
    }

    /// This record with what a table's metadata shows, where `current` is the current snapshot from now on, and the
    /// snapshots `once_current` were at some time. Numbers up to `last` are in use.
    ///
    /// The numbers between a snapshot of the history and its parent belong to snapshots that aren't in it. They count
    /// as taken out if one of them was the current one: other programs also commit to branches. What is in the history
    /// (again) isn't taken out.
    #[must_use]
    pub fn updated<S: BuildHasher>(
        &self,
        commits: &[Commit],
        current: Option<i64>,
        once_current: &HashSet<i64, S>,
        last: i64,
    ) -> Self {
        let by_id: HashMap<i64, &Commit> = commits.iter().map(|c| (c.id, c)).collect();
        let were_current: Vec<i64> =
            commits.iter().filter(|c| once_current.contains(&c.id)).map(|c| c.sequence).collect();
        let (mut ranges, mut history) = (self.0.clone(), vec![]);
        let (mut next, mut above) = (current, last.saturating_add(1));
        while let Some(commit) = next.and_then(|id| by_id.get(&id)).filter(|c| c.sequence < above) {
            let between = commit.sequence + 1..=above - 1;
            if !between.is_empty() && were_current.iter().any(|s| between.contains(s)) {
                ranges.push(between);
            }
            history.push(commit.sequence);
            (next, above) = (commit.parent, commit.sequence);
        }
        // Below a snapshot whose parent has expired, this can't be told, also if it names none ([`Commit::is_first`]).
        // But if all snapshots since an earlier current one are still there, none was its parent: the history began
        // again, and nothing before is in it. A table without a snapshot has no history.
        let is_there = |sequence: &i64| commits.iter().any(|c| c.sequence == *sequence);
        let begins_again = next.is_none() && (0..above).rev().take_while(is_there).any(|s| were_current.contains(&s));
        if begins_again || current.is_none() && !were_current.is_empty() {
            ranges.push(0..=above - 1);
        }
        Self(without(merged(ranges), &history))
    }
}

/// `ranges` in order, with those that overlap or follow each other as one.
fn merged(mut ranges: Vec<RangeInclusive<i64>>) -> Vec<RangeInclusive<i64>> {
    ranges.sort_unstable_by_key(|r| *r.start());
    let mut out: Vec<RangeInclusive<i64>> = vec![];
    for r in ranges {
        match out.last_mut() {
            Some(last) if *r.start() <= last.end().saturating_add(1) => {
                *last = *last.start()..=*last.end().max(r.end());
            }
            _ => out.push(r),
        }
    }
    out
}

/// `ranges` without the `numbers`.
fn without(mut ranges: Vec<RangeInclusive<i64>>, numbers: &[i64]) -> Vec<RangeInclusive<i64>> {
    for &n in numbers {
        if let Some(i) = ranges.iter().position(|r| r.contains(&n)) {
            let parts = [*ranges[i].start()..=n - 1, n + 1..=*ranges[i].end()];
            ranges.splice(i..=i, parts.into_iter().filter(|r| !r.is_empty()));
        }
    }
    ranges
}

impl fmt::Display for RolledBack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, r) in self.0.iter().enumerate() {
            write!(f, "{}{}-{}", if i == 0 { "" } else { "," }, r.start(), r.end())?;
        }
        Ok(())
    }
}

impl FromStr for RolledBack {
    type Err = FormatError;

    fn from_str(s: &str) -> Result<Self> {
        let range = |r: &str| {
            let (start, end) = r.trim().split_once('-')?;
            let (start, end) = (start.parse::<i64>().ok()?, end.parse::<i64>().ok()?);
            (start <= end).then_some(start..=end)
        };
        let ranges = s.split(',').map(range).collect::<Option<_>>().map(merged).map(Self);
        ranges.ok_or_else(|| {
            FormatError::new(format!(
                "{} must be ranges of sequence numbers such as 9-10, got {s:?}",
                property::ROLLED_BACK
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The snapshots `(number, number of the parent)`, with the numbers as ids.
    fn commits(list: &[(i64, i64)]) -> Vec<Commit> {
        list.iter().map(|&(n, parent)| Commit { id: n, parent: (parent > 0).then_some(parent), sequence: n }).collect()
    }

    /// `known` after a look at `list`, of which `current` is the current one and those in `log` were.
    fn updated(known: &str, list: &[(i64, i64)], current: i64, log: &[i64]) -> String {
        let known = if known.is_empty() { RolledBack::default() } else { known.parse().unwrap() };
        let last = list.iter().map(|c| c.0).max().unwrap();
        known.updated(&commits(list), Some(current), &log.iter().copied().collect::<HashSet<_>>(), last).to_string()
    }

    const TEN: [(i64, i64); 5] = [(6, 5), (7, 6), (8, 7), (9, 8), (10, 9)];

    #[test]
    fn a_rollback_takes_out_what_came_after() {
        let log = [6, 7, 8, 9, 10];
        assert_eq!(updated("", &TEN, 10, &log), "");
        assert_eq!(updated("", &TEN, 8, &log), "9-10");
        assert_eq!(updated("2-3", &TEN, 8, &log), "2-3,9-10");
        // Rolled forward again: 9 and 10 are back.
        assert_eq!(updated("2-3,9-10", &TEN, 10, &log), "2-3");
        assert_eq!(updated("9-10", &TEN, 9, &log), "10-10");
        // Two commits after the rollback, then back to 9: those two are out, and 10 stays out.
        let more = [&TEN[..], &[(11, 8), (12, 11)]].concat();
        assert_eq!(updated("9-10", &more, 9, &[6, 7, 8, 9, 10, 8, 11, 12]), "10-12");
    }

    #[test]
    fn no_number_is_none_of_those_taken_out() {
        let out: RolledBack = "1-10".parse().unwrap();
        assert!(out.any_of(&(7..=7)) && out.any_of(&(10..=12)) && !out.any_of(&(11..=12)));
        // Nothing came since.
        #[expect(clippy::reversed_empty_ranges, reason = "the empty range is what is tested")]
        let none = 8..=7;
        assert!(!out.any_of(&none));
    }

    #[test]
    fn what_another_program_rolled_back_shows_as_a_gap() {
        let after = [&TEN[..], &[(11, 8), (12, 11)]].concat();
        assert_eq!(updated("", &after, 12, &[6, 7, 8, 9, 10, 8, 11, 12]), "9-10");
        // To a snapshot that a tag kept, while 4 to 8 had expired: they are out too.
        let tagged = [(3, 2), (9, 8), (10, 9), (11, 3)];
        assert_eq!(updated("", &tagged, 11, &[9, 10, 3, 11]), "4-10");
        // Another program replaced all rows: 3 has no parent, and 2, the current one until then, is still there.
        assert_eq!(updated("", &[(1, 0), (2, 1), (3, 0), (4, 3)], 4, &[1, 2, 3, 4]), "0-2");
        // 3 is of a branch.
        assert_eq!(updated("", &[(2, 1), (3, 2), (4, 0)], 4, &[1, 2, 4]), "0-3");
        // With 3 gone, it can have been the parent of 4, whose name an expiry took away.
        assert_eq!(updated("", &[(1, 0), (2, 1), (4, 0)], 4, &[1, 2, 3, 4]), "");
    }

    #[test]
    fn a_snapshot_stays_in_the_history_when_it_expires() {
        let keeps = |known: &str, list: &[(i64, i64)], n| {
            let known = if known.is_empty() { RolledBack::default() } else { known.parse().unwrap() };
            known.keeps(commits(list), n)
        };
        let expired = [(10, 9), (8, 7), (7, 6)];
        for (n, expected) in [(11, false), (10, true), (9, false), (8, true), (6, true), (1, true)] {
            assert_eq!(keeps("", &expired, n), expected, "{n}");
        }
        assert!(!keeps("5-6", &expired, 6) && keeps("5-6", &expired, 4));
        assert!(!keeps("", &[(10, 9), (7, 0)], 6), "7 is the first one");
        assert!(!keeps("", &[], 6));
    }

    #[test]
    fn commits_to_branches_were_never_current() {
        // 9 and 11 are of a branch.
        let list = [(7, 6), (8, 7), (9, 8), (10, 8), (11, 9), (12, 10), (13, 11)];
        assert_eq!(updated("", &list, 12, &[7, 8, 10, 12]), "");
        // A branch that became the table: 10 and 12 are out.
        assert_eq!(updated("", &list, 13, &[7, 8, 10, 12]), "10-10,12-12");
    }

    #[test]
    fn what_expired_before_cannot_be_told() {
        // The parent of 11 has expired: 9 and 10 may have been its ancestors.
        assert_eq!(updated("", &[(9, 8), (10, 9), (11, 7), (12, 11)], 12, &[9, 10, 11, 12]), "");
        assert_eq!(updated("9-10", &[(11, 8), (12, 11)], 12, &[11, 12]), "9-10");
    }

    #[test]
    fn the_record_is_read_as_written() {
        let read = |s: &str| s.parse::<RolledBack>().map(|r| r.to_string());
        assert_eq!(read("9-10,15-20").unwrap(), "9-10,15-20");
        assert_eq!(read("15-20, 9-10,11-12,18-25").unwrap(), "9-12,15-25");
        let ranges: RolledBack = "9-10,15-20".parse().unwrap();
        assert_eq!(
            [8, 9, 10, 11, 15, 20, 21].map(|n| ranges.contains(n)),
            [false, true, true, false, true, true, false]
        );
        for bad in ["", "9", "10-9", "9-", "-9-10", "a-b", "9-10,"] {
            assert!(read(bad).unwrap_err().to_string().contains("ranges of sequence numbers"), "{bad}");
        }
    }
}
