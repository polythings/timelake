//! Which append does the maintenance that is due (spec 20, #443).
//!
//! Every process sees the same files and snapshots. If each append did what it finds due, all writers would merge the
//! same files at the same time, and one of the merges could be committed. So one append does it, and all writers agree
//! on which one, from what the table's metadata says:
//!
//! - One commit made it due: the append with the last file that a merge needs, the merge that wrote that file, or the
//!   first commit after a time had passed. That append does it, or else the first append after that commit.
//! - While it's still due, because that append failed or its process ended, another append takes over: the first one
//!   after [`TAKE_OVER_MS`], and the 17th ([`TAKE_OVER_AFTER`]) and the 33rd. From the 49th on ([`EVERY_FROM`]), each
//!   one does it.
//! - Only appends that do maintenance count. They say so in their snapshot's summary ([`Maintains`]).
//!
//! The answer is a function of that commit and the append's own. So it's the same whenever it is worked out, also on a
//! later version of the table. In some rare cases, two appends come to do the same; the code says why. It is never none.

use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;

use super::{EXPIRE_BATCH, PlanFile, retention_plan};
use crate::{Contract, summary};

/// After how many appends that do maintenance another one takes over. With the default `compact-min-files`, as many
/// small files have gathered by then as one merge takes ([`super::MAX_MERGE_INPUTS`]).
const TAKE_OVER_AFTER: usize = 16;

/// After how many of them each one does what is still due.
const EVERY_FROM: usize = 3 * TAKE_OVER_AFTER;

/// After how long the next append takes over: a table can get one an hour.
const TAKE_OVER_MS: i64 = 10 * 60 * 1000;

/// What an append does of the maintenance that is due, as its snapshot's summary says ([`summary::MAINTAINS`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Maintains {
    /// Everything.
    All,
    /// Everything but refreshing rollups, which only the engine does.
    Files,
}

impl Maintains {
    /// The value in the summary.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Files => "files",
        }
    }

    fn of<S: BuildHasher>(summary: &HashMap<String, String, S>) -> Option<Self> {
        let value = summary.get(summary::MAINTAINS)?;
        [Self::All, Self::Files].into_iter().find(|m| m.as_str() == value)
    }
}

/// Appends that were committed: what maintenance after them has to know.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Appended(Vec<Append>);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Append {
    /// The sequence number of its commit.
    sequence_number: i64,
    /// The time partitions that it wrote to.
    partitions: HashSet<Option<i32>>,
}

impl Appended {
    /// One append, with the sequence number of its commit and the time partitions that it wrote to.
    pub fn new(sequence_number: i64, partitions: HashSet<Option<i32>>) -> Self {
        Self(vec![Append { sequence_number, partitions }])
    }

    /// Adds the appends of `other`, so that one run does the maintenance after all of them.
    pub fn join(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    /// Whether there is no append.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The partitions that they wrote to.
    pub(super) fn partitions(&self) -> HashSet<Option<i32>> {
        self.0.iter().flat_map(|append| append.partitions.iter().copied()).collect()
    }
}

/// A commit whose snapshot the table still lists.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PastCommit {
    /// Its sequence number.
    pub sequence_number: i64,
    /// When it was made (ms since the epoch).
    pub timestamp_ms: i64,
    /// What it does of the maintenance, if it is an append that does any.
    pub maintains: Option<Maintains>,
    /// Whether it is a merge that stopped at its limit and left more to do.
    pub left_more: bool,
}

impl PastCommit {
    /// The commit whose snapshot has this `summary`.
    pub fn new<S: BuildHasher>(sequence_number: i64, timestamp_ms: i64, summary: &HashMap<String, String, S>) -> Self {
        let left_more = summary.contains_key(summary::MORE_TO_COMPACT);
        Self { sequence_number, timestamp_ms, maintains: Maintains::of(summary), left_more }
    }
}

/// Since when something is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Since {
    /// Since the commit with this sequence number.
    Commit(i64),
    /// Since before the oldest snapshot that the table lists.
    Unknown,
}

/// Whose turn it is to do something.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    /// Another append's.
    Other,
    /// Every append's.
    Every,
    /// This append's.
    Own,
}

/// Tells what of the maintenance that is due some appends do.
#[derive(Clone, Debug)]
pub struct Turns {
    /// The commits of the version that the maintenance starts from, oldest first.
    commits: Vec<PastCommit>,
    appended: Appended,
}

impl Turns {
    /// For the appends in `appended`, in a table with these `commits`, theirs among them.
    pub fn new(commits: impl IntoIterator<Item = PastCommit>, appended: Appended) -> Self {
        let mut commits: Vec<_> = commits.into_iter().collect();
        commits.sort_unstable_by_key(|c| c.sequence_number);
        Self { commits, appended }
    }

    /// Whether to drop `expired`, files that are past the retention now.
    pub fn retention(&self, contract: &Contract, expired: &[PlanFile<'_>]) -> bool {
        let dropped_at = |file: &PlanFile<'_>, ms: i64| {
            let plan = retention_plan(contract, ms.saturating_mul(1000), None, std::slice::from_ref(file));
            plan.is_some_and(|plan| !plan.files.is_empty())
        };
        expired.iter().any(|file| {
            let since = self.passed(|ms| dropped_at(file, ms), file.added_by);
            since.is_some_and(|since| self.any(since, |_| true))
        })
    }

    /// Whether to refresh a rollup that has the rows up to the commit `reflects`, and is due at `due_ms` (ms since the
    /// epoch).
    pub fn refresh(&self, due_ms: i64, reflects: Option<i64>) -> bool {
        let Some(new) = self.commits.iter().find(|c| reflects.is_none_or(|r| c.sequence_number > r)) else {
            return false;
        };
        let since = self.passed(|ms| ms >= due_ms, new.sequence_number);
        since.is_some_and(|since| self.any(since, |maintains| maintains == Maintains::All))
    }

    /// Whether to expire snapshots.
    pub(super) fn expiry(&self, contract: &Contract) -> bool {
        let due = |commits: &[PastCommit]| {
            let newest = commits.last().map_or(i64::MIN, |c| c.timestamp_ms);
            expiry_is_due(contract, commits.iter().map(|c| c.timestamp_ms), newest)
        };
        let since = (0..self.commits.len()).find(|&i| due(&self.commits[..=i]));
        since.is_some_and(|i| self.any(Since::Commit(self.commits[i].sequence_number), |_| true))
    }

    /// Whether to merge files of a partition, the last of which the commit `ready` added. If the partition is cold, `hot`
    /// has the files with rows late enough to make it so. `written` says whether the appends wrote to the partition.
    pub(super) fn merge(&self, ready: i64, hot: Option<&[&PlanFile<'_>]>, written: bool) -> bool {
        self.appended.0.iter().any(|append| {
            let own = append.sequence_number;
            let left = self.commits.iter().rev().find(|c| c.left_more && c.sequence_number <= own);
            let since = ready.max(left.map_or(i64::MIN, |c| c.sequence_number));
            let since = since.max(hot.map_or(i64::MIN, |hot| moved_on(hot, own)));
            match self.turn(Since::Commit(since), own, |_| true) {
                Turn::Other => false,
                Turn::Own => true,
                Turn::Every => written || hot.is_some(),
            }
        })
    }

    /// The oldest commit whose partitions an append looks at besides its own: what one made due before that is done by
    /// those that write there.
    pub(super) fn recent(&self) -> Option<i64> {
        let maintain = self.commits.iter().rev().filter(|c| c.maintains.is_some());
        maintain.take(EVERY_FROM).last().map(|c| c.sequence_number)
    }

    /// Since when something is due that became so at a time, as `passed` says for the times of commits (ms since the
    /// epoch), and with the commit `after`. `None` if no commit is from after that time: the next append does it.
    fn passed(&self, passed: impl Fn(i64) -> bool, after: i64) -> Option<Since> {
        let first = self.commits.iter().position(|c| passed(c.timestamp_ms))?;
        let commit = self.commits[first].sequence_number;
        Some(if first == 0 && after <= commit { Since::Unknown } else { Since::Commit(commit.max(after)) })
    }

    /// Whether it is the turn of one of the appends to do what is due `since` then.
    fn any(&self, since: Since, counts: impl Fn(Maintains) -> bool) -> bool {
        self.appended.0.iter().any(|append| self.turn(since, append.sequence_number, &counts) != Turn::Other)
    }

    /// Whose turn it is with the append `own` to do what is due `since` then, among those of which `counts` says that
    /// they do such maintenance.
    fn turn(&self, since: Since, own: i64, counts: impl Fn(Maintains) -> bool) -> Turn {
        let since = match since {
            Since::Commit(since) if since > own => return Turn::Other,
            Since::Commit(since) if self.commits.first().is_some_and(|c| c.sequence_number <= since) => since,
            // Nothing tells how many appends there were since. More than one can do it now, but one does.
            Since::Commit(_) | Since::Unknown => return Turn::Every,
        };
        let index = |sequence_number| self.commits.partition_point(|c| c.sequence_number < sequence_number);
        let (first, own) = (index(since), index(own));
        let time = |i: usize| self.commits.get(i).map_or(0, |c| c.timestamp_ms);
        // How many times `TAKE_OVER_MS` had passed at that commit.
        let waited = |i: usize| time(i).saturating_sub(time(first)).div_euclid(TAKE_OVER_MS);
        let earlier: Vec<_> = (first..own).filter(|&i| self.commits[i].maintains.is_some_and(&counts)).collect();
        match (earlier.len(), earlier.last()) {
            (EVERY_FROM.., _) => Turn::Every,
            (n, _) if n.is_multiple_of(TAKE_OVER_AFTER) => Turn::Own,
            (_, Some(&last)) if waited(own) > waited(last) => Turn::Own,
            _ => Turn::Other,
        }
    }
}

/// The commit with which data moved on from a partition, as the append `own` sees it: that of the oldest of the `hot`
/// files. A merged file can have rows of earlier commits than its number says. So if there are only files after `own`,
/// one of them merged, it could be `own`. Then it is: others can take themselves for it too, but better two than none.
fn moved_on(hot: &[&PlanFile<'_>], own: i64) -> i64 {
    let oldest = hot.iter().map(|f| f.sequence_number).min().unwrap_or(i64::MAX);
    let merged = hot.iter().any(|f| f.added_by != f.sequence_number);
    if merged { oldest.min(own) } else { oldest }
}

/// Whether to expire snapshots that were made at `times` (ms since the epoch), at `now_ms`: a batch at a time.
pub(super) fn expiry_is_due(contract: &Contract, times: impl IntoIterator<Item = i64>, now_ms: i64) -> bool {
    let (n, oldest) = times.into_iter().fold((0, i64::MAX), |(n, oldest), t| (n + 1, oldest.min(t)));
    let c = contract;
    n >= c.max_snapshots.saturating_add(EXPIRE_BATCH)
        || (n >= c.min_snapshots.saturating_add(EXPIRE_BATCH) && oldest < c.snapshot_cutoff_ms(now_ms))
}
