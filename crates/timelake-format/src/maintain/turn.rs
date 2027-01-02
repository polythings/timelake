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
//! later version of the table. In rare cases, two appends come to do the same; the code says why. It is never none.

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

    /// What the summary of an append with rows up to `newest_time` (µs since the epoch) says for the other writers. That
    /// time isn't cut off at the clock's: a commit of 10:00 with a row of 12:00 would say 10:00, and once the row's file
    /// is merged, nothing would say from which commit on the table has rows of after 11:00. `Turns::cold_since` looks
    /// at the times of the commits as well.
    pub fn summary(self, newest_time: Option<i64>) -> impl Iterator<Item = (String, String)> {
        let time = newest_time.map(|time| (summary::NEWEST_TIME.into(), time.to_string()));
        [(summary::MAINTAINS.into(), self.as_str().into())].into_iter().chain(time)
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
    /// The newest time in its rows (µs since the epoch), if it is an append that says so.
    pub newest_time: Option<i64>,
    /// Whether it is a merge that stopped at its limit and left more to do.
    pub left_more: bool,
}

impl PastCommit {
    /// The commit whose snapshot has this `summary`.
    pub fn new<S: BuildHasher>(sequence_number: i64, timestamp_ms: i64, summary: &HashMap<String, String, S>) -> Self {
        Self {
            sequence_number,
            timestamp_ms,
            maintains: Maintains::of(summary),
            newest_time: summary.get(summary::NEWEST_TIME).and_then(|time| time.parse().ok()),
            left_more: summary.contains_key(summary::MORE_TO_COMPACT),
        }
    }
}

/// Since when something is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Since {
    /// Since the commit with this sequence number.
    Commit(i64),
    /// Since before the oldest of [`Turns::commits`].
    Unknown,
}

/// Since when a partition is cold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ColdSince {
    /// The commit that made it so, as far as the listed ones tell. `i64::MIN` if they don't.
    commit: i64,
    /// Whether that is sure enough to count from, also if commits to the partition have expired.
    known: bool,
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
    /// The commits of the version that the maintenance starts from, oldest first: the newest one, and those before it as
    /// far as each has the sequence number before the next one's. So if one of them is older than some commit, that one is
    /// here as well.
    commits: Vec<PastCommit>,
    /// When the others were made, oldest first (ms since the epoch). A branch or a tag keeps its snapshot, however long
    /// ago the ones after it expired.
    apart: Vec<i64>,
    appended: Appended,
}

impl Turns {
    /// For the appends in `appended`, in a table with these `commits`, theirs among them.
    ///
    /// An expiry leaves a gap in the sequence numbers after a snapshot that a branch or a tag keeps. A commit that skips a
    /// number would make one, too: more than one append would do the same then. Timelake's writers, Iceberg's Java
    /// library, and PyIceberg take the next number.
    pub fn new(commits: impl IntoIterator<Item = PastCommit>, appended: Appended) -> Self {
        let mut commits: Vec<_> = commits.into_iter().collect();
        commits.sort_unstable_by_key(|c| c.sequence_number);
        let gap = commits.windows(2).rposition(|pair| pair[1].sequence_number > pair[0].sequence_number + 1);
        let newest = commits.split_off(gap.map_or(0, |i| i + 1));
        Self { commits: newest, apart: commits.iter().map(|c| c.timestamp_ms).collect(), appended }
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
        // A table's first commit is number 1.
        let new = reflects.map_or(1, |reflects| reflects.saturating_add(1));
        if self.commits.iter().all(|c| c.sequence_number < new) {
            return false;
        }
        let since = self.passed(|ms| ms >= due_ms, new);
        since.is_some_and(|since| self.any(since, |maintains| maintains == Maintains::All))
    }

    /// Whether to expire snapshots.
    pub(super) fn expiry(&self, contract: &Contract) -> bool {
        // All snapshots count, as for the expiry itself. If only those after the last gap did, they might never be enough
        // while another engine takes some out of the middle.
        let made: Vec<_> = self.apart.iter().copied().chain(self.commits.iter().map(|c| c.timestamp_ms)).collect();
        let due = (0..made.len()).find(|&i| expiry_is_due(contract, made[..=i].iter().copied(), made[i]));
        due.is_some_and(|i| {
            let commit = i.checked_sub(self.apart.len()).map(|i| self.commits[i].sequence_number);
            self.any(commit.map_or(Since::Unknown, Since::Commit), |_| true)
        })
    }

    /// Since when a partition is cold. From then on, the table has rows of the time `from` or later (µs since the epoch),
    /// and that time has come. `None` if it came after the last commit: the next append is the first one that can merge
    /// the partition for that. `files` are those of the table.
    ///
    /// The clock tells for sure, as long as a commit from before that time is listed: rows of that time can't have come
    /// earlier, but for some from the future, which don't count before it. If the rows came later than their time, the
    /// first commit with some of them counts if enough appends with earlier rows are listed before it
    /// ([`Turns::knows_before`]).
    pub(super) fn cold_since(&self, files: &[PlanFile<'_>], from: i64) -> Option<ColdSince> {
        let came = match self.passed(|ms| ms.saturating_mul(1000) >= from, i64::MIN)? {
            Since::Commit(commit) => commit,
            Since::Unknown => i64::MIN,
        };
        let moved_on = self.moved_on(files, from);
        Some(ColdSince {
            commit: moved_on.max(came),
            known: came > i64::MIN && came >= moved_on || self.knows_before(moved_on),
        })
    }

    /// The commit with which data moved on from a partition: the first listed one with rows of the time `from` or later,
    /// also if they are from the future. `i64::MIN` if it isn't known.
    ///
    /// Appends that do maintenance say how late their rows are. Of others, the files tell, but only until they are
    /// merged: a merged file has the number of the newest commit in it.
    fn moved_on(&self, files: &[PlanFile<'_>], from: i64) -> i64 {
        let late = |time: Option<i64>| time.is_some_and(|time| time >= from);
        let hot = || files.iter().filter(|f| late(f.newest_time));
        let oldest = hot().map(|f| f.sequence_number).min();
        match self.commits.iter().find(|c| late(c.newest_time)) {
            Some(first) => oldest.unwrap_or(i64::MAX).min(first.sequence_number),
            None if hot().any(|f| f.added_by != f.sequence_number) => i64::MIN,
            None => oldest.unwrap_or(i64::MIN),
        }
    }

    /// Whether to merge files of a partition, the last of which the commit `ready` added. If the partition is cold,
    /// `cold` says since when ([`Turns::cold_since`]). `written` says whether the appends wrote to the
    /// partition.
    ///
    /// Data can have moved on with any commit after `ready`. Once that isn't listed any more, the first listed one with
    /// later rows need not be the first there was, and it can be another one after each expiry. Counted from it, no append
    /// might ever take over. So if it isn't sure enough, each one does it then.
    pub(super) fn merge(&self, ready: i64, cold: Option<ColdSince>, written: bool) -> bool {
        self.appended.0.iter().any(|append| {
            let own = append.sequence_number;
            let left = self.commits.iter().rev().find(|c| c.left_more && c.sequence_number <= own);
            let ready = ready.max(left.map_or(i64::MIN, |c| c.sequence_number));
            let since = match cold {
                Some(cold) if !self.lists(ready) && !cold.known => Since::Unknown,
                Some(cold) => Since::Commit(ready.max(cold.commit)),
                None => Since::Commit(ready),
            };
            match self.turn(since, own, |_| true) {
                Turn::Other => false,
                Turn::Own => true,
                Turn::Every => written || cold.is_some(),
            }
        })
    }

    /// Whether to merge files of a partition because none has come since the commit `last`, for `wait_ms` or for
    /// [`quiet_commits`]. `None` if nothing tells since when that is so: then [`Turns::merge`] says whose turn it is.
    pub(super) fn quiet(&self, contract: &Contract, last: i64, wait_ms: i64) -> Option<bool> {
        let by_number = Some(last.saturating_add(quiet_commits(contract))).filter(|&n| self.lists(n));
        let by_number = by_number.filter(|&n| self.commits.last().is_some_and(|newest| newest.sequence_number >= n));
        let by_time = self.commits.iter().find(|c| c.sequence_number == last).map(|c| {
            let due_ms = c.timestamp_ms.saturating_add(wait_ms);
            self.commits
                .iter()
                .find(|c| c.timestamp_ms >= due_ms && c.sequence_number >= last)
                .map(|c| c.sequence_number)
        });
        match (by_time, by_number) {
            (None, None) if !self.lists(last) => None,
            (by_time, by_number) => {
                let since = by_time.flatten().into_iter().chain(by_number).min();
                Some(since.is_some_and(|since| self.any(Since::Commit(since), |_| true)))
            }
        }
    }

    /// The oldest commit whose partitions an append looks at besides its own: what one made due before that is done by
    /// those that write there.
    pub(super) fn recent(&self) -> Option<i64> {
        let maintain = self.commits.iter().rev().filter(|c| c.maintains.is_some());
        maintain.take(EVERY_FROM).last().map(|c| c.sequence_number)
    }

    /// Since when something is due that became so at a time, as `passed` says for the times of commits (ms since the
    /// epoch), and with the commit `after`, or with an unknown one if the table doesn't list it anymore. `None` if no
    /// commit is from after that time: the next append does it.
    fn passed(&self, passed: impl Fn(i64) -> bool, after: i64) -> Option<Since> {
        let first = self.commits.iter().position(|c| passed(c.timestamp_ms))?;
        let commit = self.commits[first].sequence_number;
        Some(if first == 0 && after < commit { Since::Unknown } else { Since::Commit(commit.max(after)) })
    }

    /// Whether it is the turn of one of the appends to do what is due `since` then.
    fn any(&self, since: Since, counts: impl Fn(Maintains) -> bool) -> bool {
        self.appended.0.iter().any(|append| self.turn(since, append.sequence_number, &counts) != Turn::Other)
    }

    /// Whether the table still lists the commits from this one on.
    fn lists(&self, commit: i64) -> bool {
        self.commits.first().is_some_and(|c| c.sequence_number <= commit)
    }

    /// Whether so many appends with earlier rows are listed before the commit `cold`, the first one with later rows, that
    /// what is due since then finds somebody. If another commit becomes the first one because `cold` has expired, as many
    /// appends are between the two. So the next one to take over after `cold` was among them.
    ///
    /// This decides in the usual case: with the defaults, a partition becomes cold an hour after its last rows, and by
    /// then the snapshot of their commit has expired.
    fn knows_before(&self, cold: i64) -> bool {
        let before = self.commits.iter().take_while(|c| c.sequence_number < cold);
        before.filter(|c| c.maintains.is_some()).count() >= TAKE_OVER_AFTER
    }

    /// Whose turn it is with the append `own` to do what is due `since` then, among those of which `counts` says that
    /// they do such maintenance.
    fn turn(&self, since: Since, own: i64, counts: impl Fn(Maintains) -> bool) -> Turn {
        let since = match since {
            Since::Commit(since) if since > own => return Turn::Other,
            Since::Commit(since) if self.lists(since) => since,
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

/// After how many commits without a file for a cold partition no more are expected there, in a table with so many commits
/// that their snapshots expire sooner than the time to wait has passed. Of those that are kept then, enough are left for
/// another append to take over, if the table keeps that many.
pub(super) fn quiet_commits(contract: &Contract) -> i64 {
    let kept = contract.max_snapshots;
    i64::try_from(kept.saturating_sub(2 * TAKE_OVER_AFTER).max(kept / 2)).unwrap_or(i64::MAX)
}

/// Whether to expire snapshots that were made at `times` (ms since the epoch), at `now_ms`: a batch at a time.
pub(super) fn expiry_is_due(contract: &Contract, times: impl IntoIterator<Item = i64>, now_ms: i64) -> bool {
    let (n, oldest) = times.into_iter().fold((0, i64::MAX), |(n, oldest), t| (n + 1, oldest.min(t)));
    let c = contract;
    n >= c.max_snapshots.saturating_add(EXPIRE_BATCH)
        || (n >= c.min_snapshots.saturating_add(EXPIRE_BATCH) && oldest < c.snapshot_cutoff_ms(now_ms))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::property;

    const MINUTE: i64 = 60_000;

    fn contract(props: &[(&str, &str)]) -> Contract {
        let base = [(property::TIME_COLUMN, "time"), (property::SERIES_KEY, "device"), (property::CHUNK, "day")];
        let props = base.iter().chain(props).map(|(k, v)| ((*k).to_string(), (*v).to_string()));
        Contract::from_properties(&props.collect()).unwrap()
    }

    /// Commits with the sequence numbers 1, 2, …, one each `every_ms`. `kinds` has a letter for each: an append of the
    /// engine (`a`), of the shared writer (`f`), one without maintenance (`-`), or a merge that left more (`m`).
    fn commits(kinds: &str, every_ms: i64) -> Vec<PastCommit> {
        let commit = |(kind, i): (char, i64)| PastCommit {
            sequence_number: i,
            timestamp_ms: i * every_ms,
            maintains: match kind {
                'a' => Some(Maintains::All),
                'f' => Some(Maintains::Files),
                _ => None,
            },
            newest_time: None,
            left_more: kind == 'm',
        };
        kinds.chars().zip(1..).map(commit).collect()
    }

    /// The appends in `commits` that `does` something, each of them asked about the table as it is after all.
    fn who(commits: &[PastCommit], does: impl Fn(&Turns) -> bool) -> Vec<i64> {
        let appends = commits.iter().filter(|c| c.maintains.is_some()).map(|c| c.sequence_number);
        let turns = |own| Turns::new(commits.to_vec(), Appended::new(own, [Some(1)].into()));
        appends.filter(|&own| does(&turns(own))).collect()
    }

    #[test]
    fn the_append_that_made_it_due_merges_and_others_take_over() {
        let files = |ready| move |t: &Turns| t.merge(ready, None, true);
        let all = commits(&"a".repeat(60), 1);
        assert_eq!(who(&all, files(4)), [vec![4, 20, 36], (52..=60).collect()].concat());
        // Only appends that do maintenance count, with either writer.
        let some = commits(&"a-f".repeat(12), 1);
        assert_eq!(who(&some, files(1)), [1, 25]);
        // An append without maintenance, or a merge, made it due: the next append does it.
        assert_eq!(who(&some, files(2)), [3, 27]);
        // It isn't due until the commit that made it so.
        assert_eq!(who(&all, files(61)), [0; 0]);
        // Nothing tells how long it has been due: all do it.
        assert_eq!(who(&all[10..20], files(4)), (11..=20).collect::<Vec<_>>());
    }

    #[test]
    fn a_slow_table_does_not_wait_for_many_appends() {
        let files = |t: &Turns| t.merge(4, None, true);
        assert_eq!(who(&commits(&"a".repeat(9), 60 * MINUTE), files), [4, 5, 6, 7, 8, 9]);
        assert_eq!(who(&commits(&"a".repeat(12), 4 * MINUTE), files), [4, 7, 9, 12]);
        assert_eq!(who(&commits(&"a".repeat(24), MINUTE), files), [4, 14, 20, 24]);
    }

    #[test]
    fn a_merge_that_left_more_makes_the_rest_due() {
        let files = |t: &Turns| t.merge(2, None, true);
        assert_eq!(who(&commits("aaaaaamaaa", 1), files), [2, 8]);
    }

    /// Where others wrote, an append does what is its turn. From the 49th on, each does it only where it wrote itself,
    /// and in cold partitions: nobody writes there.
    #[test]
    fn partitions_of_others_are_left_when_it_is_everyones_turn() {
        let all = commits(&"a".repeat(52), 1);
        assert_eq!(who(&all, |t| t.merge(2, None, false)), [2, 18, 34]);
        let cold = Some(ColdSince { commit: 2, known: false });
        assert_eq!(who(&all, |t| t.merge(1, cold, false)), [2, 18, 34, 50, 51, 52]);
    }

    #[test]
    fn data_moves_on_with_the_first_commit_that_has_later_rows() {
        let says = |commits: &mut Vec<PastCommit>, n: usize, time| commits[n - 1].newest_time = Some(time);
        let hot = |sequence_number, added_by| PlanFile { sequence_number, added_by, newest_time: Some(10), ..file() };
        let moved_on = |commits: &[PastCommit], files: &[PlanFile<'_>]| {
            Turns::new(commits.to_vec(), Appended::default()).moved_on(files, 10)
        };
        let mut all = commits(&"a".repeat(30), 1);
        for n in 1..=30 {
            says(&mut all, n, if n == 5 || n > 7 { 10 } else { 9 });
        }
        // Whatever became of its file since.
        assert_eq!(moved_on(&all, &[hot(5, 5), hot(8, 8)]), 5);
        assert_eq!(moved_on(&all, &[file(), hot(30, 31)]), 5);
        // Of those that the table lists. Whether that tells anything is up to who asks.
        assert_eq!(moved_on(&all[4..], &[hot(30, 31)]), 5);
        assert_eq!(moved_on(&all[5..], &[hot(30, 31)]), 8);
        // A row from far in the future, also if it was removed since.
        let mut ahead = all.clone();
        says(&mut ahead, 2, i64::MAX);
        assert_eq!(moved_on(&ahead, &[hot(5, 5), hot(8, 8)]), 2);
        // Appends that don't say it: of 0.7.0, for example. A merge hides them.
        all[4].newest_time = None;
        assert_eq!(moved_on(&all, &[hot(5, 5), hot(8, 8)]), 5);
        assert_eq!(moved_on(&all, &[hot(7, 9), hot(12, 12)]), 7);
        assert_eq!(moved_on(&all, &[hot(12, 14)]), 8);
        let none = commits(&"a".repeat(30), 1);
        assert_eq!(moved_on(&none, &[hot(5, 5), hot(8, 8)]), 5);
        assert_eq!(moved_on(&none, &[hot(5, 5), hot(8, 9)]), i64::MIN);
    }

    /// A row from the future doesn't make a partition cold before its time has come. Neither does the clock alone.
    #[test]
    fn a_partition_is_cold_once_its_time_has_come() {
        let with_rows = |n: i64, time| PlanFile { sequence_number: n, added_by: n, newest_time: Some(time), ..file() };
        let cold_since = |commits: &[PastCommit], file: PlanFile<'_>| {
            Turns::new(commits.to_vec(), Appended::default()).cold_since(&[file], 12_000)
        };
        let known = |commit| Some(ColdSince { commit, known: true });
        // Commit n is of the millisecond n, with a row of that time.
        let mut all = commits(&"a".repeat(30), 1);
        for commit in &mut all {
            commit.newest_time = Some(commit.timestamp_ms * 1000);
        }
        assert_eq!(cold_since(&all, with_rows(30, 30_000)), known(12));
        // The second one has a row from far in the future. Its snapshot expires later.
        all[1].newest_time = Some(i64::MAX);
        let ahead = with_rows(2, i64::MAX);
        for from in [0, 1, 2, 10] {
            assert_eq!(cold_since(&all[from..], ahead), known(12), "{from}");
        }
        let not_listed = Some(ColdSince { commit: 2, known: false });
        assert_eq!(cold_since(&all[11..], ahead), not_listed, "the time can have come with any since number 2");
        assert_eq!(cold_since(&all[..11], ahead), None, "the time hasn't come");
        // A backfill, by a clock that is far ahead of the rows.
        for commit in &mut all {
            commit.timestamp_ms += 1_000_000;
        }
        all[1].newest_time = Some(2_000);
        assert_eq!(cold_since(&all, with_rows(12, 12_000)), Some(ColdSince { commit: 12, known: false }));
    }

    /// The usual case. The last commit to the partition, number 2, expires before data moves on, with number 60.
    #[test]
    fn a_partition_whose_last_commit_has_expired_becomes_cold() {
        let mut all = commits(&"a".repeat(140), 1);
        for commit in &mut all {
            commit.newest_time = Some(if commit.sequence_number < 60 { 9 } else { 10 });
        }
        let hot = PlanFile { sequence_number: 141, added_by: 142, newest_time: Some(10), ..file() };
        let merges = |t: &Turns| t.merge(2, t.cold_since(std::slice::from_ref(&hot), 10), false);
        for listed in 1..=59 {
            let who = who(&all[listed - 1..], merges);
            if listed <= 44 {
                assert_eq!(who[..5], [60, 76, 92, 108, 109], "from {listed}");
            } else {
                assert_eq!(who.len(), 141 - listed, "from {listed}: not enough to go by");
            }
        }
    }

    /// Whatever the times of the rows, and however many snapshots are kept: of 48 appends to a table with a cold
    /// partition, one merges it. Each append asks right after its commit, with the snapshots of then.
    #[test]
    fn a_cold_partition_is_always_merged() {
        let mut state = 1_u64;
        let mut random = |n: u64| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % n
        };
        let (mut most, mut every) = (0, 0);
        for history in 0..600 {
            let mut all = commits(&"a".repeat(300), 1);
            // From one append in 40 to all of them have later rows, and some don't maintain. After a while, other shares.
            let shares = [1 + random(40), 1 + random(40), 1 + random(40)];
            // The time that has to come, with one of the commits, and that rows have to be from.
            let time = if random(2) == 0 { 10 } else { 10 + 1000 * i64::try_from(random(200)).unwrap() };
            let mut late = vec![false; all.len()];
            for (i, commit) in all.iter_mut().enumerate().skip(1) {
                late[i] = random(40) < shares[i / 100];
                // One without maintenance doesn't say how late its rows are.
                commit.maintains = commit.maintains.filter(|_| random(8) > 0);
                commit.newest_time = commit.maintains.map(|_| if late[i] { time } else { time - 1 });
            }
            let (max, batch) = (1 + random(100), 1 + random(20));
            // In some, a tag keeps an old one: the last one with rows of the cold partition, or any.
            let tag = [None, Some(0), usize::try_from(random(150)).ok()][usize::try_from(random(3)).unwrap()];
            let (mut from, mut since) = (0, None);
            for n in 1..=all.len() {
                // An expiry leaves `max`, once there are `batch` more.
                if (n - from) as u64 >= max + batch {
                    from = n - usize::try_from(max).unwrap();
                }
                let append = all[n - 1];
                let hot = PlanFile { sequence_number: append.sequence_number, added_by: 999, ..file() };
                let hot = PlanFile { newest_time: Some(time), ..hot };
                let cold = late[..n].contains(&true) && append.timestamp_ms * 1000 >= time;
                if !cold || append.maintains.is_none() {
                    continue;
                }
                let since = since.get_or_insert(0);
                *since += 1;
                let tagged = tag.filter(|tag| *tag < from).map(|tag| all[tag]);
                let listed = tagged.into_iter().chain(all[from..n].iter().copied());
                let turns = Turns::new(listed, Appended::new(append.sequence_number, [Some(1)].into()));
                if turns.merge(1, turns.cold_since(&[hot], time), false) {
                    (most, every) = (most.max(*since), every + 1);
                    *since = 0;
                }
                assert!(*since < 48, "history {history}, append {n}, {max} snapshots");
            }
        }
        assert!(most > 1 && every > 600, "{most} appends, {every} merges");
    }

    /// A branch or a tag keeps its snapshot listed when the ones after it have expired. The first one after that gap is
    /// another one after each expiry. Whatever is due, one of 48 appends does it all the same.
    #[test]
    fn a_tag_on_an_old_commit_keeps_nobody_from_taking_over() {
        // Everything is due with commit 40. Day 1 ended an hour before.
        let due_ms = 49 * 60 * MINUTE;
        let retention = contract(&[(property::RETENTION, "1h")]);
        let no_tags: &[usize] = &[];
        // Of the last three, half of the commits or more are no appends with maintenance.
        for (kinds, tags) in [("a", no_tags), ("a", &[1]), ("a-", no_tags), ("a-", &[1]), ("a--", &[1, 20, 45])] {
            let mut all = commits(&kinds.repeat(300), 1);
            for commit in &mut all {
                commit.timestamp_ms += due_ms - 40;
                commit.newest_time = commit.maintains.map(|_| if commit.sequence_number < 40 { 9 } else { 10 });
            }
            for (max, batch) in [1, 2, 5, 10, 16, 30].into_iter().flat_map(|max| [(max, 1), (max, 5), (max, 20)]) {
                let (mut from, mut left) = (0, [0; 4]);
                for n in 40..=300 {
                    // An expiry leaves `max`, once there are `batch` more, and the tagged ones.
                    if n - from >= max + batch {
                        from = n - max;
                    }
                    if all[n - 1].maintains.is_none() {
                        continue;
                    }
                    let tagged = tags.iter().filter(|&&tag| tag <= from).map(|tag| all[tag - 1]);
                    let own = all[n - 1].sequence_number;
                    let listed = tagged.chain(all[from..n].iter().copied());
                    let turns = Turns::new(listed, Appended::new(own, [Some(1)].into()));
                    let newest = PlanFile { sequence_number: own, added_by: 999, newest_time: Some(10), ..file() };
                    let done = [
                        ("hot", turns.merge(40, None, true)),
                        ("cold", turns.merge(2, turns.cold_since(&[newest], 10), false)),
                        ("retention", turns.retention(&retention, &[PlanFile { added_by: 2, ..file() }])),
                        ("refresh", turns.refresh(due_ms, Some(10))),
                    ];
                    for (left, (what, done)) in left.iter_mut().zip(done) {
                        *left = if done { 0 } else { *left + 1 };
                        assert!(*left < 48, "{what}: {kinds}, tags {tags:?}, {max} snapshots and {batch}, commit {n}");
                    }
                }
            }
        }
    }

    /// Whatever the list begins with: a merge, an append with later rows, or one with older rows, by a process that is
    /// behind. The first listed commit with later rows is another one each time, and says nothing.
    #[test]
    fn everyone_merges_a_cold_partition_if_later_and_earlier_rows_alternate() {
        for between in ["-", "a"] {
            // The second commit adds the last file. Data moves on with the third.
            let mut all = commits(&format!("aaa{}", format!("{between}a").repeat(20)), 1);
            for commit in all.iter_mut().filter(|c| c.maintains.is_some()) {
                let late = commit.sequence_number % 2 == 1 && commit.sequence_number > 1;
                commit.newest_time = Some(if late { 10 } else { 9 });
            }
            let hot = PlanFile { sequence_number: 43, added_by: 44, newest_time: Some(10), ..file() };
            let merges = |t: &Turns| t.merge(2, t.cold_since(std::slice::from_ref(&hot), 10), false);
            let expected = if between == "-" { [3, 35] } else { [3, 19] };
            for listed in 1..=30 {
                let all = &all[listed - 1..];
                let who = who(all, merges);
                if listed <= 2 {
                    assert_eq!(who[..2], expected, "{between}, from {listed}");
                } else {
                    let appends = all.iter().filter(|c| c.maintains.is_some()).count();
                    assert_eq!(who.len(), appends, "{between}, from {listed}");
                }
            }
        }
    }

    #[test]
    fn a_summary_says_what_the_append_does() {
        let commit =
            |maintains: Maintains, time| PastCommit::new(1, 2, &maintains.summary(time).collect::<HashMap<_, _>>());
        let of = |maintains, newest_time| PastCommit {
            sequence_number: 1,
            timestamp_ms: 2,
            maintains: Some(maintains),
            newest_time,
            left_more: false,
        };
        assert_eq!(commit(Maintains::All, Some(-5)), of(Maintains::All, Some(-5)));
        assert_eq!(commit(Maintains::Files, None), of(Maintains::Files, None));
    }

    fn file() -> PlanFile<'static> {
        PlanFile {
            path: "f",
            partition: Some(1),
            size: 1,
            sequence_number: 1,
            added_by: 1,
            sorted: true,
            oldest_time: None,
            newest_time: None,
            matches: true,
        }
    }

    #[test]
    fn one_append_drops_what_passed_the_retention() {
        // The end of day 1 is 1 hour old with the third commit.
        let c = contract(&[(property::RETENTION, "1h")]);
        let day = 24 * 60 * MINUTE;
        let from = 2 * day + 60 * MINUTE;
        let times = |n: i64, every_ms: i64| {
            let mut all = commits(&"a".repeat(usize::try_from(n).unwrap()), every_ms);
            for commit in &mut all {
                commit.timestamp_ms += from - 3 * every_ms;
            }
            all
        };
        let drops = |t: &Turns| t.retention(&c, &[file()]);
        assert_eq!(who(&times(20, 1), drops), [3, 19]);
        assert_eq!(who(&times(6, 60 * MINUTE), drops), [3, 4, 5, 6]);
        assert_eq!(who(&times(2, 1), drops), [0; 0]);
    }

    #[test]
    fn one_append_drops_a_backfill_that_was_past_the_retention_when_it_was_written() {
        let c = contract(&[(property::RETENTION, "1h")]);
        let mut all = commits(&"a".repeat(20), 1);
        for commit in &mut all {
            commit.timestamp_ms += 30 * 24 * 60 * MINUTE;
        }
        let added_by = |n: i64| {
            let files = [PlanFile { added_by: n, ..file() }];
            let c = &c;
            move |t: &Turns| t.retention(c, &files)
        };
        assert_eq!(who(&all, added_by(5)), [5]);
        assert_eq!(who(&all, added_by(3)), [3, 19]);
        assert_eq!(who(&all[2..], added_by(3)), [3, 19]);
        // The commit that added the file isn't listed anymore.
        assert_eq!(who(&all[3..], added_by(3)), (4..=20).collect::<Vec<_>>());
    }

    #[test]
    fn one_append_expires_snapshots() {
        // 2 snapshots stay, and an expiry takes at least 20.
        let c = contract(&[(property::MIN_SNAPSHOTS, "1"), (property::MAX_SNAPSHOTS, "2")]);
        assert_eq!(who(&commits(&"a".repeat(40), 1), |t| t.expiry(&c)), [22, 38]);
        // By age, which is an hour by default: at least 5 stay. With an append an hour, the next one takes over.
        let c = contract(&[]);
        assert_eq!(who(&commits(&"a".repeat(28), 60 * MINUTE), |t| t.expiry(&c)), [25, 26, 27, 28]);
        assert_eq!(who(&commits(&"a".repeat(24), 60 * MINUTE), |t| t.expiry(&c)), [0; 0]);
    }

    /// All snapshots count for that, also those before a gap: a tagged one, and what another engine left when it took some
    /// out of the middle. If only those after the last gap did, and gaps came again and again, they might never be enough.
    #[test]
    fn an_expiry_counts_the_snapshots_before_a_gap() {
        let c = contract(&[(property::MIN_SNAPSHOTS, "1"), (property::MAX_SNAPSHOTS, "2")]);
        let all = commits(&"a".repeat(160), 1);
        let with = |before: &[PastCommit]| [before, &all[100..]].concat();
        assert_eq!(who(&with(&[]), |t| t.expiry(&c)), [122, 138, 154]);
        assert_eq!(who(&with(&all[..1]), |t| t.expiry(&c)), [121, 137, 153]);
        assert_eq!(who(&with(&all[..15]), |t| t.expiry(&c)), [107, 123, 139, 155, 156, 157, 158, 159, 160]);
        // There were enough before the gap, and nothing tells how long ago: all do it.
        let every: Vec<_> = (101..=160).collect();
        assert!(who(&with(&all[..22]), |t| t.expiry(&c)).ends_with(&every));
    }

    #[test]
    fn one_append_of_the_engine_refreshes_a_rollup() {
        let all = commits("fafaafaaaa", 1);
        // Only the engine asks.
        let who = |commits: &[PastCommit], does: &dyn Fn(&Turns) -> bool| {
            let engine =
                |n: &i64| commits.iter().any(|c| c.sequence_number == *n && c.maintains == Some(Maintains::All));
            who(commits, does).into_iter().filter(engine).collect::<Vec<_>>()
        };
        assert_eq!(who(&all, &|t| t.refresh(3, Some(1))), [4]);
        // No rows are new.
        assert_eq!(who(&all, &|t| t.refresh(3, Some(10))), [0; 0]);
        // It was due before, and the first new rows are of the fifth commit.
        assert_eq!(who(&all, &|t| t.refresh(0, Some(4))), [5]);
        assert_eq!(who(&all[4..], &|t| t.refresh(0, Some(4))), [5]);
        assert_eq!(who(&all[5..], &|t| t.refresh(0, Some(4))), [7, 8, 9, 10]);
        // Not due yet.
        assert_eq!(who(&all, &|t| t.refresh(11, None)), [0; 0]);
        // It was never refreshed: since the first commit, or, if that isn't listed anymore, since an unknown one.
        assert_eq!(who(&all, &|t| t.refresh(0, None)), [2]);
        assert_eq!(who(&all[1..], &|t| t.refresh(0, None)), [2, 4, 5, 7, 8, 9, 10]);
    }

    #[test]
    fn joined_appends_do_what_each_would() {
        let all = commits(&"a".repeat(10), 1);
        let of = |own| Appended::new(own, [Some(1)].into());
        let mut appended = Appended::default();
        assert!(appended.is_empty() && !Turns::new(all.clone(), appended.clone()).merge(4, None, true));
        for own in [3, 4] {
            appended.join(of(own));
        }
        assert!(Turns::new(all.clone(), appended.clone()).merge(4, None, true));
        assert!(!Turns::new(all, appended.clone()).merge(5, None, true));
        assert_eq!(appended.partitions(), [Some(1)].into());
    }
}
