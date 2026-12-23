//! Whether a version a writer just put is one of its table (spec 2).
//!
//! Creating `vN+1.metadata.json` where there is none is a commit only while version N is the
//! table's newest. The file is also absent where it was deleted: expiry deletes the oldest metadata
//! files, and dropping a table deletes all of them. A writer that held version N through that gets
//! its file written, but beside the table: nobody else reads it, or, with the table created again
//! under its name, it hides the new table. So a writer lists the metadata files after the put, and
//! acknowledges the commit, updates the hint and the head, and deletes files only once a [`Check`]
//! says [`Verdict::Committed`].
//!
//! No clock decides, and nothing is assumed about how long a writer was stopped between two steps:
//!
//! - Expiry at version V, whose metadata log has l entries, deletes only versions below V - (l + 1).
//!   Even with an empty log, deleting N+1 takes a version of at least N+3. So with version N still
//!   there and nothing newer than N+2, the name was never deleted.
//! - A log grows by at most one entry per version. So an entry in the newest version's log that is
//!   older than V was in V's log too, and V didn't delete it. If the newest log lists N+1, the name
//!   was never deleted, and the put that found it free is the commit. This holds whatever the
//!   table's metadata log setting is or was, and for any Timelake that expired it.
//! - Dropping a table deletes version N, and a table created in its place has another `table-uuid`.
//!   A file with another `table-uuid` proves nothing by itself: a writer of a table dropped earlier
//!   may have left it. The newest version of the writer's own table decides.

use std::collections::BTreeSet;
use std::fmt;

use super::versions::{Facts, VersionId, follows, is_table};
use crate::layout::metadata_version;

/// A version a writer put on top of another, and what tells it from one of the same number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewVersion {
    /// Its `last-updated-ms`, which the metadata log of the versions after it records.
    pub updated_ms: i64,
    /// The id and sequence number of the snapshot it adds, if it adds one.
    pub snapshot: Option<(i64, i64)>,
}

/// How the put of a version's metadata file went, as far as the file itself tells.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Put {
    /// The writer's file is there.
    Landed,
    /// The store said that a file was there already, and it isn't the writer's, or it is gone
    /// again. The writer's may still have landed at a first try, and expired since.
    Refused {
        /// Whether the file there is another table's.
        foreign: bool,
    },
    /// The put failed, and the writer's file isn't there, or can't be read.
    Unsure,
}

impl Put {
    /// Judges a put of `ours` that didn't report success by what reading its URI back `found` (the
    /// object, or `None` if absent). `failed`: it was an error, and not "already exists". A retry
    /// after a first try that landed gets "already exists", and a failure or a timeout says nothing.
    pub fn read_back<E>(failed: bool, found: &Result<Option<&[u8]>, E>, ours: &[u8], table_uuid: &str) -> Self {
        match found {
            Ok(Some(found)) if *found == ours => Self::Landed,
            Ok(Some(found)) => Self::Refused { foreign: is_table(table_uuid, found) == Some(false) },
            Ok(None) if !failed => Self::Refused { foreign: false },
            Ok(None) | Err(_) => Self::Unsure,
        }
    }
}

/// What became of a [`NewVersion`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It is a version of the table.
    Committed,
    /// Another writer committed the version of its number, so the writer lost the race. If its file
    /// is there all the same, it took the name of a deleted version.
    Outdated,
    /// The table was dropped, and another one created under its name.
    Replaced,
    /// The table was dropped.
    Dropped,
    /// It can't be told: what the version references must stay.
    Unknown(Doubt),
}

/// Why a [`Check`] can't tell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Doubt {
    /// The put failed, and the version isn't there.
    Failed,
    /// The metadata file of this version can't be read, or has no `table-uuid`.
    Unreadable(u64),
    /// The listings, and the files read, don't agree.
    Listings,
    /// The table's log has another version of this number, though this one could be put.
    Log,
    /// Newer versions say nothing about this one any more.
    Expired,
    /// Many metadata files of other tables are there.
    Foreign,
}

impl fmt::Display for Doubt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Failed => "the write failed, and the version isn't there, but may still arrive",
            Self::Unreadable(version) => {
                return write!(f, "v{version}.metadata.json isn't the metadata of a table with a table-uuid");
            }
            Self::Listings => "the listings of the metadata files don't agree with each other, or with the files",
            Self::Log => "the metadata log of a newer version has another version of this number",
            Self::Expired => "the table is many versions further, and no longer says whether this one is among them",
            Self::Foreign => "too many metadata files of another table are there",
        })
    }
}

/// What a [`Check`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// What became of the version.
    pub verdict: Verdict,
    /// The table's newest version as far as it was listed, to go on from.
    pub newest: Option<u64>,
    /// Files that would hide the table, if it is there.
    pub leftovers: Option<Leftovers>,
}

/// Metadata files above the newest version of a table, which writers of tables dropped earlier may
/// have left. Loads skip one that doesn't come right after another version, until the table gets to
/// its number. So a writer that finds them deletes them, from the last to the first, and each only
/// after it has read
///
/// 1. the file, and it has another `table-uuid`, and then
/// 2. version `live`, which is still there with the table's own.
///
/// In this order: a file read while the table was there can't be a version of one created since.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leftovers {
    /// The newest version known to be the table's.
    pub live: u64,
    /// The files above it, newest first. One may be the table's own next version.
    pub above: Vec<u64>,
}

/// What a writer does next for its [`Check`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// List the metadata files, then [`Check::listed`].
    List,
    /// Read the metadata file of this version, then [`Check::read`].
    Read(u64),
    /// Nothing more: this is the outcome.
    Done(Outcome),
}

/// How often a writer lists the metadata files until the outcome is [`Doubt::Listings`]: again when
/// a version is deleted before it gets to read it, and before it takes the table for gone.
const MAX_LISTINGS: usize = 4;

/// How many files of other tables a writer reads until the outcome is [`Doubt::Foreign`].
const MAX_FOREIGN: usize = 100;

/// Looks for the newest version of the table a writer built on, and judges by it what became of the
/// version it put. These are the rules only: the writer does what [`Check::next`] asks for, until it
/// is [`Step::Done`].
#[derive(Clone, Debug)]
pub struct Check {
    base: VersionId,
    /// The version put on top of `base`, and how that went. `None`: only look for the newest one.
    put: Option<(NewVersion, Put)>,
    next: Step,
    /// What the file to read is for.
    reading: Reading,
    listings: usize,
    /// Every version listed.
    listed: BTreeSet<u64>,
    /// Those that may be the table's newest, besides the writer's own, the newest last.
    unread: Vec<u64>,
    /// Whether the file of `base` is the one the writer built on.
    base_unchanged: bool,
    /// Versions whose files are other tables'.
    foreign: BTreeSet<u64>,
    /// Whether a listing before had no version of the table either.
    gone: bool,
}

/// What a [`Check`] reads a file for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reading {
    /// Version 1, to tell whose versions without one before them are.
    First,
    /// The newest version that may be the table's.
    Newest,
    /// The version the writer built on, which the listings don't have.
    Base,
    /// The newest version below that, to tell a dropped table from a replaced one.
    Below,
}

impl Check {
    /// The check of `new`, built on `base`, whose put went as `put` says.
    pub fn new(base: VersionId, new: NewVersion, put: Put) -> Self {
        let mut check = Self::find(base);
        if put == (Put::Refused { foreign: true }) {
            check.foreign.insert(check.own());
        }
        check.put = Some((new, put));
        check
    }

    /// Finds the newest version of the table that `base` is a version of, to go on from
    /// ([`Verdict::Outdated`]).
    pub fn find(base: VersionId) -> Self {
        Self {
            base,
            put: None,
            next: Step::List,
            reading: Reading::Newest,
            listings: 0,
            listed: BTreeSet::new(),
            unread: vec![],
            base_unchanged: false,
            foreign: BTreeSet::new(),
            gone: false,
        }
    }

    /// What the writer does now.
    pub fn next(&self) -> Step {
        self.next.clone()
    }

    /// The number of the version put.
    fn own(&self) -> u64 {
        self.base.version.saturating_add(1)
    }

    fn put(&self) -> Option<Put> {
        self.put.map(|(_, put)| put)
    }

    /// Takes the `versions` listed after the put, and whether the file of the version before is
    /// still the one the writer built on (`false` if that isn't known).
    pub fn listed(&mut self, versions: impl IntoIterator<Item = u64>, base_unchanged: bool) {
        self.listings += 1;
        self.base_unchanged = base_unchanged;
        self.listed = versions.into_iter().collect();
        let own = (self.put() == Some(Put::Landed)).then_some(self.own());
        // Without the version put: it must not make one before it, or after it, look right.
        let others: BTreeSet<u64> = self.listed.iter().copied().filter(|&v| Some(v) != own).collect();
        let base = self.base.version;
        // As [`super::newest_version`] says, except that one after the writer's own may follow it.
        let (after, lone): (Vec<u64>, Vec<u64>) = others
            .range(base.saturating_add(1)..)
            .partition(|&&v| follows(v, &others) || (own.is_some() && v.checked_sub(1) == own));
        let by_hand = !others.iter().any(|&v| follows(v, &others));
        self.unread = others.get(&base).copied().into_iter().chain(after).collect();
        if by_hand {
            self.unread.extend(&lone);
            self.unread.sort_unstable();
        }
        self.unread.retain(|v| !self.foreign.contains(v));
        self.next = if by_hand && !lone.is_empty() && base != 1 && others.contains(&1) {
            self.read_next(Reading::First, 1)
        } else {
            self.look()
        };
    }

    /// Takes the metadata file of the version asked for, `None` if it is gone.
    pub fn read(&mut self, metadata: Option<&[u8]>) {
        let Step::Read(version) = self.next else { return };
        let facts = metadata.map(Facts::read);
        self.next = match (self.reading, facts) {
            (_, Some(None)) => Self::unknown(Doubt::Unreadable(version)),
            (Reading::First, Some(Some(facts))) if !self.is_ours(&facts) => {
                // They are of the table dropped before, whatever they say.
                self.foreign.insert(version);
                let (base, listed) = (self.base.version, &self.listed);
                self.unread.retain(|&v| v == base || follows(v, listed));
                self.look()
            }
            (Reading::First, _) => self.look(),
            // Deleted since it was listed: others are committing that fast.
            (Reading::Newest, None) => self.list_again(),
            (Reading::Newest, Some(Some(facts))) => self.newest(version, &facts),
            (Reading::Base, Some(Some(facts))) if facts.is_version(&self.base) => Self::unknown(Doubt::Listings),
            (Reading::Base, facts) => {
                if facts.flatten().is_some_and(|facts| !self.is_ours(&facts)) {
                    self.foreign.insert(version);
                }
                match self.listed.range(..version).next_back() {
                    Some(&below) if self.foreign.is_empty() => self.read_next(Reading::Below, below),
                    _ => self.table_gone(),
                }
            }
            (Reading::Below, facts) => {
                if facts.flatten().is_some_and(|facts| !self.is_ours(&facts)) {
                    self.foreign.insert(version);
                }
                self.table_gone()
            }
        };
    }

    fn is_ours(&self, facts: &Facts) -> bool {
        facts.is_table(&self.base.table_uuid)
    }

    fn read_next(&mut self, reading: Reading, version: u64) -> Step {
        self.reading = reading;
        Step::Read(version)
    }

    /// Goes on with the newest version not read yet.
    fn look(&mut self) -> Step {
        let base = self.base.version;
        match self.unread.last().copied() {
            Some(newest) if newest == base && self.base_unchanged => self.at_base(),
            // Nothing was deleted that the writer could have taken the name of.
            Some(newest) if self.base_unchanged && newest <= self.own().saturating_add(1) => match self.put() {
                Some(Put::Landed) => self.at_base(),
                Some(Put::Refused { foreign: false }) => {
                    Step::Done(Outcome { verdict: Verdict::Outdated, newest: Some(newest), leftovers: None })
                }
                _ => self.read_newest(newest),
            },
            Some(newest) => self.read_newest(newest),
            None => self.no_version(),
        }
    }

    fn read_newest(&mut self, version: u64) -> Step {
        if self.foreign.len() < MAX_FOREIGN {
            self.read_next(Reading::Newest, version)
        } else {
            Self::unknown(Doubt::Foreign)
        }
    }

    /// Takes `facts`, the metadata of the newest version not read yet.
    fn newest(&mut self, version: u64, facts: &Facts) -> Step {
        let base = version == self.base.version;
        if !self.is_ours(facts) {
            self.foreign.insert(version);
        } else if !base {
            return self.judge(version, facts);
        } else if facts.is_version(&self.base) {
            return self.at_base();
        }
        // Another file of the table's under the number of the version the writer built on can only
        // be a leftover too.
        self.unread.pop();
        self.look()
    }

    /// The version the writer built on is there, and none after it but the writer's own.
    fn at_base(&self) -> Step {
        let base = self.base.version;
        match self.put() {
            Some(Put::Landed) => self.done(Verdict::Committed, self.own()),
            Some(Put::Refused { .. }) | None => self.done(Verdict::Outdated, base),
            Some(Put::Unsure) => Self::unknown(Doubt::Failed),
        }
    }

    /// Judges by `facts`, the metadata of version `found`: the table's newest besides the one put.
    fn judge(&self, found: u64, facts: &Facts) -> Step {
        let Some((new, put)) = self.put else { return self.done(Verdict::Outdated, found) };
        let (own, landed) = (self.own(), put == Put::Landed);
        let logged = facts.metadata_log.iter().find(|e| metadata_version(&e.metadata_file) == Some(own));
        match logged.map(|entry| entry.timestamp_ms == new.updated_ms) {
            Some(true) if landed => return self.done(Verdict::Committed, found),
            // A listed version was never deleted, so the one that landed is it. If it isn't, then
            // another program changed the files.
            Some(false) if landed => return Self::unknown(Doubt::Log),
            Some(false) => return self.done(Verdict::Outdated, found),
            // Two writers may have built their versions in the same millisecond.
            Some(true) | None => {}
        }
        match new.snapshot {
            Some((id, _)) if facts.snapshots.iter().any(|s| s.snapshot_id == id) => {
                return self.done(Verdict::Committed, found);
            }
            // Each snapshot of a table has a sequence number of its own.
            Some((_, n)) if n > 0 && facts.snapshots.iter().any(|s| s.sequence_number == n) => {
                return self.done(Verdict::Outdated, found);
            }
            _ => {}
        }
        match put {
            Put::Landed if found <= own.saturating_add(1) => self.done(Verdict::Committed, found),
            Put::Refused { .. } if found <= own.saturating_add(1) => self.done(Verdict::Outdated, found),
            Put::Unsure if found == own && facts.last_updated_ms != new.updated_ms => {
                self.done(Verdict::Outdated, found)
            }
            _ => Self::unknown(Doubt::Expired),
        }
    }

    /// The table looks dropped, or replaced. With so many files that a listing takes several
    /// requests, versions committed and expired in between can hide every newer one, so a second
    /// listing and the version before have to agree.
    fn no_version(&mut self) -> Step {
        if self.put() == Some(Put::Unsure) {
            return Self::unknown(Doubt::Failed);
        }
        if self.gone {
            return self.read_next(Reading::Base, self.base.version);
        }
        self.gone = true;
        self.list_again()
    }

    fn table_gone(&self) -> Step {
        let verdict = if self.foreign.is_empty() { Verdict::Dropped } else { Verdict::Replaced };
        Step::Done(Outcome { verdict, newest: None, leftovers: None })
    }

    fn list_again(&self) -> Step {
        if self.listings < MAX_LISTINGS { Step::List } else { Self::unknown(Doubt::Listings) }
    }

    fn unknown(doubt: Doubt) -> Step {
        Step::Done(Outcome { verdict: Verdict::Unknown(doubt), newest: None, leftovers: None })
    }

    /// The table is there, and `live` its newest version read, or put.
    fn done(&self, verdict: Verdict, live: u64) -> Step {
        // The file in the way of the put may be missing from the listing.
        let in_the_way = (self.put() == Some(Put::Refused { foreign: true })).then(|| self.own());
        let above: BTreeSet<u64> =
            self.listed.iter().copied().chain(in_the_way).filter(|&version| version > live).collect();
        let above: Vec<u64> = above.into_iter().rev().collect();
        let leftovers = (!above.is_empty()).then_some(Leftovers { live, above });
        Step::Done(Outcome { verdict, newest: Some(live), leftovers })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    type Files = BTreeMap<u64, Vec<u8>>;

    /// Version `v` of the table `uuid`, with these snapshots (id, sequence number) and log entries.
    /// It was made at `v` * 10 ms, and its current snapshot is `v`.
    fn version(uuid: &str, v: u64, snapshots: &[(i64, i64)], log: &[(u64, i64)]) -> (u64, Vec<u8>) {
        let snapshots: Vec<_> = snapshots
            .iter()
            .map(|(id, n)| serde_json::json!({"snapshot-id": id, "sequence-number": n, "summary": {}}))
            .collect();
        let log: Vec<_> = log
            .iter()
            .map(|(v, ms)| {
                let file = format!("s3://b/t/metadata/v{v}.metadata.json");
                serde_json::json!({"metadata-file": file, "timestamp-ms": ms})
            })
            .collect();
        let metadata = serde_json::json!({
            "table-uuid": uuid, "last-updated-ms": v * 10, "current-snapshot-id": v,
            "snapshots": snapshots, "metadata-log": log,
        });
        (v, serde_json::to_vec(&metadata).unwrap())
    }

    /// Versions of the table `uuid` that say nothing about others.
    fn versions(uuid: &str, numbers: impl IntoIterator<Item = u64>) -> Files {
        numbers.into_iter().map(|v| version(uuid, v, &[], &[])).collect()
    }

    /// Version 7, which the writer built on.
    fn base() -> VersionId {
        VersionId { version: 7, table_uuid: "aaaa".into(), updated_ms: 70, snapshot_id: Some(7) }
    }

    /// The writer's version 8, which adds snapshot 8 with sequence number 5.
    fn ours() -> NewVersion {
        NewVersion { updated_ms: 80, snapshot: Some((8, 5)) }
    }

    /// Runs `check`, with a listing from each of `listings` (the last one again after that) and the
    /// files as they were then. Returns the outcome, and what was asked for.
    fn run(mut check: Check, listings: &[Files]) -> (Outcome, String) {
        let (mut asked, mut at) = (vec![], 0);
        loop {
            match check.next() {
                Step::List => {
                    asked.push("list".to_string());
                    let files = &listings[at.min(listings.len() - 1)];
                    at += 1;
                    let unchanged = files.get(&7).is_some_and(|file| check.base.is(file) == Some(true));
                    check.listed(files.keys().copied(), unchanged);
                }
                Step::Read(v) => {
                    asked.push(v.to_string());
                    check.read(listings[at.min(listings.len() - 1)].get(&v).map(Vec::as_slice));
                }
                Step::Done(outcome) => return (outcome, asked.join(" ")),
            }
        }
    }

    /// The verdict on version 8 with these files there.
    fn verdict(put: Put, files: &Files) -> Verdict {
        run(Check::new(base(), ours(), put), std::slice::from_ref(files)).0.verdict
    }

    const LOST: Put = Put::Refused { foreign: false };

    fn outcome(verdict: Verdict, newest: u64, above: &[u64]) -> Outcome {
        let leftovers = (!above.is_empty()).then(|| Leftovers { live: newest, above: above.to_vec() });
        Outcome { verdict, newest: Some(newest), leftovers }
    }

    #[test]
    fn a_listing_settles_a_commit_on_the_version_it_was_built_on() {
        let landed = |files: Files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        let done = |outcome| (outcome, "list".to_string());
        assert_eq!(landed(versions("aaaa", 6..=8)), done(outcome(Verdict::Committed, 8, &[])));
        // The next one is another writer's, or a leftover.
        assert_eq!(landed(versions("aaaa", 6..=9)), done(outcome(Verdict::Committed, 8, &[9])));
        // One without another before it isn't the table's newest.
        let mut files = versions("aaaa", 6..=8);
        files.extend(versions("aaaa", [12]));
        assert_eq!(landed(files), done(outcome(Verdict::Committed, 8, &[12])));
        // Two versions later, an expiry could have deleted ours before it was put.
        assert_eq!(landed(versions("aaaa", 6..=10)).1, "list 10");
    }

    #[test]
    fn a_refused_put_lost_the_race_if_nothing_was_deleted() {
        let refused = |put, files: Files| run(Check::new(base(), ours(), put), &[files]).0;
        assert_eq!(refused(LOST, versions("aaaa", 6..=8)), outcome(Verdict::Outdated, 8, &[]));
        assert_eq!(refused(LOST, versions("aaaa", 6..=9)), outcome(Verdict::Outdated, 9, &[]));
        // The file is gone again: a leftover that another writer removed.
        assert_eq!(refused(LOST, versions("aaaa", 6..=7)), outcome(Verdict::Outdated, 7, &[]));
        // A leftover is in the way, whether the listing has it or not.
        let foreign = Put::Refused { foreign: true };
        assert_eq!(refused(foreign, versions("aaaa", 6..=7)), outcome(Verdict::Outdated, 7, &[8]));
        let mut files = versions("aaaa", 6..=7);
        files.extend(versions("bbbb", 8..=10));
        assert_eq!(refused(foreign, files), outcome(Verdict::Outdated, 7, &[10, 9, 8]));
    }

    #[test]
    fn a_put_that_failed_may_still_arrive() {
        let unsure = Verdict::Unknown(Doubt::Failed);
        assert_eq!(verdict(Put::Unsure, &versions("aaaa", 6..=7)), unsure);
        assert_eq!(verdict(Put::Unsure, &versions("bbbb", 1..=3)), unsure);
        assert_eq!(verdict(Put::Unsure, &Files::new()), unsure);
        // Version 8 is there now, and tells whose it is.
        let with =
            |snapshot| versions("aaaa", 6..=7).into_iter().chain([version("aaaa", 8, &[snapshot], &[])]).collect();
        assert_eq!(verdict(Put::Unsure, &with((8, 5))), Verdict::Committed);
        assert_eq!(verdict(Put::Unsure, &with((3, 5))), Verdict::Outdated);
    }

    #[test]
    fn a_newer_version_tells_whether_it_follows_ours() {
        // Versions 89 and 90, the newer one with these snapshots and log entries.
        let judge = |put, snapshots: &[(i64, i64)], log: &[(u64, i64)]| {
            let mut files = versions("aaaa", [89]);
            files.extend([version("AAAA", 90, snapshots, log)]);
            verdict(put, &files)
        };
        let expired = Verdict::Unknown(Doubt::Expired);
        for put in [Put::Landed, LOST, Put::Unsure] {
            // It has our snapshot, or another one with our sequence number, or neither.
            assert_eq!(judge(put, &[(8, 5), (9, 90)], &[]), Verdict::Committed);
            assert_eq!(judge(put, &[(3, 5), (9, 90)], &[(70, 80)]), Verdict::Outdated);
            assert_eq!(judge(put, &[(9, 90)], &[(89, 80)]), expired);
        }
        // Its log has a version 8. If ours landed, then it is ours, or else something is wrong.
        assert_eq!(judge(Put::Landed, &[], &[(8, 80), (9, 90)]), Verdict::Committed);
        assert_eq!(judge(Put::Landed, &[], &[(8, 81)]), Verdict::Unknown(Doubt::Log));
        assert_eq!(judge(LOST, &[(8, 5)], &[(8, 81)]), Verdict::Outdated);
        // Another writer's may be of the same millisecond.
        assert_eq!(judge(LOST, &[(8, 5)], &[(8, 80)]), Verdict::Committed);
        assert_eq!(judge(LOST, &[(3, 5)], &[(8, 80)]), Verdict::Outdated);
        assert_eq!(judge(LOST, &[], &[(8, 80)]), expired);
    }

    #[test]
    fn versions_without_a_snapshot_go_by_the_log() {
        let judge = |new: NewVersion, put, snapshots: &[(i64, i64)], log: &[(u64, i64)]| {
            let mut files = versions("aaaa", [89]);
            files.extend([version("aaaa", 90, snapshots, log)]);
            run(Check::new(base(), new, put), &[files]).0.verdict
        };
        let setting = NewVersion { snapshot: None, ..ours() };
        let expired = Verdict::Unknown(Doubt::Expired);
        assert_eq!(judge(setting, Put::Landed, &[(3, 5)], &[(8, 80)]), Verdict::Committed);
        assert_eq!(judge(setting, Put::Landed, &[(3, 5)], &[]), expired);
        assert_eq!(judge(setting, LOST, &[(3, 5)], &[(8, 79)]), Verdict::Outdated);
        assert_eq!(judge(setting, LOST, &[(3, 5)], &[(8, 80)]), expired);
        // Sequence number 0 (Iceberg format version 1) is every snapshot's.
        let v1 = NewVersion { snapshot: Some((8, 0)), ..ours() };
        assert_eq!(judge(v1, Put::Landed, &[(3, 0)], &[]), expired);
    }

    #[test]
    fn files_of_other_tables_prove_nothing() {
        let landed = |files: Files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        // Right after the next version: read, and passed over.
        let mut files = versions("aaaa", 5..=9);
        files.extend(versions("bbbb", [10]));
        assert_eq!(landed(files.clone()), (outcome(Verdict::Committed, 8, &[10, 9]), "list 10".into()));
        // The version before is gone, and the newest one of the table's own tells.
        files.remove(&7);
        files.extend([version("aaaa", 9, &[], &[(8, 80)])]);
        assert_eq!(landed(files), (outcome(Verdict::Committed, 9, &[10]), "list 10 9".into()));
    }

    #[test]
    fn a_table_is_only_gone_if_two_listings_and_a_read_say_so() {
        let landed = |listings: &[Files]| run(Check::new(base(), ours(), Put::Landed), listings);
        let gone = |verdict| Outcome { verdict, newest: None, leftovers: None };
        assert_eq!(landed(&[Files::new()]), (gone(Verdict::Dropped), "list list 7".into()));
        assert_eq!(landed(&[versions("aaaa", [2, 3])]), (gone(Verdict::Dropped), "list list 7 3".into()));
        assert_eq!(landed(&[versions("bbbb", 1..=3)]), (gone(Verdict::Replaced), "list list 7 3".into()));
        assert_eq!(landed(&[versions("bbbb", 1..=7)]), (gone(Verdict::Replaced), "list 7 list 7".into()));
        assert_eq!(landed(&[versions("bbbb", 1..=9)]), (gone(Verdict::Replaced), "list 9 7 list 7".into()));
        // The first listing missed the versions committed while its pages were read.
        let newer: Files = [version("aaaa", 89, &[], &[]), version("aaaa", 90, &[(8, 5)], &[])].into();
        assert_eq!(landed(&[Files::new(), newer]).0, outcome(Verdict::Committed, 90, &[]));
        // The version before is there, though no listing has it.
        let mut check = Check::new(base(), ours(), Put::Landed);
        check.listed([], false);
        check.listed([], false);
        assert_eq!(check.next(), Step::Read(7));
        check.read(versions("aaaa", [7]).get(&7).map(Vec::as_slice));
        let Step::Done(outcome) = check.next() else { panic!("{check:?}") };
        assert_eq!(outcome.verdict, Verdict::Unknown(Doubt::Listings));
    }

    /// Writers of a dropped table must not go on from each other's leftovers.
    #[test]
    fn a_leftover_is_not_the_table() {
        let find = |files: Files| run(Check::find(base()), &[files]).0;
        let replaced = Outcome { verdict: Verdict::Replaced, newest: None, leftovers: None };
        for new_table in [1..=1, 1..=4] {
            for left in [8, 9, 12] {
                let mut files = versions("bbbb", new_table.clone());
                files.extend(versions("aaaa", [left]));
                assert_eq!(find(files.clone()), replaced, "{new_table:?} and {left}");
                files.extend(versions("aaaa", [8]));
                assert_eq!(
                    verdict(Put::Landed, &files),
                    if left == 9 { Verdict::Committed } else { Verdict::Replaced }
                );
            }
        }
        // Another version 7, of the same table: not the one the writer built on.
        let mut files = versions("bbbb", 1..=4);
        files.extend([(7, version("aaaa", 7, &[], &[]).1)]);
        let other = VersionId { updated_ms: 71, ..base() };
        assert_eq!(run(Check::find(other), &[files]).0, replaced);
    }

    #[test]
    fn the_newest_version_to_go_on_from() {
        let find = |files: Files| run(Check::find(base()), &[files]);
        assert_eq!(find(versions("aaaa", 6..=7)), (outcome(Verdict::Outdated, 7, &[]), "list".into()));
        assert_eq!(find(versions("aaaa", 6..=8)), (outcome(Verdict::Outdated, 8, &[]), "list 8".into()));
        let mut files = versions("aaaa", 6..=7);
        files.extend(versions("bbbb", 8..=9));
        assert_eq!(find(files), (outcome(Verdict::Outdated, 7, &[9, 8]), "list 9 8".into()));
        // Someone deleted the versions between: version 1 tells whose the last one is.
        assert_eq!(find(versions("aaaa", [1, 90])), (outcome(Verdict::Outdated, 90, &[]), "list 1 90".into()));
        assert_eq!(find(versions("aaaa", [90])), (outcome(Verdict::Outdated, 90, &[]), "list 90".into()));
    }

    #[test]
    fn what_cannot_be_read_is_no_reason_to_delete() {
        let mut files = versions("aaaa", [89]);
        for unreadable in [&b"not json"[..], b"{}"] {
            files.insert(90, unreadable.to_vec());
            assert_eq!(verdict(Put::Landed, &files), Verdict::Unknown(Doubt::Unreadable(90)));
        }
        // More of another table's files than anyone wants to read.
        assert_eq!(verdict(Put::Landed, &versions("bbbb", 1..=500)), Verdict::Unknown(Doubt::Foreign));
        // Each version is deleted before it can be read.
        let mut check = Check::new(base(), ours(), Put::Landed);
        let mut listings = 0;
        while let Step::List = check.next() {
            listings += 1;
            check.listed([89, 90], false);
            check.read(None);
        }
        let Step::Done(outcome) = check.next() else { panic!("{check:?}") };
        assert_eq!((outcome.verdict, listings), (Verdict::Unknown(Doubt::Listings), MAX_LISTINGS));
    }

    #[test]
    fn a_put_is_judged_by_what_is_read_back() {
        let ours = br#"{"table-uuid": "aaaa", "last-updated-ms": 80}"#;
        let back = |failed, found: Result<Option<&[u8]>, &str>| Put::read_back(failed, &found, ours, "aaaa");
        for failed in [false, true] {
            assert_eq!(back(failed, Ok(Some(ours))), Put::Landed);
            assert_eq!(back(failed, Ok(Some(br#"{"table-uuid": "aaaa"}"#))), Put::Refused { foreign: false });
            assert_eq!(back(failed, Ok(Some(br#"{"table-uuid": "bbbb"}"#))), Put::Refused { foreign: true });
            assert_eq!(back(failed, Ok(Some(b"?"))), Put::Refused { foreign: false });
            assert_eq!(back(failed, Err("timeout")), Put::Unsure);
        }
        assert_eq!(back(false, Ok(None)), Put::Refused { foreign: false }, "it may have expired since");
        assert_eq!(back(true, Ok(None)), Put::Unsure);
    }
}
