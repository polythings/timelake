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
//! - Nor is a file the table's because it has the table's `table-uuid`: another writer of the table,
//!   dropped since, may have left it. With version N still there, the table is, and so is a newer
//!   version of it. Without, the version before that one has to be the table's too.

use std::collections::BTreeSet;
use std::fmt;

use super::versions::{Facts, VersionId};
use crate::layout::metadata_version;

/// A version a writer put on top of another, and what tells it from one of the same number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewVersion {
    /// Which one it is. The metadata log of the versions after it records its `last-updated-ms`.
    pub id: VersionId,
    /// The id and sequence number of the snapshot it adds, if it adds one.
    pub snapshot: Option<(i64, i64)>,
}

/// How the put of a version's metadata file went, as far as the file itself tells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Put {
    /// The writer's file is there.
    Landed,
    /// The store said that a file was there already: this one, which isn't the writer's, or `None`
    /// if it is gone again, or can't be read. The writer's may still have landed at a first try,
    /// and expired since.
    Refused(Option<VersionId>),
    /// The put failed, and the writer's file isn't there, or can't be read.
    Unsure,
}

impl Put {
    /// Judges a put of `ours`, the file of version `version`, that didn't report success by what
    /// reading its URI back `found` (the object, or `None` if absent). `failed`: it was an error, and
    /// not "already exists". A retry after a first try that landed gets "already exists", and a
    /// failure or a timeout says nothing.
    pub fn read_back<E>(failed: bool, found: &Result<Option<&[u8]>, E>, ours: &[u8], version: u64) -> Self {
        match found {
            Ok(Some(found)) if *found == ours => Self::Landed,
            Ok(Some(found)) => Self::Refused(VersionId::read(version, found)),
            Ok(None) if !failed => Self::Refused(None),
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
    /// This version is the only one of the table there.
    Alone(u64),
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
            Self::Alone(version) => {
                return write!(f, "v{version}.metadata.json is there, but not the version before it");
            }
            Self::Foreign => "too many metadata files of another table are there",
        })
    }
}

/// What a [`Check`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// What became of the version.
    pub verdict: Verdict,
    /// The table's newest version when its files were listed, to go on from: this very one, or one
    /// that follows a version of the same table.
    pub newest: Option<VersionId>,
    /// The files listed above `newest`, newest first. They would hide the table if one were right
    /// after it, or two in a row, and one of them may be in the way of the next version. Writers of
    /// tables dropped earlier may have left them, but by now they can also be the table's own next
    /// versions. So a writer deletes them from the last to the first, and each only after it has
    /// read
    ///
    /// 1. the file, and it has another `table-uuid`, and then
    /// 2. the file of `newest`, which is still that version.
    ///
    /// In this order: a file read while the table was there can't be a version of one created since.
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
/// a version is deleted before it gets to read it, when its own is missing, and before it takes the
/// table for gone.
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
    /// Versions whose files aren't the table's.
    foreign: BTreeSet<u64>,
    /// The other table's version read last.
    other: Option<VersionId>,
    /// What to do if the version read last is the table's, and the lowest one below it that has the
    /// table's `table-uuid`.
    unproven: Option<(Step, u64)>,
    /// Whether a listing before had no version of the table either.
    gone: bool,
    /// Whether the lowest version listed was found to be the table's.
    lowest_is_ours: bool,
}

/// What a [`Check`] reads a file for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reading {
    /// The newest version that may be the table's.
    Newest,
    /// One below it, to make sure that it is.
    Before,
    /// The version the writer built on, which the listings don't have.
    Base,
    /// The newest version below that, to tell a dropped table from a replaced one.
    Below,
    /// The lowest one, when the newest ones are another table's.
    Lowest,
}

impl Check {
    /// The check of `new`, built on `base`, whose put went as `put` says.
    pub fn new(base: VersionId, new: NewVersion, put: Put) -> Self {
        let mut check = Self::find(base);
        if matches!(&put, Put::Refused(Some(there)) if there.table_uuid != check.base.table_uuid) {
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
            other: None,
            unproven: None,
            gone: false,
            lowest_is_ours: false,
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

    fn put(&self) -> Option<&Put> {
        self.put.as_ref().map(|(_, put)| put)
    }

    /// Whether `version` is the one the writer put.
    fn landed(&self, version: u64) -> bool {
        version == self.own() && self.put() == Some(&Put::Landed)
    }

    /// Takes the `versions` listed after the put, and whether the file of the version before is
    /// still the one the writer built on (`false` if that isn't known).
    pub fn listed(&mut self, versions: impl IntoIterator<Item = u64>, base_unchanged: bool) {
        self.listings += 1;
        self.base_unchanged = base_unchanged;
        self.lowest_is_ours = false;
        self.listed = versions.into_iter().collect();
        let maybe = |v: &u64| !self.foreign.contains(v) && !self.landed(*v);
        self.unread = self.listed.range(self.base.version..).copied().filter(maybe).collect();
        self.next = self.look();
    }

    /// Takes the metadata file of the version asked for, `None` if it is gone.
    pub fn read(&mut self, metadata: Option<&[u8]>) {
        let Step::Read(version) = self.next else { return };
        let facts = metadata.map(Facts::read);
        self.next = match (self.reading, facts) {
            (_, Some(None)) => Self::unknown(Doubt::Unreadable(version)),
            // Deleted since it was listed: others are committing that fast.
            (Reading::Newest | Reading::Before | Reading::Lowest, None) => self.list_again(),
            (Reading::Newest, Some(Some(facts))) => self.newest(version, &facts),
            (Reading::Before, Some(Some(facts))) => self.before(version, &facts),
            (Reading::Lowest, Some(Some(facts))) => self.at_lowest(version, &facts),
            (Reading::Base, Some(Some(facts))) if facts.id(version) == self.base => Self::unknown(Doubt::Listings),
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
        let Some(newest) = self.unread.last().copied() else { return self.no_version() };
        match self.put() {
            _ if !self.base_unchanged => {}
            _ if newest == self.base.version => return self.at_base(),
            // Nothing was deleted that the writer could have taken the name of.
            Some(Put::Refused(Some(theirs))) if newest == self.own() => {
                return self.done(Verdict::Outdated, theirs.clone());
            }
            _ => {}
        }
        if self.foreign.len() < MAX_FOREIGN {
            self.read_next(Reading::Newest, newest)
        } else {
            Self::unknown(Doubt::Foreign)
        }
    }

    /// Takes `facts`, the metadata of the newest version not read yet.
    fn newest(&mut self, version: u64, facts: &Facts) -> Step {
        if !self.is_ours(facts) {
            self.foreign.insert(version);
            let above = self.other.replace(facts.id(version));
            let two = above.is_some_and(|above| above.version == version + 1 && facts.is_table(&above.table_uuid));
            // Two in a row are the versions of a table that is there, or ones that an older Timelake
            // left above this one. A writer that put a version needs better proof before it deletes
            // what the version references: it reads them all.
            if two && self.put.is_none() && !self.base_unchanged && !self.lowest_is_ours {
                self.unread.pop();
                return match self.lowest(version) {
                    Some(lowest) => self.read_next(Reading::Lowest, lowest),
                    None => self.table_gone(),
                };
            }
        } else if version != self.base.version {
            let outcome = self.judge(version, facts);
            if self.base_unchanged {
                return outcome;
            }
            self.unproven = Some((outcome, version));
            return self.prove(version);
        } else if facts.id(version) == self.base {
            return self.at_base();
        }
        // Another file of the table's under the number of the version the writer built on can only
        // be a leftover too.
        self.unread.pop();
        self.look()
    }

    /// The last of the versions that are listed in a row down from `version`, or if there are none,
    /// the lowest listed. Expiry deletes a table's versions from the lowest on, so those below a gap
    /// were left under numbers that had been deleted.
    fn lowest(&self, version: u64) -> Option<u64> {
        let down = self.unread.iter().rev().zip((0..version).rev());
        let in_a_row = down.take_while(|(listed, next)| *listed == next).last();
        in_a_row.map(|(listed, _)| listed).or(self.unread.first()).copied()
    }

    /// Takes `facts`, the metadata of the [`Self::lowest`] version. If that is another table's too,
    /// the writer's is gone.
    fn at_lowest(&mut self, version: u64, facts: &Facts) -> Step {
        let unchanged = facts.id(version) == self.base;
        if !self.is_ours(facts) || (version == self.base.version && !unchanged) {
            self.foreign.insert(version);
            return self.table_gone();
        }
        self.base_unchanged = unchanged;
        self.lowest_is_ours = true;
        self.look()
    }

    /// The version the writer built on isn't known to be there, and `version` has the `table-uuid` of
    /// its table. Goes on with the one listed before it, which tells whether that is the table's.
    fn prove(&mut self, version: u64) -> Step {
        match self.listed.range(..version).next_back().copied() {
            Some(before) if self.landed(before) => {
                // The writer's own says nothing about the table. If nothing else is there, another
                // writer built on it, and the versions before have expired.
                match self.listed.range(..before).next_back() {
                    Some(_) => self.prove(before),
                    None => self.proven(),
                }
            }
            Some(before) if self.foreign.contains(&before) => self.left_behind(before),
            Some(before) => self.read_next(Reading::Before, before),
            None => Self::unknown(Doubt::Alone(self.unread.last().copied().unwrap_or(version))),
        }
    }

    /// Takes `facts`, the metadata of a version below the one to prove.
    fn before(&mut self, version: u64, facts: &Facts) -> Step {
        let base = version == self.base.version;
        if !self.is_ours(facts) || (base && facts.id(version) != self.base) {
            return self.left_behind(version);
        }
        let above = self.unproven.as_mut().map(|(_, lowest)| std::mem::replace(lowest, version));
        // Version 1 is the one the table was created with.
        if base || version == 1 || above == Some(version + 1) { self.proven() } else { self.prove(version) }
    }

    /// The version read last is the table's.
    fn proven(&mut self) -> Step {
        self.unproven.take().map_or(Step::List, |(outcome, _)| outcome)
    }

    /// Version `version` is another table's, or another one than the writer built on. So those above
    /// it that have the table's `table-uuid` are what writers left when the table was dropped.
    fn left_behind(&mut self, version: u64) -> Step {
        self.foreign.insert(version);
        self.unproven = None;
        self.unread.retain(|&v| v < version);
        self.look()
    }

    /// The version the writer built on is there, and none after it but the writer's own.
    fn at_base(&self) -> Step {
        match &self.put {
            // Nobody deletes the version after one that is still there.
            Some((_, Put::Landed)) if !self.listed.contains(&self.own()) => self.list_again(),
            Some((new, Put::Landed)) => self.done(Verdict::Committed, new.id.clone()),
            Some((_, Put::Refused(_))) | None => self.done(Verdict::Outdated, self.base.clone()),
            Some((_, Put::Unsure)) => Self::unknown(Doubt::Failed),
        }
    }

    /// Judges by `facts`, the metadata of version `found`: the table's newest besides the one put.
    fn judge(&self, found: u64, facts: &Facts) -> Step {
        let (own, id) = (self.own(), facts.id(found));
        let Some((new, put)) = &self.put else { return self.done(Verdict::Outdated, id) };
        let landed = *put == Put::Landed;
        let logged = facts.metadata_log.iter().find(|e| metadata_version(&e.metadata_file) == Some(own));
        match logged.map(|entry| entry.timestamp_ms == new.id.updated_ms) {
            Some(true) if landed => return self.done(Verdict::Committed, id),
            // A listed version was never deleted, so the one that landed is it. If it isn't, then
            // another program changed the files.
            Some(false) if landed => return Self::unknown(Doubt::Log),
            Some(false) => return self.done(Verdict::Outdated, id),
            // Two writers may have built their versions in the same millisecond.
            Some(true) | None => {}
        }
        match new.snapshot {
            Some((ours, _)) if facts.snapshots.iter().any(|s| s.snapshot_id == ours) => {
                return self.done(Verdict::Committed, id);
            }
            // Each snapshot of a table has a sequence number of its own.
            Some((_, n)) if n > 0 && facts.snapshots.iter().any(|s| s.sequence_number == n) => {
                return self.done(Verdict::Outdated, id);
            }
            _ => {}
        }
        let next = found <= own.saturating_add(1);
        match put {
            Put::Landed if next && self.listed.contains(&own) => self.done(Verdict::Committed, id),
            Put::Landed if next => self.list_again(),
            Put::Refused(_) if next => self.done(Verdict::Outdated, id),
            Put::Unsure if found == own && id.updated_ms != new.id.updated_ms => self.done(Verdict::Outdated, id),
            _ => Self::unknown(Doubt::Expired),
        }
    }

    /// The table looks dropped, or replaced. With so many files that a listing takes several
    /// requests, versions committed and expired in between can hide every newer one, so a second
    /// listing and the version before have to agree.
    fn no_version(&mut self) -> Step {
        if self.put() == Some(&Put::Unsure) {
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
        Step::Done(Outcome { verdict, newest: None, above: vec![] })
    }

    fn list_again(&self) -> Step {
        if self.listings < MAX_LISTINGS { Step::List } else { Self::unknown(Doubt::Listings) }
    }

    fn unknown(doubt: Doubt) -> Step {
        Step::Done(Outcome { verdict: Verdict::Unknown(doubt), newest: None, above: vec![] })
    }

    /// The table is there, and `newest` its newest version read, or put.
    fn done(&self, verdict: Verdict, newest: VersionId) -> Step {
        // The file in the way of the put may be missing from the listing.
        let in_the_way = self.foreign.contains(&self.own()).then(|| self.own());
        let above: BTreeSet<u64> = self.listed.iter().copied().chain(in_the_way).collect();
        let above = above.into_iter().rev().take_while(|&version| version > newest.version).collect();
        Step::Done(Outcome { verdict, newest: Some(newest), above })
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

    /// Which version [`version`] makes.
    fn id(uuid: &str, v: u64) -> VersionId {
        VersionId::new(v, uuid, i64::try_from(v * 10).unwrap(), Some(i64::try_from(v).unwrap()))
    }

    /// Version 7, which the writer built on.
    fn base() -> VersionId {
        id("aaaa", 7)
    }

    /// The writer's version 8, which adds snapshot 8 with sequence number 5.
    fn ours() -> NewVersion {
        NewVersion { id: id("aaaa", 8), snapshot: Some((8, 5)) }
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

    /// The put was refused, and the version there is gone again.
    const LOST: Put = Put::Refused(None);

    /// The put was refused, as version 8 of the table `uuid` is there.
    fn refused(uuid: &str) -> Put {
        Put::Refused(Some(id(uuid, 8)))
    }

    fn outcome(verdict: Verdict, newest: u64, above: &[u64]) -> Outcome {
        Outcome { verdict, newest: Some(id("aaaa", newest)), above: above.to_vec() }
    }

    fn gone(verdict: Verdict) -> Outcome {
        Outcome { verdict, newest: None, above: vec![] }
    }

    /// `files` and these versions of the table `uuid`.
    fn and(mut files: Files, uuid: &str, numbers: impl IntoIterator<Item = u64>) -> Files {
        files.extend(versions(uuid, numbers));
        files
    }

    #[test]
    fn a_listing_settles_a_commit_on_the_version_it_was_built_on() {
        let landed = |files: Files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        assert_eq!(landed(versions("aaaa", 6..=8)), (outcome(Verdict::Committed, 8, &[]), "list".into()));
        // The next one is another writer's.
        assert_eq!(landed(versions("aaaa", 6..=9)), (outcome(Verdict::Committed, 9, &[]), "list 9".into()));
        // Or a leftover, wherever it is.
        for left in [9, 12] {
            let expected = (outcome(Verdict::Committed, 8, &[left]), format!("list {left}"));
            assert_eq!(landed(and(versions("aaaa", 6..=8), "bbbb", [left])), expected);
        }
    }

    /// Someone deleted a version after the one the writer built on, and it took that number.
    #[test]
    fn a_number_that_was_free_by_hand_is_no_commit() {
        let judge = |put, newer: (u64, Vec<u8>)| {
            let files = versions("aaaa", 6..=8).into_iter().chain([newer]).collect();
            run(Check::new(base(), ours(), put), &[files]).0
        };
        for newest in [9, 12] {
            let log = version("aaaa", newest, &[], &[(8, 75)]);
            assert_eq!(judge(Put::Landed, log.clone()), gone(Verdict::Unknown(Doubt::Log)));
            assert_eq!(judge(Put::Unsure, log), outcome(Verdict::Outdated, newest, &[]));
            let snapshot = version("aaaa", newest, &[(3, 5)], &[]);
            assert_eq!(judge(Put::Landed, snapshot), outcome(Verdict::Outdated, newest, &[]));
        }
    }

    #[test]
    fn a_version_missing_from_the_listing_is_no_commit() {
        let landed = |listings: &[Files]| run(Check::new(base(), ours(), Put::Landed), listings);
        let without = versions("aaaa", 6..=7);
        let there = [without.clone(), without.clone(), versions("aaaa", 6..=8)];
        assert_eq!(landed(&there), (outcome(Verdict::Committed, 8, &[]), "list list list".into()));
        let unknown = gone(Verdict::Unknown(Doubt::Listings));
        assert_eq!(landed(&[without]), (unknown.clone(), "list list list list".into()));
        // The one after it says nothing about it either.
        assert_eq!(landed(&[and(versions("aaaa", 6..=7), "aaaa", [9])]).0, unknown);
        // Once expired, it is missing for good, and the newest one tells.
        let mut files = versions("aaaa", [89]);
        files.extend([version("aaaa", 90, &[(8, 5)], &[])]);
        assert_eq!(landed(&[files]).0, outcome(Verdict::Committed, 90, &[]));
    }

    #[test]
    fn a_refused_put_lost_the_race_if_nothing_was_deleted() {
        let run = |put, files: Files| run(Check::new(base(), ours(), put), &[files]);
        let theirs = Put::Refused(Some(VersionId::new(8, "aaaa", 81, Some(3))));
        let newest = Some(VersionId::new(8, "aaaa", 81, Some(3)));
        let lost = Outcome { newest, ..outcome(Verdict::Outdated, 8, &[]) };
        assert_eq!(run(theirs.clone(), versions("aaaa", 6..=8)), (lost, "list".into()));
        assert_eq!(run(theirs, versions("aaaa", 6..=9)), (outcome(Verdict::Outdated, 9, &[]), "list 9".into()));
        // The file is gone again: a leftover that another writer removed.
        assert_eq!(run(LOST, versions("aaaa", 6..=7)), (outcome(Verdict::Outdated, 7, &[]), "list".into()));
        // A leftover is in the way, whether the listing has it or not.
        let foreign = refused("bbbb");
        assert_eq!(run(foreign.clone(), versions("aaaa", 6..=7)).0, outcome(Verdict::Outdated, 7, &[8]));
        let files = and(versions("aaaa", 6..=7), "bbbb", 8..=10);
        assert_eq!(run(foreign, files), (outcome(Verdict::Outdated, 7, &[10, 9, 8]), "list 10 9".into()));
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
        for put in [Put::Landed, LOST, refused("aaaa"), Put::Unsure] {
            // It has our snapshot, or another one with our sequence number, or neither.
            assert_eq!(judge(put.clone(), &[(8, 5), (9, 90)], &[]), Verdict::Committed);
            assert_eq!(judge(put.clone(), &[(3, 5), (9, 90)], &[(70, 80)]), Verdict::Outdated);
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
        let setting = || NewVersion { snapshot: None, ..ours() };
        let expired = Verdict::Unknown(Doubt::Expired);
        assert_eq!(judge(setting(), Put::Landed, &[(3, 5)], &[(8, 80)]), Verdict::Committed);
        assert_eq!(judge(setting(), Put::Landed, &[(3, 5)], &[]), expired);
        assert_eq!(judge(setting(), LOST, &[(3, 5)], &[(8, 79)]), Verdict::Outdated);
        assert_eq!(judge(setting(), LOST, &[(3, 5)], &[(8, 80)]), expired);
        // Sequence number 0 (Iceberg format version 1) is every snapshot's.
        let v1 = NewVersion { snapshot: Some((8, 0)), ..ours() };
        assert_eq!(judge(v1, Put::Landed, &[(3, 0)], &[]), expired);
    }

    #[test]
    fn files_of_other_tables_prove_nothing() {
        let landed = |files: Files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        // Right after the next version: read, and passed over.
        let mut files = and(versions("aaaa", 5..=9), "bbbb", [10]);
        assert_eq!(landed(files.clone()), (outcome(Verdict::Committed, 9, &[10]), "list 10 9".into()));
        // The version before is gone, and the newest one of the table's own tells.
        files.remove(&7);
        files.extend([version("aaaa", 9, &[], &[(8, 80)])]);
        assert_eq!(landed(files), (outcome(Verdict::Committed, 9, &[10]), "list 10 9 6 5".into()));
    }

    #[test]
    fn a_table_is_only_gone_if_two_listings_and_a_read_say_so() {
        let landed = |listings: &[Files]| run(Check::new(base(), ours(), Put::Landed), listings);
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
        assert_eq!(check.next(), Step::Done(gone(Verdict::Unknown(Doubt::Listings))));
    }

    /// Writers of a dropped table must not go on from each other's leftovers.
    #[test]
    fn a_leftover_is_not_the_table() {
        let landed = |files: &Files| run(Check::new(base(), ours(), Put::Landed), std::slice::from_ref(files)).0;
        for new_table in [1..=1, 1..=4, 1..=7, 1..=8] {
            for left in [vec![8], vec![9], vec![12], vec![9, 12]] {
                let files = and(versions("bbbb", new_table.clone()), "aaaa", left.clone());
                let found = run(Check::find(base()), std::slice::from_ref(&files)).0;
                assert_eq!(found, gone(Verdict::Replaced), "{new_table:?} and {left:?}");
                assert_eq!(landed(&and(files, "aaaa", [8])), gone(Verdict::Replaced), "{new_table:?} and {left:?}");
            }
        }
        // One that says it has the writer's version, as a writer of an older Timelake built on it.
        let mut files = and(versions("bbbb", 1..=7), "aaaa", [8]);
        files.extend([version("aaaa", 9, &[(8, 5)], &[(8, 80)])]);
        assert_eq!(landed(&files), gone(Verdict::Replaced));
        // Another version 7, of the same table: not the one the writer built on.
        let other = VersionId { updated_ms: 71, ..base() };
        let files = and(versions("bbbb", 1..=4), "aaaa", [7]);
        assert_eq!(run(Check::find(other.clone()), std::slice::from_ref(&files)).0, gone(Verdict::Replaced));
        let files = and(files, "aaaa", [8, 9]);
        assert_eq!(run(Check::new(other, ours(), Put::Landed), &[files]).0, gone(Verdict::Replaced));
    }

    /// Without the version it built on, a writer reads down from the newest one until two in a row
    /// are the table's.
    #[test]
    fn the_newest_version_follows_one_of_its_table() {
        let find = |files: Files| run(Check::find(base()), &[files]);
        let newest = |newest, asked: &str| (outcome(Verdict::Outdated, newest, &[]), asked.to_string());
        assert_eq!(find(versions("aaaa", 88..=90)), newest(90, "list 90 89"));
        // Someone deleted a version, or all of them but the first, which is the table's in any case.
        assert_eq!(find(versions("aaaa", [87, 88, 90])), newest(90, "list 90 88 87"));
        assert_eq!(find(versions("aaaa", [1, 90])), newest(90, "list 90 1"));
        // Or all of them: another writer of a dropped table could have left this one.
        let alone = gone(Verdict::Unknown(Doubt::Alone(90)));
        assert_eq!(find(versions("aaaa", [90])), (alone.clone(), "list 90".into()));
        assert_eq!(find(versions("aaaa", [80, 90])), (alone, "list 90 80".into()));
        // Another writer built on the version put, and the one before has expired.
        let landed = |files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        assert_eq!(landed(versions("aaaa", 8..=9)), (outcome(Verdict::Committed, 9, &[]), "list 9".into()));
        // A store that doesn't say whether the version before is the same.
        let mut check = Check::new(base(), ours(), Put::Landed);
        check.listed(6..=9, false);
        for version in [9, 7] {
            assert_eq!(check.next(), Step::Read(version));
            check.read(versions("aaaa", [version]).get(&version).map(Vec::as_slice));
        }
        assert_eq!(check.next(), Step::Done(outcome(Verdict::Committed, 9, &[])));
    }

    #[test]
    fn the_newest_version_to_go_on_from() {
        let find = |files: Files| run(Check::find(base()), &[files]);
        assert_eq!(find(versions("aaaa", 6..=7)), (outcome(Verdict::Outdated, 7, &[]), "list".into()));
        assert_eq!(find(versions("aaaa", 6..=8)), (outcome(Verdict::Outdated, 8, &[]), "list 8".into()));
        let files = and(versions("aaaa", 6..=7), "bbbb", 8..=9);
        assert_eq!(find(files), (outcome(Verdict::Outdated, 7, &[9, 8]), "list 9 8".into()));
        // The version before is gone, and other tables left files above the newest one.
        let files = and(versions("aaaa", 88..=89), "bbbb", [90, 92]);
        assert_eq!(find(files), (outcome(Verdict::Outdated, 89, &[92, 90]), "list 92 90 89 88".into()));
        // Another table is there, with many versions: two of them and the lowest are enough. But not to
        // delete what a version references, which expired long ago.
        let files = versions("bbbb", 1..=500);
        assert_eq!(find(files.clone()), (gone(Verdict::Replaced), "list 500 499 7".into()));
        assert_eq!(verdict(Put::Landed, &files), Verdict::Unknown(Doubt::Foreign));
        let files = and(versions("bbbb", 89..=500), "aaaa", [8]);
        assert_eq!(find(files), (gone(Verdict::Replaced), "list 500 499 89".into()));
    }

    /// Timelake 0.7.0 and older don't check, and can leave several versions in a row.
    #[test]
    fn several_leftovers_are_not_a_table() {
        let find = |files: Files, unchanged| {
            let (mut check, mut asked) = (Check::find(base()), vec![]);
            loop {
                match check.next() {
                    Step::List => check.listed(files.keys().copied(), unchanged),
                    Step::Read(v) => {
                        asked.push(v);
                        check.read(files.get(&v).map(Vec::as_slice));
                    }
                    Step::Done(outcome) => return (outcome, asked),
                }
            }
        };
        // The version before is there, as a file with that `ETag`, or it isn't known to be.
        let files = and(versions("aaaa", 6..=7), "bbbb", 8..=10);
        assert_eq!(find(files.clone(), true), (outcome(Verdict::Outdated, 7, &[10, 9, 8]), vec![10, 9, 8]));
        assert_eq!(find(files, false), (outcome(Verdict::Outdated, 7, &[10, 9, 8]), vec![10, 9, 7, 8]));
        // It has expired.
        let files = and(versions("aaaa", 87..=89), "bbbb", 90..=92);
        let found = outcome(Verdict::Outdated, 89, &[92, 91, 90]);
        assert_eq!(find(files.clone(), false), (found.clone(), vec![92, 91, 87, 90, 89, 88]));
        // Its number, or others that were free, were taken again.
        for left in [7..=7, 8..=8, 7..=9] {
            assert_eq!(find(and(files.clone(), "bbbb", left.clone()), false).0, found, "{left:?}");
        }
        // Someone deleted a version, or the newest one.
        let files = and(versions("aaaa", [86, 87, 89]), "bbbb", 90..=91);
        assert_eq!(find(files, false).0, outcome(Verdict::Outdated, 89, &[91, 90]));
        let files = and(versions("aaaa", 86..=88), "bbbb", 90..=91);
        assert_eq!(find(files, false).0, outcome(Verdict::Outdated, 88, &[91, 90]));
        // Another table, with one that a writer of the first left above it, and not the one before.
        let files = and(versions("bbbb", 1..=20), "aaaa", [22]);
        assert_eq!(find(files, false).0, gone(Verdict::Replaced));
        let mut files = versions("bbbb", 8..=20);
        files.extend([(7, version("aaaa", 6, &[], &[]).1)]);
        assert_eq!(find(files, false), (gone(Verdict::Replaced), vec![20, 19, 7]));
    }

    #[test]
    fn what_cannot_be_read_is_no_reason_to_delete() {
        let mut files = versions("aaaa", [89]);
        for unreadable in [&b"not json"[..], b"{}"] {
            files.insert(90, unreadable.to_vec());
            assert_eq!(verdict(Put::Landed, &files), Verdict::Unknown(Doubt::Unreadable(90)));
        }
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
        let back = |failed, found: Result<Option<&[u8]>, &str>| Put::read_back(failed, &found, ours, 8);
        let there = |uuid| Put::Refused(Some(VersionId::new(8, uuid, 0, None)));
        for failed in [false, true] {
            assert_eq!(back(failed, Ok(Some(ours))), Put::Landed);
            assert_eq!(back(failed, Ok(Some(br#"{"table-uuid": "aaaa"}"#))), there("aaaa"));
            assert_eq!(back(failed, Ok(Some(br#"{"table-uuid": "bbbb"}"#))), there("bbbb"));
            assert_eq!(back(failed, Ok(Some(b"?"))), LOST);
            assert_eq!(back(failed, Err("timeout")), Put::Unsure);
        }
        assert_eq!(back(false, Ok(None)), LOST, "it may have expired since");
        assert_eq!(back(true, Ok(None)), Put::Unsure);
    }
}
