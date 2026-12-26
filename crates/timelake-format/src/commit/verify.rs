//! Whether a version a writer just put is one of its table (spec 2).
//!
//! Creating `vN+1.metadata.json` where there is none is a commit only while version N is the
//! table's newest. The file is also absent where it was deleted: expiry deletes the oldest metadata
//! files, and dropping a table deletes all of them. A writer that held version N through that gets
//! its file written, but far below the newest version, where nobody reads it. So a writer lists the
//! metadata files after the put, and acknowledges the commit, updates the hint and the head, and
//! deletes files only once a [`Check`] says [`Verdict::Committed`].
//!
//! The highest number is the newest version. No number is used twice: a table that is dropped leaves
//! a marker under the number after its last version, and one created under its name goes on from
//! there ([`Dropped`]). So the other writers' files are either versions of the table, or below its
//! newest one, and a writer never has to delete any but its own.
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
//!
//! That version N is still there isn't enough by itself: an expiry that was cut short can have deleted
//! N+1 and not N.
//!
//! "Already exists" isn't enough for a lost race either, even if another writer's file is under the name.
//! Something on the way can have sent the put twice: then the first one landed, its version expired, and a
//! writer as far behind has put its own file there. The same rules tell: if the newest log lists N+1, or if
//! there is nothing newer than N+2, the name was never deleted, and the file there is the commit. Or the
//! newest version shows that the snapshot isn't the table's, by its sequence number, which a table gives to
//! one snapshot only.
//!
//! If the newest version doesn't tell, N+2 may: it was built on the table's N+1, so its log lists that one. It is
//! often still there for a writer that was idle, since the files of versions stay until an expiry deletes them.
//!
//! One case breaks the rule: a table that was dropped without a marker, by Timelake 0.7.0, by another
//! engine, or by deleting its files. The next table starts at version 1 then, and what a writer of the
//! old one puts, if it stops before this check or doesn't have it, is above. Such a file can't be told
//! from one of a table that was created again, so nothing is deleted: the error names the file ([`other_table`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use super::dropped::Dropped;
use super::put::Put;
use super::versions::{Facts, VersionId, is_table};
use crate::layout::metadata_uri;
use crate::metadata::Metadata;

/// A version a writer put on top of another, and what tells it from one of the same number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewVersion {
    /// Which one it is. The metadata log of the versions after it records its `last-updated-ms`.
    pub id: VersionId,
    /// The id and sequence number of the snapshot it adds, if it adds one.
    pub snapshot: Option<(i64, i64)>,
    /// That snapshot's manifest list, which tells it from one of an earlier attempt of the same commit: they have the
    /// same id.
    pub manifest_list: Option<String>,
}

/// What became of a [`NewVersion`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It is a version of the table.
    Committed,
    /// Another writer committed the version of its number, so the writer lost the race. If its file
    /// is there all the same, it took the name of a deleted version.
    Outdated,
    /// The newest version is another table's ([`other_table`]), and the writer's isn't there, or
    /// is beside it.
    Replaced,
    /// The table was dropped.
    Dropped,
    /// It is a version of the table, which was dropped since, and whose files are kept. What the version references
    /// must stay.
    Kept,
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
    /// The table has the snapshot of an earlier attempt of this commit.
    Attempt,
    /// The table's log has another version of this number, though this one could be put.
    Log,
    /// Newer versions say nothing about this one any more.
    Expired,
    /// The version follows the one it was built on, and the newest one is another table's.
    OtherTable,
}

impl fmt::Display for Doubt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Failed => "the write failed or was refused, and the version isn't there, but may still arrive",
            Self::Unreadable(version) => {
                return write!(f, "v{version}.metadata.json isn't the metadata of a table with a table-uuid");
            }
            Self::Listings => "the listings of the metadata files don't agree with each other, or with the files",
            Self::Attempt => "the table has the snapshot of an earlier attempt of this commit",
            Self::Log => "the metadata log of a newer version has another version of this number",
            Self::Expired => "the table is many versions further, and no longer says whether this one is among them",
            Self::OtherTable => "the newest version is another table's",
        })
    }
}

/// What a [`Check`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// What became of the version.
    pub verdict: Verdict,
    /// The newest version when the metadata files were listed: one of the table, to go on from, or
    /// another table's: with [`Verdict::Replaced`] and [`Doubt::OtherTable`], and if one was created since a drop that
    /// kept the files of the writer's table.
    pub newest: Option<VersionId>,
}

/// The error of a writer that has version `base` of the table at `location`, and finds `newest`, of
/// another table, as the newest version. It says what to do in either case, since the files don't
/// tell which one it is.
pub fn other_table(location: &str, base: &VersionId, newest: Option<&VersionId>) -> String {
    let (version, uuid) = (base.version, &base.table_uuid);
    let Some(newest) = newest else {
        return format!("the table was dropped and created again since version {version} was loaded; load it again");
    };
    format!(
        "{} is of another table (table-uuid {}) than version {version}, which was loaded before (table-uuid {uuid}). \
         If the table was dropped and created again since, load it again. If {} was dropped before {uuid} was created, \
         a process still writes to it, as Timelake 0.7.0 and older do: stop that process, and delete this file and the \
         other metadata files with its table-uuid by hand",
        metadata_uri(location, newest.version),
        newest.table_uuid,
        newest.table_uuid,
    )
}

/// What a writer reports for [`Verdict::Kept`]. It isn't "dropped": after that error, callers delete what they wrote.
pub const COMMITTED_AND_KEPT: &str =
    "the table was dropped since, and its files were kept. This version is one of them, with what it added";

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

/// Looks for the newest version of the table a writer built on, and judges by it what became of the
/// version it put. These are the rules only: the writer does what [`Check::next`] asks for, until it
/// is [`Step::Done`].
#[derive(Clone, Debug)]
pub struct Check {
    base: VersionId,
    /// The version put on top of `base`, and how that went. `None`: only look for the newest one.
    put: Option<(NewVersion, Put)>,
    next: Step,
    listings: usize,
    /// Every version listed, with the size of its metadata file in bytes.
    listed: BTreeMap<u64, u64>,
    /// What the metadata file asked for is to tell.
    reading: Reading,
    /// Whether the file of `base` is the one the writer built on.
    base_unchanged: bool,
    /// Versions of another table without the one before them, which aren't the newest version.
    beside: BTreeSet<u64>,
    /// Whether a listing before had neither `base` nor a newer version.
    gone: bool,
    /// Set once a marker says that the writer's table was dropped and its files kept.
    kept: Option<Kept>,
}

/// The writer's table was dropped and its files kept: the versions in [`Check::listed`] are those below the marker.
#[derive(Clone, Debug)]
struct Kept {
    /// The newest version, if it is another table's.
    newest: Option<VersionId>,
}

/// What a [`Check`] asks a metadata file for.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reading {
    /// The newest version, or the one the writer built on.
    Table,
    /// Whether the writer's table was dropped: this may be the marker. The newest version is this one, of
    /// another table, or a marker (`None`).
    Marker(Option<VersionId>),
    /// Whether the marker of version `marker` is right: the file is the first one above it.
    AfterMarker {
        marker: u64,
        /// Whether it says that the files of the writer's table are kept.
        keeps: bool,
        /// As for `Marker`.
        newest: Option<VersionId>,
    },
    /// Which version the one after the writer's was built on. The newest version is this one, and doesn't tell.
    Next(VersionId),
}

impl Check {
    /// The check of `new`, built on `base`, whose put went as `put` says.
    pub fn new(base: VersionId, new: NewVersion, put: Put) -> Self {
        Self { put: Some((new, put)), ..Self::find(base) }
    }

    /// The check of `new`, built on `base`, whose put was [refused](Put::Refused), by the `newest` version of the table,
    /// loaded since. It asks for no listing, and only for a file if that version doesn't tell.
    pub fn refused(base: VersionId, new: NewVersion, newest: u64, metadata: &Metadata) -> Self {
        let mut check = Self::new(base, new, Put::Refused);
        check.next = Facts::of(metadata).map_or(Self::unknown(Doubt::Expired), |facts| check.judge(newest, &facts));
        check
    }

    /// Finds the newest version of the table that `base` is a version of, to go on from
    /// ([`Verdict::Outdated`]).
    pub fn find(base: VersionId) -> Self {
        Self {
            base,
            put: None,
            next: Step::List,
            listings: 0,
            listed: BTreeMap::new(),
            reading: Reading::Table,
            base_unchanged: false,
            beside: BTreeSet::new(),
            gone: false,
            kept: None,
        }
    }

    /// Every version in the last listing.
    pub fn into_listed(self) -> BTreeSet<u64> {
        self.listed.into_keys().collect()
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

    fn landed(&self) -> bool {
        self.put() == Some(&Put::Landed)
    }

    /// Takes the versions listed after the put with their sizes in bytes, and whether the file of the version
    /// before is still the one the writer built on (`false` if that isn't known).
    pub fn listed(&mut self, versions: impl IntoIterator<Item = (u64, u64)>, base_unchanged: bool) {
        self.listings += 1;
        self.base_unchanged = base_unchanged;
        self.listed = versions.into_iter().collect();
        self.reading = Reading::Table;
        self.kept = None;
        let next = self.look();
        self.next = self.if_kept(next);
    }

    /// Takes the metadata file of the version asked for, `None` if it is gone.
    pub fn read(&mut self, metadata: Option<&[u8]>) {
        let Step::Read(version) = self.next else { return };
        let next = match (metadata, self.reading.clone()) {
            (None, Reading::Table) if self.gone && version == self.base.version => self.table_gone(),
            (None, Reading::Next(_)) => Self::unknown(Doubt::Expired),
            // Deleted since it was listed: others are committing that fast.
            (None, _) => self.list_again(),
            (Some(file), Reading::Table) => self.table(version, file),
            (Some(file), Reading::Marker(newest)) => self.marker(version, file, newest),
            (Some(file), Reading::Next(newest)) => self.next_version(file, newest),
            (Some(file), Reading::AfterMarker { marker, keeps, newest }) => {
                // What reserves the place of the next table can be right above the marker.
                if is_table(&self.base.table_uuid, file) == Some(false) || Dropped::read(file).is_some() {
                    self.dropped(marker, keeps, newest)
                } else {
                    Self::other_table(newest)
                }
            }
        };
        self.next = self.if_kept(next);
    }

    /// What `step` means if the writer's table was dropped and its files kept: they are judged as if it was there.
    fn if_kept(&self, step: Step) -> Step {
        let (Some(Kept { newest }), Step::Done(Outcome { verdict, .. })) = (&self.kept, &step) else { return step };
        let verdict = match verdict {
            Verdict::Committed => Verdict::Kept,
            Verdict::Outdated if newest.is_some() => Verdict::Replaced,
            Verdict::Outdated => Verdict::Dropped,
            // All of the table's versions are there, so its last one should be.
            Verdict::Replaced | Verdict::Dropped => Verdict::Unknown(Doubt::Listings),
            Verdict::Kept | Verdict::Unknown(_) => *verdict,
        };
        Step::Done(Outcome { verdict, newest: newest.clone() })
    }

    /// The newest version listed, other than those of another table beside it.
    fn newest_listed(&self) -> Option<u64> {
        self.listed.keys().rev().copied().find(|version| !self.beside.contains(version))
    }

    /// Goes on with the newest version listed.
    fn look(&mut self) -> Step {
        let (own, base) = (self.own(), self.base.version);
        if !self.base_unchanged && self.listed.contains_key(&base) {
            return Step::Read(base);
        }
        match self.newest_listed() {
            Some(newest) if newest > own || (newest == own && !self.landed()) => match self.put() {
                // Read when the put had no clear answer. Nothing was deleted that the writer could have taken
                // the name of.
                Some(Put::Unsure(Some(theirs))) if newest == own && self.base_unchanged => {
                    let same = theirs.table_uuid == self.base.table_uuid;
                    Self::done(if same { Verdict::Outdated } else { Verdict::Replaced }, theirs.clone())
                }
                _ => Step::Read(newest),
            },
            Some(newest) if newest >= base && self.base_unchanged => self.at_base(),
            _ => self.no_version(),
        }
    }

    /// Takes the metadata file of the newest version listed, or of the one the writer built on.
    fn table(&mut self, version: u64, file: &[u8]) -> Step {
        match Facts::read(file) {
            Some(facts) if version == self.base.version => self.base(&facts),
            Some(facts) => self.newest(version, &facts),
            None if Dropped::read(file).is_none() => Self::unknown(Doubt::Unreadable(version)),
            // The version the writer built on has expired, and a slow drop put its marker there.
            None if self.newest_listed() > Some(version) => {
                self.listed.remove(&version);
                self.look()
            }
            None => self.marker(version, file, None),
        }
    }

    /// Takes `facts`, the metadata of the newest version listed, which isn't the one put.
    fn newest(&mut self, version: u64, facts: &Facts) -> Step {
        if facts.is_table(&self.base.table_uuid) {
            return self.judge(version, facts);
        }
        let own = self.own();
        if version != own && !self.listed.contains_key(&version.saturating_sub(1)) {
            self.beside.insert(version);
            return self.look();
        }
        let theirs = facts.id(version);
        // The file that refused the put was never deleted.
        let is_lost = self.put() == Some(&Put::Refused) && version <= own.saturating_add(1);
        if self.put.is_none() || is_lost {
            return Self::done(Verdict::Replaced, theirs);
        }
        // The version put may be the table's all the same, unless the table was dropped.
        self.marker_below(version, Some(&theirs)).unwrap_or_else(|| Self::other_table(Some(theirs)))
    }

    /// Asks for the newest file below `version` that can be a marker, down to the version put. The newest version is
    /// `newest`, of another table, or a marker.
    fn marker_below(&mut self, version: u64, newest: Option<&VersionId>) -> Option<Step> {
        let mut below = self.listed.range(..version).rev().take_while(|&(&version, _)| version >= self.own());
        let (&marker, _) = below.find(|&(_, &bytes)| bytes <= Dropped::MAX_BYTES)?;
        self.reading = Reading::Marker(newest.cloned());
        Some(Step::Read(marker))
    }

    /// Takes the metadata file of version `version`, which may be the marker of the writer's table. The newest version is
    /// `newest`, of another table, or a marker, maybe this one.
    fn marker(&mut self, version: u64, file: &[u8], newest: Option<VersionId>) -> Step {
        let Some(marker) = Dropped::read(file) else { return Self::other_table(newest) };
        let uuid = marker.table_uuid.as_deref();
        let keeps = marker.files_kept && uuid.is_none_or(|uuid| uuid.eq_ignore_ascii_case(&self.base.table_uuid));
        // A later table was dropped without its files, so those of the writer's may be there, too. And what reserves a
        // place repeats the marker below it, which is the one of the drop.
        if (marker.files_kept && !keeps || marker.reserved_for.is_some())
            && let Some(below) = self.marker_below(version, newest.as_ref())
        {
            return below;
        }
        // A drop that was slow can have put its marker below the newest version, and not removed it yet. The
        // versions above it are the table's then.
        let after = self.listed.keys().copied().find(|&v| v > version && !self.beside.contains(&v));
        match after.filter(|&after| newest.as_ref().is_none_or(|newest| newest.version != after)) {
            Some(after) => {
                self.reading = Reading::AfterMarker { marker: version, keeps, newest };
                Step::Read(after)
            }
            None => self.dropped(version, keeps, newest),
        }
    }

    /// The writer's table was dropped with `marker`. If that `keeps` the files, the last version of the table is the
    /// newest one below, and tells what became of the one put. Otherwise all files of the table go.
    fn dropped(&mut self, marker: u64, keeps: bool, newest: Option<VersionId>) -> Step {
        // Where the marker is, or below, the version put never was one of the table's.
        if keeps && self.put.is_some() && marker > self.own() {
            self.kept = Some(Kept { newest });
            self.listed.retain(|&version, _| version < marker);
            self.reading = Reading::Table;
            return self.look();
        }
        let verdict = if newest.is_some() { Verdict::Replaced } else { Verdict::Dropped };
        Step::Done(Outcome { verdict, newest })
    }

    /// The outcome if the newest version is another table's, and nothing says that the writer's was dropped.
    fn other_table(newest: Option<VersionId>) -> Step {
        Step::Done(Outcome { verdict: Verdict::Unknown(Doubt::OtherTable), newest })
    }

    /// Takes `facts`, the metadata listed or read under the number of the version the writer built on.
    fn base(&mut self, facts: &Facts) -> Step {
        let found = facts.id(self.base.version);
        if found == self.base {
            if self.gone {
                return Self::unknown(Doubt::Listings);
            }
            self.base_unchanged = true;
            self.look()
        } else if found.table_uuid == self.base.table_uuid {
            Self::unknown(Doubt::Listings)
        } else if self.newest_listed().filter(|&v| v != self.own() || !self.landed()) > Some(self.base.version) {
            // The writer's table was dropped, or has gone on, and another one's process put its version where
            // that of the base had expired. The newest version tells.
            self.listed.remove(&self.base.version);
            self.look()
        } else {
            Self::done(Verdict::Replaced, found)
        }
    }

    /// The version the writer built on is there, and none after it but the writer's own.
    fn at_base(&self) -> Step {
        match &self.put {
            // Nobody deletes the version after one that is still there.
            Some((_, Put::Landed)) if !self.listed.contains_key(&self.own()) => self.list_again(),
            Some((new, Put::Landed)) => Self::done(Verdict::Committed, new.id.clone()),
            Some((_, Put::Refused)) | None => Self::done(Verdict::Outdated, self.base.clone()),
            Some((_, Put::Unsure(_))) => Self::unknown(Doubt::Failed),
        }
    }

    /// Judges by `facts`, the metadata of version `found`: the table's newest besides the one put.
    fn judge(&mut self, found: u64, facts: &Facts) -> Step {
        let (own, id) = (self.own(), facts.id(found));
        let Some((new, put)) = &self.put else { return Self::done(Verdict::Outdated, id) };
        let landed = *put == Put::Landed;
        let logged = facts.logged(own);
        match logged.map(|entry| entry.timestamp_ms == new.id.updated_ms) {
            Some(true) if landed => return Self::done(Verdict::Committed, id),
            // A listed version was never deleted, so the one that landed is it. If it isn't, then
            // another program changed the files.
            Some(false) if landed => return Self::unknown(Doubt::Log),
            Some(false) => return Self::done(Verdict::Outdated, id),
            // Two writers may have built their versions in the same millisecond.
            Some(true) | None => {}
        }
        if let Some(step) = by_snapshots(new, facts, &id) {
            return step;
        }
        let next = found <= own.saturating_add(1);
        match put {
            Put::Landed if next && self.listed.contains_key(&own) => Self::done(Verdict::Committed, id),
            Put::Landed if next => self.list_again(),
            // The file that was read there is the table's own version: nobody has deleted one of that number. Or the
            // snapshot would have got a number that none has had yet.
            Put::Refused if next || logged.is_some() || never_given(new, facts) => Self::done(Verdict::Outdated, id),
            // The table's own version was read there, and nobody has deleted one of that number.
            Put::Unsure(Some(theirs)) if next && theirs.table_uuid == self.base.table_uuid => {
                Self::done(Verdict::Outdated, id)
            }
            Put::Unsure(_) if found == own && id.updated_ms != new.id.updated_ms => Self::done(Verdict::Outdated, id),
            _ => {
                self.reading = Reading::Next(id);
                Step::Read(own.saturating_add(1))
            }
        }
    }

    /// Judges by `file`, the metadata file of the version after the one put, when the `newest` one doesn't tell.
    fn next_version(&self, file: &[u8], newest: VersionId) -> Step {
        let of_table = Facts::read(file).filter(|facts| facts.is_table(&self.base.table_uuid));
        let (Some(facts), Some((new, _))) = (of_table, &self.put) else { return Self::unknown(Doubt::Expired) };
        if let Some(step) = by_snapshots(new, &facts, &newest) {
            return step;
        }
        match facts.logged(self.own()) {
            Some(entry) if entry.timestamp_ms != new.id.updated_ms => Self::done(Verdict::Outdated, newest),
            // Two writers may have built their versions in the same millisecond.
            _ => Self::unknown(Doubt::Expired),
        }
    }

    /// Neither the version the writer built on nor a newer one is there. With so many files that a
    /// listing takes several requests, versions committed and expired in between can hide every newer
    /// one, so a second listing and the version before have to agree.
    fn no_version(&mut self) -> Step {
        if self.put() == Some(&Put::Unsure(None)) {
            return Self::unknown(Doubt::Failed);
        }
        if self.gone {
            return Step::Read(self.base.version);
        }
        self.gone = true;
        self.list_again()
    }

    /// Somebody deleted the table's files, and not with [`Dropped`] in their place.
    fn table_gone(&self) -> Step {
        let others = self.listed.keys().any(|&version| version != self.own() || !self.landed());
        let verdict = if others { Verdict::Replaced } else { Verdict::Dropped };
        Step::Done(Outcome { verdict, newest: None })
    }

    fn list_again(&self) -> Step {
        if self.listings < MAX_LISTINGS { Step::List } else { Self::unknown(Doubt::Listings) }
    }

    fn unknown(doubt: Doubt) -> Step {
        Step::Done(Outcome { verdict: Verdict::Unknown(doubt), newest: None })
    }

    fn done(verdict: Verdict, newest: VersionId) -> Step {
        Step::Done(Outcome { verdict, newest: Some(newest) })
    }
}

/// The outcome, if the snapshots in the `facts` of a later version of the table tell what became of `new`. Its `newest`
/// version is that one, or one after it.
fn by_snapshots(new: &NewVersion, facts: &Facts, newest: &VersionId) -> Option<Step> {
    let (ours, number) = new.snapshot?;
    if let Some(found) = facts.snapshots.iter().find(|s| s.snapshot_id == ours) {
        // No attempt begins before the one before it is known to have failed. If one is there all the same, its files
        // must stay.
        let another = found.manifest_list.is_some() && found.manifest_list != new.manifest_list;
        let committed = || Check::done(Verdict::Committed, newest.clone());
        return Some(if another { Check::unknown(Doubt::Attempt) } else { committed() });
    }
    // Each snapshot of a table has a sequence number of its own.
    let given = number > 0 && facts.snapshots.iter().any(|s| s.sequence_number == number);
    given.then(|| Check::done(Verdict::Outdated, newest.clone()))
}

/// Whether the table, by the `facts` of a version of it, has given no snapshot the sequence number of `new`'s yet.
fn never_given(new: &NewVersion, facts: &Facts) -> bool {
    new.snapshot.is_some_and(|(_, number)| facts.last_sequence_number.is_some_and(|last| last < number))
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
            .map(|(id, n)| {
                let list = format!("s3://b/t/{id}-{n}");
                serde_json::json!({"snapshot-id": id, "sequence-number": n, "summary": {}, "manifest-list": list})
            })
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
        NewVersion { id: id("aaaa", 8), snapshot: Some((8, 5)), manifest_list: Some("s3://b/t/8-5".into()) }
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
                    check.listed(sizes(files), unchanged);
                }
                Step::Read(v) => {
                    asked.push(v.to_string());
                    check.read(listings[at.min(listings.len() - 1)].get(&v).map(Vec::as_slice));
                }
                Step::Done(outcome) => return (outcome, asked.join(" ")),
            }
        }
    }

    /// The sizes of `files`, as if the metadata of the tables were as long as it is.
    fn sizes(files: &Files) -> Vec<(u64, u64)> {
        files.iter().map(|(&v, file)| (v, if Dropped::read(file).is_some() { 100 } else { 5000 })).collect()
    }

    /// The verdict on version 8 with these files there.
    fn verdict(put: Put, files: &Files) -> Verdict {
        run(Check::new(base(), ours(), put), std::slice::from_ref(files)).0.verdict
    }

    /// The put had no clear answer, and its file isn't there.
    const UNSURE: Put = Put::Unsure(None);

    /// The put had no clear answer, and version 8 of the table `uuid` is there.
    fn there(uuid: &str) -> Put {
        Put::Unsure(Some(id(uuid, 8)))
    }

    fn outcome(verdict: Verdict, newest: u64) -> Outcome {
        Outcome { verdict, newest: Some(id("aaaa", newest)) }
    }

    /// The verdict, with version `newest` of the table `bbbb` as the newest one.
    fn theirs(verdict: Verdict, newest: u64) -> Outcome {
        Outcome { verdict, newest: Some(id("bbbb", newest)) }
    }

    fn doubt() -> Verdict {
        Verdict::Unknown(Doubt::OtherTable)
    }

    fn gone(verdict: Verdict) -> Outcome {
        Outcome { verdict, newest: None }
    }

    /// `files` and these versions of the table `uuid`.
    fn and(mut files: Files, uuid: &str, numbers: impl IntoIterator<Item = u64>) -> Files {
        files.extend(versions(uuid, numbers));
        files
    }

    /// `files` and the marker of the table `uuid`, dropped at `version`.
    fn dropped(mut files: Files, uuid: &str, version: u64) -> Files {
        files.insert(version, Dropped::new(Some(uuid.into()), 5).to_json().into_bytes());
        files
    }

    #[test]
    fn a_listing_settles_a_commit_on_the_version_it_was_built_on() {
        let landed = |files: Files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        assert_eq!(landed(versions("aaaa", 6..=8)), (outcome(Verdict::Committed, 8), "list".into()));
        // The next one is another writer's.
        assert_eq!(landed(versions("aaaa", 6..=9)), (outcome(Verdict::Committed, 9), "list 9".into()));
        // The marker of a table dropped before is far below.
        let files = dropped(versions("aaaa", 6..=8), "bbbb", 3);
        assert_eq!(landed(files), (outcome(Verdict::Committed, 8), "list".into()));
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
            assert_eq!(judge(UNSURE, log), outcome(Verdict::Outdated, newest));
            let snapshot = version("aaaa", newest, &[(3, 5)], &[]);
            assert_eq!(judge(Put::Landed, snapshot), outcome(Verdict::Outdated, newest));
        }
    }

    #[test]
    fn a_version_missing_from_the_listing_is_no_commit() {
        let landed = |listings: &[Files]| run(Check::new(base(), ours(), Put::Landed), listings);
        let without = versions("aaaa", 6..=7);
        let there = [without.clone(), without.clone(), versions("aaaa", 6..=8)];
        assert_eq!(landed(&there), (outcome(Verdict::Committed, 8), "list list list".into()));
        let unknown = gone(Verdict::Unknown(Doubt::Listings));
        assert_eq!(landed(&[without]), (unknown.clone(), "list list list list".into()));
        // The one after it says nothing about it either.
        assert_eq!(landed(&[and(versions("aaaa", 6..=7), "aaaa", [9])]).0, unknown);
        // Once expired, it is missing for good, and the newest one tells.
        let mut files = versions("aaaa", [89]);
        files.extend([version("aaaa", 90, &[(8, 5)], &[])]);
        assert_eq!(landed(&[files]).0, outcome(Verdict::Committed, 90));
    }

    /// Version `v` of the table `aaaa`, whose snapshots have had sequence numbers up to `last`.
    fn numbered(v: u64, snapshots: &[(i64, i64)], log: &[(u64, i64)], last: i64) -> (u64, Vec<u8>) {
        let (_, file) = version("aaaa", v, snapshots, log);
        let mut metadata: serde_json::Value = serde_json::from_slice(&file).unwrap();
        metadata["last-sequence-number"] = last.into();
        (v, serde_json::to_vec(&metadata).unwrap())
    }

    #[test]
    fn a_refused_put_lost_the_race() {
        let run = |files: Files| run(Check::new(base(), ours(), Put::Refused), &[files]);
        assert_eq!(run(versions("aaaa", 6..=8)), (outcome(Verdict::Outdated, 8), "list 8".into()));
        assert_eq!(run(versions("aaaa", 6..=9)), (outcome(Verdict::Outdated, 9), "list 9".into()));
        // However far the table is by now, if its newest version tells.
        for (snapshots, log, last) in [
            (&[(3, 5)][..], &[][..], 90),
            (&[(9, 90)], &[(8, 75), (89, 890)], 90),
            // Of the same millisecond. No version of that number was ever deleted, so the one that was read is it.
            (&[], &[(8, 80)], 90),
            // Only versions without a snapshot.
            (&[(2, 4)], &[(89, 890)], 4),
        ] {
            for from in [6, 88] {
                let newest = numbered(90, snapshots, log, last);
                let files = versions("aaaa", from..=89).into_iter().chain([newest]);
                assert_eq!(run(files.collect()).0, outcome(Verdict::Outdated, 90), "{snapshots:?} {log:?}");
            }
        }
        // The file that was read is gone again: an outdated writer's, or a marker in the wrong place, that its writer removed.
        assert_eq!(run(versions("aaaa", 6..=7)), (outcome(Verdict::Outdated, 7), "list".into()));
        // It is another table's.
        assert_eq!(run(and(versions("aaaa", 6..=7), "bbbb", [8])), (theirs(Verdict::Replaced, 8), "list 8".into()));
        assert_eq!(run(versions("bbbb", 1..=9)).0, theirs(Verdict::Replaced, 9));
    }

    /// The request reached the store twice, though the writer sent it once. The first one landed, and that version has
    /// expired, or its snapshot too. The file that was read is of a writer that was as far behind.
    #[test]
    fn a_refused_put_that_nothing_tells_about_is_an_unknown_outcome() {
        let run = |new, newest| {
            let files = versions("aaaa", 88..=89).into_iter().chain([newest]).collect();
            run(Check::new(base(), new, Put::Refused), &[files]).0
        };
        let unknown = gone(Verdict::Unknown(Doubt::Expired));
        // The sequence number was given, and nothing says to which snapshot.
        for last in [5, 90] {
            assert_eq!(run(ours(), numbered(90, &[(9, 90)], &[(89, 890)], last)), unknown);
        }
        assert_eq!(run(ours(), version("aaaa", 90, &[(9, 90)], &[(89, 890)])), unknown, "it doesn't say up to where");
        let setting = || NewVersion { snapshot: None, ..ours() };
        assert_eq!(run(setting(), numbered(90, &[(9, 90)], &[(89, 890)], 4)), unknown);
        // Versions 9 and 10 are the first after which the one of that number can be gone.
        let at = |v| {
            let files = [version("aaaa", v, &[(9, 90)], &[])].into();
            self::run(Check::new(base(), ours(), Put::Refused), &[files]).0
        };
        assert_eq!((at(9), at(10)), (outcome(Verdict::Outdated, 9), unknown));
        // The newest one is another table's, and nothing says that the writer's was dropped.
        let files = versions("bbbb", 9..=10);
        assert_eq!(self::run(Check::new(base(), ours(), Put::Refused), &[files]).0, theirs(doubt(), 10));
    }

    #[test]
    fn a_refused_put_whose_snapshot_is_there_is_a_commit() {
        let run = |files: Files| run(Check::new(base(), ours(), Put::Refused), &[files]).0;
        let with = |files: Files, v| files.into_iter().chain([version("aaaa", v, &[(8, 5)], &[])]).collect();
        assert_eq!(run(with(versions("aaaa", 6..=7), 8)), outcome(Verdict::Committed, 8));
        assert_eq!(run(with(versions("aaaa", [89]), 90)), outcome(Verdict::Committed, 90));
    }

    #[test]
    fn another_version_of_that_number_settles_a_put_without_a_clear_answer() {
        let run = |put, files: Files| run(Check::new(base(), ours(), put), &[files]);
        let newest = VersionId::new(8, "aaaa", 81, Some(3));
        let lost = Outcome { newest: Some(newest.clone()), ..outcome(Verdict::Outdated, 8) };
        let put = Put::Unsure(Some(newest));
        assert_eq!(run(put.clone(), versions("aaaa", 6..=8)), (lost, "list".into()));
        assert_eq!(run(put, versions("aaaa", 6..=9)), (outcome(Verdict::Outdated, 9), "list 9".into()));
        // So does another table's, as long as the version before is there and nothing newer.
        let in_the_way = and(versions("aaaa", 6..=7), "bbbb", [8]);
        assert_eq!(run(there("bbbb"), in_the_way), (theirs(Verdict::Replaced, 8), "list".into()));
        assert_eq!(run(there("bbbb"), versions("aaaa", 6..=7)).0, gone(Verdict::Unknown(Doubt::Failed)));
        assert_eq!(run(there("bbbb"), and(versions("aaaa", 6..=7), "bbbb", 8..=10)).0, theirs(doubt(), 10));
        assert_eq!(run(there("bbbb"), versions("bbbb", 1..=9)).0, theirs(doubt(), 9));
    }

    #[test]
    fn a_put_that_failed_may_still_arrive() {
        let unsure = Verdict::Unknown(Doubt::Failed);
        assert_eq!(verdict(UNSURE, &versions("aaaa", 6..=7)), unsure);
        assert_eq!(verdict(UNSURE, &versions("bbbb", 1..=3)), unsure);
        assert_eq!(verdict(UNSURE, &Files::new()), unsure);
        // Version 8 is there now, and tells whose it is.
        let with =
            |snapshot| versions("aaaa", 6..=7).into_iter().chain([version("aaaa", 8, &[snapshot], &[])]).collect();
        assert_eq!(verdict(UNSURE, &with((8, 5))), Verdict::Committed);
        assert_eq!(verdict(UNSURE, &with((3, 5))), Verdict::Outdated);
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
        for put in [Put::Landed, UNSURE, there("aaaa")] {
            // It has our snapshot, or another one with our sequence number, or neither.
            assert_eq!(judge(put.clone(), &[(8, 5), (9, 90)], &[]), Verdict::Committed);
            assert_eq!(judge(put.clone(), &[(3, 5), (9, 90)], &[(70, 80)]), Verdict::Outdated);
            assert_eq!(judge(put, &[(9, 90)], &[(89, 80)]), expired);
        }
        // The snapshot has our id, and not our manifest list: it is of an earlier attempt.
        assert_eq!(judge(UNSURE, &[(8, 4), (9, 90)], &[]), Verdict::Unknown(Doubt::Attempt));
        // Its log has a version 8. If ours landed, then it is ours, or else something is wrong.
        assert_eq!(judge(Put::Landed, &[], &[(8, 80), (9, 90)]), Verdict::Committed);
        assert_eq!(judge(Put::Landed, &[], &[(8, 81)]), Verdict::Unknown(Doubt::Log));
        assert_eq!(judge(UNSURE, &[(8, 5)], &[(8, 81)]), Verdict::Outdated);
        // Another writer's may be of the same millisecond.
        assert_eq!(judge(UNSURE, &[(8, 5)], &[(8, 80)]), Verdict::Committed);
        assert_eq!(judge(UNSURE, &[(3, 5)], &[(8, 80)]), Verdict::Outdated);
        assert_eq!(judge(UNSURE, &[], &[(8, 80)]), expired);
    }

    /// The files of versions 9 and later haven't been deleted yet, or no more than version 8.
    #[test]
    fn the_next_version_tells_if_the_newest_does_not() {
        let judge = |new: NewVersion, put, next: (u64, Vec<u8>)| {
            let newest = numbered(90, &[(9, 90)], &[(89, 890)], 90);
            run(Check::new(base(), new, put), &[versions("aaaa", 88..=89).into_iter().chain([next, newest]).collect()])
        };
        let of = |snapshots: &[(i64, i64)], log: &[(u64, i64)]| version("aaaa", 9, snapshots, log);
        let setting = || NewVersion { snapshot: None, ..ours() };
        let unknown = gone(Verdict::Unknown(Doubt::Expired));
        for put in [Put::Landed, Put::Refused, UNSURE, there("aaaa")] {
            let found = |next| judge(ours(), put.clone(), next);
            let lost = outcome(Verdict::Outdated, 90);
            // It was built on another version 8 than the writer's.
            assert_eq!(found(of(&[], &[(7, 70), (8, 75)])), (lost.clone(), "list 90 9".into()), "{put:?}");
            assert_eq!(judge(setting(), put.clone(), of(&[(3, 5)], &[(8, 75)])).0, lost, "{put:?}");
            // Of the same millisecond: only the snapshot tells.
            assert_eq!(found(of(&[(8, 5), (9, 6)], &[(8, 80)])).0, outcome(Verdict::Committed, 90), "{put:?}");
            assert_eq!(found(of(&[(3, 5), (9, 6)], &[(8, 80)])).0, lost, "{put:?}");
            assert_eq!(found(of(&[], &[(8, 80)])).0, unknown, "{put:?}");
            assert_eq!(judge(setting(), put.clone(), of(&[(3, 5)], &[(8, 80)])).0, unknown, "{put:?}");
            // Its log says nothing, or it is another table's, or no version.
            assert_eq!(found(of(&[], &[(7, 70)])).0, unknown, "{put:?}");
            assert_eq!(found(version("bbbb", 9, &[], &[(8, 75)])).0, unknown, "{put:?}");
            assert_eq!(found((9, b"{}".to_vec())).0, unknown, "{put:?}");
        }
    }

    /// A writer that has loaded the newest version already gets the same answer, and needs no listing for it.
    #[test]
    fn a_refused_put_is_judged_the_same_by_a_version_loaded_since() {
        let loaded = |file: &[u8]| {
            let mut metadata: serde_json::Value = serde_json::from_slice(file).unwrap();
            metadata["format-version"] = 2.into();
            Metadata::from_json(metadata).unwrap()
        };
        let next = |log: &[(u64, i64)]| version("aaaa", 9, &[], log);
        let mut verdicts = vec![];
        for (v, newest) in [
            version("aaaa", 8, &[(8, 90)], &[]),
            version("aaaa", 90, &[(8, 5)], &[(89, 890)]),
            version("aaaa", 90, &[(8, 4)], &[(89, 890)]),
            version("aaaa", 90, &[(9, 5)], &[(89, 890)]),
            version("aaaa", 90, &[(9, 90)], &[(8, 75)]),
            numbered(90, &[], &[(89, 890)], 4),
            numbered(90, &[(9, 90)], &[(89, 890)], 90),
        ] {
            // Version 9, if there is one between them.
            let between = [None, Some(next(&[(8, 75)])), Some(next(&[(7, 70)]))];
            for next in between.into_iter().filter(|next| v > 9 || next.is_none()) {
                let files: Files = next.into_iter().chain([(v, newest.clone())]).collect();
                let (expected, asked) = run(Check::new(base(), ours(), Put::Refused), std::slice::from_ref(&files));
                let check = Check::refused(base(), ours(), v, &loaded(&newest));
                let without = asked.strip_prefix(&format!("list {v}")).unwrap().trim_start().to_string();
                assert_eq!(run(check, &[files]), (expected.clone(), without));
                verdicts.push(expected.verdict);
            }
        }
        for verdict in
            [Verdict::Committed, Verdict::Outdated, Verdict::Unknown(Doubt::Attempt), Verdict::Unknown(Doubt::Expired)]
        {
            assert!(verdicts.contains(&verdict), "{verdict:?}");
        }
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
        assert_eq!(judge(setting(), UNSURE, &[(3, 5)], &[(8, 79)]), Verdict::Outdated);
        assert_eq!(judge(setting(), UNSURE, &[(3, 5)], &[(8, 80)]), expired);
        assert_eq!(judge(setting(), Put::Refused, &[(3, 5)], &[(8, 80)]), Verdict::Outdated);
        // Sequence number 0 (Iceberg format version 1) is every snapshot's.
        let v1 = NewVersion { snapshot: Some((8, 0)), ..ours() };
        assert_eq!(judge(v1, Put::Landed, &[(3, 0)], &[]), expired);
    }

    #[test]
    fn a_table_is_only_gone_if_two_listings_and_a_read_say_so() {
        let landed = |listings: &[Files]| run(Check::new(base(), ours(), Put::Landed), listings);
        let own = |files| and(files, "aaaa", [8]);
        assert_eq!(landed(&[own(Files::new())]), (gone(Verdict::Dropped), "list list 7".into()));
        assert_eq!(landed(&[own(versions("bbbb", 1..=3))]), (gone(Verdict::Replaced), "list list 7".into()));
        // Another table's version 7 is there, or was read.
        assert_eq!(landed(&[own(versions("bbbb", 1..=7))]), (theirs(Verdict::Replaced, 7), "list 7".into()));
        // The first listing missed the versions committed while its pages were read.
        let newer: Files = [version("aaaa", 89, &[], &[]), version("aaaa", 90, &[(8, 5)], &[])].into();
        assert_eq!(landed(&[Files::new(), newer]).0, outcome(Verdict::Committed, 90));
        // The version before is there, though no listing has it.
        let mut check = Check::new(base(), ours(), Put::Landed);
        check.listed([], false);
        check.listed([], false);
        assert_eq!(check.next(), Step::Read(7));
        check.read(versions("aaaa", [7]).get(&7).map(Vec::as_slice));
        assert_eq!(check.next(), Step::Done(gone(Verdict::Unknown(Doubt::Listings))));
    }

    /// A marker as the newest version says that the table was dropped, however much of it is left.
    #[test]
    fn a_dropped_table() {
        for left in [vec![], vec![6, 7], vec![7, 8], vec![2, 5]] {
            let files = dropped(versions("aaaa", left.clone()), "aaaa", 9);
            for put in [Put::Landed, Put::Refused, UNSURE, there("aaaa")] {
                assert_eq!(verdict(put.clone(), &files), Verdict::Dropped, "{left:?}, {put:?}");
            }
            assert_eq!(run(Check::find(base()), &[files]), (gone(Verdict::Dropped), "list 9".into()));
        }
        // The drop took the number of the writer's version.
        let files = dropped(versions("aaaa", 6..=7), "aaaa", 8);
        let expected = (gone(Verdict::Dropped), "list 8".into());
        assert_eq!(run(Check::new(base(), ours(), Put::Refused), std::slice::from_ref(&files)), expected);
        let expected = (theirs(Verdict::Replaced, 11), "list 11 8 9".into());
        assert_eq!(run(Check::new(base(), ours(), Put::Refused), &[and(files, "bbbb", 9..=11)]), expected);
    }

    /// The table that goes on after the marker is another one. The marker says that the writer's was
    /// dropped, also when the new one's first versions have expired.
    #[test]
    fn a_table_that_was_dropped_and_created_again() {
        for (new, asked) in [(10..=10, "list 10 9"), (10..=30, "list 30 9 10"), (20..=40, "list 40 9 20")] {
            let newest = *new.end();
            let files = dropped(versions("bbbb", new), "aaaa", 9);
            assert_eq!(run(Check::find(base()), std::slice::from_ref(&files)).0, theirs(Verdict::Replaced, newest));
            // A put that found the number free, as the drop had deleted that version.
            let files = and(files, "aaaa", [8]);
            let expected = (theirs(Verdict::Replaced, newest), asked.to_string());
            assert_eq!(run(Check::new(base(), ours(), Put::Landed), &[files]), expected);
        }
        // Dropped twice, with and without the first marker.
        let files = dropped(versions("cccc", 31..=33), "bbbb", 30);
        assert_eq!(verdict(Put::Landed, &and(files.clone(), "aaaa", [8])), Verdict::Replaced);
        assert_eq!(verdict(Put::Refused, &dropped(files, "aaaa", 9)), Verdict::Replaced);
    }

    /// `files` with what reserves the place, once for each of these versions, above the marker before the first one.
    fn reserved(mut files: Files, numbers: impl IntoIterator<Item = u64>) -> Files {
        for version in numbers {
            let below = Dropped::read(&files[&(version - 1)]).expect("a marker");
            files.insert(version, below.reserving_for(format!("next {version}")).to_json().into_bytes());
        }
        files
    }

    /// If a drop kept the table's files, those of its last version have to stay. So whether the writer's is part of it is
    /// judged by the versions below the marker, also if other tables had the name since.
    #[test]
    fn a_table_that_was_dropped_without_its_files() {
        let kept = |mut files: Files, uuid: Option<&str>, version: u64| {
            files.insert(version, Dropped::new(uuid.map(Into::into), 5).keeping_files().to_json().into_bytes());
            files
        };
        // With version 10, which another writer has built on the writer's or on another one.
        let built_on = |ms: i64| -> Files {
            let next = [version("aaaa", 9, &[], &[(8, ms)]), version("aaaa", 10, &[], &[(8, ms), (9, 90)])];
            versions("aaaa", 6..=8).into_iter().chain(next).collect()
        };
        let cases = |ms: i64| {
            let ours = |uuid| kept(built_on(ms), uuid, 11);
            let next = |files| kept(and(files, "bbbb", 12..=14), Some("bbbb"), 15);
            [
                (ours(Some("AAAA")), None, "list 11 10"),
                (ours(None), None, "list 11 10"),
                (and(ours(Some("aaaa")), "bbbb", 12..=14), Some(id("bbbb", 14)), "list 14 11 12 10"),
                // The next table's first versions have expired.
                (and(ours(Some("aaaa")), "bbbb", 30..=31), Some(id("bbbb", 31)), "list 31 11 30 10"),
                (next(ours(Some("aaaa"))), None, "list 15 11 12 10"),
                (and(next(ours(Some("aaaa"))), "cccc", [16]), Some(id("cccc", 16)), "list 16 15 11 12 10"),
                // The place was reserved for another table, once and twice, and it was created, or not.
                (reserved(ours(Some("aaaa")), 12..=12), None, "list 12 11 12 10"),
                (reserved(ours(None), 12..=13), None, "list 13 12 11 12 10"),
                (
                    and(reserved(ours(Some("aaaa")), 12..=12), "bbbb", 13..=14),
                    Some(id("bbbb", 14)),
                    "list 14 12 11 12 10",
                ),
                (reserved(next(ours(Some("aaaa"))), 16..=16), None, "list 16 15 11 12 10"),
            ]
        };
        for put in [Put::Landed, Put::Refused, UNSURE] {
            for (files, newest, asked) in cases(80) {
                let check = |new| run(Check::new(base(), new, put.clone()), std::slice::from_ref(&files)).0;
                let by_snapshot = and_version(files.clone(), 10, &[(8, 5)]);
                let expected = (Outcome { verdict: Verdict::Kept, newest: newest.clone() }, asked.to_string());
                assert_eq!(run(Check::new(base(), ours(), put.clone()), &[by_snapshot]), expected, "{put:?}");
                if put == Put::Landed {
                    assert_eq!(check(ours()), expected.0, "{asked}");
                }
                // To load the table, it is gone.
                let verdict = if newest.is_some() { Verdict::Replaced } else { Verdict::Dropped };
                let found = run(Check::find(base()), std::slice::from_ref(&files)).0;
                assert_eq!(found, Outcome { verdict, newest }, "{asked}");
            }
        }
        // Another writer's version 8 was the table's.
        for (files, newest, asked) in cases(75) {
            let verdict = if newest.is_some() { Verdict::Replaced } else { Verdict::Dropped };
            let expected = (Outcome { verdict, newest }, asked.to_string());
            assert_eq!(run(Check::new(base(), ours(), Put::Refused), &[files]), expected);
        }

        // The writer's version is the last one.
        let last = kept(versions("aaaa", 6..=8), Some("aaaa"), 9);
        assert_eq!(run(Check::new(base(), ours(), Put::Landed), &[last]), (gone(Verdict::Kept), "list 9".into()));
        // It is one of many, and can have expired.
        let far = || kept(versions("aaaa", 88..=89), Some("aaaa"), 90);
        for (files, newest) in [(far(), None), (and(far(), "bbbb", [91]), Some(id("bbbb", 91)))] {
            for put in [Put::Landed, Put::Refused, UNSURE] {
                let outcome = verdict(put.clone(), &and(files.clone(), "aaaa", [8]));
                assert_eq!(outcome, Verdict::Unknown(Doubt::Expired), "{put:?}, {newest:?}");
            }
        }
        // It never was one: the marker has its number.
        let before = kept(versions("aaaa", 6..=7), Some("aaaa"), 8);
        assert_eq!(verdict(Put::Refused, &before), Verdict::Dropped);
        assert_eq!(verdict(Put::Refused, &and(before, "bbbb", 9..=11)), Verdict::Replaced);
        // The files are deleted after all: by another drop of the table, or of the next one.
        let ours_kept = || kept(built_on(80), Some("aaaa"), 11);
        let gone_after_all = dropped(ours_kept(), "aaaa", 12);
        assert_eq!(verdict(Put::Landed, &gone_after_all), Verdict::Dropped);
        assert_eq!(verdict(Put::Landed, &reserved(gone_after_all, 13..=14)), Verdict::Dropped);
        let next = dropped(and(ours_kept(), "bbbb", 12..=14), "bbbb", 15);
        assert_eq!(verdict(Put::Landed, &next), Verdict::Dropped);
        assert_eq!(verdict(Put::Landed, &and(next, "cccc", [16])), Verdict::Replaced);
        // Another table's files were kept, and this one's not.
        let theirs = kept(dropped(versions("aaaa", 6..=8), "aaaa", 9), Some("bbbb"), 15);
        assert_eq!(verdict(Put::Landed, &and(theirs, "bbbb", 10..=14)), Verdict::Dropped);
        // A version went missing.
        let without = kept(versions("aaaa", [2, 8]), Some("aaaa"), 11);
        assert_eq!(verdict(Put::Landed, &without), Verdict::Unknown(Doubt::Listings));
    }

    /// `files` with version `v` of the writer's table as the one with these snapshots.
    fn and_version(mut files: Files, v: u64, snapshots: &[(i64, i64)]) -> Files {
        files.extend([version("aaaa", v, snapshots, &[])]);
        files
    }

    /// A drop that was slow puts its marker where a version of the table had expired. The table goes on above.
    #[test]
    fn a_marker_below_the_newest_version_says_nothing() {
        let files = dropped(versions("aaaa", 88..=89), "aaaa", 9);
        assert_eq!(run(Check::find(base()), std::slice::from_ref(&files)).0, outcome(Verdict::Outdated, 89));
        let committed = files.clone().into_iter().chain([version("aaaa", 90, &[(8, 5)], &[])]).collect();
        assert_eq!(verdict(Put::Landed, &committed), Verdict::Committed);
        // Not even under the number of the version the writer built on.
        let instead = dropped(versions("aaaa", 88..=89), "aaaa", 7);
        assert_eq!(run(Check::find(base()), &[instead]), (outcome(Verdict::Outdated, 89), "list 7 89".into()));
        // Nor if other files hide the table.
        let files = and(files, "bbbb", 90..=91);
        assert_eq!(verdict(Put::Landed, &files), Verdict::Unknown(Doubt::OtherTable));
    }

    /// Without a marker, the files don't tell which table was there first: the other one's may be what
    /// a process left that goes on with a table dropped before. What a version put references stays.
    #[test]
    fn another_table_without_a_marker() {
        let doubt = Verdict::Unknown(Doubt::OtherTable);
        let landed = |files: Files| run(Check::new(base(), ours(), Put::Landed), &[files]).0;
        // One file that has none before it isn't the newest version.
        for left in [10, 12] {
            let files = and(versions("aaaa", 6..=8), "bbbb", [left]);
            assert_eq!(landed(files), outcome(Verdict::Committed, 8));
            let files = and(versions("aaaa", 6..=7), "bbbb", [left]);
            assert_eq!(run(Check::find(base()), &[files]).0, outcome(Verdict::Outdated, 7));
        }
        // Several are, and so is the next one.
        for left in [vec![9], vec![11, 12]] {
            let newest = left[left.len() - 1];
            let files = and(versions("aaaa", 6..=8), "bbbb", left.clone());
            assert_eq!(landed(files.clone()), theirs(doubt, newest), "{left:?}");
            assert_eq!(run(Check::find(base()), &[files]).0, theirs(Verdict::Replaced, newest), "{left:?}");
        }
        // One where the version it built on had expired says nothing.
        let files = and(versions("aaaa", 88..=89), "bbbb", [7]);
        assert_eq!(landed(files.clone()), gone(Verdict::Unknown(Doubt::Expired)));
        assert_eq!(run(Check::find(base()), &[files]).0, outcome(Verdict::Outdated, 89));
        assert_eq!(landed(and(Files::new(), "bbbb", 5..=7)), theirs(Verdict::Replaced, 7));
        // The version it built on has expired: the one put may have others on top.
        assert_eq!(landed(and(versions("aaaa", 30..=50), "bbbb", 500..=501)), theirs(doubt, 501));
        assert_eq!(landed(versions("bbbb", 1..=500)), theirs(doubt, 500));
    }

    #[test]
    fn the_error_says_which_file_to_delete() {
        let error = other_table("s3://b/t", &base(), Some(&id("bbbb", 501)));
        assert!(error.starts_with("s3://b/t/metadata/v501.metadata.json is of another table (table-uuid bbbb)"));
        assert!(error.contains("version 7, which was loaded before (table-uuid aaaa)"));
        assert!(other_table("s3://b/t", &base(), None).contains("since version 7 was loaded; load it again"));
    }

    #[test]
    fn the_newest_version_to_go_on_from() {
        let find = |files: Files| run(Check::find(base()), &[files]);
        assert_eq!(find(versions("aaaa", 6..=7)), (outcome(Verdict::Outdated, 7), "list".into()));
        assert_eq!(find(versions("aaaa", 6..=8)), (outcome(Verdict::Outdated, 8), "list 8".into()));
        // The one it knows has expired, and in one case somebody deleted versions by hand.
        for files in [versions("aaaa", 88..=90), versions("aaaa", [80, 90]), versions("aaaa", [90])] {
            assert_eq!(find(files), (outcome(Verdict::Outdated, 90), "list 90".into()));
        }
        // Another writer built on the version put, and the one before has expired.
        let landed = |files| run(Check::new(base(), ours(), Put::Landed), &[files]);
        assert_eq!(landed(versions("aaaa", 8..=9)), (outcome(Verdict::Committed, 9), "list 9".into()));
        // A store that doesn't say whether the version before is the same.
        let mut check = Check::new(base(), ours(), Put::Landed);
        check.listed((6..=8).map(|v| (v, 5000)), false);
        assert_eq!(check.next(), Step::Read(7));
        check.read(versions("aaaa", [7]).get(&7).map(Vec::as_slice));
        assert_eq!(check.next(), Step::Done(outcome(Verdict::Committed, 8)));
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
            check.listed([(89, 5000), (90, 5000)], false);
            check.read(None);
        }
        let Step::Done(outcome) = check.next() else { panic!("{check:?}") };
        assert_eq!((outcome.verdict, listings), (Verdict::Unknown(Doubt::Listings), MAX_LISTINGS));
    }
}
