//! Whether a version a writer just put is one of its table (spec 2).
//!
//! Creating `vN+1.metadata.json` where there is none is a commit only while version N is the
//! table's newest. The file is also absent where it was deleted: expiry deletes the oldest metadata
//! files, and dropping a table deletes all of them. A writer that held version N through that gets
//! its file written, but beside the table: nobody else reads it, or, with the table created again
//! under its name, it hides the new table. So a writer lists the metadata files after the put, and
//! acknowledges the commit, updates the hint and the head, and deletes files only once
//! [`NewVersion::listed`] or [`NewVersion::judge`] says [`Verdict::Committed`].
//!
//! No clock decides, and nothing is assumed about how long a writer was stopped between two steps:
//!
//! - Expiry at version V, whose metadata log has l entries, deletes only versions below V - (l + 1).
//!   Even with an empty log, deleting N+1 takes a version of at least N+3. So with nothing newer
//!   than N+2 listed after the put, the name was never deleted.
//! - A log grows by at most one entry per version. So an entry in the newest version's log that is
//!   older than V was in V's log too, and V didn't delete it. If the newest log lists N+1, the name
//!   was never deleted, and the put that found it free is the commit. This holds whatever the
//!   table's metadata log setting is or was, and for any Timelake that expired it.
//! - Dropping a table deletes version N, and a table created in its place has another `table-uuid`.

use serde::Deserialize;

use crate::layout::metadata_version;

/// A version a writer put, and what tells it from another one of the same number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewVersion {
    /// Its number: one more than the version it was built on.
    pub version: u64,
    /// The table's `table-uuid`.
    pub table_uuid: String,
    /// Its `last-updated-ms`, which the metadata log of the versions after it records.
    pub updated_ms: i64,
    /// The id and sequence number of the snapshot it adds, if it adds one.
    pub snapshot: Option<(i64, i64)>,
}

/// What became of a [`NewVersion`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// It is a version of the table.
    Committed,
    /// It took the name of a deleted version: the table is many versions further. The writer lost
    /// the race, and tries again on the newest version.
    Outdated,
    /// The table was dropped, and another one created under its name.
    Replaced,
    /// The table was dropped. Make sure with [`Verdict::dropped`] before deleting anything.
    Dropped,
    /// It can't be told: what the version references must stay.
    Unknown,
}

impl Verdict {
    /// Whether the table was dropped, once a listing says so, by a read of the version before:
    /// `None` if that is gone, or else whether it is the table's ([`is_table`]). A store whose
    /// listings lag behind must not get a writer to delete its own commit.
    pub fn dropped(before: Option<Option<bool>>) -> Self {
        match before {
            None => Self::Dropped,
            Some(Some(false)) => Self::Replaced,
            Some(_) => Self::Unknown,
        }
    }
}

/// How often a writer lists the metadata files, when the version it is to read is deleted before it
/// gets to it, until the outcome is [`Verdict::Unknown`].
pub const MAX_LISTINGS: usize = 3;

/// What a listing of the metadata files taken after the put says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    /// Enough to tell.
    Settled(Verdict),
    /// Read the metadata of this version, and [`NewVersion::judge`].
    Read(u64),
}

impl NewVersion {
    /// Judges the version by the `versions` listed after it was put, and whether the file of the
    /// version before it is still the one the writer built on (`base_unchanged`; `false` if that
    /// isn't known).
    pub fn listed(&self, versions: impl IntoIterator<Item = u64>, base_unchanged: bool) -> Listing {
        let (mut newest, mut other) = (None, None);
        for v in versions {
            newest = newest.max(Some(v));
            if v != self.version {
                other = other.max(Some(v));
            }
        }
        match (newest, other) {
            // Only dropping the table deletes its newest version.
            (Some(newest), _) if newest < self.version => Listing::Settled(Verdict::Dropped),
            (None, _) => Listing::Settled(Verdict::Dropped),
            (Some(newest), _) if base_unchanged && newest <= self.version.saturating_add(1) => {
                Listing::Settled(Verdict::Committed)
            }
            // The newest version besides this one tells whose table it is.
            (_, Some(other)) => Listing::Read(other),
            (_, None) => Listing::Settled(Verdict::Dropped),
        }
    }

    /// Judges the version by `metadata`, the metadata file of version `found`: the newest one
    /// besides it.
    pub fn judge(&self, found: u64, metadata: &[u8]) -> Verdict {
        let Ok(facts) = serde_json::from_slice::<Facts>(metadata) else { return Verdict::Unknown };
        if !facts.is_table(&self.table_uuid) {
            return Verdict::Replaced;
        }
        if found < self.version {
            // Nothing is newer, so expiry deleted nothing the version was built on.
            return if found.saturating_add(1) == self.version { Verdict::Committed } else { Verdict::Dropped };
        }
        let logged = facts.metadata_log.iter().find(|e| metadata_version(&e.metadata_file) == Some(self.version));
        if let Some(entry) = logged {
            // A listed version was never deleted, so it is ours, unless another program changed files.
            return if entry.timestamp_ms == self.updated_ms { Verdict::Committed } else { Verdict::Unknown };
        }
        match self.snapshot {
            Some((id, _)) if facts.snapshots.iter().any(|s| s.snapshot_id == id) => Verdict::Committed,
            // Each snapshot of a table has a sequence number of its own.
            Some((_, n)) if n > 0 && facts.snapshots.iter().any(|s| s.sequence_number == n) => Verdict::Outdated,
            _ => Verdict::Unknown,
        }
    }
}

/// Whether `metadata`, a metadata file, is of the table with `table_uuid`; `None` if it can't be
/// read.
pub fn is_table(table_uuid: &str, metadata: &[u8]) -> Option<bool> {
    serde_json::from_slice::<Facts>(metadata).ok().map(|facts| facts.is_table(table_uuid))
}

/// What a metadata file says about the versions before it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Facts {
    table_uuid: Option<String>,
    #[serde(default)]
    snapshots: Vec<SnapshotFacts>,
    #[serde(default)]
    metadata_log: Vec<LogEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SnapshotFacts {
    snapshot_id: i64,
    #[serde(default)]
    sequence_number: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct LogEntry {
    metadata_file: String,
    timestamp_ms: i64,
}

impl Facts {
    /// Iceberg requires `table-uuid` from format version 2 on: a file without one says nothing.
    fn is_table(&self, table_uuid: &str) -> bool {
        self.table_uuid.as_deref().is_none_or(|uuid| uuid.eq_ignore_ascii_case(table_uuid))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Version 8, built on 7, adding snapshot 7 with sequence number 5.
    fn ours() -> NewVersion {
        NewVersion { version: 8, table_uuid: "aaaa".into(), updated_ms: 80, snapshot: Some((7, 5)) }
    }

    fn metadata(uuid: &str, snapshots: &[(i64, i64)], log: &[(u64, i64)]) -> Vec<u8> {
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
        serde_json::to_vec(&serde_json::json!({"table-uuid": uuid, "snapshots": snapshots, "metadata-log": log}))
            .unwrap()
    }

    #[test]
    fn the_listing_settles_a_commit_on_the_version_it_was_built_on() {
        let settled = |verdict| Listing::Settled(verdict);
        assert_eq!(ours().listed([6, 7, 8], true), settled(Verdict::Committed));
        assert_eq!(ours().listed([9, 8, 7], true), settled(Verdict::Committed));
        // Two versions later, an expiry could have deleted ours before it was put.
        assert_eq!(ours().listed([7, 8, 9, 10], true), Listing::Read(10));
        // The version before is another table's, gone, or unknown.
        assert_eq!(ours().listed([7, 8], false), Listing::Read(7));
        assert_eq!(ours().listed([1, 2, 8], false), Listing::Read(2));
        assert_eq!(ours().listed([7, 8, 9], false), Listing::Read(9));
        assert_eq!(ours().listed([8], false), settled(Verdict::Dropped));
        // Ours was deleted, and nothing is newer.
        assert_eq!(ours().listed([], false), settled(Verdict::Dropped));
        assert_eq!(ours().listed([1, 2], false), settled(Verdict::Dropped));
    }

    #[test]
    fn a_newer_version_tells_whether_it_follows_ours() {
        let judge = |found, bytes: Vec<u8>| ours().judge(found, &bytes);
        // It has our snapshot, or its log has our version.
        assert_eq!(judge(90, metadata("AAAA", &[(7, 5), (9, 90)], &[])), Verdict::Committed);
        assert_eq!(judge(12, metadata("aaaa", &[(9, 9)], &[(8, 80), (9, 90)])), Verdict::Committed);
        // Its log has another version 8, though ours could be put: that can't be.
        assert_eq!(judge(12, metadata("aaaa", &[(9, 9)], &[(8, 81)])), Verdict::Unknown);
        // Another snapshot has our sequence number.
        assert_eq!(judge(90, metadata("aaaa", &[(3, 5), (9, 90)], &[(70, 80)])), Verdict::Outdated);
        // All of that is gone.
        assert_eq!(judge(900, metadata("aaaa", &[(9, 90)], &[(899, 80)])), Verdict::Unknown);
        assert_eq!(judge(12, b"not json".to_vec()), Verdict::Unknown);
        // Another table.
        assert_eq!(judge(12, metadata("bbbb", &[(7, 5)], &[(8, 80)])), Verdict::Replaced);

        // Versions without a snapshot of their own (settings, expiry) go by the log alone.
        let setting = NewVersion { snapshot: None, ..ours() };
        assert_eq!(setting.judge(12, &metadata("aaaa", &[(3, 5)], &[(8, 80)])), Verdict::Committed);
        assert_eq!(setting.judge(12, &metadata("aaaa", &[(3, 5)], &[(8, 79)])), Verdict::Unknown);
        assert_eq!(setting.judge(90, &metadata("aaaa", &[(3, 5)], &[])), Verdict::Unknown);
        // Sequence number 0 (Iceberg format version 1) is every snapshot's.
        let v1 = NewVersion { snapshot: Some((7, 0)), ..ours() };
        assert_eq!(v1.judge(90, &metadata("aaaa", &[(3, 0)], &[])), Verdict::Unknown);
    }

    #[test]
    fn an_older_version_tells_whose_table_it_is() {
        let judge = |found, uuid| ours().judge(found, &metadata(uuid, &[], &[]));
        assert_eq!(judge(7, "aaaa"), Verdict::Committed);
        assert_eq!(judge(7, "bbbb"), Verdict::Replaced);
        assert_eq!(judge(3, "bbbb"), Verdict::Replaced);
        // The version ours was built on is gone and older ones aren't yet: the table is being dropped.
        assert_eq!(judge(3, "aaaa"), Verdict::Dropped);
        assert_eq!(Verdict::dropped(None), Verdict::Dropped);
        assert_eq!(Verdict::dropped(Some(Some(false))), Verdict::Replaced);
        assert_eq!(Verdict::dropped(Some(Some(true))), Verdict::Unknown, "the listing misses files");
        assert_eq!(Verdict::dropped(Some(None)), Verdict::Unknown);
        assert_eq!(is_table("aaaa", b"{}"), Some(true), "no table-uuid to compare");
        assert_eq!(is_table("aaaa", b""), None);
    }
}
