//! Which metadata files at a table's location are versions of the table (spec 2).
//!
//! Versions are created one after the other, and expiry always keeps the one before the newest. So
//! a metadata file without the one before it isn't the newest version. It was left by a writer that
//! stopped between writing a version and checking it: of a table that was dropped, and that another
//! one replaced, or of this one, under a name that expiry had freed. The latter are below the newest
//! version, as expiry frees only names below it. So one above it that is of the same table is a
//! version whose predecessor someone deleted by hand.
//!
//! The marker of a dropped table ([`super::Dropped`]) is a version here: the first one of the next table comes
//! right after it. It is of no table, so it is never passed over as another one's file.

use std::collections::BTreeSet;
use std::fmt;

use serde::Deserialize;
use serde::de::{Deserializer as _, IgnoredAny, MapAccess, Visitor};

use crate::layout::metadata_version;
use crate::metadata::Metadata;

/// The newest version of the table, by the metadata files listed at its location.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Newest {
    /// There is no metadata file.
    None,
    /// This version.
    Version(u64),
    /// There are files above the newest version that comes right after another. Either a dropped
    /// table left them, or someone deleted the ones before them. So it is the newest one of the
    /// same table ([`same_table`]).
    Unclear {
        /// The newest version that comes right after another, or version 1.
        sure: u64,
        /// The files above it, newest first.
        above: Vec<u64>,
    },
}

/// The newest version of the table whose metadata files are `versions`: the newest one that comes
/// right after another, unless there are files above it. If there is none, someone deleted files by
/// hand, and it is the last one.
pub fn newest_version(versions: &BTreeSet<u64>) -> Newest {
    let sure = versions.iter().rev().copied().find(|&v| v == 1 || follows(v, versions));
    match (sure, versions.last().copied()) {
        (_, None) => Newest::None,
        (Some(sure), Some(last)) if last > sure => {
            Newest::Unclear { sure, above: versions.iter().rev().copied().take_while(|&v| v > sure).collect() }
        }
        (_, Some(last)) => Newest::Version(last),
    }
}

/// Whether the version before `version` is among `versions`.
fn follows(version: u64, versions: &BTreeSet<u64>) -> bool {
    version.checked_sub(1).is_some_and(|before| versions.contains(&before))
}

/// A version of a table, and what tells its metadata file from any other: two are equal if it is the
/// same version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionId {
    /// Its number.
    pub version: u64,
    /// The table's `table-uuid`.
    pub table_uuid: String,
    /// Its `last-updated-ms`, or the latest time in its logs if that is later ([`crate::times`]).
    pub updated_ms: i64,
    /// Its current snapshot.
    pub snapshot_id: Option<i64>,
}

impl VersionId {
    /// Version `version` of the table `table_uuid`. Some writers put -1 where there is no snapshot.
    pub fn new(version: u64, table_uuid: &str, updated_ms: i64, snapshot_id: Option<i64>) -> Self {
        let snapshot_id = snapshot_id.filter(|&id| id != -1);
        Self { version, table_uuid: table_uuid.to_ascii_lowercase(), updated_ms, snapshot_id }
    }

    /// The one `metadata`, the metadata file of version `version`, says it is; `None` if it can't be
    /// read.
    pub fn read(version: u64, metadata: &[u8]) -> Option<Self> {
        Facts::read(metadata).map(|facts| facts.id(version))
    }

    /// Whether `metadata` is this version's metadata file; `None` if it can't be read.
    pub fn is(&self, metadata: &[u8]) -> Option<bool> {
        Self::read(self.version, metadata).map(|found| found == *self)
    }
}

/// Whether `metadata`, a metadata file, is of the table with `table_uuid`; `None` if it can't be
/// read, or has no `table-uuid`.
pub fn is_table(table_uuid: &str, metadata: &[u8]) -> Option<bool> {
    Facts::read(metadata).map(|facts| facts.is_table(table_uuid))
}

/// The `table-uuid` of the metadata file that begins with `start`; `None` if it comes later in the
/// file, or not at all.
pub fn table_uuid_in(start: &[u8]) -> Option<String> {
    /// Puts the `table-uuid` of a JSON object where it says.
    struct Finder<'a>(&'a mut Option<String>);

    impl<'de> Visitor<'de> for Finder<'_> {
        type Value = ();

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("table metadata")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(key) = map.next_key::<String>()? {
                if key == "table-uuid" {
                    *self.0 = Some(map.next_value()?);
                    break;
                }
                map.next_value::<IgnoredAny>()?;
            }
            Ok(())
        }
    }

    let mut found = None;
    // An error, as the object doesn't end here, whether the `table-uuid` was found or not.
    let _ = serde_json::Deserializer::from_slice(start).deserialize_map(Finder(&mut found));
    found
}

/// Whether two metadata files are of the same table; `None` if one can't be read, or has no
/// `table-uuid`.
pub fn same_table(a: &[u8], b: &[u8]) -> Option<bool> {
    is_table(&Facts::read(a)?.table_uuid, b)
}

/// What a metadata file says about its version, and the ones before it. Iceberg requires
/// `table-uuid` from format version 2 on.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct Facts {
    table_uuid: String,
    #[serde(default)]
    last_updated_ms: i64,
    #[serde(default)]
    current_snapshot_id: Option<i64>,
    /// The highest that a snapshot of the table has had. It never goes down, also when the table goes back to an older
    /// snapshot, or snapshots expire. Iceberg requires it from format version 2 on.
    #[serde(default)]
    pub(super) last_sequence_number: Option<i64>,
    #[serde(default)]
    pub(super) snapshots: Vec<SnapshotFacts>,
    #[serde(default)]
    pub(super) metadata_log: Vec<LogEntry>,
    #[serde(default)]
    snapshot_log: Vec<SnapshotLogEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct SnapshotFacts {
    pub(super) snapshot_id: i64,
    #[serde(default)]
    pub(super) sequence_number: i64,
    #[serde(default)]
    pub(super) manifest_list: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct LogEntry {
    pub(super) metadata_file: String,
    pub(super) timestamp_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct SnapshotLogEntry {
    #[serde(default)]
    timestamp_ms: i64,
}

impl Facts {
    /// `None` if `metadata` can't be read, or has no `table-uuid`, as the marker of a dropped table.
    pub(super) fn read(metadata: &[u8]) -> Option<Self> {
        serde_json::from_slice(metadata).ok()
    }

    /// The same, of metadata that was read already.
    pub(super) fn of(metadata: &Metadata) -> Option<Self> {
        Self::deserialize(metadata.as_json()).ok()
    }

    pub(super) fn is_table(&self, table_uuid: &str) -> bool {
        self.table_uuid.eq_ignore_ascii_case(table_uuid)
    }

    /// The entry of version `version` in its metadata log.
    pub(super) fn logged(&self, version: u64) -> Option<&LogEntry> {
        self.metadata_log.iter().find(|entry| metadata_version(&entry.metadata_file) == Some(version))
    }

    /// The version it is, of number `version`.
    pub(super) fn id(&self, version: u64) -> VersionId {
        let logged = self.metadata_log.iter().map(|entry| entry.timestamp_ms);
        let logged = logged.chain(self.snapshot_log.iter().map(|entry| entry.timestamp_ms));
        let updated_ms = logged.fold(self.last_updated_ms, i64::max);
        VersionId::new(version, &self.table_uuid, updated_ms, self.current_snapshot_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_table_uuid_is_found_at_the_start_of_a_file() {
        let file =
            br#"{"format-version":2,"properties":{"table-uuid":"no"},"table-uuid":"a-1","location":"s3://lake"}"#;
        assert_eq!(table_uuid_in(file).as_deref(), Some("a-1"));
        let end = file.windows(6).position(|w| w == b"\"a-1\",").unwrap() + 5;
        assert_eq!(table_uuid_in(&file[..end]).as_deref(), Some("a-1"), "up to the end of its value");
        for cut in 0..end {
            assert_eq!(table_uuid_in(&file[..cut]), None, "{cut}");
        }
        for other in [&b""[..], b"[1, 2]", b"{\"table-uuid\": 7}", b"no JSON"] {
            assert_eq!(table_uuid_in(other), None);
        }
    }

    #[test]
    fn the_newest_version_comes_after_another() {
        let newest = |versions: &[u64]| newest_version(&versions.iter().copied().collect());
        assert_eq!(newest(&[]), Newest::None);
        assert_eq!(newest(&[1]), Newest::Version(1));
        assert_eq!(newest(&[1, 2, 3]), Newest::Version(3));
        // Older ones that expiry couldn't delete.
        assert_eq!(newest(&[1, 3, 20, 21]), Newest::Version(21));
        // An outdated one of this table.
        assert_eq!(newest(&[20, 21, 9]), Newest::Version(21));
        // One that a writer of a dropped table left, or whose version before it someone deleted.
        assert_eq!(newest(&[1, 2, 3, 7]), Newest::Unclear { sure: 3, above: vec![7] });
        assert_eq!(newest(&[20, 21, 23, 30]), Newest::Unclear { sure: 21, above: vec![30, 23] });
        // Someone deleted older ones.
        assert_eq!(newest(&[7]), Newest::Version(7));
        assert_eq!(newest(&[3, 7]), Newest::Version(7));
        assert_eq!(newest(&[1, 4, 7]), Newest::Unclear { sure: 1, above: vec![7, 4] });
    }

    #[test]
    fn metadata_files_tell_their_table_and_version() {
        let file = br#"{"table-uuid": "AAAA", "last-updated-ms": 70, "current-snapshot-id": 5}"#;
        let id = VersionId::new(7, "aaaa", 70, Some(5));
        assert_eq!(VersionId::read(7, file), Some(id.clone()));
        assert_eq!(id.is(file), Some(true));
        assert_eq!(VersionId { updated_ms: 71, ..id.clone() }.is(file), Some(false));
        assert_eq!(VersionId { snapshot_id: None, ..id.clone() }.is(file), Some(false));
        assert_eq!(VersionId { table_uuid: "bbbb".into(), ..id.clone() }.is(file), Some(false));
        let empty = VersionId { snapshot_id: None, ..id };
        assert_eq!(
            empty.is(br#"{"table-uuid": "aaaa", "last-updated-ms": 70, "current-snapshot-id": -1}"#),
            Some(true)
        );
        assert_eq!(empty.is(br#"{"table-uuid": "aaaa", "last-updated-ms": 70}"#), Some(true));

        assert_eq!(is_table("aaaa", file), Some(true));
        assert_eq!(is_table("bbbb", file), Some(false));
        assert_eq!(is_table("aaaa", b"{}"), None, "no table-uuid to compare");
        assert_eq!(is_table("aaaa", b""), None);
        assert_eq!(same_table(file, br#"{"table-uuid": "aaaa"}"#), Some(true));
        assert_eq!(same_table(file, br#"{"table-uuid": "bbbb"}"#), Some(false));
        assert_eq!(same_table(file, b"{}"), None);
    }
}
