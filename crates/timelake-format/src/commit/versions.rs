//! Which metadata files at a table's location are versions of the table (spec 2).
//!
//! Versions are created one after the other, and expiry always keeps the one before the newest. So
//! a metadata file without the one before it isn't the newest version. It was left by a writer that
//! stopped between writing a version and checking it: of a table that was dropped, and that another
//! one replaced, or of this one, under a name that expiry had freed.

use std::collections::BTreeSet;

use serde::Deserialize;

/// The newest version of the table, by the metadata files listed at its location.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Newest {
    /// There is no metadata file.
    None,
    /// This version.
    Version(u64),
    /// Version 1 is there, and these versions (newest first) without the ones before them. Either
    /// someone deleted those, or a dropped table left these. The newest one of the same table as
    /// version 1 ([`same_table`]), or else version 1.
    Unclear(Vec<u64>),
}

/// The newest version of the table whose metadata files are `versions`: the newest one that comes
/// right after another. If there is none, someone deleted files by hand, and it is the last one.
pub fn newest_version(versions: &BTreeSet<u64>) -> Newest {
    if let Some(&newest) = versions.iter().rev().find(|&&v| follows(v, versions)) {
        return Newest::Version(newest);
    }
    match versions.last() {
        None => Newest::None,
        Some(&last) if last > 1 && versions.contains(&1) => {
            Newest::Unclear(versions.iter().rev().copied().filter(|&v| v > 1).collect())
        }
        Some(&last) => Newest::Version(last),
    }
}

/// Whether the version before `version` is among `versions`.
pub(super) fn follows(version: u64, versions: &BTreeSet<u64>) -> bool {
    version.checked_sub(1).is_some_and(|before| versions.contains(&before))
}

/// A version of a table, and what tells its metadata file from any other.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionId {
    /// Its number.
    pub version: u64,
    /// The table's `table-uuid`.
    pub table_uuid: String,
    /// Its `last-updated-ms`.
    pub updated_ms: i64,
    /// Its current snapshot.
    pub snapshot_id: Option<i64>,
}

impl VersionId {
    /// Whether `metadata` is this version's metadata file; `None` if it can't be read.
    pub fn is(&self, metadata: &[u8]) -> Option<bool> {
        Facts::read(metadata).map(|facts| facts.is_version(self))
    }
}

/// Whether `metadata`, a metadata file, is of the table with `table_uuid`; `None` if it can't be
/// read, or has no `table-uuid`.
pub fn is_table(table_uuid: &str, metadata: &[u8]) -> Option<bool> {
    Facts::read(metadata).map(|facts| facts.is_table(table_uuid))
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
    pub(super) last_updated_ms: i64,
    #[serde(default)]
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub(super) snapshots: Vec<SnapshotFacts>,
    #[serde(default)]
    pub(super) metadata_log: Vec<LogEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct SnapshotFacts {
    pub(super) snapshot_id: i64,
    #[serde(default)]
    pub(super) sequence_number: i64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct LogEntry {
    pub(super) metadata_file: String,
    pub(super) timestamp_ms: i64,
}

impl Facts {
    pub(super) fn read(metadata: &[u8]) -> Option<Self> {
        serde_json::from_slice(metadata).ok()
    }

    pub(super) fn is_table(&self, table_uuid: &str) -> bool {
        self.table_uuid.eq_ignore_ascii_case(table_uuid)
    }

    pub(super) fn is_version(&self, id: &VersionId) -> bool {
        // Some writers put -1 where there is no snapshot.
        let snapshot = |id: Option<i64>| id.filter(|&id| id != -1);
        self.is_table(&id.table_uuid)
            && self.last_updated_ms == id.updated_ms
            && snapshot(self.current_snapshot_id) == snapshot(id.snapshot_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_newest_version_comes_after_another() {
        let newest = |versions: &[u64]| newest_version(&versions.iter().copied().collect());
        assert_eq!(newest(&[]), Newest::None);
        assert_eq!(newest(&[1]), Newest::Version(1));
        assert_eq!(newest(&[1, 2, 3]), Newest::Version(3));
        // Older ones that expiry couldn't delete.
        assert_eq!(newest(&[1, 3, 20, 21]), Newest::Version(21));
        // One that a writer of a dropped table left, or an outdated one of this table.
        assert_eq!(newest(&[1, 2, 3, 7]), Newest::Version(3));
        assert_eq!(newest(&[20, 21, 9]), Newest::Version(21));
        // Someone deleted older ones.
        assert_eq!(newest(&[7]), Newest::Version(7));
        assert_eq!(newest(&[3, 7]), Newest::Version(7));
        assert_eq!(newest(&[1, 4, 7]), Newest::Unclear(vec![7, 4]));
    }

    #[test]
    fn metadata_files_tell_their_table_and_version() {
        let file = br#"{"table-uuid": "AAAA", "last-updated-ms": 70, "current-snapshot-id": 5}"#;
        let id = VersionId { version: 7, table_uuid: "aaaa".into(), updated_ms: 70, snapshot_id: Some(5) };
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
