//! What stays of a table that was dropped (spec 3): the marker, a small file under the number after
//! its last version.
//!
//! Dropping a table is a commit. It puts the version that says so, as a writer puts its next one, and
//! the store gives the number to only one of them. A table created under the name goes on with the
//! number after that. So no number is used twice, and the highest one tells what is there now. A
//! writer that still has a version of the dropped table finds its next number taken, or the marker
//! above it, however late it comes.
//!
//! The newest marker of a name is never deleted: the numbers below it are used up. Files with such a
//! number are of no table that is there, and can go, unless the marker says that the table's files are
//! kept ([`Dropped::keeping_files`]).
//!
//! The marker isn't the metadata of an Iceberg table. An engine that doesn't know it fails, and doesn't
//! take it for an empty table to append to. Its keys aren't those of a table either, so that nothing
//! takes it for a version of the table that was dropped.

use serde::Deserialize;

/// The marker of a dropped table.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Dropped {
    /// When it was dropped, in milliseconds since 1970.
    #[serde(rename = "timelake-dropped-ms")]
    pub at_ms: i64,
    /// Its `table-uuid`, unless its metadata couldn't be read.
    #[serde(rename = "timelake-dropped-table", default)]
    pub table_uuid: Option<String>,
    /// Whether the table was dropped without deleting its files. They stay until somebody drops the name with them:
    /// no maintenance of a table created there later may delete one.
    #[serde(rename = "timelake-files-kept", default)]
    pub files_kept: bool,
}

impl Dropped {
    /// The most bytes a marker has. Only a metadata file this small has to be read to tell whether
    /// it is one: that of a table is larger.
    pub const MAX_BYTES: u64 = 512;

    /// The marker of the table with `table_uuid`, dropped at `at_ms`.
    pub fn new(table_uuid: Option<String>, at_ms: i64) -> Self {
        Self { at_ms, table_uuid, files_kept: false }
    }

    /// The same, of a table whose files stay where they are.
    #[must_use]
    pub fn keeping_files(self) -> Self {
        Self { files_kept: true, ..self }
    }

    /// The marker in `metadata`, a metadata file; `None` if it is anything else.
    pub fn read(metadata: &[u8]) -> Option<Self> {
        let small = u64::try_from(metadata.len()).is_ok_and(|bytes| bytes <= Self::MAX_BYTES);
        small.then(|| serde_json::from_slice(metadata).ok()).flatten()
    }

    /// The content of the metadata file.
    pub fn to_json(&self) -> String {
        let table = self.table_uuid.as_ref().map_or_default(|uuid| format!(r#","timelake-dropped-table":"{uuid}""#));
        let kept = if self.files_kept { r#","timelake-files-kept":true"# } else { "" };
        format!(r#"{{"timelake-dropped-ms":{}{table}{kept}}}"#, self.at_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::{VersionId, is_table};

    #[test]
    fn a_marker_is_not_a_table() {
        let of = |uuid: Option<&str>| Dropped::new(uuid.map(Into::into), 1_790_000_000_000);
        let id = Some("0198c1f0-7d3c-7e55-9d7a-2f6f3d1b9a10");
        for marker in [of(id), of(None), of(id).keeping_files(), of(None).keeping_files()] {
            let file = marker.to_json().into_bytes();
            assert!(file.len() as u64 <= Dropped::MAX_BYTES);
            assert_eq!(Dropped::read(&file), Some(marker.clone()));
            assert_eq!(VersionId::read(7, &file), None);
            assert_eq!(is_table(marker.table_uuid.as_deref().unwrap_or_default(), &file), None);
        }
        for other in ["", "{}", r#"{"table-uuid": "aaaa"}"#, r#"{"format-version": 2, "table-uuid": "aaaa"}"#] {
            assert_eq!(Dropped::read(other.as_bytes()), None, "{other}");
        }
        assert_eq!(Dropped::read(br#"{"timelake-dropped-ms": 5}"#), Some(Dropped::new(None, 5)));
    }
}
