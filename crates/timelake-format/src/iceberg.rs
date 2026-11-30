//! Iceberg manifests and manifest lists through lakekit (`lakekit_iceberg`, which reads and writes
//! them without iceberg-rust, as WebAssembly needs, in the format iceberg-rust writes), and
//! Timelake's single time partition in a file's partition tuple. The engine's tests check that
//! iceberg-rust reads what lakekit writes.

use lakekit_iceberg::Datum;
pub use lakekit_iceberg::manifest::{
    ManifestContext, ManifestWrite, UNASSIGNED, manifest_file, write_manifest, write_manifest_list,
};
pub use lakekit_iceberg::{
    Content, DataFile, Entry, FieldSummary, ManifestContent, ManifestFile, Status, read_manifest, read_manifest_list,
};

use crate::Chunk;

/// A table's time partition field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionField {
    /// Its name in the partition spec.
    pub name: String,
    /// Its field id.
    pub field_id: i32,
    /// The time transform.
    pub chunk: Chunk,
}

/// A file's time partition: hours, days or months since the epoch, by the table's chunk (`None`
/// for unpartitioned tables).
pub fn time_partition(file: &DataFile) -> Option<i32> {
    file.partition.first()?.as_ref()?.as_i64().and_then(|v| i32::try_from(v).ok())
}

/// The partition tuple of a file in time partition `partition` of a table chunked by `chunk`. A day
/// is an Iceberg `date`, hours and months are `int`s, as the partition transforms type them.
pub fn partition_values(chunk: Option<Chunk>, partition: Option<i32>) -> Vec<Option<Datum>> {
    match chunk {
        None => vec![],
        Some(Chunk::Day) => vec![partition.map(Datum::Date)],
        Some(_) => vec![partition.map(Datum::Int)],
    }
}

/// Whether a file holds row-level deletes (position or equality) another engine wrote.
pub fn is_deletes(content: Content) -> bool {
    content != Content::Data
}

/// A manifest entry's data or file sequence number: the one it records, else, for a file the
/// manifest's snapshot added, the manifest's (Iceberg's sequence number inheritance). Other
/// entries must record theirs; one that doesn't sorts as the oldest data.
pub fn inherit_sequence(status: Status, recorded: Option<i64>, manifest_sequence: i64) -> i64 {
    recorded.unwrap_or(if status == Status::Added { manifest_sequence } else { 0 })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partitions_round_trip() {
        for chunk in [Chunk::Hour, Chunk::Day, Chunk::Month] {
            let file = DataFile { partition: partition_values(Some(chunk), Some(20_000)), ..DataFile::default() };
            assert_eq!(time_partition(&file), Some(20_000));
        }
        assert_eq!(partition_values(Some(Chunk::Day), Some(1)), [Some(Datum::Date(1))]);
        assert_eq!(partition_values(None, None), Vec::new());
        assert_eq!(time_partition(&DataFile::default()), None);
    }

    #[test]
    fn only_added_entries_inherit_sequence_numbers() {
        assert_eq!(inherit_sequence(Status::Added, None, 5), 5);
        assert_eq!(inherit_sequence(Status::Existing, None, 5), 0);
        assert_eq!(inherit_sequence(Status::Existing, Some(3), 5), 3);
    }
}
