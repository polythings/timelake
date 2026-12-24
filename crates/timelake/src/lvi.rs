//! Last-value index: one small Parquet file per snapshot holding the latest row of every series.
//!
//! "Current state of every device" is the most common IoT query: a generic engine scans everything
//! to find each series' newest row (34–317 ms in the first benchmark runs, spec 44, against 2–3 ms
//! in TimescaleDB). The index makes it a single small read. It is maintained incrementally on
//! every append (previous index ⊕ newest rows of the appended data), referenced from the snapshot
//! summary (`timelake.last-value-index`), and plain Parquet, so `DuckDB` can read it too.

use arrow::array::RecordBatch;

use crate::cache::MetadataFile;
use crate::error::Result;
use crate::table::Table;

/// Reads an index (from the lake's cache when possible), with the columns `table` has. The cache keeps the columns that
/// the index was written with: versions of the table with other ones share it.
pub(crate) async fn read(table: &Table, uri: &str) -> Result<RecordBatch> {
    let cache = &table.lake().caches().metadata;
    let batch = if let Some(MetadataFile::LastValues(batch)) = cache.get(uri) {
        batch
    } else {
        let batch = timelake_format::lvi::decode(table.lake().storage().read(uri).await?)?;
        cache.insert(uri.to_string(), MetadataFile::LastValues(batch.clone()));
        batch
    };
    Ok(timelake_format::lvi::fit(&batch, &table.schema())?)
}

/// A fresh location for the index of a new snapshot.
pub(crate) fn new_uri(table: &Table, snapshot_id: i64) -> String {
    timelake_format::layout::last_value_index_uri(table.location(), snapshot_id, uuid::Uuid::new_v4())
}

/// The index for a new snapshot: the base snapshot's index merged with the newest rows of the
/// appended data. `None` if the table has no time column.
pub(crate) async fn merged(base: &Table, delta: &RecordBatch) -> Result<Option<RecordBatch>> {
    let mut parts = vec![];
    if let Some(uri) = base.last_value_index() {
        parts.push(read(base, &uri).await?);
    }
    parts.push(delta.clone());
    Ok(timelake_format::rows::merge_latest(&base.schema(), base.contract(), &parts)?)
}
