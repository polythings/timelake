//! Last-value index: one small Parquet file per snapshot holding the latest row of every series.
//!
//! "Current state of every device" is the most common IoT query: a generic engine scans everything
//! to find each series' newest row (34–317 ms in the first benchmark runs, spec 44, against 2–3 ms
//! in TimescaleDB). The index makes it a single small read. It is maintained incrementally on
//! every append (previous index ⊕ newest rows of the appended data), referenced from the snapshot
//! summary (`timelake.last-value-index`), and plain Parquet, so `DuckDB` can read it too.

use arrow::array::RecordBatch;
use timelake_format::lvi::{decode, fit, has_columns};

use crate::cache::MetadataFile;
use crate::error::Result;
use crate::lake::Lake;
use crate::maintain::is_not_found;
use crate::table::Table;

/// Reads an index (from the lake's cache when possible), with the columns `table` has. Versions of the table with other
/// columns can share the index. So the cache keeps those of its file, or of the head it came with, which may lack some.
pub(crate) async fn read(table: &Table, uri: &str) -> Result<RecordBatch> {
    let (cache, schema) = (&table.lake().caches().metadata, table.schema());
    let cached = cache.get(uri);
    if let Some(MetadataFile::HeadLastValues(rows)) = &cached
        && has_columns(rows, &schema)
        && let Ok(rows) = fit(rows, &schema)
    {
        return Ok(rows);
    }
    let rows = if let Some(MetadataFile::LastValues(rows)) = cached {
        rows
    } else {
        let load = || {
            let (lake, uri) = (table.lake().clone(), uri.to_string());
            async move {
                let rows = decode(lake.storage().read(&uri).await?)?;
                lake.caches().metadata.insert(uri, MetadataFile::LastValues(rows.clone()));
                Ok(rows)
            }
        };
        table.lake().caches().loading.last_values.load(&uri.to_string(), load).await?.1
    };
    Ok(fit(&rows, &schema)?)
}

/// [`read`], for a query. `None` if the table has no index that counts, or if its file is gone: Iceberg's metadata
/// doesn't name it, so a program that removes orphan files takes it (#555). Queries on this version then read the data
/// files, which have the same rows.
pub(crate) async fn for_query(table: &Table) -> Result<Option<RecordBatch>> {
    let Some(uri) = table.index_by_series() else { return Ok(None) };
    match read(table, &uri).await {
        Err(e) if is_not_found(&e) => {
            table.index_is_gone();
            Ok(None)
        }
        rows => rows.map(Some),
    }
}

/// Caches the index at `uri` as a head carries it, unless its file's own columns are there.
pub(crate) fn keep(lake: &Lake, uri: String, rows: RecordBatch) {
    let cache = &lake.caches().metadata;
    if !matches!(cache.peek(&uri), Some(MetadataFile::LastValues(_))) {
        cache.insert(uri, MetadataFile::HeadLastValues(rows));
    }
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

#[cfg(test)]
mod tests;
