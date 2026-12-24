//! Parquet footers (with their page indexes) of data files, through the lake's cache: decoded for scans, encoded for
//! the head that carries them (spec 7, P2). The encoding is `timelake_format::footer`'s.
//!
//! A footer is in the cache once. It comes encoded from a head, and stays so until a scan needs it: a decoded footer
//! takes several times the memory, and most of a head's footers aren't read by a query.

use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::Type;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::statistics::Statistics;
use timelake_format::footer::{self, PREFETCH};

use crate::cache::MetadataFile;
use crate::error::Result;
use crate::lake::Lake;
use crate::table::LiveEntry;

/// The footer of the data file `file` as a scan may prune with it (see [`without_unsafe_bounds`]), from the lake's cache or
/// the store: first the file's last `prefetch` bytes ([`PREFETCH`] unless given), then the rest of a larger footer.
pub(crate) async fn read(lake: &Lake, file: &LiveEntry, prefetch: Option<usize>) -> Result<Arc<ParquetMetaData>> {
    let (uri, size) = (file.data_file.file_path(), file.data_file.file_size_in_bytes());
    let decoded = match lake.caches().metadata.get(uri) {
        Some(MetadataFile::Footer(metadata)) => return Ok(metadata),
        // One that can't be decoded is still in the file.
        Some(MetadataFile::EncodedFooter(bytes)) => footer::decode(&bytes, PageIndexPolicy::Optional).ok(),
        _ => None,
    };
    let metadata = match decoded {
        Some(metadata) => metadata,
        None => fetch(lake, uri, size, prefetch).await?,
    };
    let metadata = Arc::new(without_unsafe_bounds(metadata, |id| file.has_no_nan(id))?);
    lake.caches().metadata.insert(uri.to_string(), MetadataFile::Footer(metadata.clone()));
    Ok(metadata)
}

/// The footer of the data file at `uri`, of `size` bytes, as a head carries it.
pub(crate) async fn encoded(lake: &Lake, uri: &str, size: u64) -> Result<Bytes> {
    match lake.caches().metadata.get(uri) {
        Some(MetadataFile::EncodedFooter(bytes)) => Ok(bytes),
        Some(MetadataFile::Footer(metadata)) => encode(&metadata),
        _ => {
            let bytes = encode(&fetch(lake, uri, size, None).await?)?;
            keep_encoded(lake, uri.to_string(), bytes.clone());
            Ok(bytes)
        }
    }
}

/// Puts a footer a head carried, or one read for a head, in the cache, unless it is there already.
pub(crate) fn keep_encoded(lake: &Lake, uri: String, bytes: Bytes) {
    let cache = &lake.caches().metadata;
    if cache.peek(&uri).is_none() {
        cache.insert(uri, MetadataFile::EncodedFooter(bytes));
    }
}

/// `metadata` without the bounds, of row groups and pages, of the float columns that may hold NaN: a scan would prune
/// with them, though they leave NaN out. `has_no_nan` says for a field id whether the file surely has none.
fn without_unsafe_bounds(metadata: ParquetMetaData, has_no_nan: impl Fn(i32) -> bool) -> Result<ParquetMetaData> {
    let schema = metadata.file_metadata().schema_descr();
    let is_unsafe = |column: &usize| {
        let column = schema.column(*column);
        let id = column.self_type().get_basic_info();
        matches!(column.physical_type(), Type::FLOAT | Type::DOUBLE) && !(id.has_id() && has_no_nan(id.id()))
    };
    let columns: Vec<usize> = (0..schema.num_columns()).filter(is_unsafe).collect();
    if columns.is_empty() {
        return Ok(metadata);
    }
    let mut metadata = metadata.into_builder();
    let mut pages = metadata.take_column_index();
    for group in pages.iter_mut().flatten() {
        for &column in &columns {
            if let Some(index) = group.get_mut(column) {
                *index = ColumnIndexMetaData::NONE;
            }
        }
    }
    let without_bounds = |group: RowGroupMetaData| {
        let mut group = group.into_builder();
        let mut chunks = group.take_columns();
        for &column in &columns {
            let chunk = &chunks[column];
            let Some(nulls) = chunk.statistics().map(Statistics::null_count_opt) else { continue };
            let nulls = match chunk.column_type() {
                Type::FLOAT => Statistics::float(None, None, None, nulls, false),
                _ => Statistics::double(None, None, None, nulls, false),
            };
            chunks[column] = chunk.clone().into_builder().set_statistics(nulls).build()?;
        }
        group.set_column_metadata(chunks).build()
    };
    let groups = metadata.take_row_groups().into_iter().map(without_bounds).collect::<ParquetResult<Vec<_>>>()?;
    Ok(metadata.set_row_groups(groups).set_column_index(pages).build())
}

/// `metadata` as a head carries it, in a buffer of just its size: the one it is written to has spare capacity, which the
/// cache would hold without counting it.
fn encode(metadata: &ParquetMetaData) -> Result<Bytes> {
    Ok(footer::encode(metadata)?.into_boxed_slice().into())
}

async fn fetch(lake: &Lake, uri: &str, size: u64, prefetch: Option<usize>) -> Result<ParquetMetaData> {
    let mut reader = lake.storage().parquet_file(uri, size)?;
    let prefetch = prefetch.unwrap_or(usize::try_from(PREFETCH).expect("64 KiB fits a usize"));
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_prefetch_hint(Some(prefetch))
        .load_and_finish(&mut reader, size)
        .await?;
    Ok(metadata)
}
