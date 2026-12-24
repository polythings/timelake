//! Parquet footers (with their page indexes) of data files, through the lake's cache: decoded for scans, encoded for
//! the head that carries them (spec 7, P2). The encoding is `timelake_format::footer`'s.
//!
//! A footer comes encoded from a head, and stays so in the cache until a scan needs it: a decoded footer takes several
//! times the memory, and most of a head's footers aren't read by a query. The decoded one then takes its place. What a scan
//! must not trust in a file is left out of it, but not of what a head carries: that is always the file's own footer.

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

/// A footer with its page index takes up to about this share of a data file: 1/250 of the industrial benchmark's
/// compacted files, whose million-row row groups have a hundred pages a column.
const FOOTER_SHARE: u64 = 128;
/// The most read from the end of a file before its footer's length is known.
const MAX_PREFETCH: u64 = 512 << 10;

/// A data file's footer as scans read it.
#[derive(Clone, Debug)]
pub(crate) struct DecodedFooter {
    /// Without the bounds that a scan must not prune with ([`without_bounds`]).
    metadata: Arc<ParquetMetaData>,
    /// The file's own footer as a head carries it, if bounds were left out: other readers go by the head.
    own: Option<Bytes>,
}

impl DecodedFooter {
    /// `metadata`, the footer of the data file `file`, which a head carries as `encoded`, for scans.
    fn new(metadata: ParquetMetaData, encoded: Option<Bytes>, file: &LiveEntry) -> Result<Self> {
        let columns = unsafe_columns(&metadata, |id| file.has_no_nan(id));
        if columns.is_empty() {
            return Ok(Self { metadata: Arc::new(metadata), own: None });
        }
        let own = encoded.map_or_else(|| encode(&metadata), Ok)?;
        Ok(Self { metadata: Arc::new(without_bounds(metadata, &columns)?), own: Some(own) })
    }

    /// As a head carries it.
    fn encoded(&self) -> Result<Bytes> {
        self.own.clone().map_or_else(|| encode(&self.metadata), Ok)
    }

    /// About how much memory it takes, in bytes.
    pub(crate) fn weight(&self) -> usize {
        self.metadata.memory_size() + self.own.as_ref().map_or(0, Bytes::len)
    }
}

/// The footer of the data file `file` as a scan may prune with it, from the lake's cache or the store: first the file's
/// last `prefetch` bytes, then the rest of a larger footer. Unless given, `prefetch` grows with the file, so that one
/// request is usually enough.
pub(crate) async fn read(lake: &Lake, file: &LiveEntry, prefetch: Option<usize>) -> Result<Arc<ParquetMetaData>> {
    let (uri, size) = (file.data_file.file_path(), file.data_file.file_size_in_bytes());
    let encoded = match lake.caches().metadata.get(uri) {
        Some(MetadataFile::Footer(footer)) => return Ok(footer.metadata),
        Some(MetadataFile::EncodedFooter(bytes)) => Some(bytes),
        _ => None,
    };
    // One that can't be decoded is still in the file.
    let decoded = encoded.and_then(|bytes| Some((footer::decode(&bytes, PageIndexPolicy::Optional).ok()?, bytes)));
    let footer = match decoded {
        Some((metadata, bytes)) => DecodedFooter::new(metadata, Some(bytes), file)?,
        None => DecodedFooter::new(fetch(lake, uri, size, prefetch).await?, None, file)?,
    };
    lake.caches().metadata.insert(uri.to_string(), MetadataFile::Footer(footer.clone()));
    Ok(footer.metadata)
}

/// The footer of the data file at `uri`, of `size` bytes, as a head carries it.
pub(crate) async fn encoded(lake: &Lake, uri: &str, size: u64) -> Result<Bytes> {
    match lake.caches().metadata.get(uri) {
        Some(MetadataFile::EncodedFooter(bytes)) => Ok(bytes),
        Some(MetadataFile::Footer(footer)) => footer.encoded(),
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

/// The float columns (leaves) of a file that may hold NaN: a scan would prune with their bounds, which leave NaN out.
/// `has_no_nan` says for a field id whether the file surely has none.
fn unsafe_columns(metadata: &ParquetMetaData, has_no_nan: impl Fn(i32) -> bool) -> Vec<usize> {
    let schema = metadata.file_metadata().schema_descr();
    let is_unsafe = |column: &usize| {
        let column = schema.column(*column);
        let id = column.self_type().get_basic_info();
        matches!(column.physical_type(), Type::FLOAT | Type::DOUBLE) && !(id.has_id() && has_no_nan(id.id()))
    };
    (0..schema.num_columns()).filter(is_unsafe).collect()
}

/// `metadata` without the bounds of `columns`, of row groups and of pages.
fn without_bounds(metadata: ParquetMetaData, columns: &[usize]) -> Result<ParquetMetaData> {
    let mut metadata = metadata.into_builder();
    let mut pages = metadata.take_column_index();
    for group in pages.iter_mut().flatten() {
        for &column in columns {
            if let Some(index) = group.get_mut(column) {
                *index = ColumnIndexMetaData::NONE;
            }
        }
    }
    let without_bounds = |group: RowGroupMetaData| {
        let mut group = group.into_builder();
        let mut chunks = group.take_columns();
        for &column in columns {
            let chunk = &chunks[column];
            let nulls = chunk.statistics().map(Statistics::null_count_opt);
            let nulls = nulls.map(|nulls| match chunk.column_type() {
                Type::FLOAT => Statistics::float(None, None, None, nulls, false),
                _ => Statistics::double(None, None, None, nulls, false),
            });
            let stripped = chunk.clone().into_builder().set_column_index_offset(None).set_column_index_length(None);
            chunks[column] = match nulls {
                Some(nulls) => stripped.set_statistics(nulls),
                None => stripped,
            }
            .build()?;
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
    let mut reader = lake.storage().parquet_footer(uri, size)?;
    let expected = (size / FOOTER_SHARE).clamp(PREFETCH, MAX_PREFETCH);
    let prefetch = prefetch.unwrap_or(usize::try_from(expected).expect("512 KiB fits a usize"));
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_prefetch_hint(Some(prefetch))
        .load_and_finish(&mut reader, size)
        .await?;
    Ok(metadata)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, Float64Array, RecordBatch, StructArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use timelake_format::head::content::Contents;
    use timelake_format::layout::head_uri;

    use super::*;
    use crate::Session;
    use crate::testing::{T0, answer, batch, faulty_lake, no_maintenance, opts, reopen};

    /// Three readings from `start`, one of them NaN, and with `nested` the same values in a struct, where nothing counts NaN.
    fn readings(start: i64, nested: bool) -> RecordBatch {
        let values = [1.0, f64::NAN, 3.0];
        let rows = batch(&(0..).zip(values).map(|(i, v)| (start + i64::from(i), i, v)).collect::<Vec<_>>());
        if !nested {
            return rows;
        }
        let max = Arc::new(Field::new("max", DataType::Float64, true));
        let state = StructArray::from(vec![(max, Arc::new(Float64Array::from(values.to_vec())) as ArrayRef)]);
        let mut fields = rows.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("state", state.data_type().clone(), true)));
        let mut columns = rows.columns().to_vec();
        columns.push(Arc::new(state));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    /// Scans leave out bounds that they can't trust. A head carries each footer as its file has it, whether or not a scan
    /// of the process that writes the head has read it: other readers go by the head.
    #[tokio::test]
    async fn a_head_carries_the_files_own_footers() {
        const ABOVE: &str = "SELECT count(*) FROM iot.r WHERE value > 2";
        for nested in [false, true] {
            let (lake, store) = faulty_lake();
            let schema = readings(T0, nested).schema();
            let mut table = lake.create_table("iot.r", &schema, opts()).await.unwrap();
            let session = Session::new(lake.clone());
            for i in 0..3 {
                table = table.append(&[readings(T0 + i * 10, nested)], no_maintenance()).await.unwrap().0;
                answer(&session, ABOVE).await.unwrap();
            }
            crate::flush().await;

            let bytes = lake.storage().read_opt(&head_uri(table.location())).await.unwrap().unwrap();
            let head = Contents::decode(&bytes, |codec| lake.head_codecs().get(codec)).unwrap();
            assert_eq!(head.footers.len(), 3);
            let fresh = reopen(&store);
            for file in table.files().await.unwrap().iter() {
                let (uri, size) = (file.data_file.file_path(), file.data_file.file_size_in_bytes());
                let carried =
                    head.footers.iter().find(|(path, _)| path == uri).map(|(_, footer)| footer.clone()).unwrap();
                footer::decode(&carried.clone().into(), PageIndexPolicy::Optional).unwrap();
                assert_eq!(
                    carried,
                    encode(&fetch(&fresh, uri, size, None).await.unwrap()).unwrap(),
                    "nested: {nested}"
                );
            }
            let expected = answer(&session, ABOVE).await.unwrap();
            assert!(expected.contains("| 6 "), "{expected}");
            assert_eq!(answer(&Session::new(fresh), ABOVE).await.unwrap(), expected);
        }
    }
}
