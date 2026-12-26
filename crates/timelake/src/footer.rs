//! Parquet footers (with their page indexes) of data files, through the lake's cache: decoded for scans, encoded for
//! the head that carries them (spec 7, P2). The encoding is `timelake_format::footer`'s.
//!
//! A footer comes encoded from a head, and stays so in the cache until a scan needs it: a decoded footer takes several
//! times the memory, and most of a head's footers aren't read by a query. The decoded one then takes its place. What a scan
//! must not trust in a file is left out of it, but not of what a head carries: that is always the file's own footer.
//!
//! The decoded one also has the names that the table's columns have now ([`FileColumns`]). Scans find columns, statistics,
//! page indexes, and bloom filters by name, so all of them are the right column's.

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use parquet::basic::Type;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::statistics::Statistics;
use timelake_format::columns::{NAME_MAPPING, TableColumns, unclear_column};
use timelake_format::footer::{self, PREFETCH};

use crate::cache::MetadataFile;
use crate::error::{Error, Result};
use crate::lake::Lake;
use crate::table::{LiveEntry, Table, column_history};

/// A table's columns as scans find them in its data files: by field id, as Iceberg does. Another program can rename columns,
/// swap their names, or give a new column the name of a dropped one. In the files from before, a name then means another
/// column than in the table.
#[derive(Debug)]
pub(crate) struct FileColumns {
    columns: TableColumns,
    /// The same for versions of the table that find the same columns.
    id: u64,
}

impl FileColumns {
    pub(crate) fn of(table: &Table) -> Self {
        let metadata = table.metadata();
        let history = column_history(metadata);
        let name_mapping = metadata.properties().get(NAME_MAPPING).map(String::as_str);
        // Schema ids alone don't tell versions apart: the id of a schema that was removed can be given to another one.
        let mut id = DefaultHasher::new();
        (table.schema().fields(), &history.schemas, name_mapping).hash(&mut id);
        Self { columns: TableColumns::new(&table.schema(), &history, name_mapping), id: id.finish() }
    }

    #[cfg(test)]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }
}

/// A data file's footer as scans read it.
#[derive(Clone, Debug)]
pub(crate) struct DecodedFooter {
    /// With the names of the table's columns, and without the bounds that a scan must not prune with ([`without_bounds`]).
    metadata: Arc<ParquetMetaData>,
    /// The [`FileColumns::id`] of the names.
    columns: u64,
    /// The table's columns whose values in the file can't be told (`Fitted::unclear`).
    unclear: Arc<[String]>,
    /// The file's own footer as a head carries it, if it differs: other readers go by the head.
    own: Option<Bytes>,
}

impl DecodedFooter {
    /// `metadata`, the footer of `file`, for scans of a table with `columns`. `own` is the file's own one as a head carries
    /// it, if that is at hand; it must be if `metadata` differs from it.
    fn new(metadata: ParquetMetaData, own: Option<Bytes>, file: &LiveEntry, columns: &FileColumns) -> Result<Self> {
        let fitted = columns.columns.fit(&metadata)?;
        let (footer, columns, unclear) = (fitted.footer, columns.id, fitted.unclear.into());
        let unsafe_columns = unsafe_columns(footer.as_ref().unwrap_or(&metadata), |id| file.has_no_nan(id));
        if footer.is_none() && unsafe_columns.is_empty() {
            return Ok(Self { metadata: Arc::new(metadata), columns, unclear, own: None });
        }
        let own = own.map_or_else(|| encode(&metadata), Ok)?;
        let metadata = without_bounds(footer.unwrap_or(metadata), &unsafe_columns)?;
        Ok(Self { metadata: Arc::new(metadata), columns, unclear, own: Some(own) })
    }

    pub(crate) fn metadata(&self) -> &Arc<ParquetMetaData> {
        &self.metadata
    }

    /// An error if a query that uses the columns `used` can't be answered from the file at `uri`, because it doesn't tell
    /// which of its columns one of them is.
    pub(crate) fn check_known(&self, used: &HashSet<String>, uri: &str) -> Result<()> {
        let Some(column) = self.unclear.iter().find(|c| used.contains(*c)) else { return Ok(()) };
        Err(Error::invalid(unclear_column(uri, column)))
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

/// The footer of `file`, a data file of `table`, as a scan may use it, from the lake's cache or the store: first the file's
/// last `prefetch` bytes ([`PREFETCH`] unless given), then the rest of a larger footer. A scan gives the `store` that it
/// reads through.
pub(crate) async fn read(
    table: &Table,
    file: &LiveEntry,
    prefetch: Option<usize>,
    store: Option<Arc<dyn ObjectStore>>,
) -> Result<DecodedFooter> {
    let (cache, columns) = (&table.lake().caches().metadata, table.file_columns());
    let (uri, size) = (file.data_file.file_path(), file.data_file.file_size_in_bytes());
    let encoded = match cache.get(uri) {
        Some(MetadataFile::Footer(footer)) if footer.columns == columns.id => return Ok(footer),
        // Read for a version of the table with other names.
        Some(MetadataFile::Footer(footer)) => Some(footer.encoded()?),
        Some(MetadataFile::EncodedFooter(bytes)) => Some(bytes),
        _ => None,
    };
    // One that can't be decoded is still in the file.
    let decoded = encoded.and_then(|bytes| Some((footer::decode(&bytes, PageIndexPolicy::Optional).ok()?, bytes)));
    let footer = match decoded {
        Some((metadata, bytes)) => DecodedFooter::new(metadata, Some(bytes), file, columns)?,
        None => DecodedFooter::new(fetch_once(table.lake(), uri, size, prefetch, store).await?, None, file, columns)?,
    };
    cache.insert(uri.to_string(), MetadataFile::Footer(footer.clone()));
    Ok(footer)
}

/// The footer of the data file at `uri`, of `size` bytes, as a head carries it.
pub(crate) async fn encoded(lake: &Lake, uri: &str, size: u64) -> Result<Bytes> {
    match lake.caches().metadata.get(uri) {
        Some(MetadataFile::EncodedFooter(bytes)) => Ok(bytes),
        Some(MetadataFile::Footer(footer)) => footer.encoded(),
        _ => {
            let bytes = encode(&fetch_once(lake, uri, size, None, None).await?)?;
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

/// Like [`fetch`], once for all who need the footer at the same time.
async fn fetch_once(
    lake: &Lake,
    uri: &str,
    size: u64,
    prefetch: Option<usize>,
    store: Option<Arc<dyn ObjectStore>>,
) -> Result<ParquetMetaData> {
    let load = || {
        let (lake, uri, store) = (lake.clone(), uri.to_string(), store.clone());
        async move { Ok(Arc::new(fetch(&lake, &uri, size, prefetch, store).await?)) }
    };
    let (_, footer) = lake.caches().loading.footers.load(&uri.to_string(), load).await?;
    Ok(Arc::unwrap_or_clone(footer))
}

async fn fetch(
    lake: &Lake,
    uri: &str,
    size: u64,
    prefetch: Option<usize>,
    store: Option<Arc<dyn ObjectStore>>,
) -> Result<ParquetMetaData> {
    let storage = lake.storage();
    let mut reader = match store {
        Some(store) => storage.parquet_file_in(store, uri, size)?,
        None => storage.parquet_file(uri, size)?,
    };
    let prefetch = prefetch.unwrap_or(usize::try_from(PREFETCH).expect("64 KiB fits a usize"));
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
    use crate::testing::{T0, answer, batch, change_fields, faulty_lake, no_maintenance, opts, reopen};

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
    /// of the process that writes the head has read it, and whether or not the table has other names for its columns by
    /// now: other readers go by the head.
    #[tokio::test]
    async fn a_head_carries_the_files_own_footers() {
        let above = |value: &str| format!("SELECT count(*) FROM iot.r WHERE {value} > 2");
        for (nested, renamed) in [(false, false), (true, false), (false, true)] {
            let (lake, store) = faulty_lake();
            let schema = readings(T0, nested).schema();
            let mut table = lake.create_table("iot.r", &schema, opts()).await.unwrap();
            let session = Session::new(lake.clone());
            for i in 0..2 {
                table = table.append(&[readings(T0 + i * 10, nested)], no_maintenance()).await.unwrap().0;
                answer(&session, &above("value")).await.unwrap();
            }
            let value = if renamed { "level" } else { "value" };
            if renamed {
                change_fields(&table, |fields| fields[2]["name"] = value.into()).await;
                table = lake.table("iot.r").await.unwrap();
                answer(&session, &above(value)).await.unwrap();
            }
            let last = readings(T0 + 20, nested);
            let mut fields = last.schema().fields().to_vec();
            fields[2] = Arc::new(fields[2].as_ref().clone().with_name(value));
            let last = RecordBatch::try_new(Arc::new(Schema::new(fields)), last.columns().to_vec()).unwrap();
            table = table.append(&[last], no_maintenance()).await.unwrap().0;
            answer(&session, &above(value)).await.unwrap();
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
                    encode(&fetch(&fresh, uri, size, None, None).await.unwrap()).unwrap(),
                    "nested: {nested}, renamed: {renamed}"
                );
            }
            let expected = answer(&session, &above(value)).await.unwrap();
            assert!(expected.contains("| 6 "), "{expected}");
            assert_eq!(answer(&Session::new(fresh), &above(value)).await.unwrap(), expected);
        }
    }
}
