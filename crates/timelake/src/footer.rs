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

use arrow::datatypes::DataType;
use bytes::Bytes;
use parquet::basic::Type;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::page_index::{PageIndex, PageIndexBuilder, PageIndexProvider};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use timelake_format::columns::{NAME_MAPPING, TableColumns, unclear_column};
use timelake_format::file::DATA_PAGE_ROWS;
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

/// About how many bytes the page indexes and the footer of `file` take, a little more rather than less: a second read costs
/// a round trip, and too many bytes only their transfer. No metadata of a table says how long a file's footer is, but in
/// the files that Timelake writes it follows from the columns, the row groups, and the pages (measured in spec 22).
fn end_bytes(table: &Table, file: &LiveEntry) -> usize {
    /// For each column: in each file, in each row group, and in each page. Bounds of text take up to 64 bytes each.
    const COLUMN: usize = 450;
    const CHUNK: usize = 150;
    const PAGE: usize = 60;
    const TEXT_PAGE: usize = 180;
    let contract = table.contract();
    let rows = usize::try_from(file.data_file.record_count()).unwrap_or(usize::MAX);
    let groups = rows.div_ceil(contract.row_group_rows.max(1));
    let pages = rows.div_ceil(contract.data_page_rows.unwrap_or(DATA_PAGE_ROWS).max(1));
    let column = |data_type: &DataType| {
        let page = if data_type.is_primitive() { PAGE } else { TEXT_PAGE };
        COLUMN.saturating_add(CHUNK.saturating_mul(groups)).saturating_add(page.saturating_mul(pages))
    };
    let schema = table.schema();
    let bytes = schema.flattened_fields().iter().map(|field| column(field.data_type())).fold(0, usize::saturating_add);
    bytes.max(usize::try_from(PREFETCH).unwrap_or(usize::MAX))
}

/// The footer of `file`, a data file of `table`, as a scan may use it, from the lake's cache or the store: first the file's
/// last `prefetch` bytes ([`end_bytes`] unless given), then the rest of a larger footer.
pub(crate) async fn read(table: &Table, file: &LiveEntry, prefetch: Option<usize>) -> Result<DecodedFooter> {
    let (cache, columns) = (&table.lake().caches().metadata, table.file_columns());
    let (uri, size) = (file.data_file.file_path(), file.data_file.file_size_in_bytes());
    let encoded = match cache.get(uri) {
        Some(MetadataFile::Footer(footer)) if footer.columns == columns.id => return Ok(footer),
        // Read for a version of the table with other names.
        Some(MetadataFile::Footer(footer)) => Some(footer.encoded()?),
        Some(MetadataFile::EncodedFooter(bytes)) => Some(bytes),
        _ => None,
    };
    let prefetch = prefetch.or_else(|| Some(end_bytes(table, file)));
    // One that can't be decoded is still in the file.
    let decoded = encoded.and_then(|bytes| Some((footer::decode(&bytes, PageIndexPolicy::Optional).ok()?, bytes)));
    let footer = match decoded {
        Some((metadata, bytes)) => DecodedFooter::new(metadata, Some(bytes), file, columns)?,
        None => DecodedFooter::new(fetch_once(table.lake(), uri, size, prefetch).await?, None, file, columns)?,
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
            let bytes = encode(&fetch_once(lake, uri, size, None).await?)?;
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
    let pages = metadata.take_page_index();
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
    let pages = pages.map(|pages| pages_without_bounds(pages.as_ref(), &groups, columns)).transpose()?;
    Ok(metadata.set_row_groups(groups).set_page_index(pages.map(|pages| Arc::new(pages) as _)).build())
}

/// The index of the pages of `groups` without the bounds of `columns`.
fn pages_without_bounds(
    pages: &dyn PageIndexProvider,
    groups: &[RowGroupMetaData],
    columns: &[usize],
) -> ParquetResult<PageIndex> {
    let all = groups.first().map_or(0, RowGroupMetaData::num_columns);
    let mut kept = PageIndexBuilder::try_new(groups.len(), all)?;
    for (group, column) in (0..groups.len()).flat_map(|group| (0..all).map(move |column| (group, column))) {
        if let Some(places) = pages.offset_index(group, column) {
            kept.try_put_offset_index(places.clone(), group, column)?;
        }
        if let Some(bounds) = pages.column_index(group, column).filter(|_| !columns.contains(&column)) {
            kept.try_put_column_index(bounds.clone(), group, column)?;
        }
    }
    kept.try_build()
}

/// `metadata` as a head carries it, in a buffer of just its size: the one it is written to has spare capacity, which the
/// cache would hold without counting it.
fn encode(metadata: &ParquetMetaData) -> Result<Bytes> {
    Ok(footer::encode(metadata)?.into_boxed_slice().into())
}

/// Like [`fetch`], once for all who need the footer at the same time.
async fn fetch_once(lake: &Lake, uri: &str, size: u64, prefetch: Option<usize>) -> Result<ParquetMetaData> {
    let load = || {
        let (lake, uri) = (lake.clone(), uri.to_string());
        async move { Ok(Arc::new(fetch(&lake, &uri, size, prefetch).await?)) }
    };
    let (_, footer) = lake.caches().loading.footers.load(&uri.to_string(), load).await?;
    Ok(Arc::unwrap_or_clone(footer))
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

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, Float64Array, RecordBatch, StringArray, StructArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use parquet::file::metadata::ColumnChunkMetaData;
    use timelake_format::head::content::Contents;
    use timelake_format::layout::head_uri;

    use super::*;
    use crate::testing::{T0, answer, batch, change_fields, faulty_lake, no_maintenance, opts, reopen};
    use crate::{Session, property};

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

    /// One read gets the whole footer with its page indexes, and not much more, whatever makes it long: columns, pages, row
    /// groups, or text.
    #[tokio::test]
    async fn the_first_read_of_a_file_has_its_whole_footer() {
        let shapes: [(usize, usize, usize, bool); 6] = [
            (1, 20_000, 1_000_000, false),
            (300, 20_000, 1_000_000, false),
            (300, 100, 1_000_000, false),
            (50, 20, 1_000_000, false),
            (100, 1_000, 200, false),
            (50, 20, 1_000_000, true),
        ];
        for (columns, page_rows, group_rows, text) in shapes {
            let shape = format!("{columns} columns, {page_rows} rows a page, {group_rows} a row group, text {text}");
            let rows = 2_000;
            let base = batch(&(0..rows).map(|i| (T0 + i64::from(i), i, 0.0)).collect::<Vec<_>>());
            let mut fields = base.schema().fields().to_vec();
            let mut arrays = base.columns().to_vec();
            for c in 0..columns {
                let value = |i: i32| (f64::from(i) + c as f64 / 7.0).sin();
                let array: ArrayRef = if text {
                    Arc::new((0..rows).map(|i| Some(format!("{:0100}", value(i)))).collect::<StringArray>())
                } else {
                    Arc::new((0..rows).map(value).collect::<Float64Array>())
                };
                fields.push(Arc::new(Field::new(format!("v{c}"), array.data_type().clone(), true)));
                arrays.push(array);
            }
            let data = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
            let (lake, store) = faulty_lake();
            let mut o = opts();
            for (name, value) in [
                (property::HEAD_FORMAT, "none".to_string()),
                (property::DATA_PAGE_ROWS, page_rows.to_string()),
                (property::ROW_GROUP_ROWS, group_rows.to_string()),
            ] {
                o.properties.insert(name.into(), value);
            }
            let table = lake.create_table("iot.r", &data.schema(), o).await.unwrap();
            table.append(&[data], no_maintenance()).await.unwrap();
            crate::flush().await;

            let table = reopen(&store).table("iot.r").await.unwrap();
            let files = table.files().await.unwrap();
            let gets = store.gets();
            let footer = read(&table, &files[0], None).await.unwrap();
            assert_eq!(store.gets() - gets, 1, "{shape}");

            let groups = footer.metadata().row_groups().iter();
            let end_of_data =
                groups.flat_map(RowGroupMetaData::columns).map(ColumnChunkMetaData::byte_range).map(|(at, n)| at + n);
            let end = files[0].data_file.file_size_in_bytes() - end_of_data.max().unwrap();
            let read = end_bytes(&table, &files[0]) as u64;
            assert!(read <= (3 * end).max(PREFETCH), "{shape}: read {read} bytes for {end}");
        }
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
                    encode(&fetch(&fresh, uri, size, None).await.unwrap()).unwrap(),
                    "nested: {nested}, renamed: {renamed}"
                );
            }
            let expected = answer(&session, &above(value)).await.unwrap();
            assert!(expected.contains("| 6 "), "{expected}");
            assert_eq!(answer(&Session::new(fresh), &above(value)).await.unwrap(), expected);
        }
    }
}
