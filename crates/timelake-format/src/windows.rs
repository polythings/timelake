//! Reading a row group a window of rows at a time, for compaction (spec 19). It does no I/O: the caller fetches the
//! compressed bytes ([`RowGroup::range`]).
//!
//! A merge reads many files at once. A Parquet reader of all their columns would hold a decompressor, a page, and the
//! dictionary of each column of each file, for as long as it reads: far more than the rows need if there are many
//! columns. So this decodes one column after the other, and only the rows of the next window. A file holds the
//! compressed row group and the rows of a window, which its footer tells beforehand ([`Windows::memory`]).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, RecordBatchReader};
use arrow_schema::{ArrowError, Schema};
use arrow_select::concat::concat;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::basic::Type as PhysicalType;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};

use crate::error::WriteResult;

/// How large a window may be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowSize {
    /// Rows. A page is decompressed for each window that has rows of it, so this should be about a page.
    pub rows: usize,
    /// About how many bytes the rows may take in Arrow's format: with many columns, a window has a half, a quarter, or
    /// an eighth of the rows.
    pub bytes: usize,
}

impl WindowSize {
    /// The rows of a window if a row takes `row_bytes`.
    pub fn rows_of(self, row_bytes: usize) -> usize {
        let fits = |rows: &usize| rows.saturating_mul(row_bytes) <= self.bytes;
        (0..3).map(|halved| self.rows >> halved).find(fits).unwrap_or(self.rows >> 3).max(1)
    }
}

/// How to read the row groups of a file in windows.
#[derive(Clone, Debug)]
pub struct Windows {
    metadata: ArrowReaderMetadata,
    /// The leaves to read, by the top-level columns that they are of.
    columns: Vec<Vec<usize>>,
    /// Rows per window.
    rows: usize,
    /// About how much a row takes in Arrow's format.
    row_bytes: usize,
}

impl Windows {
    /// To read `columns` of the file with `metadata` in windows of this `size`.
    pub fn new(metadata: ArrowReaderMetadata, columns: &ProjectionMask, size: WindowSize) -> Self {
        let schema = metadata.parquet_schema();
        let mut leaves: Vec<Vec<usize>> = vec![vec![]; schema.root_schema().get_fields().len()];
        for leaf in (0..schema.num_columns()).filter(|leaf| columns.leaf_included(*leaf)) {
            leaves[schema.get_column_root_idx(leaf)].push(leaf);
        }
        leaves.retain(|leaves| !leaves.is_empty());
        let mut windows = Self { metadata, columns: leaves, rows: 1, row_bytes: 0 };
        windows.row_bytes = (0..windows.row_groups()).map(|group| windows.row_bytes_of(group)).max().unwrap_or(0);
        windows.rows = size.rows_of(windows.row_bytes);
        windows
    }

    /// About how much a row takes in Arrow's format, in the row group with the largest ones.
    pub fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    fn row_bytes_of(&self, group: usize) -> usize {
        let rows = self.group(group).num_rows().unsigned_abs().max(1);
        usize::try_from(self.arrow_bytes(group).div_ceil(rows)).unwrap_or(usize::MAX)
    }

    /// About how much all rows take in Arrow's format.
    pub fn all_rows(&self) -> usize {
        let bytes = (0..self.row_groups()).map(|group| self.arrow_bytes(group)).sum::<u64>();
        usize::try_from(bytes).unwrap_or(usize::MAX)
    }

    fn arrow_bytes(&self, group: usize) -> u64 {
        let rows = self.group(group).num_rows().unsigned_abs();
        self.chunks(group).map(|chunk| arrow_bytes(chunk, rows)).sum()
    }

    /// How many row groups the file has.
    pub fn row_groups(&self) -> usize {
        self.metadata.metadata().num_row_groups()
    }

    /// The part of the file to fetch for a row group: from the first to the last of the columns to read. `None` if there
    /// is nothing to read.
    pub fn range(&self, group: usize) -> Option<Range<u64>> {
        let ranges = self.chunks(group).map(ColumnChunkMetaData::byte_range).map(|(start, len)| start..start + len);
        ranges.reduce(|a, b| a.start.min(b.start)..a.end.max(b.end))
    }

    /// The rows of a row group, given the bytes of its [`Self::range`].
    pub fn read(&self, group: usize, bytes: Bytes) -> RowGroupReader {
        let offset = self.range(group).map_or(0, |range| range.start);
        let rows = usize::try_from(self.group(group).num_rows()).unwrap_or(0);
        let part = Part { offset, bytes };
        RowGroupReader { windows: self.clone(), group, part, next: 0, rows }
    }

    /// The bytes that reading takes at once: the compressed bytes of a row group, and the rows of two windows, since a
    /// merge can still have the last one while it gets the next. What decoding a column takes for a moment isn't in it.
    pub fn memory(&self) -> usize {
        (0..self.row_groups()).map(|group| self.memory_of(group)).max().unwrap_or(0)
    }

    fn memory_of(&self, group: usize) -> usize {
        let rows = usize::try_from(self.group(group).num_rows()).unwrap_or(0).min(2 * self.rows);
        let fetched = self.range(group).map_or(0, |range| range.end - range.start);
        rows.saturating_mul(self.row_bytes).saturating_add(usize::try_from(fetched).unwrap_or(usize::MAX))
    }

    fn group(&self, group: usize) -> &RowGroupMetaData {
        self.metadata.metadata().row_group(group)
    }

    fn chunks(&self, group: usize) -> impl Iterator<Item = &ColumnChunkMetaData> {
        self.columns.iter().flatten().map(move |&leaf| self.group(group).column(leaf))
    }
}

/// About how much a column chunk of `rows` rows takes in Arrow's format.
fn arrow_bytes(chunk: &ColumnChunkMetaData, rows: u64) -> u64 {
    let values = chunk.num_values().unsigned_abs();
    let width = match chunk.column_type() {
        PhysicalType::BOOLEAN => 1,
        PhysicalType::INT32 | PhysicalType::FLOAT => 4,
        PhysicalType::INT64 | PhysicalType::INT96 | PhysicalType::DOUBLE => 8,
        PhysicalType::FIXED_LEN_BYTE_ARRAY => u64::try_from(chunk.column_descr().type_length()).unwrap_or(16).max(16),
        // An offset, and the text or bytes. The footer says how many these are if the writer counted them. Without
        // that, a dictionary hides them, but its values can't be longer than the whole chunk.
        PhysicalType::BYTE_ARRAY => {
            let bytes = chunk.unencoded_byte_array_data_bytes().unwrap_or(chunk.uncompressed_size()).unsigned_abs();
            4 + bytes.div_ceil(values.max(1))
        }
    };
    // Which values are null.
    width * values + rows.div_ceil(8)
}

/// The rows of a row group in batches of a window ([`Windows::read`]).
#[derive(Debug)]
pub struct RowGroupReader {
    windows: Windows,
    group: usize,
    part: Part,
    next: usize,
    rows: usize,
}

impl RowGroupReader {
    /// The rows from `self.next` on, `rows` of them, column by column.
    fn window(&self, rows: usize) -> WriteResult<RecordBatch> {
        let (mut fields, mut columns) = (vec![], vec![]);
        for leaves in &self.windows.columns {
            let reader = self.column(leaves, rows)?;
            fields.push(reader.schema().field(0).clone());
            let parts = reader.map(|batch| Ok(Arc::clone(batch?.column(0)))).collect::<Result<Vec<_>, ArrowError>>()?;
            columns.push(match parts.as_slice() {
                [column] => Arc::clone(column),
                parts => concat(&parts.iter().map(ArrayRef::as_ref).collect::<Vec<_>>())?,
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?)
    }

    /// A reader of the window for the top-level column with these `leaves`.
    fn column(&self, leaves: &[usize], rows: usize) -> Result<ParquetRecordBatchReader, ParquetError> {
        let metadata = self.windows.metadata.clone();
        let columns = ProjectionMask::leaves(metadata.parquet_schema(), leaves.iter().copied());
        let selection = RowSelection::from(vec![RowSelector::skip(self.next), RowSelector::select(rows)]);
        ParquetRecordBatchReaderBuilder::new_with_metadata(self.part.clone(), metadata)
            .with_projection(columns)
            .with_row_groups(vec![self.group])
            .with_row_selection(selection)
            .with_batch_size(rows)
            .build()
    }
}

impl Iterator for RowGroupReader {
    type Item = WriteResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let rows = self.windows.rows.min(self.rows - self.next);
        if rows == 0 {
            return None;
        }
        let window = self.window(rows);
        // After an error there is nothing more to read.
        self.next = if window.is_ok() { self.next + rows } else { self.rows };
        if self.next == self.rows {
            self.part.bytes = Bytes::new();
        }
        Some(window)
    }
}

/// A part of a file, as a Parquet chunk reader: reads must fall in it.
#[derive(Clone, Debug)]
struct Part {
    offset: u64,
    bytes: Bytes,
}

impl Part {
    /// The bytes from `start` on.
    fn from(&self, start: u64) -> Result<Bytes, ParquetError> {
        let from = start.checked_sub(self.offset).and_then(|from| usize::try_from(from).ok());
        let from = from.filter(|from| *from <= self.bytes.len());
        let from = from.ok_or_else(|| ParquetError::General(format!("byte {start} is outside of what was fetched")))?;
        Ok(self.bytes.slice(from..))
    }
}

impl Length for Part {
    fn len(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }
}

impl ChunkReader for Part {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> Result<Self::T, ParquetError> {
        Ok(bytes::Buf::reader(self.from(start)?))
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes, ParquetError> {
        let bytes = self.from(start)?;
        if length > bytes.len() {
            return Err(ParquetError::EOF(format!("{length} bytes from {start} on go past what was fetched")));
        }
        Ok(bytes.slice(..length))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::types::Float64Type;
    use arrow_array::{Array, BooleanArray, Float64Array, Int32Array, ListArray, StringArray, StructArray};
    use arrow_schema::Field;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::file::properties::WriterProperties;

    use super::*;

    const ALL: [&str; 6] = ["numbers", "pair", "few", "text", "flags", "list"];

    /// Rows with nulls, text, few and many different values, and nested columns.
    fn rows(n: usize) -> RecordBatch {
        let some = |i: usize| !i.is_multiple_of(7);
        let numbers: Float64Array = (0..n).map(|i| some(i).then_some(i as f64 * 1.1)).collect();
        let few = Int32Array::from_iter_values((0..n).map(|i| i32::try_from(i % 5).unwrap()));
        let text: StringArray = (0..n).map(|i| some(i).then(|| "text ".repeat(i % 9))).collect();
        let flags: BooleanArray = (0..n).map(|i| Some(i.is_multiple_of(3))).collect();
        let list = (0..n).map(|i| some(i).then(|| (0..i % 4).map(|j| Some(j as f64)).collect::<Vec<_>>()));
        let list = ListArray::from_iter_primitive::<Float64Type, _, _>(list);
        let field = |name: &str, column: &ArrayRef| Field::new(name, column.data_type().clone(), true);
        let (numbers, few): (ArrayRef, ArrayRef) = (Arc::new(numbers), Arc::new(few));
        let pair = StructArray::new(
            vec![field("a", &numbers), field("b", &few)].into(),
            vec![numbers.clone(), few.clone()],
            Some((0..n).map(some).collect()),
        );
        let columns: Vec<ArrayRef> =
            vec![numbers, Arc::new(pair), few, Arc::new(text), Arc::new(flags), Arc::new(list)];
        let schema =
            Schema::new(ALL.iter().zip(&columns).map(|(name, column)| field(name, column)).collect::<Vec<_>>());
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// `rows` in small pages, with dictionaries that outgrow their page, in row groups of 1,500 rows.
    fn file(rows: &RecordBatch) -> Bytes {
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1500))
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(50)
            .set_dictionary_page_size_limit(2000)
            .build();
        let mut writer = ArrowWriter::try_new(vec![], rows.schema(), Some(properties)).unwrap();
        writer.write(rows).unwrap();
        writer.into_inner().unwrap().into()
    }

    /// The `columns` of `file` in windows of `rows`.
    fn windows(file: &Bytes, columns: &[&str], rows: usize) -> Windows {
        let metadata = ArrowReaderMetadata::load(file, ArrowReaderOptions::default()).unwrap();
        let roots: Vec<_> = columns.iter().map(|name| metadata.schema().index_of(name).unwrap()).collect();
        let mask = ProjectionMask::roots(metadata.parquet_schema(), roots);
        Windows::new(metadata, &mask, WindowSize { rows, bytes: usize::MAX })
    }

    #[test]
    fn a_window_of_large_rows_has_fewer() {
        let size = WindowSize { rows: 8000, bytes: 80_000 };
        let rows = [0, 1, 10, 11, 20, 21, 40, 41, 1000].map(|row_bytes| size.rows_of(row_bytes));
        assert_eq!(rows, [8000, 8000, 8000, 4000, 4000, 2000, 2000, 1000, 1000]);
        assert_eq!(WindowSize { rows: 1, bytes: 0 }.rows_of(5), 1);
    }

    fn fetch(file: &Bytes, windows: &Windows, group: usize) -> Bytes {
        let range = windows.range(group).unwrap_or(0..0);
        file.slice(usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap())
    }

    fn read(file: &Bytes, windows: &Windows) -> Vec<RecordBatch> {
        let groups = 0..windows.row_groups();
        let batches = groups.flat_map(|group| windows.read(group, fetch(file, windows, group)));
        batches.collect::<WriteResult<_>>().unwrap()
    }

    #[test]
    fn windows_have_the_rows_of_the_file() {
        let rows = rows(4000);
        let file = file(&rows);
        for size in [1, 70, 100, 333, 1500, 10_000] {
            let batches = read(&file, &windows(&file, &ALL, size));
            assert!(batches.iter().all(|batch| batch.num_rows() <= size));
            let read = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(read.columns(), rows.columns(), "{size} rows at once");
        }
    }

    #[test]
    fn only_the_wanted_columns_are_read() {
        let rows = rows(4000);
        let file = file(&rows);
        let some = windows(&file, &["few", "pair"], 1000);
        let batches = read(&file, &some);
        assert_eq!(batches.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [1000, 500, 1000, 500, 1000]);
        assert_eq!(batches[0].schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["pair", "few"]);
        assert_eq!(batches[2].column(1).as_ref(), rows.column(2).slice(1500, 1000).as_ref());
        // From the first of them to the last: neither the numbers before nor the text and what follows.
        let (some, all) = (some.range(0).unwrap(), windows(&file, &ALL, 1000).range(0).unwrap());
        assert!(all.start < some.start && some.end < all.end);

        let none = windows(&file, &[], 1000);
        assert_eq!((none.range(0), read(&file, &none).iter().map(RecordBatch::num_rows).sum()), (None, 4000));
    }

    /// What the footer says beforehand is what reading takes: the compressed row group, and two windows.
    #[test]
    fn the_footer_tells_the_memory() {
        let rows = rows(4000);
        let file = file(&rows);
        for (columns, size) in [(&ALL[..], 100), (&ALL[..], 1000), (&ALL[..1], 500), (&ALL[2..4], 1500)] {
            let windows = windows(&file, columns, size);
            let taken = |batch: &RecordBatch| -> usize {
                batch.columns().iter().map(|column| column.to_data().get_slice_memory_size().unwrap()).sum()
            };
            let largest = read(&file, &windows).iter().map(taken).max().unwrap();
            // The largest row group has 1,500 rows.
            let taken = fetch(&file, &windows, 0).len() + (2 * largest).min(largest * 1500 / size);
            let said = windows.memory();
            assert!(said * 10 >= taken * 9 && said <= taken * 2, "{columns:?}, {size} rows: {said}, but took {taken}");
        }
        assert_eq!(windows(&file, &[], 100).memory(), 0);
    }

    #[test]
    fn bytes_that_were_not_fetched_are_an_error() {
        let file = file(&rows(4000));
        let windows = windows(&file, &["numbers", "text"], 100);
        let bytes = fetch(&file, &windows, 1);
        let mut reader = windows.read(1, bytes.slice(..bytes.len() - 5000));
        assert!(reader.by_ref().any(|window| window.is_err()));
        assert!(reader.next().is_none(), "and nothing follows");
    }
}
