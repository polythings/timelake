//! Reading a row group a window of rows at a time, for compaction (spec 19). It does no I/O: the caller fetches the
//! compressed bytes ([`Windows::ranges`]).
//!
//! A merge reads many files at once. A Parquet reader holds a decompressor, a page, and the dictionary of each column for
//! as long as it reads: with many columns, far more than the rows need. So this decodes one column after the other, and
//! only the rows of the next window. As many columns as [`Reading::open`] allows keep their reader. The others get a
//! new one for each window, which decompresses the dictionary and the page again. What a file holds, its footer tells
//! beforehand ([`Windows::memory`]).

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, Schema};
use arrow_select::concat::concat;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection, RowSelector,
};
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};

use crate::error::WriteResult;

/// Columns with no more than this many bytes between them are fetched with one request, and those bytes too.
const GAP_BYTES: u64 = 1 << 20;
/// How long a text is taken to be if the footer doesn't tell.
const TEXT_BYTES: u64 = 64;
/// The most that a page takes in files of most writers.
const PAGE_BYTES: u64 = 1 << 20;

/// How large a window may be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowSize {
    /// Rows, about a page.
    pub rows: usize,
    /// About how many bytes the rows may take in Arrow's format: with many columns, a window has a half, a quarter, or
    /// an eighth of the rows.
    pub bytes: usize,
}

/// How to read a file in windows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reading {
    /// How large a window may be.
    pub window: WindowSize,
    /// How many bytes the readers may hold that stay open between windows.
    pub open: usize,
    /// How many windows of the file are in memory at once.
    pub at_once: usize,
}

impl WindowSize {
    /// The rows of a window if a row takes `row_bytes`.
    pub fn rows_of(self, row_bytes: usize) -> usize {
        let fits = |rows: &usize| rows.saturating_mul(row_bytes) <= self.bytes;
        (0..3).map(|halved| self.rows >> halved).find(fits).unwrap_or(self.smallest()).max(1)
    }

    /// The rows of the smallest window.
    fn smallest(self) -> usize {
        (self.rows >> 3).max(1)
    }
}

/// How to read the row groups of a file in windows.
#[derive(Clone, Debug)]
pub struct Windows {
    metadata: ArrowReaderMetadata,
    /// The leaves to read, by the top-level columns that they are of.
    columns: Vec<Vec<usize>>,
    /// The types of the table's columns, and the place of each in `columns` if the file has it.
    table: Vec<(DataType, Option<usize>)>,
    how: Reading,
    /// Rows per window.
    rows: usize,
    /// About how much a row takes in Arrow's format.
    row_bytes: usize,
}

impl Windows {
    /// To read `columns` of the file with `metadata`, as rows of a table with the columns `table`: what they take is
    /// counted in the types that these have, and those that the file lacks count as nulls.
    pub fn new(metadata: ArrowReaderMetadata, columns: &ProjectionMask, table: &Schema, how: Reading) -> Self {
        let schema = metadata.parquet_schema();
        let mut leaves: Vec<Vec<usize>> = vec![vec![]; schema.root_schema().get_fields().len()];
        for leaf in (0..schema.num_columns()).filter(|leaf| columns.leaf_included(*leaf)) {
            leaves[schema.get_column_root_idx(leaf)].push(leaf);
        }
        let roots = schema.root_schema().get_fields().iter().map(|root| root.name());
        let read = roots.zip(&leaves).filter(|(_, leaves)| !leaves.is_empty()).map(|(name, _)| name);
        let places: HashMap<_, _> = read.zip(0..).collect();
        let types = table.fields().iter().map(|f| (f.data_type().clone(), places.get(f.name().as_str()).copied()));
        let table = types.collect();
        leaves.retain(|leaves| !leaves.is_empty());
        let mut windows = Self { metadata, columns: leaves, table, how, rows: 1, row_bytes: 0 };
        windows.row_bytes = (0..windows.row_groups()).map(|group| windows.row_bytes_of(group)).max().unwrap_or(0);
        windows.read_as(how)
    }

    /// The same columns, read in another way.
    #[must_use]
    pub fn read_as(self, how: Reading) -> Self {
        // Texts of unknown length can be far longer than taken here. In the smallest window, that weighs least.
        let known = self.all_rows().is_some();
        let rows = if known { how.window.rows_of(self.row_bytes) } else { how.window.smallest() };
        Self { how, rows, ..self }
    }

    /// About how much a row takes in Arrow's format, in the row group with the largest ones.
    pub fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    fn row_bytes_of(&self, group: usize) -> usize {
        let rows = self.group(group).num_rows().unsigned_abs().max(1);
        usize::try_from(self.arrow_bytes(group).div_ceil(rows)).unwrap_or(usize::MAX)
    }

    /// About how much all rows take in Arrow's format. `None` if the footer doesn't tell.
    pub fn all_rows(&self) -> Option<usize> {
        let told = |chunk: &ColumnChunkMetaData| {
            chunk.column_type() != PhysicalType::BYTE_ARRAY || text_bytes(chunk).is_some()
        };
        let known = (0..self.row_groups()).all(|group| self.chunks(group).all(told));
        let bytes = || (0..self.row_groups()).map(|group| self.arrow_bytes(group)).sum::<u64>();
        known.then(|| usize::try_from(bytes()).unwrap_or(usize::MAX))
    }

    fn arrow_bytes(&self, group: usize) -> u64 {
        let rows = self.group(group).num_rows().unsigned_abs();
        let bytes = self.table.iter().map(|(ty, column)| {
            let leaves = column.map_or(&[][..], |column| &self.columns[column]);
            let chunks: Vec<_> = leaves.iter().map(|&leaf| self.group(group).column(leaf)).collect();
            arrow_bytes(ty, rows, &mut chunks.iter())
        });
        bytes.sum()
    }

    /// How many row groups the file has.
    pub fn row_groups(&self) -> usize {
        self.metadata.metadata().num_row_groups()
    }

    /// The parts of the file to fetch for a row group, in order: the columns to read, and what is between them if that
    /// is little.
    pub fn ranges(&self, group: usize) -> Vec<Range<u64>> {
        let ranges = self.chunks(group).map(ColumnChunkMetaData::byte_range).map(|(start, len)| start..start + len);
        let mut ranges: Vec<_> = ranges.collect();
        ranges.sort_unstable_by_key(|range| range.start);
        ranges.dedup_by(|next, range| {
            let near = next.start <= range.end.saturating_add(GAP_BYTES);
            if near {
                range.end = range.end.max(next.end);
            }
            near
        });
        ranges
    }

    /// The rows of a row group, given the bytes of each of its [`Self::ranges`].
    pub fn read(&self, group: usize, bytes: Vec<Bytes>) -> RowGroupReader {
        let rows = usize::try_from(self.group(group).num_rows()).unwrap_or(0);
        let offsets = self.ranges(group).into_iter().map(|range| range.start);
        let parts = Parts(offsets.zip(bytes).collect());
        let columns =
            self.open_columns(group).into_iter().map(|open| if open { Column::ToOpen } else { Column::Closed });
        RowGroupReader { windows: self.clone(), group, parts, columns: columns.collect(), next: 0, rows }
    }

    /// The bytes that reading takes at once: the compressed bytes of a row group, the readers that stay open, and the
    /// rows of [`Reading::at_once`] windows. What decoding a column takes for a moment isn't in it.
    pub fn memory(&self) -> usize {
        (0..self.row_groups()).map(|group| self.memory_of(group)).max().unwrap_or(0)
    }

    fn memory_of(&self, group: usize) -> usize {
        let rows = usize::try_from(self.group(group).num_rows()).unwrap_or(0).min(self.how.at_once * self.rows);
        let fetched: u64 = self.ranges(group).iter().map(|range| range.end - range.start).sum();
        let open = self.open_columns(group).into_iter().zip(0..).filter(|(open, _)| *open);
        let open: usize = open.map(|(_, column)| self.reader_bytes(group, column)).sum();
        let held = open.saturating_add(usize::try_from(fetched).unwrap_or(usize::MAX));
        rows.saturating_mul(self.row_bytes).saturating_add(held)
    }

    /// Which of the columns keep their reader for all windows of a row group. It saves the more, the more it holds, so
    /// any of them will do.
    fn open_columns(&self, group: usize) -> Vec<bool> {
        let several = usize::try_from(self.group(group).num_rows()).is_ok_and(|rows| rows > self.rows);
        let mut room = if several { self.how.open } else { 0 };
        let open = (0..self.columns.len()).map(|column| {
            let left = room.checked_sub(self.reader_bytes(group, column));
            room = left.unwrap_or(room);
            several && left.is_some()
        });
        open.collect()
    }

    /// About how much a reader of a column holds: a page of each leaf, and the dictionary.
    fn reader_bytes(&self, group: usize, column: usize) -> usize {
        let bytes = self.columns[column].iter().map(|&leaf| {
            let chunk = self.group(group).column(leaf);
            let all = chunk.uncompressed_size().unsigned_abs();
            let dictionary = chunk.dictionary_page_offset().map_or(0, |start| chunk.data_page_offset() - start);
            let dictionary = dictionary.unsigned_abs() * all / chunk.compressed_size().unsigned_abs().max(1);
            let values = chunk.num_values().unsigned_abs().max(1);
            let rows = self.page_rows(group, leaf).unwrap_or(values).min(values);
            dictionary + (all.saturating_sub(dictionary) * rows / values).min(PAGE_BYTES)
        });
        usize::try_from(bytes.sum::<u64>()).unwrap_or(usize::MAX)
    }

    /// How many rows a page of a leaf has at most, if that's known.
    fn page_rows(&self, group: usize, leaf: usize) -> Option<u64> {
        let metadata = self.metadata.metadata();
        if let Some(pages) = metadata.offset_index().and_then(|index| index[group].get(leaf)) {
            return pages.page_locations.get(1).map(|page| page.first_row_index.unsigned_abs());
        }
        crate::file::written_by_timelake(metadata).then_some(crate::file::DATA_PAGE_ROWS as u64)
    }

    fn group(&self, group: usize) -> &RowGroupMetaData {
        self.metadata.metadata().row_group(group)
    }

    fn chunks(&self, group: usize) -> impl Iterator<Item = &ColumnChunkMetaData> {
        self.columns.iter().flatten().map(move |&leaf| self.group(group).column(leaf))
    }
}

/// About how much a column of the type `ty` with this many `values` takes in Arrow's format, nulls included. It takes the
/// `chunks` of its leaves. Without any, all values are null.
fn arrow_bytes(ty: &DataType, values: u64, chunks: &mut std::slice::Iter<'_, &ColumnChunkMetaData>) -> u64 {
    let bytes = match ty {
        DataType::Struct(fields) => fields.iter().map(|field| arrow_bytes(field.data_type(), values, chunks)).sum(),
        DataType::List(item) | DataType::Map(item, _) => {
            // Each leaf has all values of the lists that it's in.
            let items = chunks.as_slice().first().map_or(0, |chunk| chunk.num_values().unsigned_abs());
            4 * values + arrow_bytes(item.data_type(), items, chunks)
        }
        leaf => {
            let texts = chunks.next().map_or(0, |chunk| {
                let guess = || chunk.uncompressed_size().unsigned_abs().max(TEXT_BYTES * values);
                text_bytes(chunk).unwrap_or_else(guess)
            });
            match leaf {
                DataType::Boolean => values.div_ceil(8),
                // An offset, and the text or bytes.
                DataType::Utf8 | DataType::Binary => 4 * values + texts,
                DataType::LargeUtf8 | DataType::LargeBinary => 8 * values + texts,
                DataType::FixedSizeBinary(width) => u64::from(width.unsigned_abs()) * values,
                number => number.primitive_width().unwrap_or(16) as u64 * values,
            }
        }
    };
    // Which values are null.
    bytes + values.div_ceil(8)
}

/// How long the texts of a column chunk are together, if the footer tells: the writer has counted them, or they are
/// stored as they are. The size of a chunk with a dictionary says nothing, since it has a repeated text once.
fn text_bytes(chunk: &ColumnChunkMetaData) -> Option<u64> {
    let shortened = |encoding| {
        matches!(encoding, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY | Encoding::DELTA_BYTE_ARRAY)
    };
    let stored = || (!chunk.encodings().any(shortened)).then(|| chunk.uncompressed_size());
    chunk.unencoded_byte_array_data_bytes().or_else(stored).map(i64::unsigned_abs)
}

/// The rows of a row group in batches of a window ([`Windows::read`]).
pub struct RowGroupReader {
    windows: Windows,
    group: usize,
    parts: Parts,
    /// The readers of the windows' columns.
    columns: Vec<Column>,
    next: usize,
    rows: usize,
}

impl std::fmt::Debug for RowGroupReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { group, next, rows, .. } = self;
        f.debug_struct("RowGroupReader")
            .field("group", group)
            .field("next", next)
            .field("rows", rows)
            .finish_non_exhaustive()
    }
}

/// How a column is read.
enum Column {
    /// With one reader for all windows, before the first one.
    ToOpen,
    Open(ParquetRecordBatchReader),
    /// With a reader for each window.
    Closed,
}

impl RowGroupReader {
    /// The rows from `self.next` on, `rows` of them, column by column.
    fn window(&mut self, rows: usize) -> WriteResult<RecordBatch> {
        let (mut fields, mut columns) = (vec![], vec![]);
        for column in 0..self.columns.len() {
            if matches!(self.columns[column], Column::ToOpen) {
                self.columns[column] = Column::Open(self.reader(column, self.rows, self.windows.rows)?);
            }
            let (schema, parts) = if let Column::Open(reader) = &mut self.columns[column] {
                (reader.schema(), reader.next().into_iter().collect())
            } else {
                let reader = self.reader(column, rows, rows)?;
                (reader.schema(), reader.collect::<Vec<_>>())
            };
            fields.push(schema.field(0).clone());
            let parts = parts.into_iter().map(|batch| Ok(Arc::clone(batch?.column(0))));
            let parts = parts.collect::<Result<Vec<_>, ArrowError>>()?;
            columns.push(match parts.as_slice() {
                [column] => Arc::clone(column),
                parts => concat(&parts.iter().map(ArrayRef::as_ref).collect::<Vec<_>>())?,
            });
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?)
    }

    /// A reader of a top-level column, for `rows` rows from `self.next` on.
    fn reader(&self, column: usize, rows: usize, at_once: usize) -> Result<ParquetRecordBatchReader, ParquetError> {
        let metadata = self.windows.metadata.clone();
        let leaves = self.windows.columns[column].iter().copied();
        let columns = ProjectionMask::leaves(metadata.parquet_schema(), leaves);
        let selection = RowSelection::from(vec![RowSelector::skip(self.next), RowSelector::select(rows)]);
        ParquetRecordBatchReaderBuilder::new_with_metadata(self.parts.clone(), metadata)
            .with_projection(columns)
            .with_row_groups(vec![self.group])
            .with_row_selection(selection)
            .with_batch_size(at_once)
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
            self.parts = Parts::default();
            self.columns = vec![];
        }
        Some(window)
    }
}

/// Parts of a file in order, each with its place, as a Parquet chunk reader: a read must fall in one of them.
#[derive(Clone, Debug, Default)]
struct Parts(Arc<[(u64, Bytes)]>);

impl Parts {
    /// The bytes from `start` on, up to the end of the part.
    fn from(&self, start: u64) -> Result<Bytes, ParquetError> {
        let part = self.0.iter().rfind(|(offset, _)| *offset <= start);
        let from = part.and_then(|(offset, bytes)| Some((usize::try_from(start - offset).ok()?, bytes)));
        match from {
            Some((from, bytes)) if from <= bytes.len() => Ok(bytes.slice(from..)),
            _ => Err(ParquetError::General(format!("byte {start} is outside of what was fetched"))),
        }
    }
}

impl Length for Parts {
    fn len(&self) -> u64 {
        self.0.last().map_or(0, |(offset, bytes)| offset + bytes.len() as u64)
    }
}

impl ChunkReader for Parts {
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
    use arrow_array::{
        Array, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Float64Array, Int32Array, Int64Array, ListArray,
        StringArray, StructArray,
    };
    use arrow_schema::Field;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::types::IcebergType;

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
        let mask = ProjectionMask::roots(metadata.parquet_schema(), roots.iter().copied());
        let schema = metadata.schema().project(&roots).unwrap();
        Windows::new(metadata, &mask, &schema, reading(rows, 0))
    }

    /// Windows of `rows` rows, two at once, with readers of `open` bytes that stay.
    fn reading(rows: usize, open: usize) -> Reading {
        Reading { window: WindowSize { rows, bytes: usize::MAX }, open, at_once: 2 }
    }

    #[test]
    fn a_window_of_large_rows_has_fewer() {
        let size = WindowSize { rows: 8000, bytes: 80_000 };
        let rows = [0, 1, 10, 11, 20, 21, 40, 41, 1000].map(|row_bytes| size.rows_of(row_bytes));
        assert_eq!(rows, [8000, 8000, 8000, 4000, 4000, 2000, 2000, 1000, 1000]);
        assert_eq!(WindowSize { rows: 1, bytes: 0 }.rows_of(5), 1);
    }

    fn fetch(file: &Bytes, windows: &Windows, group: usize) -> Vec<Bytes> {
        let part =
            |range: &Range<u64>| file.slice(usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap());
        windows.ranges(group).iter().map(part).collect()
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
        let mut memory = vec![];
        // No reader stays open, some do, or all.
        for (size, open) in [1, 70, 100, 333, 1500, 10_000].into_iter().flat_map(|n| [(n, 0), (n, 9000), (n, 1 << 20)])
        {
            let mut windows = windows(&file, &ALL, size);
            windows.how.open = open;
            let batches = read(&file, &windows);
            assert!(batches.iter().all(|batch| batch.num_rows() <= size));
            let read = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(read.columns(), rows.columns(), "{size} rows at once, {open} bytes of readers");
            let stay = windows.open_columns(0).into_iter().filter(|open| *open).count();
            memory.push((size, stay, windows.memory()));
        }
        for open in memory.chunks(3) {
            let (stay, memory): (Vec<_>, Vec<_>) = open.iter().map(|(_, stay, memory)| (*stay, *memory)).unzip();
            // With one window, there is nothing to keep them for.
            let one_window = open[0].0 >= 1500;
            assert_eq!((stay[0], stay[2]), (0, if one_window { 0 } else { 6 }), "{memory:?}");
            assert_eq!((1..6).contains(&stay[1]), !one_window);
            assert!(memory[1] - memory[0] <= 9000 && memory[1] <= memory[2]);
            assert_eq!(memory[0] < memory[1], !one_window, "readers that stay count: {memory:?}");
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
        let (some, all) = (some.ranges(0), windows(&file, &ALL, 1000).ranges(0));
        assert_eq!((some.len(), all.len()), (1, 1));
        assert!(all[0].start < some[0].start && some[0].end < all[0].end);

        let none = windows(&file, &[], 1000);
        assert_eq!((none.ranges(0), read(&file, &none).iter().map(RecordBatch::num_rows).sum()), (vec![], 4000));
    }

    /// Columns at both ends of a wide table are fetched, and held, without what is between them.
    #[test]
    fn columns_far_apart_are_fetched_on_their_own() {
        const ROWS: usize = 3000;
        let first: ArrayRef = Arc::new(Int32Array::from_iter_values((0..ROWS).map(|i| i32::try_from(i).unwrap())));
        let wide: ArrayRef = Arc::new(StringArray::from_iter_values((0..ROWS).map(|i| format!("{i:04}").repeat(300))));
        let last: ArrayRef = Arc::new(Float64Array::from_iter_values((0..ROWS).map(|i| i as f64)));
        let rows =
            RecordBatch::try_from_iter([("first", first), ("wide", wide), ("near", last.clone()), ("last", last)]);
        let rows = rows.unwrap();
        let file = file(&rows);
        let ends = windows(&file, &["first", "last"], 1000);
        assert_eq!(ends.ranges(0).len(), 2);
        let batches = read(&file, &ends);
        let read = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(read.columns(), [rows.column(0).clone(), rows.column(3).clone()]);
        assert_eq!(windows(&file, &["near", "last"], 1000).ranges(0).len(), 1);
        let all = windows(&file, &["first", "wide", "last"], 1000);
        assert_eq!(all.ranges(0).len(), 1);
        assert!(ends.memory() * 20 < all.memory(), "{} of {}", ends.memory(), all.memory());
    }

    /// `file` with a footer from a writer that doesn't count how long its texts are.
    fn without_text_bytes(file: &Bytes) -> ArrowReaderMetadata {
        let metadata = ArrowReaderMetadata::load(file, ArrowReaderOptions::default()).unwrap();
        let mut metadata = metadata.metadata().as_ref().clone().into_builder();
        let groups = metadata.take_row_groups().into_iter().map(|group| {
            let mut group = group.into_builder();
            let columns = group.take_columns().into_iter();
            let columns = columns.map(|c| c.into_builder().set_unencoded_byte_array_data_bytes(None).build().unwrap());
            group.set_column_metadata(columns.collect()).build().unwrap()
        });
        let groups = groups.collect();
        let metadata = metadata.set_row_groups(groups).build();
        ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::default()).unwrap()
    }

    /// If a footer doesn't say how long texts are, a dictionary hides it.
    #[test]
    fn the_size_of_texts_can_be_unknown() {
        let name = |i: usize| format!("{:050}", i % 100);
        let names: ArrayRef = Arc::new(StringArray::from_iter_values((0..4000).map(name)));
        let rows = RecordBatch::try_from_iter([("text", names)]).unwrap();
        let written = |dictionary| {
            let properties = WriterProperties::builder().set_dictionary_enabled(dictionary).build();
            let mut writer = ArrowWriter::try_new(vec![], rows.schema(), Some(properties)).unwrap();
            writer.write(&rows).unwrap();
            Bytes::from(writer.into_inner().unwrap())
        };
        let how = reading(1000, 0);
        let (short, plain) = (written(true), written(false));
        for (file, told) in [(&short, false), (&plain, true)] {
            let counted = windows(file, &["text"], 1000);
            assert_eq!(counted.all_rows(), Some(4000 * 54 + 500));
            let uncounted = Windows::new(without_text_bytes(file), &ProjectionMask::all(), &rows.schema(), how);
            assert_eq!(uncounted.all_rows().is_some(), told);
            assert!(uncounted.row_bytes() >= counted.row_bytes(), "{}", uncounted.row_bytes());
        }
        assert!(short.len() * 10 < plain.len());
    }

    /// Long texts, each of them another one, all in a dictionary, and a footer that doesn't say how long they are: what
    /// they take isn't underestimated. If few of them repeat, it is, but then the windows are small.
    #[test]
    fn long_texts_in_a_dictionary_are_counted() {
        const ROWS: usize = 4000;
        for (different, counted) in [(ROWS, true), (10, false)] {
            let name = |i: usize| format!("{:05}", i % different).repeat(400);
            let texts: ArrayRef = Arc::new(StringArray::from_iter_values((0..ROWS).map(name)));
            let rows = RecordBatch::try_from_iter([("text", texts)]).unwrap();
            let properties = WriterProperties::builder().set_dictionary_page_size_limit(usize::MAX).build();
            let mut writer = ArrowWriter::try_new(vec![], rows.schema(), Some(properties)).unwrap();
            writer.write(&rows).unwrap();
            let file = Bytes::from(writer.into_inner().unwrap());
            let how = reading(1600, 0);
            let windows = Windows::new(without_text_bytes(&file), &ProjectionMask::all(), &rows.schema(), how);
            assert_eq!(windows.all_rows(), None);

            let batches = read(&file, &windows);
            assert_eq!(batches[0].num_rows(), 200);
            let taken = 2 * batches[0].column(0).to_data().get_slice_memory_size().unwrap();
            assert!(taken >= 2 * 200 * 2000);
            assert_eq!(windows.memory() >= taken, counted, "{} of {taken}", windows.memory());
        }
    }

    /// A column of a table and what a window of it takes: as its type has it in Arrow, not as the file does, which has a
    /// decimal of a few digits in four bytes. A column that was widened, or added since, takes as much as any other.
    #[test]
    fn a_window_counts_what_each_type_takes() {
        const ROWS: i64 = 4000;
        let named = "boolean int long float double date time timestamp timestamptz timestamp_ns timestamptz_ns string \
                     uuid binary decimal(9,2) decimal(18,2) decimal(38,2) fixed[3] fixed[40]";
        let types = named.split_whitespace().map(|name| IcebergType::named(name).arrow_type().unwrap());
        let list = |item| DataType::List(Arc::new(Field::new_list_field(item, true)));
        let pair = |ty| DataType::Struct(vec![Field::new("a", ty, true), Field::new("b", DataType::Utf8, true)].into());
        let decimal = DataType::Decimal128(9, 2);
        let nested = [list(DataType::Float64), pair(decimal.clone()), list(pair(decimal)), list(list(DataType::Int32))];
        let table: Vec<_> = types.chain(nested).collect();
        let widened = [(DataType::Int32, DataType::Int64), (DataType::Float32, DataType::Float64)];
        let decimals = (DataType::Decimal128(9, 2), DataType::Decimal128(20, 2));
        let in_file = table.iter().map(|ty| (Some(ty), ty));
        let in_file = in_file.chain(widened.iter().chain([&decimals]).map(|(old, new)| (Some(old), new)));
        for (old, new) in in_file.chain(table.iter().map(|ty| (None, ty))) {
            let schema = |ty: &DataType| Arc::new(Schema::new(vec![Field::new("c", ty.clone(), true)]));
            let first: ArrayRef = Arc::new(Int32Array::from_value(1, usize::try_from(ROWS).unwrap()));
            let columns = old.map(|ty| ("c", column(ty, ROWS)));
            let rows = RecordBatch::try_from_iter([("first", first)].into_iter().chain(columns)).unwrap();
            let file = file(&rows);
            let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default()).unwrap();
            let read_columns =
                ProjectionMask::roots(metadata.parquet_schema(), (1..rows.num_columns()).collect::<Vec<_>>());
            let windows = Windows::new(metadata, &read_columns, &schema(new), reading(1000, 0));
            let read = read(&file, &windows);
            let window = crate::rows::align_batch(&read[0], &schema(new)).unwrap();
            assert_eq!(window.num_rows(), 1000);
            let taken = window.column(0).to_data().get_slice_memory_size().unwrap();
            // A footer doesn't say how many lists there are in the lists of a column, so there may be fewer.
            let said = windows.all_rows().unwrap() / 4;
            assert!(said * 10 >= taken * 9 && said * 2 <= taken * 3, "{old:?} as {new}: {said}, not {taken}");
        }
    }

    /// Values of any type, a seventh of them null.
    fn column(ty: &DataType, rows: i64) -> ArrayRef {
        let numbers = (0..rows).map(|i| (i % 7 > 0).then_some(i));
        match ty {
            DataType::List(item) => {
                let items = column(item.data_type(), 3 * rows);
                let lists = FixedSizeListArray::new(item.clone(), 3, items, None);
                arrow_cast::cast(&lists, ty).unwrap()
            }
            DataType::Struct(fields) => {
                let columns = fields.iter().map(|field| column(field.data_type(), rows)).collect();
                Arc::new(StructArray::new(fields.clone(), columns, None))
            }
            DataType::FixedSizeBinary(width) => {
                let bytes = numbers.map(|n| n.map(|n| vec![n.to_le_bytes()[0]; usize::try_from(*width).unwrap()]));
                Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes, *width).unwrap())
            }
            DataType::Decimal128(..) => {
                let small = Int64Array::from_iter(numbers.map(|n| n.map(|n| n % 1000)));
                arrow_cast::cast(&small, ty).unwrap()
            }
            DataType::Utf8 | DataType::LargeBinary => {
                let texts = StringArray::from_iter(numbers.map(|n| n.map(|n| format!("{n:030}"))));
                arrow_cast::cast(&texts, ty).unwrap()
            }
            DataType::Date32 | DataType::Float32 => {
                let small = Int32Array::from_iter(numbers.map(|n| n.map(|n| i32::try_from(n).unwrap())));
                arrow_cast::cast(&small, ty).unwrap()
            }
            ty => arrow_cast::cast(&Int64Array::from_iter(numbers), ty).unwrap(),
        }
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
            let fetched: usize = fetch(&file, &windows, 0).iter().map(Bytes::len).sum();
            let taken = fetched + (2 * largest).min(largest * 1500 / size);
            let said = windows.memory();
            assert!(said * 10 >= taken * 9 && said <= taken * 2, "{columns:?}, {size} rows: {said}, but took {taken}");
        }
        assert_eq!(windows(&file, &[], 100).memory(), 0);
    }

    #[test]
    fn bytes_that_were_not_fetched_are_an_error() {
        let file = file(&rows(4000));
        let windows = windows(&file, &["numbers", "text"], 100);
        let bytes = fetch(&file, &windows, 1).remove(0);
        let mut reader = windows.read(1, vec![bytes.slice(..bytes.len() - 5000)]);
        assert!(reader.by_ref().any(|window| window.is_err()));
        assert!(reader.next().is_none(), "and nothing follows");
    }
}
