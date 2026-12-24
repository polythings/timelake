//! Reading a Parquet file through byte ranges the host fetched: plan the ranges, then decode.

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{FieldRef, SchemaRef};
use bytes::{Buf, Bytes};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};
use timelake_format::columns::unclear_column;

use crate::columns::{FileColumns, with_fields};
use crate::error::{Error, Result};
use crate::filter::filter;
use crate::meta::TableMeta;
use crate::prune::row_group_may_match;
use crate::spec::QuerySpec;

/// Ranges closer than this are fetched as one: a request costs more than the bytes in between.
pub const COALESCE_GAP: u64 = 64 * 1024;
/// Rows per decoded batch.
const BATCH_ROWS: usize = 64 * 1024;
/// The footer ends with a 4-byte metadata length and the `PAR1` magic.
const FOOTER_TRAILER: usize = 8;

/// The fetched parts of a file, as a sparse file the Parquet reader can read from.
#[derive(Debug, Clone, Default)]
struct SparseFile {
    len: u64,
    chunks: BTreeMap<u64, Bytes>,
}

impl SparseFile {
    fn bytes(&self, start: u64, length: u64) -> Result<Bytes, ParquetError> {
        let end = start + length;
        let not_fetched = || ParquetError::General(format!("bytes {start}..{end} were not fetched"));
        let (&offset, chunk) = self.chunks.range(..=start).next_back().ok_or_else(not_fetched)?;
        let from = usize::try_from(start - offset).map_err(|_| not_fetched())?;
        let to = usize::try_from(end - offset).map_err(|_| not_fetched())?;
        if to > chunk.len() {
            return Err(not_fetched());
        }
        Ok(chunk.slice(from..to))
    }
}

impl Length for SparseFile {
    fn len(&self) -> u64 {
        self.len
    }
}

impl ChunkReader for SparseFile {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> Result<Self::T, ParquetError> {
        let (&offset, chunk) = self
            .chunks
            .range(..=start)
            .next_back()
            .ok_or_else(|| ParquetError::General(format!("byte {start} was not fetched")))?;
        let length = (offset + chunk.len() as u64).saturating_sub(start);
        Ok(self.bytes(start, length)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes, ParquetError> {
        self.bytes(start, length as u64)
    }
}

/// How many trailing bytes hold the footer (metadata and trailer), given at least the last 8.
pub fn footer_len(tail: &[u8]) -> Result<u64> {
    let [.., l0, l1, l2, l3, b'P', b'A', b'R', b'1'] = *tail else {
        return Err(Error::invalid("not a Parquet file"));
    };
    Ok(u64::from(u32::from_le_bytes([l0, l1, l2, l3])) + FOOTER_TRAILER as u64)
}

/// Sorts ranges and merges those less than `gap` bytes apart.
pub fn coalesce(mut ranges: Vec<Range<u64>>, gap: u64) -> Vec<Range<u64>> {
    ranges.sort_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for r in ranges {
        match merged.last_mut() {
            Some(last) if r.start <= last.end + gap => last.end = last.end.max(r.end),
            _ => merged.push(r),
        }
    }
    merged
}

/// A Parquet file of a table, opened from its footer: a data file, or the last-value index.
/// [`plan`](Self::plan) picks row groups and columns and says which bytes to fetch; after
/// [`add_range`](Self::add_range), [`read`](Self::read) decodes.
#[derive(Debug)]
pub struct FileReader {
    path: String,
    data: SparseFile,
    meta: Arc<ParquetMetaData>,
    reader_meta: ArrowReaderMetadata,
    /// The table's columns.
    schema: SchemaRef,
    /// Those whose values in this file can't be told.
    unclear: Vec<String>,
    row_groups: Vec<usize>,
    /// The planned columns of the table, and where the file has them.
    fields: Vec<FieldRef>,
    leaves: Vec<usize>,
}

impl FileReader {
    /// Opens the file of `table` at `path`, of `size` bytes; `tail` must hold at least the last [`footer_len`] bytes.
    pub fn new(table: &TableMeta, path: &str, size: u64, tail: &[u8]) -> Result<Self> {
        Self::from_tail(table, path, size, tail).map_err(|e| e.in_file(path))
    }

    /// Opens the file at `path`, of `size` bytes, from a footer stored apart from it, as the head object carries
    /// them (written by `ParquetMetaDataWriter`: page indexes, metadata, length, magic).
    pub fn from_footer(table: &TableMeta, path: &str, size: u64, footer: &Bytes) -> Result<Self> {
        let reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
        let meta = reader.parse_and_finish(footer).map_err(Error::from);
        meta.and_then(|meta| Self::with_metadata(&table.columns, path, size, meta)).map_err(|e| e.in_file(path))
    }

    fn from_tail(table: &TableMeta, path: &str, size: u64, tail: &[u8]) -> Result<Self> {
        let need = footer_len(tail)?;
        let metadata = usize::try_from(need)
            .ok()
            .and_then(|need| tail.len().checked_sub(need))
            .map(|start| &tail[start..tail.len() - FOOTER_TRAILER])
            .ok_or_else(|| Error::invalid(format!("need the last {need} bytes for the footer")))?;
        Self::with_metadata(&table.columns, path, size, ParquetMetaDataReader::decode_metadata(metadata)?)
    }

    fn with_metadata(columns: &FileColumns, path: &str, size: u64, meta: ParquetMetaData) -> Result<Self> {
        let (meta, unclear) = columns.fit(meta)?;
        let meta = Arc::new(meta);
        let reader_meta = ArrowReaderMetadata::try_new(meta.clone(), ArrowReaderOptions::new())?;
        Ok(Self {
            path: path.to_string(),
            data: SparseFile { len: size, chunks: BTreeMap::new() },
            meta,
            reader_meta,
            schema: columns.schema().clone(),
            unclear,
            row_groups: vec![],
            fields: vec![],
            leaves: vec![],
        })
    }

    /// Selects the row groups whose statistics may match and the needed columns; returns the
    /// byte ranges of their column chunks, coalesced. An error if the file doesn't tell which of its
    /// columns a needed one is.
    pub fn plan(&mut self, spec: &QuerySpec) -> Result<Vec<Range<u64>>> {
        let fields = spec.needed_columns(&self.schema);
        if let Some(field) = fields.iter().find(|f| self.unclear.contains(f.name())) {
            return Err(Error::invalid(unclear_column(&self.path, field.name())));
        }
        self.fields = fields;
        let descr = self.meta.file_metadata().schema_descr();
        // A struct, list, or map has a leaf for each value inside it, whose own name can be another column's.
        let needed: HashSet<&str> = self.fields.iter().map(|f| f.name().as_str()).collect();
        self.leaves = (0..descr.num_columns()).filter(|&i| needed.contains(descr.get_column_root(i).name())).collect();
        // Only a column that is a leaf itself has statistics of its values.
        let leaf = |name: &str| {
            (0..descr.num_columns())
                .find(|&i| descr.get_column_root(i).is_primitive() && descr.column(i).name() == name)
        };
        self.row_groups = (0..self.meta.num_row_groups())
            .filter(|&rg| row_group_may_match(self.meta.row_group(rg), spec, leaf))
            .collect();
        let (meta, leaves) = (&self.meta, &self.leaves);
        let ranges = self.row_groups.iter().flat_map(|&rg| {
            leaves.iter().map(move |&c| {
                let (start, len) = meta.row_group(rg).column(c).byte_range();
                start..start + len
            })
        });
        Ok(coalesce(ranges.collect(), COALESCE_GAP))
    }

    /// Adds fetched bytes starting at offset `start`.
    pub fn add_range(&mut self, start: u64, bytes: Vec<u8>) {
        self.data.chunks.insert(start, Bytes::from(bytes));
    }

    /// Decodes the planned row groups and columns a batch at a time, with the query's filters applied and the table's
    /// columns; batches without matching rows are left out.
    pub fn batches<'a>(&self, spec: &'a QuerySpec) -> Result<impl Iterator<Item = Result<RecordBatch>> + 'a> {
        let mask = ProjectionMask::leaves(self.meta.file_metadata().schema_descr(), self.leaves.iter().copied());
        let reader = (!self.row_groups.is_empty())
            .then(|| {
                ParquetRecordBatchReaderBuilder::new_with_metadata(self.data.clone(), self.reader_meta.clone())
                    .with_row_groups(self.row_groups.clone())
                    .with_projection(mask)
                    .with_batch_size(BATCH_ROWS)
                    .build()
            })
            .transpose()
            .map_err(|e| Error::from(e).in_file(&self.path))?;
        let (path, fields) = (self.path.clone(), self.fields.clone());
        let filtered = move |batch: RecordBatch| filter(&with_fields(&batch, &fields)?, spec);
        let batches = reader.into_iter().flatten().map(move |batch| batch.map_err(Error::from).and_then(&filtered));
        let batches = batches.filter(|batch| batch.as_ref().map_or(true, |b| b.num_rows() > 0));
        Ok(batches.map(move |batch| batch.map_err(|e| e.in_file(&path))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_footer_length() {
        let mut tail = vec![0xAA; 4];
        tail.extend_from_slice(&300u32.to_le_bytes());
        tail.extend_from_slice(b"PAR1");
        assert_eq!(footer_len(&tail).unwrap(), 308);
        assert_eq!(footer_len(&tail[4..]).unwrap(), 308, "the last 8 bytes are enough");
        assert!(footer_len(&tail[5..]).is_err(), "too short");
        assert!(footer_len(b"12345678PAR2").is_err(), "bad magic");
    }

    #[test]
    fn coalesces_close_ranges() {
        assert_eq!(coalesce(vec![], 10), Vec::<Range<u64>>::new());
        // Unsorted input; 20..30 is within the gap of 0..10, 100..110 is not.
        assert_eq!(coalesce(vec![100..110, 20..30, 0..10], 10), [0..30, 100..110]);
        // Overlapping and contained ranges merge.
        assert_eq!(coalesce(vec![0..50, 10..20, 40..60, 100..101], 0), [0..60, 100..101]);
        // Adjacent ranges merge even with no gap allowed.
        assert_eq!(coalesce(vec![0..10, 10..20, 21..30], 0), [0..20, 21..30]);
    }

    #[test]
    fn sparse_file_serves_only_fetched_bytes() {
        let mut f = SparseFile { len: 1000, chunks: BTreeMap::new() };
        f.chunks.insert(100, Bytes::from_static(b"0123456789"));
        f.chunks.insert(500, Bytes::from_static(b"abcdef"));
        assert_eq!(f.get_bytes(102, 3).unwrap(), "234");
        assert_eq!(f.get_bytes(500, 6).unwrap(), "abcdef");
        assert!(f.get_bytes(108, 5).is_err(), "runs past the chunk");
        assert!(f.get_bytes(50, 1).is_err(), "before any chunk");
        assert!(f.get_bytes(300, 1).is_err(), "in a gap");
        assert!(f.get_read(507).is_err(), "past the end of a chunk");
        let mut rest = String::new();
        std::io::Read::read_to_string(&mut f.get_read(503).unwrap(), &mut rest).unwrap();
        assert_eq!(rest, "def");
    }
}
