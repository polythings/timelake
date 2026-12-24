//! Parquet footers (file metadata and page indexes) kept apart from their files, so the head can
//! carry them and a cold scan doesn't fetch each file's footer first (spec 7, P2). A footer is
//! stored as `ParquetMetaDataWriter` writes it: page indexes, metadata, length, magic.

use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
    RowGroupMetaData,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;

/// Bytes read from the end of a data file first: holds the whole footer of typical files.
pub const PREFETCH: u64 = 64 << 10;

/// A file's footer as the head stores it.
pub fn encode(metadata: &ParquetMetaData) -> Result<Vec<u8>, ParquetError> {
    let mut buf = vec![];
    match without_lost_indexes(metadata)? {
        Some(metadata) => ParquetMetaDataWriter::new(&mut buf, &metadata).finish()?,
        None => ParquetMetaDataWriter::new(&mut buf, metadata).finish()?,
    }
    Ok(buf)
}

/// `metadata` without the places of page indexes it doesn't hold, if it names any: they are places in the data file, which
/// a reader of the encoded footer would look for in the footer. The reader drops all offset indexes of a file that has them
/// for only some columns, and a scan may have taken a column's index out, but the column chunks still say where they were.
fn without_lost_indexes(metadata: &ParquetMetaData) -> Result<Option<ParquetMetaData>, ParquetError> {
    let lost_offsets = |group: usize, column: usize, chunk: &ColumnChunkMetaData| {
        let index = metadata.offset_index().and_then(|groups| groups.get(group)?.get(column));
        chunk.offset_index_offset().is_some() && index.is_none()
    };
    let lost_bounds = |group: usize, column: usize, chunk: &ColumnChunkMetaData| {
        let index = metadata.column_index().and_then(|groups| groups.get(group)?.get(column));
        chunk.column_index_offset().is_some() && index.is_none_or(|index| matches!(index, ColumnIndexMetaData::NONE))
    };
    let mut lost = vec![];
    for (g, group) in metadata.row_groups().iter().enumerate() {
        for (c, chunk) in group.columns().iter().enumerate() {
            let (offsets, bounds) = (lost_offsets(g, c, chunk), lost_bounds(g, c, chunk));
            if offsets || bounds {
                lost.push((g, c, offsets, bounds));
            }
        }
    }
    if lost.is_empty() {
        return Ok(None);
    }
    let mut builder = metadata.clone().into_builder();
    let mut row_groups = builder.take_row_groups();
    for (group, column, offsets, bounds) in lost {
        let chunk = &mut row_groups[group].columns_mut()[column];
        let mut stripped = chunk.clone().into_builder();
        if offsets {
            stripped = stripped.set_offset_index_offset(None).set_offset_index_length(None);
        }
        if bounds {
            stripped = stripped.set_column_index_offset(None).set_column_index_length(None);
        }
        *chunk = stripped.build()?;
    }
    Ok(Some(builder.set_row_groups(row_groups).build()))
}

/// A footer [`encode`] wrote, with its offset index if it has one, and its column index as
/// `column_index` says: scans prune pages with it, compaction only needs the offsets.
pub fn decode(bytes: &Bytes, column_index: PageIndexPolicy) -> Result<ParquetMetaData, ParquetError> {
    ParquetMetaDataReader::new()
        .with_column_index_policy(column_index)
        .with_offset_index_policy(PageIndexPolicy::Optional)
        .parse_and_finish(bytes)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use parquet::arrow::ArrowWriter;
    use parquet::file::reader::FileReader;
    use parquet::file::serialized_reader::{ReadOptionsBuilder, SerializedFileReader};

    use super::*;

    #[test]
    fn footers_round_trip() {
        let batch = RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![1, 2, 3])) as _)]).unwrap();
        let mut file = vec![];
        let mut w = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let options = ReadOptionsBuilder::new().with_page_index().build();
        let reader = SerializedFileReader::new_with_options(Bytes::from(file), options).unwrap();
        let bytes = Bytes::from(encode(reader.metadata()).unwrap());
        let all = decode(&bytes, PageIndexPolicy::Optional).unwrap();
        assert_eq!(all.file_metadata().num_rows(), 3);
        assert!(all.offset_index().is_some() && all.column_index().is_some());
        let offsets = decode(&bytes, PageIndexPolicy::Skip).unwrap();
        assert!(offsets.offset_index().is_some() && offsets.column_index().is_none());
    }

    /// Another writer's file with an offset index for only one of its two columns: the reader drops that index, and
    /// the encoded footer doesn't point at it.
    #[test]
    fn a_partial_offset_index_is_left_out() {
        let column = || Arc::new(Int64Array::from(vec![1, 2, 3])) as _;
        let batch = RecordBatch::try_from_iter([("x", column()), ("y", column())]).unwrap();
        let mut file = vec![];
        let mut w = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let load = |file: Vec<u8>| {
            ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&Bytes::from(file))
                .unwrap()
        };
        // The same file with a footer that has forgotten where y's offset index is.
        let mut footer = load(file.clone()).into_builder().set_offset_index(None).set_column_index(None);
        let mut row_groups = footer.take_row_groups();
        let y = &mut row_groups[0].columns_mut()[1];
        *y = y.clone().into_builder().set_offset_index_offset(None).set_offset_index_length(None).build().unwrap();
        let footer = footer.set_row_groups(row_groups).build();
        ParquetMetaDataWriter::new(&mut file, &footer).finish().unwrap();

        let loaded = load(file);
        assert!(loaded.offset_index().is_none());
        assert!(loaded.row_group(0).column(0).offset_index_offset().is_some(), "but the reader says where it was");
        let mut as_loaded = vec![];
        ParquetMetaDataWriter::new(&mut as_loaded, &loaded).finish().unwrap();
        assert!(decode(&as_loaded.into(), PageIndexPolicy::Optional).is_err(), "which is outside this footer");
        let decoded = decode(&encode(&loaded).unwrap().into(), PageIndexPolicy::Optional).unwrap();
        assert_eq!(decoded.file_metadata().num_rows(), 3);
        assert!(decoded.offset_index().is_none());
        assert!(decoded.row_group(0).column(0).offset_index_offset().is_none());
    }

    /// Footers with the column index of some columns only, or of none.
    #[test]
    fn a_missing_column_index_is_left_out() {
        let column = || Arc::new(Int64Array::from(vec![1, 2, 3])) as _;
        let batch = RecordBatch::try_from_iter([("x", column()), ("y", column()), ("z", column())]).unwrap();
        let mut file = vec![];
        let mut w = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let file = Bytes::from(file);
        for missing in [vec![1], vec![0, 2], vec![0, 1, 2]] {
            let reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
            let mut footer = reader.parse_and_finish(&file).unwrap().into_builder();
            let mut index = footer.take_column_index().unwrap();
            for &column in &missing {
                index[0][column] = ColumnIndexMetaData::NONE;
            }
            let footer = footer.set_column_index(Some(index)).build();
            let decoded = decode(&encode(&footer).unwrap().into(), PageIndexPolicy::Optional).unwrap();
            assert!(decoded.offset_index().is_some(), "{missing:?}");
            for column in 0..3 {
                let index = decoded.column_index().map(|groups| &groups[0][column]);
                let has_index = index.is_some_and(|index| !matches!(index, ColumnIndexMetaData::NONE));
                assert_eq!(has_index, !missing.contains(&column), "{missing:?}, column {column}");
            }
        }
    }
}
