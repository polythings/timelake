//! Taking ranges of rows from several record batches as if they were one.

use std::ops::Range;

use timelake::arrow::array::RecordBatch;

#[derive(Debug)]
pub(crate) struct Slices<'a> {
    batches: &'a [RecordBatch],
    /// Where each batch ends, counted through.
    ends: Vec<usize>,
}

impl<'a> Slices<'a> {
    pub(crate) fn new(batches: &'a [RecordBatch]) -> Self {
        let mut end = 0;
        let ends = batches.iter().map(|b| {
            end += b.num_rows();
            end
        });
        Self { batches, ends: ends.collect() }
    }

    /// How many rows there are.
    pub(crate) fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or_default()
    }

    /// The rows `range`, a piece of each batch they are in.
    pub(crate) fn get(&self, range: Range<usize>) -> Vec<RecordBatch> {
        let first = self.ends.partition_point(|end| *end <= range.start);
        let mut out = vec![];
        for (batch, end) in self.batches.iter().zip(&self.ends).skip(first) {
            let start = end - batch.num_rows();
            if start >= range.end {
                break;
            }
            let (from, to) = (range.start.max(start), range.end.min(*end));
            if from < to {
                out.push(batch.slice(from - start, to - from));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use timelake::arrow::array::{AsArray, Int64Array};
    use timelake::arrow::datatypes::Int64Type;

    use super::*;

    #[test]
    fn slices_rows_across_batches() {
        let schema = timelake::parse_schema("n:long").unwrap();
        let batch =
            |values: Vec<i64>| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
        let batches = [batch(vec![0]), batch(vec![1, 2, 3]), batch(vec![]), batch(vec![4, 5])];
        let slices = Slices::new(&batches);
        assert_eq!((slices.len(), Slices::new(&[]).len()), (6, 0));
        for start in 0..=6 {
            for end in start..=6 {
                let rows = slices.get(start..end);
                assert!(rows.iter().all(|b| b.num_rows() > 0), "{start}..{end}: {rows:?}");
                let found = rows.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec());
                assert!(found.map(|n| usize::try_from(n).unwrap()).eq(start..end), "{start}..{end}: {rows:?}");
            }
        }
    }
}
