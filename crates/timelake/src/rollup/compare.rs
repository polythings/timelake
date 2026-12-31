//! Compares the rows that a refresh computes with those that are stored: which series are gone from a bucket, and which
//! rows are the same as before.

use std::collections::HashSet;

use arrow::array::RecordBatch;
use arrow::compute::{and, filter_record_batch, not};
use arrow::row::{RowConverter, SortField};
use timelake_format::rows::align_batch;

use super::Definition;
use super::plan::Part;
use crate::changes::Changes;
use crate::error::Result;
use crate::table::Table;

/// What a refresh found by comparing.
pub(super) struct Compared {
    /// The key columns and the bucket.
    names: Vec<String>,
    /// The series and buckets that are stored and weren't computed: the raw table has no rows of them any more.
    pub gone: Changes,
    /// Those that the refresh writes. Without a comparison, only those of parts for some series: the others are whole
    /// buckets ([`super::plan::Buckets::dropped`]).
    written: Changes,
    /// Whether series can be gone from buckets.
    can_be_gone: bool,
    /// Whether rows that are stored already are left out.
    skip_equal: bool,
}

impl Compared {
    /// Nothing yet, for a refresh of `def` from `raw`.
    pub(super) fn new(raw: &Table, def: &Definition, can_be_gone: bool, skip_equal: bool) -> Result<Self> {
        let schema = raw.schema();
        let keys = def.keys.iter().map(|key| Ok(schema.field_with_name(key)?.clone())).collect::<Result<Vec<_>>>()?;
        let none = || Changes::exact(keys.clone(), def.width);
        let names = def.keys.iter().chain([&def.bucket]).cloned().collect();
        Ok(Self { names, gone: none()?, written: none()?, can_be_gone, skip_equal })
    }

    /// Whether each computed row is compared with the stored ones.
    pub(super) fn by_rows(&self) -> bool {
        self.can_be_gone || self.skip_equal
    }

    /// The rows of `computed`, the buckets of `part`, that `rollup` has to get.
    pub(super) async fn new_rows(
        &mut self,
        rollup: &Table,
        part: &Part,
        computed: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>> {
        if !self.by_rows() {
            if part.among.is_some() {
                self.write(&computed)?;
            }
            return Ok(computed);
        }
        let schema = rollup.schema();
        let all: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let keys: Vec<&str> = self.names.iter().map(String::as_str).collect();
        let columns = if self.skip_equal { &all } else { &keys };
        let stored = crate::query::stored_rows(rollup, part, columns).await?;
        let mut now = self.gone.none()?;
        for rows in &computed {
            now.add(&self.keys(rows)?)?;
        }
        for rows in &stored {
            let keys = self.keys(rows)?;
            self.gone.add(&filter_record_batch(&keys, &not(&now.contain(keys.columns())?)?)?)?;
        }
        let new = if self.skip_equal { differing(rollup, &stored, computed)? } else { computed };
        self.write(&new)?;
        Ok(new)
    }

    fn write(&mut self, new: &[RecordBatch]) -> Result<()> {
        for rows in new {
            self.written.add(&self.keys(rows)?)?;
        }
        Ok(())
    }

    /// The `rows` of a file that leaves the rollup which have to stay in it.
    pub(super) fn to_keep(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let keys = self.keys(rows)?;
        let is_kept = and(&not(&self.gone.contain(keys.columns())?)?, &not(&self.written.contain(keys.columns())?)?)?;
        Ok(filter_record_batch(rows, &is_kept)?)
    }

    fn keys(&self, rows: &RecordBatch) -> Result<RecordBatch> {
        let columns = self.names.iter().map(|name| rows.schema().index_of(name)).collect::<Result<Vec<_>, _>>()?;
        Ok(rows.project(&columns)?)
    }
}

/// The rows of `computed` that aren't among those `stored` in `rollup`.
fn differing(rollup: &Table, stored: &[RecordBatch], computed: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    let schema = rollup.schema();
    let fields = schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let converter = RowConverter::new(fields)?;
    let encoded =
        |rows: &RecordBatch| -> Result<_> { Ok(converter.convert_columns(align_batch(rows, &schema)?.columns())?) };
    let mut there: HashSet<Box<[u8]>> = HashSet::new();
    for rows in stored {
        there.extend(encoded(rows)?.iter().map(|row| row.data().into()));
    }
    let new = computed.into_iter().map(|rows| {
        let differs = encoded(&rows)?.iter().map(|row| Some(!there.contains(row.data()))).collect();
        Ok(filter_record_batch(&rows, &differs)?)
    });
    new.filter(|rows| rows.as_ref().map_or(true, |rows| rows.num_rows() > 0)).collect()
}
