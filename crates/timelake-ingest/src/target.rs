//! Fitting rows to the output table before they are buffered, so that nothing in a commit can be
//! refused by the table later.

use std::sync::Arc;

use timelake::arrow::array::{Array, ArrayRef, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::compute::kernels::zip::zip;
use timelake::arrow::compute::{is_not_null, max, min};
use timelake::arrow::datatypes::{Field, FieldRef, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::{Contract, Table, align_batch};
use timelake_format::rows::{convert, with_ingest_time};

/// When rows were inserted (µs). Of two copies of a row, the one that was inserted later counts.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Inserted<'a> {
    /// All of them when their batch arrived.
    At(i64),
    /// Each when the source of its message got that, whoever reads it from there and whenever.
    Each(&'a [i64]),
}

impl Inserted<'_> {
    /// `batch` with these times where it brings none in `column`.
    fn fill(self, batch: &RecordBatch, column: &str) -> Result<RecordBatch, ArrowError> {
        let times = match self {
            Self::At(time) => {
                return with_ingest_time(batch, column, time).map_err(|e| ArrowError::from_external_error(e.into()));
            }
            Self::Each(times) => TimestampMicrosecondArray::from(times.to_vec()).with_timezone("UTC"),
        };
        let mut times: ArrayRef = Arc::new(times);
        let (mut fields, mut columns) = (batch.schema().fields().to_vec(), batch.columns().to_vec());
        let field = |times: &ArrayRef| Arc::new(Field::new(column, times.data_type().clone(), false));
        if let Ok(i) = batch.schema().index_of(column) {
            // Strict, or a value that can't be read would be one that is missing.
            let given = convert(&columns[i], &field(&times)).map_err(|e| ArrowError::from_external_error(e.into()))?;
            times = zip(&is_not_null(&given)?, &given, &times)?;
            (fields[i], columns[i]) = (field(&times), times);
        } else {
            fields.push(field(&times));
            columns.push(times);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
    }
}

/// What the output table takes.
#[derive(Clone, Debug)]
pub(crate) struct Target {
    schema: SchemaRef,
    contract: Contract,
}

impl Target {
    pub(crate) fn new(table: &Table) -> Self {
        Self { schema: table.schema(), contract: table.contract().clone() }
    }

    /// Whether this is still what `table` takes.
    pub(crate) fn is_for(&self, table: &Table) -> bool {
        let rules = |c: &Contract| (c.time_column.clone(), c.chunk, c.ingest_time_column.clone(), c.dedup);
        self.schema == table.schema() && rules(&self.contract) == rules(table.contract())
    }

    /// The table's columns as records have to fill them: without an insertion time, which the
    /// pipeline adds, and with the time that puts a row in its partition.
    pub(crate) fn record_schema(&self) -> SchemaRef {
        let field = |f: &FieldRef| {
            let name = Some(f.name());
            let filled = name == self.contract.ingest_time_column.as_ref();
            let needed = name == self.partitioned_by();
            Arc::new(f.as_ref().clone().with_nullable(!needed && (filled || f.is_nullable())))
        };
        Arc::new(Schema::new(self.schema.fields().iter().map(field).collect::<Vec<_>>()))
    }

    /// The time column, if the table is partitioned by it.
    fn partitioned_by(&self) -> Option<&String> {
        self.contract.time_column.as_ref().filter(|_| self.contract.chunk.is_some())
    }

    /// `batch` in the table's schema, with the insertion times `inserted` where it brings none. They order
    /// copies of a row, however its commit is delayed.
    pub(crate) fn fit(&self, batch: &RecordBatch, inserted: Inserted<'_>) -> Result<RecordBatch, String> {
        let stamped = match &self.contract.ingest_time_column {
            Some(column) => &inserted.fill(batch, column).map_err(|e| e.to_string())?,
            None => batch,
        };
        let rows = align_batch(stamped, &self.schema).map_err(|e| e.to_string())?;
        self.check_times(&rows)?;
        Ok(rows)
    }

    /// Whether `rows`, which fit an earlier schema of the table, can be appended to this one. Errs with the reason if not.
    pub(crate) fn takes(&self, rows: &RecordBatch) -> Result<(), String> {
        let rows = without_dropped(rows, &self.schema).map_err(|e| e.to_string())?;
        // They have an insertion time, or get a column with this one, which doesn't matter here.
        self.fit(&rows, Inserted::At(0)).map(drop)
    }

    /// Errs on a time no partition holds: the append would fail, and with it every other row.
    fn check_times(&self, rows: &RecordBatch) -> Result<(), String> {
        let (Some(name), Some(chunk)) = (self.partitioned_by(), self.contract.chunk) else { return Ok(()) };
        let Some(times) = rows.column_by_name(name) else { return Ok(()) };
        if times.null_count() > 0 {
            return Err(format!("column {name:?} has no value, and the table is partitioned by it"));
        }
        let Some(times) = times.as_any().downcast_ref::<TimestampMicrosecondArray>() else { return Ok(()) };
        for time in [min(times), max(times)].into_iter().flatten() {
            chunk.value(time).map_err(|e| format!("column {name:?}: {e}"))?;
        }
        Ok(())
    }
}

/// `rows` that fit an earlier schema of the table, without the columns that it has dropped since then and that have no
/// value in them. One with a value stays, so the rows don't fit `schema`.
pub(crate) fn without_dropped(rows: &RecordBatch, schema: &Schema) -> Result<RecordBatch, ArrowError> {
    if rows.schema_ref().fields() == schema.fields() {
        return Ok(rows.clone());
    }
    let is_needed = |(i, field): (usize, &FieldRef)| {
        let is_empty = rows.column(i).logical_null_count() == rows.num_rows();
        (schema.column_with_name(field.name()).is_some() || !is_empty).then_some(i)
    };
    rows.project(&rows.schema().fields().iter().enumerate().filter_map(is_needed).collect::<Vec<_>>())
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::TimestampNanosecondArray;

    use super::*;

    /// A message can bring the insertion time itself, for some of its rows and as exactly as it likes. The others get
    /// the time at which the source got it. One that the table can't hold is refused, and not cut off.
    #[test]
    fn a_given_insertion_time_is_stored_as_it_is_or_refused() {
        let fill = |given: Vec<Option<i64>>, inserted: Inserted<'_>| {
            let times: ArrayRef = Arc::new(TimestampNanosecondArray::from(given).with_timezone("UTC"));
            let schema = Schema::new(vec![Field::new("at", times.data_type().clone(), true)]);
            let batch = RecordBatch::try_new(Arc::new(schema), vec![times]).unwrap();
            let filled = inserted.fill(&batch, "at").map_err(|e| e.to_string())?;
            let filled = filled.column(0).as_any().downcast_ref::<TimestampMicrosecondArray>().cloned();
            Ok::<_, String>(filled.unwrap().values().to_vec())
        };
        assert_eq!(fill(vec![Some(3_000), None], Inserted::Each(&[7, 8])).unwrap(), [3, 8]);
        for inserted in [Inserted::Each(&[7, 8]), Inserted::At(7)] {
            let refused = fill(vec![Some(3_001), None], inserted).unwrap_err();
            assert!(refused.contains("at"), "{refused}");
        }
    }
}
