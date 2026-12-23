//! Fitting rows to the output table before they are buffered, so that nothing in a commit can be
//! refused by the table later.

use timelake::arrow::array::{Array, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::compute::{max, min};
use timelake::arrow::datatypes::SchemaRef;
use timelake::{Contract, Table, align_batch};
use timelake_format::rows::with_ingest_time;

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

    /// `batch` in the table's schema, its insertion time `received_at` (µs) where it brings none.
    /// The time a batch arrived orders copies of a row, however its commit is delayed.
    pub(crate) fn fit(&self, batch: &RecordBatch, received_at: i64) -> Result<RecordBatch, String> {
        let stamped = match &self.contract.ingest_time_column {
            Some(column) => &with_ingest_time(batch, column, received_at).map_err(|e| e.to_string())?,
            None => batch,
        };
        let rows = align_batch(stamped, &self.schema).map_err(|e| e.to_string())?;
        self.check_times(&rows)?;
        Ok(rows)
    }

    /// Errs on a time no partition holds: the append would fail, and with it every other row.
    fn check_times(&self, rows: &RecordBatch) -> Result<(), String> {
        let (Some(name), Some(chunk)) = (&self.contract.time_column, self.contract.chunk) else { return Ok(()) };
        let Some(times) = rows.column_by_name(name) else { return Ok(()) };
        let Some(times) = times.as_any().downcast_ref::<TimestampMicrosecondArray>() else { return Ok(()) };
        for time in [min(times), max(times)].into_iter().flatten() {
            chunk.value(time).map_err(|e| format!("column {name:?}: {e}"))?;
        }
        Ok(())
    }
}
