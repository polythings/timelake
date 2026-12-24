//! Fitting rows to the output table before they are buffered, so that nothing in a commit can be
//! refused by the table later.

use std::sync::Arc;

use timelake::arrow::array::{Array, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::compute::{max, min};
use timelake::arrow::datatypes::{FieldRef, Schema, SchemaRef};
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

    /// Whether this is still what `table` takes.
    pub(crate) fn is_for(&self, table: &Table) -> bool {
        let rules = |c: &Contract| (c.time_column.clone(), c.chunk, c.ingest_time_column.clone(), c.dedup);
        self.schema == table.schema() && rules(&self.contract) == rules(table.contract())
    }

    /// Whether the copy of a row that is committed last is the one that stays, since no column says
    /// which was the last to arrive.
    pub(crate) fn last_commit_wins(&self) -> bool {
        self.contract.dedup && self.contract.ingest_time_column.is_none()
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
