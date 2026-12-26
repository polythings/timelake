//! Fitting rows to the output table before they are buffered, so that nothing in a commit can be
//! refused by the table later.

use std::sync::Arc;
use std::time::Duration;

use timelake::arrow::array::{Array, ArrayRef, RecordBatch, TimestampMicrosecondArray};
use timelake::arrow::compute::kernels::zip::zip;
use timelake::arrow::compute::{is_not_null, max, min};
use timelake::arrow::datatypes::{Field, FieldRef, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::{Contract, Table, align_batch};
use timelake_format::property;
use timelake_format::rows::{convert, newest_time, with_ingest_time};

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

/// How far ahead of the clock the time of a row may be if the output table doesn't say it (`max-time-ahead`). Another
/// writer of the table has no such limit, but a pipeline can put the record aside, where nobody loses it. It has none
/// either where it could only put aside the whole batch: a device's clock would stop the data of all others.
const MAX_TIME_AHEAD: Duration = Duration::from_hours(24);

/// Why rows can't be stored.
#[derive(Debug)]
pub(crate) struct Refusal {
    pub reason: String,
    /// Whether it is a time that is too far ahead of the clock.
    pub ahead: bool,
}

impl From<String> for Refusal {
    fn from(reason: String) -> Self {
        Self { reason, ahead: false }
    }
}

/// What the output table takes.
#[derive(Clone, Debug)]
pub(crate) struct Target {
    schema: SchemaRef,
    contract: Contract,
    /// Whether the table says how far ahead of the clock a time may be, if only that there is no limit.
    has_limit: bool,
}

impl Target {
    pub(crate) fn new(table: &Table) -> Self {
        let mut contract = table.contract().clone();
        let has_limit = table.metadata().properties().contains_key(property::MAX_TIME_AHEAD);
        if !has_limit {
            contract.max_time_ahead = Some(MAX_TIME_AHEAD);
        }
        Self { schema: table.schema(), contract, has_limit }
    }

    /// Whether this is still what `table` takes.
    pub(crate) fn is_for(&self, table: &Table) -> bool {
        let rules = |t: &Self| {
            let c = &t.contract;
            (c.time_column.clone(), c.chunk, c.ingest_time_column.clone(), c.dedup, c.max_time_ahead, t.has_limit)
        };
        let now = Self::new(table);
        self.schema == now.schema && rules(self) == rules(&now)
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

    /// Whether times are checked: always by the table's limit, and by the pipeline's own if it can reject one record of
    /// a batch, `by_record`.
    pub(crate) fn checks_times(&self, by_record: bool) -> bool {
        by_record || self.has_limit
    }

    /// [`fit`](Self::fit) for rows that were just read, which refuses those that are too far ahead of the time they were
    /// inserted (`max-time-ahead`). Nothing checks that again: the answer is the same whenever they are read or committed.
    pub(crate) fn take(&self, batch: &RecordBatch, inserted: Inserted<'_>) -> Result<RecordBatch, Refusal> {
        let rows = self.fit(batch, inserted)?;
        let check = |rows: &RecordBatch, at: i64| {
            let newest = newest_time(&self.contract, Some(rows)).map_err(|e| e.to_string())?;
            let ahead = |e: timelake_format::FormatError| Refusal { reason: e.to_string(), ahead: true };
            newest.map_or(Ok(()), |time| self.contract.check_ahead(time, at).map_err(ahead))
        };
        match inserted {
            Inserted::At(time) => check(&rows, time)?,
            // One by one only if there can be such a row.
            Inserted::Each(times) => {
                if times.iter().min().is_some_and(|&first| check(&rows, first).is_err()) {
                    times.iter().enumerate().try_for_each(|(row, &time)| check(&rows.slice(row, 1), time))?;
                }
            }
        }
        Ok(rows)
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
    use std::collections::HashMap;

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

    /// A stream's record can be read again days later, by another process. It is too far ahead of the clock or not by the
    /// time at which the stream got it, so the answer is the same each time, and it is one about each row.
    #[tokio::test]
    async fn a_row_is_ahead_of_the_time_its_source_got_it() {
        const HOUR: i64 = 3_600_000_000;
        let dir = tempfile::TempDir::new().unwrap();
        let lake = timelake::Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let schema = timelake::parse_schema("time:timestamptz").unwrap();
        let mut options = timelake::TableOptions { time_column: Some("time".into()), ..Default::default() };
        options.properties.insert("timelake.max-time-ahead".into(), "1h".into());
        let target = Target::new(&lake.create_table("iot.r", &schema, options).await.unwrap());
        let take = |times: [i64; 2], inserted: Inserted<'_>| {
            let times: ArrayRef = Arc::new(TimestampMicrosecondArray::from(times.to_vec()).with_timezone("UTC"));
            target.take(&RecordBatch::try_from_iter([("time", times)]).unwrap(), inserted).map(|rows| rows.num_rows())
        };
        assert_eq!(take([HOUR, 5 * HOUR], Inserted::Each(&[0, 4 * HOUR])).unwrap(), 2);
        assert_eq!(take([0, HOUR], Inserted::At(0)).unwrap(), 2);
        for inserted in [Inserted::Each(&[4 * HOUR, 0]), Inserted::Each(&[0, 0]), Inserted::At(0)] {
            let refused = take([HOUR, HOUR + 1], inserted).unwrap_err();
            assert!(refused.ahead && refused.reason.contains("max-time-ahead"), "{refused:?}");
        }
    }
}
