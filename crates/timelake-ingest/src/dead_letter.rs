//! The dead-letter table: every record that didn't become a row, with the reason.

use std::sync::{Arc, Mutex, PoisonError};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use timelake::arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use timelake::arrow::datatypes::Schema;
use timelake::{AppendOptions, Error, Lake, Table, TableName, TableOptions};

use crate::decode::Rejected;

/// The table's columns. `encoding` says how `payload` holds the record: `text`, or `base64` for
/// bytes that aren't UTF-8.
pub(crate) const SCHEMA: &str = "received_at:timestamptz, pipeline:string, input:string, batch_id:string, record:long, \
                      records:long, reason:string, payload:string, encoding:string";

/// The columns a letter may have no value for.
const NULLS: [&str; 2] = ["batch_id", "record"];

/// Rejected records and where they came from.
#[derive(Clone, Debug)]
pub(crate) struct Letter {
    /// When the batch arrived (µs).
    pub received_at: i64,
    pub input: Arc<str>,
    pub batch_id: Option<String>,
    pub rejected: Rejected,
}

/// Writes dead letters to their table, created with the first one.
#[derive(Debug)]
pub(crate) struct DeadLetters {
    lake: Lake,
    name: TableName,
    pipeline: String,
    table: Mutex<Option<Table>>,
}

impl DeadLetters {
    pub(crate) fn new(lake: Lake, name: TableName, pipeline: String) -> Self {
        Self { lake, name, pipeline, table: Mutex::default() }
    }

    /// Errs if the table exists and wouldn't keep every record: nobody looks at it before something
    /// has gone wrong.
    pub(crate) async fn check(&self) -> timelake::Result<()> {
        match self.lake.table(&self.name).await {
            Err(Error::NotFound(_)) => Ok(()),
            found => fits(&found?),
        }
    }

    /// Appends `letters` as one commit; the same `id` again writes nothing.
    pub(crate) async fn write(&self, id: &str, letters: &[Letter]) -> timelake::Result<()> {
        let known = self.table.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let table = match known {
            Some(table) => table,
            None => self.open().await?,
        };
        let rows = self.rows(&table, letters)?;
        let options = AppendOptions { batch_id: Some(id.into()), ..AppendOptions::default() };
        let appended = table.append(&[rows], options).await;
        if matches!(appended, Err(Error::CommitUnknown(_))) {
            let table = table.caught_up().await;
            *self.table.lock().unwrap_or_else(PoisonError::into_inner) = Some(table);
        }
        let (table, _) = appended?;
        *self.table.lock().unwrap_or_else(PoisonError::into_inner) = Some(table);
        Ok(())
    }

    async fn open(&self) -> timelake::Result<Table> {
        let table = match self.lake.table(&self.name).await {
            Err(Error::NotFound(_)) => self.create().await?,
            found => found?,
        };
        fits(&table)?;
        Ok(table)
    }

    async fn create(&self) -> timelake::Result<Table> {
        let options = TableOptions {
            time_column: Some("received_at".into()),
            series_key: vec!["pipeline".into(), "input".into()],
            // Several records of one batch share a time, and each is kept.
            dedup: Some(false),
            ingest_time: Some(false),
            ..TableOptions::default()
        };
        match self.lake.create_table(&self.name, timelake::parse_schema(SCHEMA)?.as_ref(), options).await {
            // Another instance of the pipeline created it first.
            Err(Error::AlreadyExists(_)) => self.lake.table(&self.name).await,
            created => created,
        }
    }

    fn rows(&self, table: &Table, letters: &[Letter]) -> timelake::Result<RecordBatch> {
        let long = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        let text = |f: fn(&Letter) -> Option<&str>| StringArray::from_iter(letters.iter().map(f));
        let (payloads, encodings): (Vec<String>, Vec<&str>) = letters
            .iter()
            .map(|l| match std::str::from_utf8(&l.rejected.payload) {
                Ok(s) => (s.to_string(), "text"),
                Err(_) => (BASE64.encode(&l.rejected.payload), "base64"),
            })
            .unzip();
        let times = TimestampMicrosecondArray::from_iter_values(letters.iter().map(|l| l.received_at));
        // The columns of `SCHEMA`, in its order.
        let schema: Arc<Schema> = table.schema();
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("received_at", Arc::new(times.with_timezone("UTC")) as _, false),
            ("pipeline", Arc::new(StringArray::from_iter_values(letters.iter().map(|_| &self.pipeline))) as _, true),
            ("input", Arc::new(text(|l| Some(&l.input))) as _, true),
            ("batch_id", Arc::new(text(|l| l.batch_id.as_deref())) as _, true),
            ("record", Arc::new(Int64Array::from_iter(letters.iter().map(|l| l.rejected.record.map(long)))) as _, true),
            (
                "records",
                Arc::new(Int64Array::from_iter_values(letters.iter().map(|l| long(l.rejected.records)))) as _,
                true,
            ),
            ("reason", Arc::new(text(|l| Some(&l.rejected.reason))) as _, true),
            ("payload", Arc::new(StringArray::from(payloads)) as _, true),
            ("encoding", Arc::new(StringArray::from(encodings)) as _, true),
        ])?;
        Ok(timelake::align_batch(&batch, &schema)?)
    }
}

/// Errs if `table` wouldn't keep every record with its reason.
fn fits(table: &Table) -> timelake::Result<()> {
    let refuse = |why: String| Err(Error::Invalid(format!("outputs.dead_letter.table: {} {why}", table.name())));
    if table.contract().dedup {
        return refuse(
            "has dedup on, so it would keep one of the records rejected together; name another table".into(),
        );
    }
    let (needed, schema) = (timelake::parse_schema(SCHEMA)?, table.schema());
    for column in needed.fields() {
        if !schema.field_with_name(column.name()).is_ok_and(|f| f.data_type() == column.data_type()) {
            return refuse(format!("has no column {:?} of type {}", column.name(), column.data_type()));
        }
    }
    if let Some(name) = NULLS.iter().find(|name| schema.field_with_name(name).is_ok_and(|f| !f.is_nullable())) {
        return refuse(format!("needs a value for its column {name:?}, which not every dead letter has"));
    }
    match schema.fields().iter().find(|f| !f.is_nullable() && needed.field_with_name(f.name()).is_err()) {
        Some(extra) => {
            refuse(format!("needs a value for its column {:?}, which dead letters don't have", extra.name()))
        }
        None => Ok(()),
    }
}
