//! What a function remembers, stored with how far it is and with what it returned on the way there: one file, so either
//! all of that counts or nothing. The rows and events go to their tables afterwards, before anything else is stored.

use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use timelake::Table;
use timelake::arrow::array::{ArrayRef, AsArray, RecordBatch, StructArray, new_null_array};
use timelake::arrow::compute::{concat_batches, filter_record_batch, is_not_null};
use timelake::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::parquet::arrow::ArrowWriter;
use timelake::datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use timelake::datafusion::parquet::basic::{Compression, ZstdLevel};
use timelake::datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use timelake::datafusion::parquet::file::metadata::KeyValue;
use timelake::datafusion::parquet::file::properties::WriterProperties;
use timelake_format::layout::ingest_dir;
use uuid::Uuid;

use crate::numbered::{Numbered, Version};

/// The key in the file's metadata of what isn't about a group ([`Whole`]), as JSON.
const WHOLE: &str = "timelake.function-state";
const VERSION: u32 = 1;

/// The file that says where the function began, before the first of the numbered ones.
const BEGIN: &str = "v0.json";

/// How far a function is with its table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Position {
    /// The last snapshot whose rows it has seen. `None` if the table had none.
    pub snapshot: Option<i64>,
    /// The latest time at which a row arrived that it has seen (µs).
    pub clock: i64,
    /// Up to when it was called if it had asked for that (µs).
    pub until: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Whole {
    version: u32,
    table: String,
    position: Position,
    /// What the rows and events of this file are appended under. So nobody appends them twice.
    id: Uuid,
    /// The number of the next event.
    next: i64,
}

/// What is in a file.
#[derive(Clone, Debug)]
pub(super) struct Stored {
    pub position: Position,
    pub next: i64,
    pub id: Uuid,
    /// The columns that name each group, and what is remembered of it.
    pub states: RecordBatch,
    /// For the table of the function's rows.
    pub rows: RecordBatch,
    /// For the events' table.
    pub events: RecordBatch,
}

/// Where a function began.
#[derive(Debug, Deserialize)]
struct Begin {
    version: u32,
    position: Position,
}

/// Lets `function` begin after what `table` has at the time `now` (µs), whichever process gets to run it first, and
/// whenever that is. One that has begun already isn't changed.
pub(crate) async fn begin(table: &Table, pipeline: &str, function: &str, now: i64) -> timelake::Result<()> {
    let position = Position { snapshot: table.metadata().current_snapshot_id(), clock: now, until: now };
    let text = json!({"version": VERSION, "position": position}).to_string();
    let Journal { objects, begin, .. } = Journal::of(table, pipeline, function)?;
    match objects.put_opts(&begin, text.into(), PutMode::Create.into()).await {
        Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// The files of one function, for one table.
#[derive(Debug)]
pub(super) struct Journal {
    files: Numbered,
    objects: Arc<dyn ObjectStore>,
    begin: Path,
    table: String,
    version: Version,
}

/// The columns of the file: what each kind of row has.
const KINDS: [&str; 3] = ["state", "row", "event"];

impl Journal {
    /// In `<table>/ingest/<pipeline>/functions/<table id>/<function>`.
    pub(super) fn of(table: &Table, pipeline: &str, function: &str) -> timelake::Result<Self> {
        let storage = table.lake().storage();
        let id = table.metadata().uuid().to_string();
        let folder = storage.path(&ingest_dir(table.location(), pipeline, "functions", &id))?;
        Ok(Self::new(storage.object_store(), folder.join(function), id))
    }

    fn new(objects: Arc<dyn ObjectStore>, folder: Path, table: String) -> Self {
        let begin = folder.clone().join(BEGIN);
        Self {
            files: Numbered::new(objects.clone(), folder, "parquet"),
            objects,
            begin,
            table,
            version: Version::default(),
        }
    }

    /// Where the function began.
    pub(super) async fn began(&self) -> Result<Position, String> {
        let read = async { self.objects.get(&self.begin).await?.bytes().await };
        let text = read.await.map_err(|e| e.to_string())?;
        let Begin { version, position } = serde_json::from_slice(&text).map_err(|e| format!("{}: {e}", self.begin))?;
        if version != VERSION {
            return Err(format!("{} has version {version}, and this Timelake reads {VERSION}", self.begin));
        }
        Ok(position)
    }

    /// The newest file, whoever wrote it, if there is one.
    pub(super) async fn read(&mut self) -> Result<Option<Stored>, String> {
        loop {
            self.version = self.files.newest().await.map_err(|e| e.to_string())?;
            if self.version.number() == 0 {
                return Ok(None);
            }
            // It is gone if others have stored two more since.
            let Some(file) = self.files.read(&self.version).await.map_err(|e| e.to_string())? else { continue };
            let stored = decode(file, &self.table);
            return stored.map(Some).map_err(|why| {
                format!("{}, the state of the function, can't be read: {why}", self.files.path(&self.version))
            });
        }
    }

    /// The number of the newest file.
    pub(super) async fn number(&self) -> Result<u64, String> {
        Ok(self.files.newest().await.map_err(|e| e.to_string())?.number())
    }

    /// Stores `new` after what was read or written last. `false` if another process has stored something since: then
    /// this doesn't count.
    pub(super) async fn write(&mut self, new: &Stored) -> Result<bool, String> {
        let file = encode(new, &self.table).map_err(|e| e.to_string())?;
        match self.files.write(self.version.clone(), file.into()).await.map_err(|e| e.to_string())? {
            Some(version) => self.version = version,
            None => return Ok(false),
        }
        Ok(true)
    }
}

/// One row for each group, one for each row that the function returned, and one for each event. A kind that has no
/// columns isn't in the file: a function that returns no rows.
fn encode(stored: &Stored, table: &str) -> ParquetResult<Vec<u8>> {
    let Stored { position, next, id, states, rows, events } = stored;
    let parts: Vec<_> =
        KINDS.into_iter().zip([states, rows, events]).filter(|(_, part)| part.num_columns() > 0).collect();
    let fields =
        parts.iter().map(|(kind, part)| Field::new(*kind, DataType::Struct(part.schema().fields().clone()), true));
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let whole = Whole { version: VERSION, table: table.into(), position: *position, id: *id, next: *next };
    let whole = serde_json::to_string(&whole).map_err(|e| ParquetError::External(e.into()))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_dictionary_enabled(false)
        .set_key_value_metadata(Some(vec![KeyValue::new(WHOLE.to_string(), whole)]))
        .build();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, schema.clone(), Some(properties))?;
    for (at, (_, part)) in parts.into_iter().enumerate().filter(|(_, (_, part))| part.num_rows() > 0) {
        let columns = schema.fields().iter().enumerate().map(|(kind, field)| -> ArrayRef {
            if kind == at {
                Arc::new(StructArray::from(part.clone()))
            } else {
                new_null_array(field.data_type(), part.num_rows())
            }
        });
        writer.write(&RecordBatch::try_new(schema.clone(), columns.collect())?)?;
    }
    writer.close()?;
    Ok(file)
}

fn decode(file: Bytes, table: &str) -> Result<Stored, String> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| e.to_string())?;
    let metadata = reader.metadata().file_metadata().key_value_metadata();
    let whole = metadata.into_iter().flatten().find(|entry| entry.key == WHOLE).and_then(|entry| entry.value.as_ref());
    let whole: Whole = serde_json::from_str(whole.ok_or("it has no position")?).map_err(|e| e.to_string())?;
    if whole.version != VERSION {
        return Err(format!("it has version {}, and this Timelake reads {VERSION}", whole.version));
    }
    if whole.table != table {
        return Err(format!("it is about the table with the id {}", whole.table));
    }
    let schema = reader.schema().clone();
    let batches =
        reader.build().map_err(|e| e.to_string())?.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?;
    let all = concat_batches(&schema, &batches).map_err(|e| e.to_string())?;
    let part = |kind: &str| part(&all, kind).map_err(|e| e.to_string());
    let [states, rows, events] = KINDS;
    Ok(Stored {
        position: whole.position,
        next: whole.next,
        id: whole.id,
        states: part(states)?,
        rows: part(rows)?,
        events: part(events)?,
    })
}

/// The rows of one kind.
fn part(all: &RecordBatch, kind: &str) -> Result<RecordBatch, ArrowError> {
    let Some(column) = all.column_by_name(kind).and_then(|column| column.as_struct_opt()) else {
        return Ok(RecordBatch::new_empty(Arc::new(Schema::empty())));
    };
    let schema: SchemaRef = Arc::new(Schema::new(Fields::from(column.fields().to_vec())));
    let batch = RecordBatch::try_new(schema, column.columns().to_vec())?;
    filter_record_batch(&batch, &is_not_null(column)?)
}
