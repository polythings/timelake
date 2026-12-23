//! Decoding: a payload's bytes to Arrow rows in the input's schema, and every record that can't be
//! read or doesn't fit as a [`Rejected`] with the reason.

mod number;
mod rows;

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

use bytes::Bytes;
use serde::Deserialize;
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use timelake::align_batch;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::compute::concat_batches;
use timelake::arrow::datatypes::{Schema, SchemaRef};
use timelake::arrow::ipc::reader::StreamReader;
use timelake::arrow::json::LineDelimitedWriter;

use crate::config::{DecodeConfig, UnknownFields};
use crate::error::{Error, Result};
use crate::payload::Payload;
use rows::{Layout, Rows, Value, readable, relaxed};

/// Records that didn't become rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rejected {
    /// The first one's position in the batch, from 0 (its line, for newline-delimited JSON).
    /// `None` once a processor has made other rows of the records.
    pub record: Option<usize>,
    /// How many there are: more than one if they have the same reason, such as an Arrow batch
    /// with a column the table doesn't have.
    pub records: usize,
    pub reason: String,
    /// The records as they arrived, or as JSON lines if they came as Arrow.
    pub payload: Bytes,
}

/// What came of a payload, or of a later step on its rows.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    pub rows: Vec<RecordBatch>,
    pub rejected: Vec<Rejected>,
}

/// Reads one input's records.
#[derive(Debug)]
pub(crate) struct Decoder {
    layout: Layout,
}

impl Decoder {
    /// A decoder into `config.schema`, or else into the table's columns, of which `ingest_time`
    /// may be missing (the pipeline fills it).
    pub(crate) fn new(input: &str, config: &DecodeConfig, table: &Schema, ingest_time: Option<&str>) -> Result<Self> {
        let invalid = |key: &str, why: String| Error::config(format!("input {input:?}: decode.{key}: {why}"));
        let schema: SchemaRef = match &config.schema {
            Some(s) => timelake::parse_schema(s)?,
            None => relaxed(table, ingest_time.unwrap_or_default()),
        };
        let mut fields: HashMap<String, usize> =
            schema.fields().iter().enumerate().map(|(i, f)| (f.name().clone(), i)).collect();
        for (from, to) in &config.rename {
            let i = schema.index_of(to).map_err(|_| invalid("rename", format!("there is no column {to:?}")))?;
            if schema.index_of(from).is_ok() {
                return Err(invalid("rename", format!("{from:?} is a column itself")));
            }
            fields.insert(from.clone(), i);
        }
        let mut defaults = vec![None; schema.fields().len()];
        for (column, value) in &config.set {
            let i = schema.index_of(column).map_err(|_| invalid("set", format!("there is no column {column:?}")))?;
            defaults[i] = Some(owned(value));
        }
        let layout =
            Layout { schema, fields, unknown_fields: config.unknown_fields, time_unit: config.time_unit, defaults };
        // The values of `set` are the same in every record: find one that doesn't fit now.
        for c in 0..layout.defaults.len() {
            layout.constant(c, 1).map_err(|why| invalid("set", why))?;
        }
        Ok(Self { layout })
    }

    /// The schema of the rows this decoder makes.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.layout.schema
    }

    /// Required columns no record can fill, since their type has no form in JSON.
    pub(crate) fn unreadable(&self) -> Option<&str> {
        let mut fields = self.layout.schema.fields().iter();
        fields.find(|f| !f.is_nullable() && !readable(f.data_type())).map(|f| f.name().as_str())
    }

    pub(crate) fn decode(&self, payload: &Payload) -> Decoded {
        match payload {
            Payload::Json(body) => self.json(body),
            Payload::Ndjson(body) => self.ndjson(body),
            Payload::ArrowIpc(body) => match read_ipc(body) {
                Ok(batches) => self.arrow(&batches),
                Err(e) => {
                    Decoded { rows: vec![], rejected: vec![whole(body, format!("not an Arrow IPC stream: {e}"))] }
                }
            },
            Payload::Arrow(batches) => self.arrow(batches),
        }
    }

    fn json(&self, body: &Bytes) -> Decoded {
        let Ok(text) = std::str::from_utf8(body) else {
            return Decoded { rows: vec![], rejected: vec![whole(body, "not UTF-8 text".into())] };
        };
        if !text.trim_start().starts_with('[') {
            return self.records(body, std::iter::once((0, text.trim().as_bytes())));
        }
        match serde_json::from_str::<Vec<&RawValue>>(text) {
            Ok(items) => self.records(body, items.iter().map(|r| r.get().as_bytes()).enumerate()),
            Err(e) => Decoded { rows: vec![], rejected: vec![whole(body, format!("not a JSON array: {e}"))] },
        }
    }

    fn ndjson(&self, body: &Bytes) -> Decoded {
        let lines = body.split(|b| *b == b'\n').map(<[u8]>::trim_ascii).enumerate();
        self.records(body, lines.filter(|(_, line)| !line.is_empty()))
    }

    /// Reads the JSON records of `body`, each with its position.
    fn records<'b>(&self, body: &'b Bytes, records: impl Iterator<Item = (usize, &'b [u8])>) -> Decoded {
        let mut rows = Rows::new(&self.layout);
        let mut rejected = vec![];
        for (record, bytes) in records {
            if let Err(reason) = fields(bytes).and_then(|fields| rows.push(fields)) {
                // A copy, or one bad record would keep the whole body in memory until its commit.
                let payload = Bytes::copy_from_slice(bytes);
                rejected.push(Rejected { record: Some(record), records: 1, reason, payload });
            }
        }
        match rows.finish() {
            Ok(batch) => Decoded { rows: vec![batch], rejected },
            // Each record was checked, so this would be a mistake of ours; the records are kept.
            Err(e) => Decoded { rows: vec![], rejected: vec![whole(body, format!("can't be stored: {e}"))] },
        }
    }

    fn arrow(&self, batches: &[RecordBatch]) -> Decoded {
        let mut out = Decoded::default();
        let mut first = 0;
        for batch in batches {
            split(batch, Some(first), &|b| self.columns(b), &mut out);
            first += batch.num_rows();
        }
        out
    }

    /// `batch` with its columns renamed, defaults added and types converted to the input's schema.
    fn columns(&self, batch: &RecordBatch) -> Result<RecordBatch, String> {
        let input = batch.schema();
        let mut columns = vec![None; self.layout.schema.fields().len()];
        for (i, field) in input.fields().iter().enumerate() {
            match self.layout.fields.get(field.name()) {
                Some(&c) if columns[c].is_some() => {
                    return Err(format!("column {:?} is given twice", self.layout.schema.field(c).name()));
                }
                Some(&c) => columns[c] = Some(batch.column(i).clone()),
                None if self.layout.unknown_fields == UnknownFields::Ignore => {}
                None => return Err(format!("column {:?} is not in the table schema", field.name())),
            }
        }
        for (c, column) in columns.iter_mut().enumerate() {
            if column.is_none() {
                *column = self.layout.constant(c, batch.num_rows())?;
            }
        }
        let named = self.layout.schema.fields().iter().zip(columns);
        let named: Vec<_> = named.filter_map(|(f, c)| c.map(|c| (f.name().clone(), c, true))).collect();
        if named.is_empty() {
            return Err("none of its columns are the table's".into());
        }
        let renamed = RecordBatch::try_from_iter_with_nullable(named).map_err(|e| e.to_string())?;
        align_batch(&renamed, &self.layout.schema).map_err(|e| e.to_string())
    }
}

/// Puts the rows of `batch` that `fit` accepts into `out` as it returns them, and the others as
/// rejected with its reason. `fit` judges a whole batch, so one it refuses is halved until the rows
/// at fault are alone. `first` is the position of the first row in the client's batch.
pub(crate) fn split(
    batch: &RecordBatch,
    first: Option<usize>,
    fit: &impl Fn(&RecordBatch) -> Result<RecordBatch, String>,
    out: &mut Decoded,
) {
    if batch.num_rows() == 0 {
        return;
    }
    let reject = |reason, out: &mut Decoded| {
        out.rejected.push(Rejected { record: first, records: batch.num_rows(), reason, payload: json_lines(batch) });
    };
    // Without rows, what fails is the schema: every row would have the same reason.
    if let Err(reason) = fit(&batch.slice(0, 0)) {
        return reject(reason, out);
    }
    let before = out.rows.len();
    halve(batch, first, fit, out);
    // The pieces share the batch's buffers, and each would count as all of its memory.
    if let [piece, _, ..] = &out.rows[before..]
        && let Ok(whole) = concat_batches(&piece.schema(), &out.rows[before..])
    {
        out.rows.truncate(before);
        out.rows.push(whole);
    }
}

fn halve(
    batch: &RecordBatch,
    first: Option<usize>,
    fit: &impl Fn(&RecordBatch) -> Result<RecordBatch, String>,
    out: &mut Decoded,
) {
    let rows = batch.num_rows();
    match fit(batch) {
        Ok(fitted) => out.rows.push(fitted),
        Err(reason) if rows == 1 => {
            out.rejected.push(Rejected { record: first, records: 1, reason, payload: json_lines(batch) });
        }
        Err(_) => {
            let half = rows / 2;
            halve(&batch.slice(0, half), first, fit, out);
            halve(&batch.slice(half, rows - half), first.map(|f| f + half), fit, out);
        }
    }
}

/// `batch` as JSON lines, for its dead letter.
pub(crate) fn json_lines(batch: &RecordBatch) -> Bytes {
    let mut writer = LineDelimitedWriter::new(vec![]);
    match writer.write(batch).and_then(|()| writer.finish()) {
        Ok(()) => writer.into_inner().into(),
        // A type JSON has no form for: its debug text still says what the rows were.
        Err(_) => format!("{batch:?}").into(),
    }
}

/// A payload none of whose records could be told apart.
fn whole(body: &Bytes, reason: String) -> Rejected {
    Rejected { record: None, records: 1, reason, payload: body.clone() }
}

fn read_ipc(body: &Bytes) -> Result<Vec<RecordBatch>, timelake::arrow::error::ArrowError> {
    StreamReader::try_new(body.as_ref(), None)?.collect()
}

/// The fields of a JSON object, in order, each value as written.
struct Record<'a>(Vec<(Cow<'a, str>, &'a RawValue)>);

/// A field name, borrowed from the text unless it has escapes.
#[derive(Deserialize)]
struct Name<'a>(#[serde(borrow)] Cow<'a, str>);

impl<'de: 'a, 'a> Deserialize<'de> for Record<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Fields;

        impl<'de> Visitor<'de> for Fields {
            type Value = Record<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Record<'de>, A::Error> {
                let mut out = Vec::with_capacity(map.size_hint().unwrap_or(8));
                while let Some((Name(name), value)) = map.next_entry::<Name<'de>, &'de RawValue>()? {
                    out.push((name, value));
                }
                Ok(Record(out))
            }
        }

        d.deserialize_map(Fields)
    }
}

/// The fields of one JSON record.
fn fields(record: &[u8]) -> Result<Vec<(Cow<'_, str>, Value<'_>)>, String> {
    let text = std::str::from_utf8(record).map_err(|_| "not UTF-8 text")?;
    let Record(fields) = serde_json::from_str(text).map_err(|e| format!("not a JSON object: {e}"))?;
    fields.into_iter().map(|(name, raw)| Ok((name, value(raw)?))).collect()
}

fn value(raw: &RawValue) -> Result<Value<'_>, String> {
    let text = raw.get();
    Ok(match text.as_bytes().first() {
        Some(b'"') => {
            let Name(s) = serde_json::from_str(text).map_err(|e| format!("not JSON text: {e}"))?;
            Value::Text(s)
        }
        Some(b't') => Value::Bool(true),
        Some(b'f') => Value::Bool(false),
        Some(b'n') => Value::Null,
        Some(b'{' | b'[') => Value::Nested(text),
        _ => Value::Number(text.into()),
    })
}

/// A value from the configuration.
fn owned(value: &serde_json::Value) -> Value<'static> {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => Value::Number(n.to_string().into()),
        serde_json::Value::String(s) => Value::Text(s.clone().into()),
        // A list or map has no column type; its text says what was configured.
        nested => Value::Text(nested.to_string().into()),
    }
}

#[cfg(test)]
mod tests;
