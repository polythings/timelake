//! Decoding: a payload's bytes to Arrow rows in the input's schema, and every record that can't be
//! read or doesn't fit as a [`Rejected`] with the reason.

mod number;
mod original;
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

use crate::config::{DecodeConfig, UnknownFields};
use crate::error::{Error, Result};
use crate::halves::Halves;
use crate::payload::Payload;
use original::{items, json_lines, lines, read_ipc};
use rows::{Layout, Rows, Value, readable, relaxed};

/// Records that didn't become rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rejected {
    /// The first one's position in the batch, from 0 (its line, for newline-delimited JSON).
    /// `None` if this is the whole batch.
    pub record: Option<usize>,
    /// How many there are: more than one if they have the same reason, such as an Arrow batch
    /// with a column the table doesn't have.
    pub records: usize,
    pub reason: String,
    /// The records as they arrived, or as JSON lines if they came as Arrow rows.
    pub payload: Bytes,
}

/// What came of a payload.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    pub rows: Vec<RecordBatch>,
    /// The position of each row's record in the batch.
    pub records: Vec<usize>,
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
            Some(s) => timelake::parse_schema(s).map_err(|e| invalid("schema", e.to_string()))?,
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
            Payload::Json(body) => match items(body) {
                Ok(items) => self.records(body, items.into_iter().enumerate()),
                Err(reason) => unreadable(body, reason),
            },
            Payload::Ndjson(body) => self.records(body, lines(body)),
            Payload::ArrowIpc(body) => match read_ipc(body) {
                Ok(batches) => self.arrow(&batches),
                Err(e) => unreadable(body, format!("not an Arrow IPC stream: {e}")),
            },
            Payload::Arrow(batches) => self.arrow(batches),
        }
    }

    /// Reads the JSON records of `body`, each with its position.
    fn records<'b>(&self, body: &'b Bytes, records: impl Iterator<Item = (usize, &'b [u8])>) -> Decoded {
        let mut rows = Rows::new(&self.layout);
        let (mut fitting, mut rejected) = (vec![], vec![]);
        for (record, bytes) in records {
            match fields(bytes).and_then(|fields| rows.push(fields)) {
                Ok(()) => fitting.push(record),
                Err(reason) => {
                    // A copy, or one bad record would keep the whole body in memory until its commit.
                    let payload = Bytes::copy_from_slice(bytes);
                    rejected.push(Rejected { record: Some(record), records: 1, reason, payload });
                }
            }
        }
        match rows.finish() {
            Ok(batch) => Decoded { rows: vec![batch], records: fitting, rejected },
            // Each record was checked, so this would be a mistake of ours; the records are kept.
            Err(e) => unreadable(body, format!("can't be stored: {e}")),
        }
    }

    fn arrow(&self, batches: &[RecordBatch]) -> Decoded {
        let mut out = Decoded::default();
        let mut first = 0;
        for batch in batches {
            self.arrow_batch(batch, first, &mut out);
            first += batch.num_rows();
        }
        out
    }

    /// Adds the rows of `batch` that fit to `out`, and the others as rejected. `first` is the
    /// position of its first row in what the client sent.
    fn arrow_batch(&self, batch: &RecordBatch, first: usize, out: &mut Decoded) {
        if batch.num_rows() == 0 {
            return;
        }
        let mut reject = |rows: &RecordBatch, at: usize, reason| {
            let payload = json_lines(std::slice::from_ref(rows));
            out.rejected.push(Rejected { record: Some(at), records: rows.num_rows(), reason, payload });
        };
        // Without rows, what fails is the schema: every row would have the same reason.
        if let Err(reason) = self.columns(&batch.slice(0, 0)) {
            return reject(batch, first, reason);
        }
        let mut pieces = vec![];
        let mut halves = Halves::of(batch.num_rows());
        while let Some(range) = halves.pop() {
            let rows = batch.slice(range.start, range.len());
            match self.columns(&rows) {
                Ok(fitted) => {
                    pieces.push(fitted);
                    out.records.extend(first + range.start..first + range.end);
                }
                Err(reason) => {
                    if !halves.split(&range) {
                        reject(&rows, first + range.start, reason);
                    }
                }
            }
        }
        out.rows.extend(joined(pieces));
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

/// The pieces of a batch as one again. They share its buffers, and each would count as all of its
/// memory.
pub(crate) fn joined(pieces: Vec<RecordBatch>) -> Vec<RecordBatch> {
    match &pieces[..] {
        [first, _, ..] => match concat_batches(&first.schema(), &pieces) {
            Ok(whole) => vec![whole],
            // Too much text for one Arrow array: as pieces they can still be stored.
            Err(_) => pieces,
        },
        _ => pieces,
    }
}

/// What comes of a payload whose records can't be told apart.
fn unreadable(body: &Bytes, reason: String) -> Decoded {
    let rejected = vec![Rejected { record: None, records: 1, reason, payload: body.clone() }];
    Decoded { rejected, ..Decoded::default() }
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
