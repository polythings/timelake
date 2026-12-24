//! Decoding: a payload's bytes to Arrow rows in the input's schema, and every record that can't be
//! read or doesn't fit as a [`Rejected`] with the reason.

mod ipc;
mod line_protocol;
mod number;
mod original;
mod rows;

use std::collections::HashMap;

use bytes::Bytes;
use timelake::align_batch;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::compute::concat_batches;
use timelake::arrow::datatypes::SchemaRef;

use crate::config::{DecodeConfig, UnknownFields};
use crate::error::{Error, Result};
use crate::halves::Halves;
use crate::memory::{Budget, values_of};
use crate::payload::Payload;
use original::{items, lines, text};
use rows::{Layout, Rows, Value, readable, shorten};

/// The longest reason a record is rejected with, in characters: errors quote the values they are
/// about.
const REASON: usize = 500;

/// Records that didn't become rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rejected {
    /// The first one's position in the batch, from 0 (its line, for newline-delimited JSON).
    /// `None` if this is the whole batch.
    pub record: Option<usize>,
    /// How many there are: more than one if they have the same reason, such as an Arrow batch
    /// with a column the table doesn't have, or if they weren't told apart.
    pub records: usize,
    pub reason: String,
    /// The records as they arrived, or as JSON lines if they came as Arrow rows.
    pub payload: Bytes,
}

impl Rejected {
    pub(crate) fn new(record: Option<usize>, records: usize, reason: &str, payload: Bytes) -> Self {
        Self { record, records, reason: shorten(reason, REASON).into_owned(), payload }
    }

    /// Bytes it takes in memory.
    pub(crate) fn size(&self) -> usize {
        /// What allocating the reason and the payload takes, and the payload's count of its users.
        const OVERHEAD: usize = 64;
        size_of::<Self>() + self.reason.capacity() + self.payload.len() + OVERHEAD
    }
}

/// Why a payload is a dead letter as a whole.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Whole {
    pub records: usize,
    pub reason: String,
}

/// What came of a payload.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    pub rows: Vec<RecordBatch>,
    /// The position of each row's record in the batch.
    pub records: Vec<usize>,
    pub rejected: Vec<Rejected>,
    /// Records left out because nothing in them has a column, as `unknown_fields: ignore` wants it.
    pub ignored: usize,
}

/// Reads one input's records.
#[derive(Debug)]
pub(crate) struct Decoder {
    layout: Layout,
    /// `limits.max_bad_records`.
    max_bad_records: usize,
}

impl Decoder {
    /// A decoder into `config.schema`, or else into `table`, the columns of the output table.
    pub(crate) fn new(input: &str, config: &DecodeConfig, table: SchemaRef, max_bad_records: usize) -> Result<Self> {
        let invalid = |key: &str, why: String| Error::config(format!("input {input:?}: decode.{key}: {why}"));
        let schema: SchemaRef = match &config.schema {
            Some(s) => timelake::parse_schema(s).map_err(|e| invalid("schema", e.to_string()))?,
            None => table,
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
        Ok(Self { layout, max_bad_records })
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

    /// The rows of `payload` and the records that make none, or why it is rejected as a whole: its
    /// records can't be told apart, or take more than `budget`. `received_at` (µs) is the time of
    /// line protocol that brings none.
    pub(crate) fn decode(&self, payload: &Payload, received_at: i64, budget: &mut Budget) -> Result<Decoded, Whole> {
        let unreadable = |reason| Whole { records: 1, reason };
        match payload {
            Payload::Json(body) => {
                let mut records = Records::new(self, budget);
                items(body, |position, record| records.add(position, record, json)).map_err(unreadable)?;
                records.finish()
            }
            Payload::Ndjson(body) => {
                let mut records = Records::new(self, budget);
                lines(body).for_each(|(position, record)| records.add(position, record, json));
                records.finish()
            }
            Payload::LineProtocol { lines, unit } => {
                let mut records = Records::new(self, budget);
                for (position, line) in line_protocol::lines(lines) {
                    records.add(position, line, |layout, line| layout.line(line, *unit, received_at));
                }
                records.finish()
            }
            // Its buffers have a budget of their own, since the rows made from them take their place.
            Payload::ArrowIpc(body) => {
                let batches = ipc::read(body, &mut budget.clone()).map_err(unreadable)?;
                self.arrow(&batches, budget)
            }
            Payload::Arrow(batches) => self.arrow(batches, budget),
        }
    }

    fn arrow(&self, batches: &[RecordBatch], budget: &mut Budget) -> Result<Decoded, Whole> {
        let records = batches.iter().map(RecordBatch::num_rows).fold(0, usize::saturating_add);
        let (mut out, mut first, mut max_bad) = (Decoded::default(), 0, self.max_bad_records);
        for batch in batches {
            self.arrow_batch(batch, first, &mut max_bad, budget, &mut out)
                .map_err(|reason| Whole { records, reason })?;
            first += batch.num_rows();
        }
        Ok(out)
    }

    /// Adds the rows of `batch` that fit to `out`, and the others as rejected. `first` is the
    /// position of its first row in what the client sent, and `max_bad` how many bad rows may still
    /// be looked for in that.
    fn arrow_batch(
        &self,
        batch: &RecordBatch,
        first: usize,
        max_bad: &mut usize,
        budget: &mut Budget,
        out: &mut Decoded,
    ) -> Result<(), String> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        // Counted before anything is converted.
        budget.take(self.values(batch).max(batch.num_rows().saturating_mul(self.layout.row_width())))?;
        let mut reject = |rows: &RecordBatch, at: usize, reason: &str| {
            let text = text(std::slice::from_ref(rows), budget)?;
            out.rejected.push(Rejected::new(Some(at), rows.num_rows(), reason, text));
            Ok(())
        };
        // Without rows, what fails is the schema: every row would have the same reason.
        if let Err(reason) = self.columns(&batch.slice(0, 0)) {
            return reject(batch, first, &reason);
        }
        let (mut fitting, mut failed) = (vec![], vec![]);
        let mut halves = Halves::new(batch.num_rows(), *max_bad);
        while let Some(range) = halves.pop() {
            match self.columns(&batch.slice(range.start, range.len())) {
                Ok(rows) => fitting.push((range, rows)),
                Err(reason) if !halves.split(&range) => failed.push((range, reason)),
                Err(_) => {}
            }
        }
        *max_bad = halves.left();
        fitting.sort_unstable_by_key(|(range, _)| range.start);
        failed.sort_unstable_by_key(|(range, _)| range.start);
        for (range, reason) in failed {
            reject(&batch.slice(range.start, range.len()), first + range.start, &together(range.len(), reason))?;
        }
        out.records.extend(fitting.iter().flat_map(|(range, _)| first + range.start..first + range.end));
        out.rows.extend(joined(fitting.into_iter().map(|(_, rows)| rows).collect()));
        Ok(())
    }

    /// Bytes the values of `batch` take in the input's schema, each written out: those of the columns
    /// that are read, and the defaults of the others.
    fn values(&self, batch: &RecordBatch) -> usize {
        let default = |value: &Option<Value<'_>>| value.as_ref().map_or(0, Value::text_len);
        let defaults = self.layout.defaults.iter().map(|d| default(d).saturating_mul(batch.num_rows()));
        let mut columns: Vec<usize> = defaults.collect();
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if let Some(&c) = self.layout.fields.get(field.name()) {
                // A type whose size isn't known isn't converted.
                columns[c] = values_of(column).unwrap_or(0);
            }
        }
        columns.into_iter().fold(0, usize::saturating_add)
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

/// A JSON record is a row, whatever is in it: which of its fields are values can't be told.
fn json<'r>(layout: &Layout, record: &'r [u8]) -> Result<Option<Vec<Value<'r>>>, String> {
    layout.json(record).map(Some)
}

/// Builds rows of records that came as text.
struct Records<'d> {
    decoder: &'d Decoder,
    budget: &'d mut Budget,
    rows: Rows<'d>,
    out: Decoded,
    count: usize,
    /// Why the batch takes too much memory. The rest is only counted.
    over: Option<String>,
}

impl<'d> Records<'d> {
    fn new(decoder: &'d Decoder, budget: &'d mut Budget) -> Self {
        Self { decoder, budget, rows: Rows::new(&decoder.layout), out: Decoded::default(), count: 0, over: None }
    }

    fn add<'r>(
        &mut self,
        position: usize,
        record: &'r [u8],
        read: impl FnOnce(&Layout, &'r [u8]) -> Result<Option<Vec<Value<'r>>>, String>,
    ) {
        self.count += 1;
        if self.over.is_some() {
            return;
        }
        let layout = &self.decoder.layout;
        let mut bytes = layout.row_width();
        let Some(row) = read(layout, record).transpose() else {
            self.out.ignored += 1;
            return;
        };
        // Counted before the row is added, which may be a text for each of its columns.
        bytes += row.as_ref().map_or(0, |row| row.iter().map(Value::text_len).sum());
        self.over = self.budget.take(bytes).err();
        if self.over.is_some() {
            return;
        }
        match row.and_then(|row| self.rows.push(&row)) {
            Ok(()) => self.out.records.push(position),
            Err(reason) => {
                // A copy, or one bad record would keep the whole body in memory until its commit.
                let rejected = Rejected::new(Some(position), 1, &reason, Bytes::copy_from_slice(record));
                self.over = self.budget.take(rejected.size()).err();
                self.out.rejected.push(rejected);
            }
        }
    }

    fn finish(self) -> Result<Decoded, Whole> {
        let whole = |reason| Whole { records: self.count, reason };
        if let Some(reason) = self.over {
            return Err(whole(reason));
        }
        // Each record was checked, so an error would be a mistake of ours; the records are kept.
        let rows = self.rows.finish().map_err(|e| whole(format!("can't be stored: {e}")))?;
        Ok(Decoded { rows: vec![rows], ..self.out })
    }
}

/// The reason for `records` that weren't told apart.
pub(crate) fn together(records: usize, reason: String) -> String {
    if records == 1 { reason } else { format!("at least one of these {records} records: {reason}") }
}

/// The pieces of a batch as one again, rather than hundreds of small ones until the commit.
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
