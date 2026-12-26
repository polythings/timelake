//! Decoding: the bytes of messages to Arrow rows in the input's schema, and every record that can't
//! be read or doesn't fit as a [`Rejected`] with the reason.

mod ipc;
mod line_protocol;
mod nested;
mod number;
mod original;
mod points;
mod rows;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use timelake::align_batch;
use timelake::arrow::array::{ArrayRef, RecordBatch};
use timelake::arrow::compute::concat_batches;
use timelake::arrow::datatypes::{Field, SchemaRef};
use timelake::rounding;

use crate::config::{DecodeConfig, EpochUnit, LimitsConfig, UnknownFields};
use crate::error::{Error, Result};
use crate::halves::Halves;
use crate::memory::{Budget, values_of};
use crate::payload::{Message, Payload};
use nested::Nesting;
use original::text;
pub(crate) use original::{count, json_lines};
use points::{Points, Record, grouped};
use rows::{Layout, Rows, Value, readable, shorten};

/// The longest reason a record is rejected with, in characters: errors quote the values they are
/// about.
const REASON: usize = 500;

/// Where a record is in its batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Place {
    pub message: usize,
    /// Its position in the message, from 0 (its line, for newline-delimited JSON, unless a line can have
    /// several records).
    pub record: usize,
}

/// Records that didn't become rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Rejected {
    /// The message the first one is in.
    pub message: usize,
    /// The first one's position there. `None` if this is all there was.
    pub record: Option<usize>,
    /// How many there are: more than one if they have the same reason, such as an Arrow batch
    /// with a column the table doesn't have, or if they weren't told apart.
    pub records: usize,
    pub reason: String,
    /// The records as they arrived, or as JSON lines if they came as Arrow rows.
    pub payload: Bytes,
}

impl Rejected {
    /// Records from `first` on.
    pub(crate) fn new(first: Place, records: usize, reason: &str, payload: Bytes) -> Self {
        Self { record: Some(first.record), ..Self::whole(first.message, records, reason, payload) }
    }

    /// Everything in `message`, and in what came with it.
    pub(crate) fn whole(message: usize, records: usize, reason: &str, payload: Bytes) -> Self {
        Self { message, record: None, records, reason: shorten(reason, REASON).into_owned(), payload }
    }

    /// Bytes it takes in memory.
    pub(crate) fn size(&self) -> usize {
        /// What allocating the reason and the payload takes, and the payload's count of its users.
        const OVERHEAD: usize = 64;
        size_of::<Self>() + self.reason.capacity() + self.payload.len() + OVERHEAD
    }
}

/// Why messages are rejected as a whole.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Whole {
    pub records: usize,
    pub reason: String,
}

/// What came of messages.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    pub rows: Vec<RecordBatch>,
    /// Where each row's record is.
    pub records: Vec<Place>,
    /// Where the others are, for a row that was made of several records.
    pub joined: BTreeMap<usize, Vec<Place>>,
    pub rejected: Vec<Rejected>,
    /// Records left out because nothing in them has a column, as `unknown_fields: ignore` wants it.
    pub ignored: usize,
    /// How many values were rounded to the decimals of their column.
    pub rounded: u64,
}

impl Decoded {
    /// How many records there were.
    pub(crate) fn count(&self) -> usize {
        let joined: usize = self.joined.values().map(Vec::len).sum();
        let rejected: usize = self.rejected.iter().map(|r| r.records).sum();
        self.records.len() + joined + rejected + self.ignored
    }

    /// The places of the records that `rows` were made of.
    pub(crate) fn records_of(&self, rows: Range<usize>) -> Vec<Place> {
        let mut records = self.records[rows.clone()].to_vec();
        records.extend(self.joined.range(rows).flat_map(|(_, others)| others));
        records.sort_unstable();
        records
    }
}

/// Reads one input's records.
#[derive(Debug)]
pub(crate) struct Decoder {
    layout: Layout,
    nesting: Nesting,
    /// `decode.join_lines`.
    join_lines: bool,
    /// `limits.max_bad_records`.
    max_bad_records: usize,
}

impl Decoder {
    /// A decoder into `config.schema`, or else into `table`, the columns of the output table. Numbers for those that
    /// `rounds` names are rounded.
    pub(crate) fn new(
        input: &str,
        config: &DecodeConfig,
        table: SchemaRef,
        rounds: impl Fn(&str) -> bool,
        limits: &LimitsConfig,
    ) -> Result<Self> {
        let invalid = |key: &str, why: String| Error::config(format!("input {input:?}: decode.{key}: {why}"));
        let schema: SchemaRef = match &config.schema {
            Some(s) => timelake::parse_schema(s).map_err(|e| invalid("schema", e.to_string()))?,
            None => table,
        };
        let rounded = schema.fields().iter().map(|f| config.schema.is_none() && rounds(f.name())).collect();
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
        let (unknown_fields, time_unit) = (config.unknown_fields, config.time_unit);
        let layout = Layout { schema, fields: Arc::new(fields), unknown_fields, time_unit, defaults, rounded };
        // The values of `set` are the same in every record: find one that doesn't fit now.
        for c in 0..layout.defaults.len() {
            layout.constant(c, 1).map_err(|why| invalid("set", why))?;
        }
        let nesting = Nesting::new(input, config)?;
        Ok(Self { layout, nesting, join_lines: config.join_lines, max_bad_records: limits.max_bad_records })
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

    /// The records of each group of places, as one text ([`original::records_at`]).
    pub(crate) fn records_at(
        &self,
        messages: &[Message],
        groups: &[impl AsRef<[Place]>],
        budget: &mut Budget,
    ) -> Result<Vec<Bytes>, String> {
        original::records_at(messages, groups, budget, &self.nesting, &self.layout)
    }

    /// A field that an input gives its records, and that no column takes.
    pub(crate) fn unknown<'f>(&self, mut fields: impl Iterator<Item = &'f str>) -> Option<&'f str> {
        let layout = &self.layout;
        fields.find(|name| layout.unknown_fields == UnknownFields::Reject && !layout.fields.contains_key(*name))
    }

    /// The rows of `messages` and the records that make none, or why nothing comes of them: they take
    /// more than `budget`. `received_at` (µs) is the time of line protocol that brings none, unless its
    /// message has one.
    pub(crate) fn decode(&self, messages: &[Message], received_at: i64, budget: &mut Budget) -> Result<Decoded, Whole> {
        let (mut out, mut first, mut max_bad) = (Decoded::default(), 0, self.max_bad_records);
        for alike in messages.chunk_by(|a, b| a.payload.is_text() && b.payload.is_text()) {
            if alike[0].payload.is_text() {
                self.texts(first, alike, received_at, budget, &mut out)
            } else {
                self.arrow(first, &alike[0], &mut max_bad, budget, &mut out)
            }
            .map_err(|reason| Whole { records: count(messages), reason })?;
            first += alike.len();
        }
        Ok(out)
    }

    /// The layout for a message's records.
    fn layout(&self, message: &Message) -> Result<Cow<'_, Layout>, String> {
        if let Some(why) = &message.unusable {
            return Err(why.clone());
        }
        if message.fields.is_empty() {
            return Ok(Cow::Borrowed(&self.layout));
        }
        let fields = message.fields.iter().map(|(name, value)| (&name[..], Ok(Value::Text(value[..].into()))));
        self.layout.with(fields).map(Cow::Owned)
    }

    /// Adds the records of `messages` to `out`, all of them JSON or line protocol. `first` is the
    /// position of the first message. Errs if they take more than `budget`.
    fn texts(
        &self,
        first: usize,
        messages: &[Message],
        received_at: i64,
        budget: &mut Budget,
        out: &mut Decoded,
    ) -> Result<(), String> {
        let rows = Rows::new(&self.layout);
        let mut records =
            Records { rows, nesting: &self.nesting, join_lines: self.join_lines, budget, out, over: None };
        for (position, message) in (first..).zip(messages) {
            let before =
                (records.rows.len(), records.out.records.len(), records.out.rejected.len(), records.out.rounded);
            let time = message.inserted.unwrap_or(received_at);
            let read = self.layout(message).and_then(|layout| records.read(position, &message.payload, &layout, time));
            if let Err(reason) = read {
                // Some of its records may have been read. That is JSON, so none were joined or ignored.
                let (rows, fitting, rejected, rounded) = before;
                records.rows.leave_out(rows);
                records.out.records.truncate(fitting);
                records.out.rejected.truncate(rejected);
                records.out.rounded = rounded;
                records.out.rejected.push(Rejected::whole(position, 1, &reason, message.payload.whole(records.budget)));
            }
            if let Some(over) = records.over.take() {
                return Err(over);
            }
        }
        // Each record was checked, so an error would be a mistake of ours; the records are kept.
        let rows = records.rows.finish().map_err(|e| format!("can't be stored: {e}"))?;
        out.rows.push(rows);
        Ok(())
    }

    /// Adds the rows of `message`, which has Arrow batches, to `out`. Errs if they take more than
    /// `budget`. Looks for `max_bad` bad rows, and leaves how many it didn't find.
    fn arrow(
        &self,
        position: usize,
        message: &Message,
        max_bad: &mut usize,
        budget: &mut Budget,
        out: &mut Decoded,
    ) -> Result<(), String> {
        let read = self.layout(message).and_then(|layout| {
            let batches = match &message.payload {
                // Its buffers have a budget of their own, since the rows made from them take their place.
                Payload::ArrowIpc(body) => Cow::Owned(ipc::read(body, &mut budget.clone())?),
                Payload::Arrow(batches) => Cow::Borrowed(&batches[..]),
                _ => Cow::Borrowed(&[][..]),
            };
            Ok((layout, batches))
        });
        let (layout, batches) = match read {
            Ok(read) => read,
            Err(reason) => {
                out.rejected.push(Rejected::whole(position, 1, &reason, message.payload.whole(budget)));
                return Ok(());
            }
        };
        let mut first = Place { message: position, record: 0 };
        for batch in &*batches {
            arrow_batch(&layout, batch, first, max_bad, budget, out)?;
            first.record += batch.num_rows();
        }
        Ok(())
    }
}

/// Adds the rows of `batch` that fit to `out`, and the others as rejected. `first` is the place of
/// its first row in what the client sent, and `max_bad` how many bad rows may still be looked for
/// in that.
fn arrow_batch(
    layout: &Layout,
    batch: &RecordBatch,
    first: Place,
    max_bad: &mut usize,
    budget: &mut Budget,
    out: &mut Decoded,
) -> Result<(), String> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    // Counted before anything is converted.
    budget.take(layout.values(batch).max(batch.num_rows().saturating_mul(layout.row_width())))?;
    let place = |row| Place { record: first.record + row, ..first };
    let mut reject = |rows: &RecordBatch, at: Place, reason: &str| {
        let text = text(std::slice::from_ref(rows), budget)?;
        out.rejected.push(Rejected::new(at, rows.num_rows(), reason, text));
        Ok(())
    };
    // Without rows, what fails is the schema: every row would have the same reason.
    if let Err(reason) = layout.columns(&batch.slice(0, 0)) {
        return reject(batch, first, &reason);
    }
    let (mut fitting, mut failed) = (vec![], vec![]);
    let mut halves = Halves::new(batch.num_rows(), *max_bad);
    while let Some(range) = halves.pop() {
        match layout.columns(&batch.slice(range.start, range.len())) {
            Ok(rows) => fitting.push((range, rows)),
            Err(reason) if !halves.split(&range) => failed.push((range, reason)),
            Err(_) => {}
        }
    }
    *max_bad = halves.left();
    fitting.sort_unstable_by_key(|(range, _)| range.start);
    failed.sort_unstable_by_key(|(range, _)| range.start);
    for (range, reason) in failed {
        reject(&batch.slice(range.start, range.len()), place(range.start), &together(range.len(), reason))?;
    }
    out.rounded += fitting.iter().map(|(_, (_, rounded))| rounded).sum::<u64>();
    out.records.extend(fitting.iter().flat_map(|(range, _)| range.clone().map(place)));
    out.rows.extend(joined(fitting.into_iter().map(|(_, (rows, _))| rows).collect()));
    Ok(())
}

impl Layout {
    /// Bytes the values of `batch` take in the input's schema, each written out: those of the columns
    /// that are read, and the defaults of the others.
    fn values(&self, batch: &RecordBatch) -> usize {
        let default = |value: &Option<Value<'_>>| value.as_ref().map_or(0, Value::text_len);
        let defaults = self.defaults.iter().map(|d| default(d).saturating_mul(batch.num_rows()));
        let mut columns: Vec<usize> = defaults.collect();
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if let Some(&c) = self.fields.get(field.name()) {
                // A type whose size isn't known isn't converted.
                columns[c] = values_of(column).unwrap_or(0);
            }
        }
        columns.into_iter().fold(0, usize::saturating_add)
    }

    /// `batch` with its columns renamed, defaults added and types converted to the input's schema. Also
    /// how many values were rounded.
    fn columns(&self, batch: &RecordBatch) -> Result<(RecordBatch, u64), String> {
        let input = batch.schema();
        let (mut columns, mut rounded) = (vec![None; self.schema.fields().len()], 0);
        for (i, field) in input.fields().iter().enumerate() {
            match self.fields.get(field.name()) {
                Some(&c) if columns[c].is_some() => {
                    return Err(format!("column {:?} is given twice", self.schema.field(c).name()));
                }
                Some(&c) => columns[c] = Some(batch.column(i).clone()),
                None if self.unknown_fields == UnknownFields::Ignore => {}
                None => return Err(format!("column {:?} is not in the table schema", field.name())),
            }
        }
        for (c, column) in columns.iter_mut().enumerate() {
            match column {
                Some(given) if self.rounded[c] => {
                    let field = self.schema.field(c);
                    let (rounded_column, changed) = rounded_to(given, field)?;
                    (*given, rounded) = (rounded_column, rounded + changed);
                }
                Some(_) => {}
                None => {
                    if let Some((constant, changed)) = self.constant(c, batch.num_rows())? {
                        (*column, rounded) = (Some(constant), rounded + changed);
                    }
                }
            }
        }
        let named = self.schema.fields().iter().zip(columns);
        let named: Vec<_> = named.filter_map(|(f, c)| c.map(|c| (f.name().clone(), c, true))).collect();
        if named.is_empty() {
            return Err("none of its columns are the table's".into());
        }
        let renamed = RecordBatch::try_from_iter_with_nullable(named).map_err(|e| e.to_string())?;
        let rows = align_batch(&renamed, &self.schema).map_err(|e| e.to_string())?;
        Ok((rows, rounded))
    }
}

/// The numbers of `given` as decimals of `field`, and how many of them were rounded.
fn rounded_to(given: &ArrayRef, field: &Field) -> Result<(ArrayRef, u64), String> {
    let rounded = rounding::round(given, field.data_type()).map_err(|e| e.to_string())?;
    let rounded = rounded.map_err(|_| {
        format!("column {:?}: a value can't be rounded to {}, the table's type", field.name(), field.data_type())
    })?;
    Ok(rounded.map_or_else(|| (given.clone(), 0), |rounded| (rounded.column, rounded.changed)))
}

/// Builds rows of records that came as text.
struct Records<'l, 'b> {
    rows: Rows<'l>,
    nesting: &'l Nesting,
    join_lines: bool,
    budget: &'b mut Budget,
    out: &'b mut Decoded,
    /// Why the records take too much memory. No more are read then.
    over: Option<String>,
}

impl Records<'_, '_> {
    /// Reads the message at `position`. Errs if its records can't be told apart, maybe after some of
    /// them.
    fn read(&mut self, position: usize, payload: &Payload, layout: &Layout, received_at: i64) -> Result<(), String> {
        // A JSON record is a row, whatever is in it: which of its fields are values can't be told.
        let place = |record| std::iter::once(Place { message: position, record });
        match payload {
            Payload::Json(_) | Payload::Ndjson(_) => {
                let room = self.budget.anew();
                return self.nesting.records(payload, layout, &room, |n, found| {
                    let row = || found.layout().and_then(|layout| layout.json(found.text).map(Some));
                    self.add(place(n), row, || found.alone());
                });
            }
            Payload::LineProtocol { lines, unit } => self.points(position, lines, *unit, layout, received_at),
            Payload::Raw(message) => self.add(place(0), || layout.raw(message).map(Some), || message.to_vec()),
            Payload::ArrowIpc(_) | Payload::Arrow(_) => {}
        }
        Ok(())
    }

    /// Adds a row for each point of line protocol, which can have several lines. Lines of other messages
    /// are other points: which messages come together is a matter of time.
    fn points(&mut self, message: usize, body: &[u8], unit: EpochUnit, layout: &Layout, now: i64) {
        /// What a line takes until its point is a row, with its place in the list of points.
        const LINE: usize = size_of::<Record<'_>>() + size_of::<&[Record<'_>]>();
        let points = Points::new(layout, unit, now);
        // The list has a budget of its own, since the rows take its place.
        let (mut lines, mut left) = (vec![], self.budget.clone());
        for (position, text) in line_protocol::lines(body) {
            if let Err(over) = left.take(LINE) {
                self.over = Some(over);
                return;
            }
            let point = if self.join_lines { points.of(text) } else { None };
            lines.push(Record { position, text, point });
        }
        for point in grouped(&mut lines) {
            let places = point.iter().map(|line| Place { message, record: line.position });
            let sent = || point.iter().map(|line| line.text).collect::<Vec<_>>().join(&b'\n');
            self.add(places, || layout.point(point, unit, now), sent);
        }
    }

    /// Adds the row that `read` makes of the records at `places`: of one, or of the lines of a point. They
    /// are stored or rejected together, since those that are sent again later would replace the row of the
    /// others. `sent` is what they were in the message.
    fn add<'r>(
        &mut self,
        mut places: impl ExactSizeIterator<Item = Place>,
        read: impl FnOnce() -> Result<Option<Vec<Value<'r>>>, String>,
        sent: impl FnOnce() -> Vec<u8>,
    ) {
        let records = places.len();
        let Some(first) = places.next() else { return };
        if self.over.is_some() {
            return;
        }
        let Some(row) = read().transpose() else {
            self.out.ignored += records;
            return;
        };
        // Counted before the row is added, which may be a text for each of its columns.
        let text: usize = row.as_ref().map_or(0, |row| row.iter().map(Value::text_len).sum());
        self.over = self.budget.take(self.rows.width() + text).err();
        if self.over.is_some() {
            return;
        }
        match row.and_then(|row| self.rows.push(&row)) {
            Ok(rounded) => {
                self.out.rounded += rounded;
                if records > 1 {
                    self.out.joined.insert(self.out.records.len(), places.collect());
                }
                self.out.records.push(first);
            }
            Err(reason) => {
                // A copy, or one bad record would keep the whole body in memory until its commit.
                let rejected = Rejected::new(first, records, &reason, sent().into());
                self.over = self.budget.take(rejected.size()).err();
                self.out.rejected.push(rejected);
            }
        }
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
