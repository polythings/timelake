//! Arrow columns built from records, one record at a time. A record that doesn't fit is left out
//! with the reason, and the others are unaffected.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use serde::Deserialize;
use serde::de::{Deserializer as _, MapAccess, Visitor};
use serde_json::value::RawValue;
use timelake::arrow::array::{
    Array, ArrayBuilder, ArrayRef, BooleanArray, BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder,
    Float32Builder, Float64Builder, Int32Builder, Int64Builder, LargeBinaryBuilder, RecordBatch, StringBuilder,
    new_null_array,
};
use timelake::arrow::compute::kernels::cast_utils::{Parser, string_to_datetime};
use timelake::arrow::compute::{cast, filter};
use timelake::arrow::datatypes::{
    DataType, Date32Type, FieldRef, Schema, SchemaRef, Time64MicrosecondType, TimeUnit, validate_decimal_precision,
};
use timelake::arrow::error::ArrowError;

use super::Place;
use super::line_protocol::{self, Part};
use super::number::scaled;
use super::points::Record;
use crate::config::{EpochUnit, UnknownFields};
use crate::memory::row_width;

/// The field that line protocol's measurement is.
const MEASUREMENT: &str = "measurement";
/// The field that a message is which nobody has looked at.
const PAYLOAD: &str = "payload";

/// Longest piece of a value quoted in a reason; the dead letter has the whole record.
const QUOTED: usize = 80;

/// One field's value in a record, before it is known what the column needs.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value<'a> {
    Null,
    Bool(bool),
    /// A number, as written.
    Number(Cow<'a, str>),
    Text(Cow<'a, str>),
    /// A time as a number since the epoch, whose unit is known.
    Time(Cow<'a, str>, EpochUnit),
    /// A JSON object or array, as written.
    Nested(Cow<'a, str>),
    /// The bytes of a whole message, which nobody has looked at.
    Bytes(Cow<'a, [u8]>),
}

impl<'a> Value<'a> {
    /// The value of a field. This runs for each field of each record: as a call it made reading 8% slower.
    #[inline]
    pub(super) fn read(raw: &'a RawValue) -> Result<Self, String> {
        let text = raw.get();
        Ok(match text.as_bytes().first() {
            // Whoever found the value has checked it, so without an escape its text is what the quotes are around.
            Some(b'"') if !text.contains('\\') => Self::Text(text[1..text.len() - 1].into()),
            Some(b'"') => {
                let Text(s) = serde_json::from_str(text).map_err(|e| format!("not JSON text: {e}"))?;
                Self::Text(s)
            }
            Some(b't') => Self::Bool(true),
            Some(b'f') => Self::Bool(false),
            Some(b'n') => Self::Null,
            Some(b'{' | b'[') => Self::Nested(text.into()),
            _ => Self::Number(text.into()),
        })
    }

    /// Bytes of text, which a column of text keeps.
    pub(crate) fn text_len(&self) -> usize {
        match self {
            Self::Number(s) | Self::Text(s) | Self::Time(s, _) | Self::Nested(s) => s.len(),
            Self::Bytes(b) => b.len(),
            Self::Null | Self::Bool(_) => 0,
        }
    }

    /// The same value, without a copy of its text.
    fn borrowed(&self) -> Value<'_> {
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Number(s) => Value::Number(Cow::Borrowed(s)),
            Self::Text(s) => Value::Text(Cow::Borrowed(s)),
            Self::Time(s, unit) => Value::Time(Cow::Borrowed(s), *unit),
            Self::Nested(s) => Value::Nested(Cow::Borrowed(s)),
            Self::Bytes(b) => Value::Bytes(Cow::Borrowed(b)),
        }
    }

    /// The same value, with a text of its own.
    fn owned(self) -> Value<'static> {
        let own = |s: Cow<'_, str>| Cow::Owned(s.into_owned());
        match self {
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Bool(b),
            Self::Number(s) => Value::Number(own(s)),
            Self::Text(s) => Value::Text(own(s)),
            Self::Time(s, unit) => Value::Time(own(s), unit),
            Self::Nested(s) => Value::Nested(own(s)),
            Self::Bytes(b) => Value::Bytes(Cow::Owned(b.into_owned())),
        }
    }
}

impl fmt::Display for Value<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = match self {
            Self::Null => "null",
            Self::Bool(b) => return write!(f, "{b}"),
            Self::Number(s) | Self::Time(s, _) | Self::Nested(s) => s,
            Self::Text(s) => return write!(f, "{:?}", quoted(s)),
            Self::Bytes(b) => return write!(f, "a message of {} bytes", b.len()),
        };
        f.write_str(&quoted(text))
    }
}

/// The first `most` characters of `s`.
pub(super) fn shorten(s: &str, most: usize) -> Cow<'_, str> {
    match s.char_indices().nth(most) {
        Some((end, _)) => format!("{}…", &s[..end]).into(),
        None => s.into(),
    }
}

/// What a reason quotes of `text`.
pub(super) fn quoted(text: &str) -> Cow<'_, str> {
    shorten(text, QUOTED)
}

/// The fields of a record, each put in its column's place as it is read. What is wrong with one is
/// kept until the end: a record that can't be read at all says that instead.
struct Fields<'l, 'a> {
    layout: &'l Layout,
    row: Vec<Option<Value<'a>>>,
    wrong: Option<String>,
}

impl<'l, 'a> Fields<'l, 'a> {
    fn new(layout: &'l Layout) -> Self {
        let columns = layout.schema.fields().len();
        Self { layout, row: std::iter::repeat_with(|| None).take(columns).collect(), wrong: None }
    }

    fn set(&mut self, name: &str, value: impl FnOnce() -> Result<Value<'a>, String>) {
        if self.wrong.is_none() {
            self.wrong = self.try_set(name, value).err();
        }
    }

    fn try_set(&mut self, name: &str, value: impl FnOnce() -> Result<Value<'a>, String>) -> Result<(), String> {
        match self.layout.fields.get(name) {
            Some(&c) if self.row[c].is_some() => {
                Err(format!("column {:?} has two values in the record", self.layout.schema.field(c).name()))
            }
            Some(&c) => {
                self.row[c] = Some(value()?);
                Ok(())
            }
            None if self.layout.unknown_fields == UnknownFields::Ignore => Ok(()),
            None => Err(format!("field {:?} has no column", quoted(name))),
        }
    }

    /// The value of each column that was given one.
    fn given(self) -> Result<Vec<Option<Value<'a>>>, String> {
        self.wrong.map_or(Ok(self.row), Err)
    }

    /// The value of each column, with those of `defaults` where the record has none.
    fn finish(self) -> Result<Vec<Value<'a>>, String>
    where
        'l: 'a,
    {
        let layout = self.layout;
        let row = self.given()?.into_iter().zip(&layout.defaults);
        let default = |default: &'l Option<Value<'static>>| default.as_ref().map_or(Value::Null, Value::borrowed);
        Ok(row.map(|(value, other)| value.unwrap_or_else(|| default(other))).collect())
    }
}

impl<'de> Visitor<'de> for &mut Fields<'_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some((Text(name), value)) = map.next_entry::<Text<'de>, &'de RawValue>()? {
            self.set(&name, || Value::read(value));
        }
        Ok(())
    }
}

/// JSON text, borrowed unless it has escapes.
#[derive(Deserialize)]
pub(super) struct Text<'a>(#[serde(borrow)] pub(super) Cow<'a, str>);

/// The columns records are read into, and the rules for reading them.
#[derive(Clone, Debug)]
pub(crate) struct Layout {
    pub schema: SchemaRef,
    /// Record field name → column. A column has its own name, and those renamed to it.
    pub fields: Arc<HashMap<String, usize>>,
    pub unknown_fields: UnknownFields,
    pub time_unit: Option<EpochUnit>,
    /// Values of columns a record doesn't have.
    pub defaults: Vec<Option<Value<'static>>>,
    /// Whether numbers with more decimals than a column has are rounded, for each column.
    pub rounded: Vec<bool>,
}

impl Layout {
    /// The layout for records that all have `fields`, unless they bring their own.
    pub(super) fn with<'f>(
        &self,
        fields: impl Iterator<Item = (&'f str, Result<Value<'f>, String>)>,
    ) -> Result<Self, String> {
        let mut given = Fields::new(self);
        fields.for_each(|(name, value)| given.set(name, || value));
        let row = given.given()?;
        let defaults = row.into_iter().zip(&self.defaults);
        let defaults = defaults.map(|(value, default)| value.map(Value::owned).or_else(|| default.clone())).collect();
        Ok(Self { defaults, ..self.clone() })
    }

    /// Bytes a row takes without the text of its values: the row, whether it fits, and the position
    /// of its record.
    pub(crate) fn row_width(&self) -> usize {
        row_width(self.schema.fields()) + size_of::<bool>() + size_of::<Place>()
    }

    /// The values of a JSON object for each column, with those of `defaults` where it has none.
    pub(crate) fn json<'a>(&'a self, record: &'a [u8]) -> Result<Vec<Value<'a>>, String> {
        let text = std::str::from_utf8(record).map_err(|_| "not UTF-8 text")?;
        let mut fields = Fields::new(self);
        let mut json = serde_json::Deserializer::from_str(text);
        json.deserialize_map(&mut fields).and_then(|()| json.end()).map_err(|e| format!("not a JSON object: {e}"))?;
        fields.finish()
    }

    /// The same for a message that is a record as it is.
    pub(super) fn raw<'a>(&'a self, message: &'a [u8]) -> Result<Vec<Value<'a>>, String> {
        let mut fields = Fields::new(self);
        fields.set(PAYLOAD, || Ok(Value::Bytes(message.into())));
        fields.finish()
    }

    /// The same for a point of line protocol, which has the fields of all its `lines`. `now` (µs) is the
    /// time of a line without one. `None` if no field has a column: a row of the tags and time alone
    /// would replace the row that has the values, in a table that keeps one row for each series key and
    /// time.
    pub(super) fn point<'a>(
        &'a self,
        lines: &[Record<'a>],
        unit: EpochUnit,
        now: i64,
    ) -> Result<Option<Vec<Value<'a>>>, String> {
        let (mut fields, mut stored) = (Fields::new(self), false);
        // The last line that has each field, if there are several lines.
        let mut last = HashMap::new();
        for (n, line) in lines.iter().enumerate() {
            let measurement = line_protocol::fields(line.text, unit, now, |part, name, value| {
                if part != Part::Field && n > 0 {
                    // The same as in the first line.
                    return;
                }
                if part == Part::Field
                    && let Some(&c) = self.fields.get(name.as_ref())
                {
                    stored = true;
                    if lines.len() > 1 && last.insert(name.clone(), n).is_some_and(|earlier| earlier < n) {
                        fields.row[c] = None;
                    }
                }
                fields.set(&name, || Ok(value));
            })?;
            if n > 0 {
                continue;
            }
            // Two measurements can have the same tags, time, and field names, so leaving it out is up to
            // `unknown_fields` too.
            if self.unknown_fields == UnknownFields::Reject && !self.fields.contains_key(MEASUREMENT) {
                fields.wrong.get_or_insert_with(|| {
                    let name = quoted(&measurement);
                    format!("the measurement {name:?} has no column: the table has none named {MEASUREMENT:?}")
                });
            }
            fields.set(MEASUREMENT, || Ok(Value::Text(measurement)));
        }
        let row = fields.finish()?;
        Ok(stored.then_some(row))
    }

    /// Column `c`'s default in each of `rows` rows, if it has one, and how many of them were rounded.
    pub(crate) fn constant(&self, c: usize, rows: usize) -> Result<Option<(ArrayRef, u64)>, String> {
        let Some(value) = &self.defaults[c] else { return Ok(None) };
        let field = self.schema.field(c).clone().with_nullable(true);
        let alone = Self { schema: Arc::new(Schema::new(vec![field])), rounded: vec![self.rounded[c]], ..self.clone() };
        let (mut built, mut rounded) = (Rows::new(&alone), 0);
        for _ in 0..rows {
            rounded += built.push(std::slice::from_ref(value))?;
        }
        Ok(Some((built.finish().map_err(|e| e.to_string())?.column(0).clone(), rounded)))
    }
}

/// Builds rows from the values of records.
pub(crate) struct Rows<'l> {
    layout: &'l Layout,
    columns: Vec<Column>,
    /// Which rows built so far fit: a record is found not to fit halfway through its columns.
    fits: Vec<bool>,
    /// [`Layout::row_width`], which goes through all columns.
    width: usize,
}

impl<'l> Rows<'l> {
    pub(crate) fn new(layout: &'l Layout) -> Self {
        let columns = layout.schema.fields().iter().zip(&layout.rounded);
        let columns = columns.map(|(f, rounds)| Column::new(f.data_type(), *rounds)).collect();
        Self { layout, columns, fits: vec![], width: layout.row_width() }
    }

    /// Adds one record with a value for each column, or says why it doesn't fit. How many of its values were rounded.
    pub(crate) fn push(&mut self, row: &[Value<'_>]) -> Result<u64, String> {
        let mut columns = self.columns.iter_mut().zip(self.layout.schema.fields()).zip(row);
        let result = columns.try_fold(0, |rounded, ((column, field), value)| {
            Ok(rounded + u64::from(column.push(field, value, self.layout.time_unit)?))
        });
        self.fits.push(result.is_ok());
        // Columns without a value for this record, because it is null or an earlier one failed.
        let rows = self.fits.len();
        for column in &mut self.columns {
            column.values.pad(rows);
        }
        result
    }

    /// Bytes each row takes without the text of its values.
    pub(crate) fn width(&self) -> usize {
        self.width
    }

    /// How many records were added, whether they fit or not.
    pub(crate) fn len(&self) -> usize {
        self.fits.len()
    }

    /// Leaves out the records from `first` on.
    pub(crate) fn leave_out(&mut self, first: usize) {
        self.fits[first..].fill(false);
    }

    /// The rows that fit, as one batch.
    pub(crate) fn finish(self) -> Result<RecordBatch, ArrowError> {
        let fits = BooleanArray::from(self.fits);
        let columns = self.columns.into_iter().map(|c| {
            let column = c.finish()?;
            let mut column = if fits.true_count() == fits.len() { column } else { filter(&column, &fits)? };
            // A builder starts with room for 1,024 values, which would be held until the commit.
            column.shrink_to_fit();
            Ok(column)
        });
        RecordBatch::try_new(self.layout.schema.clone(), columns.collect::<Result<_, ArrowError>>()?)
    }
}

/// Whether records can carry a column of this type.
pub(crate) fn readable(data_type: &DataType) -> bool {
    !matches!(Values::new(data_type), Values::Unreadable(_))
}

struct Column {
    data_type: DataType,
    /// Whether a number with more decimals than the column has is rounded.
    rounds: bool,
    values: Values,
}

impl Column {
    fn new(data_type: &DataType, rounds: bool) -> Self {
        Self { data_type: data_type.clone(), rounds, values: Values::new(data_type) }
    }

    /// Adds `value`, and says whether it was rounded.
    fn push(&mut self, field: &FieldRef, value: &Value<'_>, unit: Option<EpochUnit>) -> Result<bool, String> {
        let name = field.name();
        if *value == Value::Null {
            // The padding of a finished record is the null.
            return if field.is_nullable() { Ok(false) } else { Err(format!("column {name:?} has no value")) };
        }
        let pushed = match &mut self.values {
            Values::Decimal(b) if self.rounds => rounded_decimal(value, &self.data_type).map(|(number, is_exact)| {
                b.append_value(number);
                !is_exact
            }),
            values => values.push(&self.data_type, value, unit).map(|()| false),
        };
        pushed.map_err(|why| format!("column {name:?}: {value} {why}"))
    }

    fn finish(self) -> Result<ArrayRef, ArrowError> {
        cast(&self.values.finish(), &self.data_type)
    }
}

/// A column's values so far. Dates and times are kept as the integers Arrow stores.
enum Values {
    Bool(BooleanBuilder),
    Int(Int32Builder),
    Long(Int64Builder),
    Float(Float32Builder),
    Double(Float64Builder),
    Decimal(Decimal128Builder),
    Text(StringBuilder),
    Binary(LargeBinaryBuilder),
    Uuid(FixedSizeBinaryBuilder),
    /// A column records can't carry: only nulls.
    Unreadable(BooleanBuilder),
}

impl Values {
    fn new(data_type: &DataType) -> Self {
        match data_type {
            DataType::Boolean => Self::Bool(BooleanBuilder::new()),
            DataType::Int32 | DataType::Date32 => Self::Int(Int32Builder::new()),
            DataType::Int64
            | DataType::Time64(TimeUnit::Microsecond)
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _) => Self::Long(Int64Builder::new()),
            DataType::Float32 => Self::Float(Float32Builder::new()),
            DataType::Float64 => Self::Double(Float64Builder::new()),
            DataType::Decimal128(..) => Self::Decimal(Decimal128Builder::new().with_data_type(data_type.clone())),
            DataType::Utf8 => Self::Text(StringBuilder::new()),
            DataType::LargeBinary | DataType::Binary => Self::Binary(LargeBinaryBuilder::new()),
            DataType::FixedSizeBinary(16) => Self::Uuid(FixedSizeBinaryBuilder::new(16)),
            _ => Self::Unreadable(BooleanBuilder::new()),
        }
    }

    fn push(&mut self, data_type: &DataType, value: &Value<'_>, unit: Option<EpochUnit>) -> Result<(), String> {
        if matches!(value, Value::Time(..)) && !matches!(data_type, DataType::Timestamp(..)) {
            // As a number it would lose its unit, which can be another one in the next request.
            return Err("is a time, and the column isn't a timestamp".into());
        }
        let text;
        let value = match value {
            Value::Bytes(bytes) if !matches!(data_type, DataType::LargeBinary | DataType::Binary) => {
                text = Value::Text(std::str::from_utf8(bytes).map_err(|_| "isn't UTF-8 text")?.into());
                &text
            }
            value => value,
        };
        match self {
            Self::Bool(b) => b.append_value(boolean(value)?),
            Self::Int(b) if *data_type == DataType::Date32 => b.append_value(date(value)?),
            Self::Int(b) => b.append_value(integer(value)?),
            Self::Long(b) => b.append_value(match data_type {
                DataType::Int64 => integer(value)?,
                DataType::Timestamp(TimeUnit::Nanosecond, _) => timestamp(value, 9, unit)?,
                DataType::Timestamp(..) => timestamp(value, 6, unit)?,
                _ => time_of_day(value)?,
            }),
            Self::Float(b) => b.append_value(float(value)?),
            Self::Double(b) => b.append_value(float(value)?),
            Self::Decimal(b) => b.append_value(decimal(value, data_type)?),
            Self::Text(b) => b.append_value(match value {
                Value::Text(s) | Value::Number(s) => s.as_ref(),
                Value::Bool(v) => {
                    if *v {
                        "true"
                    } else {
                        "false"
                    }
                }
                Value::Nested(s) => s,
                Value::Null | Value::Time(..) | Value::Bytes(_) => return Err("has no text".into()),
            }),
            Self::Binary(b) => b.append_value(binary(value)?),
            Self::Uuid(b) => b.append_value(uuid(value)?).map_err(|e| format!("can't be stored: {e}"))?,
            Self::Unreadable(_) => return Err(format!("can't be read into a column of type {data_type}")),
        }
        Ok(())
    }

    /// Adds nulls up to `rows` values.
    fn pad(&mut self, rows: usize) {
        macro_rules! pad {
            ($($variant:ident),+) => {
                match self {
                    $(Self::$variant(b) => while b.len() < rows { b.append_null() },)+
                }
            };
        }
        pad!(Bool, Int, Long, Float, Double, Decimal, Text, Binary, Uuid, Unreadable);
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::Int(mut b) => Arc::new(b.finish()),
            Self::Long(mut b) => Arc::new(b.finish()),
            Self::Float(mut b) => Arc::new(b.finish()),
            Self::Double(mut b) => Arc::new(b.finish()),
            Self::Decimal(mut b) => Arc::new(b.finish()),
            Self::Text(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Uuid(mut b) => Arc::new(b.finish()),
            Self::Unreadable(b) => new_null_array(&DataType::Null, b.len()),
        }
    }
}

fn boolean(value: &Value<'_>) -> Result<bool, String> {
    match value {
        Value::Bool(b) => Ok(*b),
        Value::Text(s) if s == "true" => Ok(true),
        Value::Text(s) if s == "false" => Ok(false),
        _ => Err("isn't true or false".into()),
    }
}

/// The text of a number, or of text that holds one.
fn number<'v>(value: &'v Value<'_>) -> Result<&'v str, String> {
    match value {
        Value::Number(s) | Value::Text(s) => Ok(s),
        _ => Err("isn't a number".into()),
    }
}

fn integer<T: TryFrom<i128>>(value: &Value<'_>) -> Result<T, String> {
    let n = scaled(number(value)?, 0).ok_or("isn't a number, or has too many digits")?;
    if !n.exact {
        return Err("isn't a whole number".into());
    }
    T::try_from(n.value).map_err(|_| "is out of range for the column".into())
}

/// The nearest value to a fraction. A number written as a whole one is a count or an id, and is
/// held exactly or not at all.
fn float<T: std::str::FromStr + Copy + Into<f64>>(value: &Value<'_>) -> Result<T, String> {
    let text = number(value)?;
    let n: T = text.parse().map_err(|_| "isn't a number")?;
    let held: f64 = n.into();
    // JSON can't write an infinity, so this is a number too large for the type.
    if matches!(value, Value::Number(_)) && held.is_infinite() {
        return Err("is out of range for the column".into());
    }
    let digits = text.trim_start_matches(['-', '+']).trim_start_matches('0');
    // Seven digits fit in either type.
    let long = digits.len() > 7 && digits.bytes().all(|b| b.is_ascii_digit());
    if long && format!("{:.0}", held.abs()) != digits {
        return Err("can't be held exactly by the column's type".into());
    }
    Ok(n)
}

fn decimal(value: &Value<'_>, data_type: &DataType) -> Result<i128, String> {
    let DataType::Decimal128(precision, scale) = data_type else { return Err("isn't a decimal column's".into()) };
    let n = scaled(number(value)?, i32::from(*scale)).ok_or("isn't a number, or has too many digits")?;
    if !n.exact {
        return Err(format!("has more than {scale} digits after the point"));
    }
    validate_decimal_precision(n.value, *precision, *scale).map_err(|_| format!("has more than {precision} digits"))?;
    Ok(n.value)
}

/// The nearest decimal of the column, and whether it's the number itself.
fn rounded_decimal(value: &Value<'_>, data_type: &DataType) -> Result<(i128, bool), String> {
    let DataType::Decimal128(precision, scale) = data_type else { return Err("isn't a decimal column's".into()) };
    let rounded = timelake::text::rounded(number(value)?, i64::from(*scale));
    let (number, is_exact) = rounded.ok_or("isn't a number, or has too many digits")?;
    validate_decimal_precision(number, *precision, *scale).map_err(|_| format!("has more than {precision} digits"))?;
    Ok((number, is_exact))
}

fn text<'v>(value: &'v Value<'_>, what: &str) -> Result<&'v str, String> {
    match value {
        Value::Text(s) => Ok(s),
        _ => Err(format!("isn't {what}")),
    }
}

fn date(value: &Value<'_>) -> Result<i32, String> {
    const DATE: &str = "a date such as \"2026-01-31\"";
    // The parser takes a time too, and cuts it off after moving it to UTC.
    let date = Some(text(value, DATE)?).filter(|s| s.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'-' | b'+')));
    date.and_then(Date32Type::parse).ok_or_else(|| format!("isn't {DATE}"))
}

fn time_of_day(value: &Value<'_>) -> Result<i64, String> {
    const TIME: &str = "a time such as \"13:45:00\"";
    // The parser takes a number too, as microseconds since midnight.
    let time = Some(text(value, TIME)?).filter(|s| s.contains(':'));
    time.and_then(Time64MicrosecondType::parse).ok_or_else(|| format!("isn't {TIME}"))
}

/// A time in units of `10^-digits` seconds: RFC 3339 text (UTC unless it says otherwise), or a
/// number in `unit`. Digits finer than the column's are cut off.
fn timestamp(value: &Value<'_>, digits: i32, unit: Option<EpochUnit>) -> Result<i64, String> {
    let out_of_range = || "is out of range for the column".to_string();
    match value {
        Value::Text(s) => {
            let t = string_to_datetime(&Utc, s).map_err(|_| "isn't a time such as \"2026-01-31T13:45:00Z\"")?;
            if digits == 9 { t.timestamp_nanos_opt().ok_or_else(out_of_range) } else { Ok(t.timestamp_micros()) }
        }
        Value::Number(s) | Value::Time(s, _) => {
            let unit = if let Value::Time(_, own) = value { Some(*own) } else { unit };
            let unit = unit.ok_or("is a number, and decode.time_unit doesn't say in which unit")?;
            let n = scaled(s, digits - unit.digits()).ok_or("isn't a number, or has too many digits")?;
            i64::try_from(n.value).map_err(|_| out_of_range())
        }
        _ => Err("isn't a time".into()),
    }
}

fn binary<'v>(value: &'v Value<'_>) -> Result<Cow<'v, [u8]>, String> {
    match value {
        Value::Bytes(bytes) => Ok(Cow::Borrowed(bytes)),
        value => Ok(BASE64.decode(text(value, "base64 text")?).map_err(|e| format!("isn't base64: {e}"))?.into()),
    }
}

fn uuid(value: &Value<'_>) -> Result<[u8; 16], String> {
    uuid::Uuid::parse_str(text(value, "a UUID")?).map(uuid::Uuid::into_bytes).map_err(|_| "isn't a UUID".into())
}
