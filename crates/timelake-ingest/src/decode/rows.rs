//! Arrow columns built from records, one record at a time. A record that doesn't fit is left out
//! with the reason, and the others are unaffected.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use timelake::arrow::array::{
    ArrayBuilder, ArrayRef, BooleanArray, BooleanBuilder, Decimal128Builder, FixedSizeBinaryBuilder, Float32Builder,
    Float64Builder, Int32Builder, Int64Builder, LargeBinaryBuilder, RecordBatch, StringBuilder, new_null_array,
};
use timelake::arrow::compute::kernels::cast_utils::{Parser, string_to_datetime};
use timelake::arrow::compute::{cast, filter};
use timelake::arrow::datatypes::{
    DataType, Date32Type, FieldRef, Schema, SchemaRef, Time64MicrosecondType, TimeUnit, validate_decimal_precision,
};
use timelake::arrow::error::ArrowError;

use super::number::scaled;
use crate::config::{EpochUnit, UnknownFields};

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
    /// A JSON object or array, as written.
    Nested(&'a str),
}

impl std::fmt::Display for Value<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = match self {
            Self::Null => "null",
            Self::Bool(b) => return write!(f, "{b}"),
            Self::Number(s) => s,
            Self::Text(s) => return write!(f, "{:?}", shorten(s)),
            Self::Nested(s) => s,
        };
        f.write_str(&shorten(text))
    }
}

fn shorten(s: &str) -> Cow<'_, str> {
    match s.char_indices().nth(QUOTED) {
        Some((end, _)) => format!("{}…", &s[..end]).into(),
        None => s.into(),
    }
}

/// The columns records are read into, and the rules for reading them.
#[derive(Clone, Debug)]
pub(crate) struct Layout {
    pub schema: SchemaRef,
    /// Record field name → column. A column has its own name, and those renamed to it.
    pub fields: HashMap<String, usize>,
    pub unknown_fields: UnknownFields,
    pub time_unit: Option<EpochUnit>,
    /// Values of columns a record doesn't have.
    pub defaults: Vec<Option<Value<'static>>>,
}

impl Layout {
    /// Column `c`'s default in each of `rows` rows, if it has one.
    pub(crate) fn constant(&self, c: usize, rows: usize) -> Result<Option<ArrayRef>, String> {
        let Some(value) = &self.defaults[c] else { return Ok(None) };
        let field = self.schema.field(c).clone().with_nullable(true);
        let alone = Self {
            fields: HashMap::from([(field.name().clone(), 0)]),
            schema: Arc::new(Schema::new(vec![field.clone()])),
            defaults: vec![None],
            ..self.clone()
        };
        let mut built = Rows::new(&alone);
        for _ in 0..rows {
            built.push([(Cow::Borrowed(field.name().as_str()), value.clone())])?;
        }
        Ok(Some(built.finish().map_err(|e| e.to_string())?.column(0).clone()))
    }
}

/// Builds the rows of one payload.
pub(crate) struct Rows<'l> {
    layout: &'l Layout,
    columns: Vec<Column>,
    /// Which rows built so far fit: a record is found not to fit halfway through its columns.
    fits: Vec<bool>,
}

impl<'l> Rows<'l> {
    pub(crate) fn new(layout: &'l Layout) -> Self {
        let columns = layout.schema.fields().iter().map(|f| Column::new(f.data_type())).collect();
        Self { layout, columns, fits: vec![] }
    }

    /// Adds one record, or says why it doesn't fit.
    pub(crate) fn push<'v>(
        &mut self,
        record: impl IntoIterator<Item = (Cow<'v, str>, Value<'v>)>,
    ) -> Result<(), String> {
        let result = self.values(record).and_then(|row| {
            let mut columns = self.columns.iter_mut().zip(self.layout.schema.fields()).zip(row);
            columns.try_for_each(|((column, field), value)| column.push(field, &value, self.layout.time_unit))
        });
        self.fits.push(result.is_ok());
        // Columns without a value for this record, because it is null or an earlier one failed.
        let rows = self.fits.len();
        for column in &mut self.columns {
            column.values.pad(rows);
        }
        result
    }

    /// The record's value for each column.
    fn values<'v>(
        &self,
        record: impl IntoIterator<Item = (Cow<'v, str>, Value<'v>)>,
    ) -> Result<Vec<Value<'v>>, String> {
        let mut row: Vec<Option<Value<'v>>> = vec![None; self.columns.len()];
        for (name, value) in record {
            match self.layout.fields.get(name.as_ref()) {
                Some(&i) if row[i].is_some() => {
                    let column = self.layout.schema.field(i).name();
                    return Err(format!("column {column:?} has two values in the record"));
                }
                Some(&i) => row[i] = Some(value),
                None if self.layout.unknown_fields == UnknownFields::Ignore => {}
                None => return Err(format!("field {:?} has no column", shorten(&name))),
            }
        }
        let defaults = self.layout.defaults.iter();
        Ok(row.into_iter().zip(defaults).map(|(v, d)| v.or_else(|| d.clone()).unwrap_or(Value::Null)).collect())
    }

    /// The rows that fit, as one batch.
    pub(crate) fn finish(self) -> Result<RecordBatch, ArrowError> {
        let fits = BooleanArray::from(self.fits);
        let columns = self.columns.into_iter().map(|c| {
            let column = c.finish()?;
            if fits.true_count() == fits.len() { Ok(column) } else { filter(&column, &fits) }
        });
        RecordBatch::try_new(self.layout.schema.clone(), columns.collect::<Result<_, ArrowError>>()?)
    }
}

/// The schema records are decoded into: `schema` with `nullable` columns allowed to be missing.
pub(crate) fn relaxed(schema: &Schema, nullable: &str) -> SchemaRef {
    let relax = |f: &FieldRef| {
        if f.name() == nullable { Arc::new(f.as_ref().clone().with_nullable(true)) } else { f.clone() }
    };
    Arc::new(Schema::new(schema.fields().iter().map(relax).collect::<Vec<_>>()))
}

/// Whether records can carry a column of this type.
pub(crate) fn readable(data_type: &DataType) -> bool {
    !matches!(Values::new(data_type), Values::Unreadable(_))
}

struct Column {
    data_type: DataType,
    values: Values,
}

impl Column {
    fn new(data_type: &DataType) -> Self {
        Self { data_type: data_type.clone(), values: Values::new(data_type) }
    }

    fn push(&mut self, field: &FieldRef, value: &Value<'_>, unit: Option<EpochUnit>) -> Result<(), String> {
        let name = field.name();
        if *value == Value::Null {
            // The padding of a finished record is the null.
            return if field.is_nullable() { Ok(()) } else { Err(format!("column {name:?} has no value")) };
        }
        self.values.push(&self.data_type, value, unit).map_err(|why| format!("column {name:?}: {value} {why}"))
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
                Value::Null => return Err("has no text".into()),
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

fn float<T: std::str::FromStr + Copy + Into<f64>>(value: &Value<'_>) -> Result<T, String> {
    let n: T = number(value)?.parse().map_err(|_| "isn't a number")?;
    // JSON can't write an infinity, so this is a number too large for the type.
    if matches!(value, Value::Number(_)) && n.into().is_infinite() {
        return Err("is out of range for the column".into());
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

fn text<'v>(value: &'v Value<'_>, what: &str) -> Result<&'v str, String> {
    match value {
        Value::Text(s) => Ok(s),
        _ => Err(format!("isn't {what}")),
    }
}

fn date(value: &Value<'_>) -> Result<i32, String> {
    const DATE: &str = "a date such as \"2026-01-31\"";
    Date32Type::parse(text(value, DATE)?).ok_or_else(|| format!("isn't {DATE}"))
}

fn time_of_day(value: &Value<'_>) -> Result<i64, String> {
    const TIME: &str = "a time such as \"13:45:00\"";
    Time64MicrosecondType::parse(text(value, TIME)?).ok_or_else(|| format!("isn't {TIME}"))
}

/// A time in units of `10^-digits` seconds: RFC 3339 text (UTC unless it says otherwise), or a
/// number in `unit`. Digits finer than the column's are cut off, as in the engine's casts.
fn timestamp(value: &Value<'_>, digits: i32, unit: Option<EpochUnit>) -> Result<i64, String> {
    let out_of_range = || "is out of range for the column".to_string();
    match value {
        Value::Text(s) => {
            let t = string_to_datetime(&Utc, s).map_err(|_| "isn't a time such as \"2026-01-31T13:45:00Z\"")?;
            if digits == 9 { t.timestamp_nanos_opt().ok_or_else(out_of_range) } else { Ok(t.timestamp_micros()) }
        }
        Value::Number(s) => {
            let unit = unit.ok_or("is a number, and decode.time_unit doesn't say in which unit")?;
            let n = scaled(s, digits - unit.digits()).ok_or("isn't a number, or has too many digits")?;
            i64::try_from(n.value).map_err(|_| out_of_range())
        }
        _ => Err("isn't a time".into()),
    }
}

fn binary(value: &Value<'_>) -> Result<Vec<u8>, String> {
    BASE64.decode(text(value, "base64 text")?).map_err(|e| format!("isn't base64: {e}"))
}

fn uuid(value: &Value<'_>) -> Result<[u8; 16], String> {
    uuid::Uuid::parse_str(text(value, "a UUID")?).map(uuid::Uuid::into_bytes).map_err(|_| "isn't a UUID".into())
}
