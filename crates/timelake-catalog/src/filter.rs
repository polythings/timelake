//! A client's filter ([`Predicate`] in the REST API), as far as data files can be chosen by it.
//!
//! The client filters the rows itself, so a condition that isn't understood here costs it files that have none of its
//! rows, and never a row.
//!
//! [`Predicate`]: https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml

use serde_json::Value;
use timelake::arrow::datatypes::{DataType, TimeUnit};
use timelake::datafusion::common::{Column, ScalarValue};
use timelake::datafusion::logical_expr::{Expr, lit};

/// The most values of a list that files are compared with one by one. With more, they are compared with the lowest and
/// the highest.
const MAX_COMPARED: usize = 20;

/// Finds the column that a filter means, with its type: by its name or its field id. `None` if it isn't one of the
/// table's columns, or a field inside one.
pub(crate) trait Columns {
    fn by_name(&self, name: &str) -> Option<(Column, DataType)>;
    fn by_id(&self, id: i64) -> Option<(Column, DataType)>;
}

/// What the columns of a row have to be for `filter` to be true, or for `filter` to be false if `negated`. It can be true
/// for other rows, too. `None` if there is nothing to say about them.
///
/// `NOT` goes down to the comparisons, since the opposite of a condition that is true for too many rows would be true
/// for too few.
pub(crate) fn condition(filter: &Value, negated: bool, columns: &impl Columns) -> Option<Expr> {
    if let Some(all) = filter.as_bool() {
        return (all == negated).then(|| lit(false));
    }
    let part = |name: &str| condition(&filter[name], negated, columns);
    match (filter["type"].as_str()?, negated) {
        ("not", _) => condition(&filter["child"], !negated, columns),
        ("and", false) | ("or", true) => match (part("left"), part("right")) {
            (Some(left), Some(right)) => Some(left.and(right)),
            (left, right) => left.or(right),
        },
        ("or", false) | ("and", true) => Some(part("left")?.or(part("right")?)),
        ("false", false) | ("true", true) => Some(lit(false)),
        (kind, _) => {
            let operand = ["child", "left", "term"].iter().find_map(|name| filter.get(name))?;
            comparison(kind, negated, filter, find(operand, columns)?)
        }
    }
}

/// The condition of one comparison. What only says which values a column doesn't have (`not-eq`) is none: the bounds of a
/// file don't say that it has no other. Neither are those on NaN, of which bounds say nothing.
fn comparison(kind: &str, negated: bool, filter: &Value, (column, ty): (Column, DataType)) -> Option<Expr> {
    let column = Expr::Column(column);
    let value = || literal(filter.get("right").or_else(|| filter.get("value"))?, &ty);
    let (low, high) = (|| Some(lit(end(value()?, -0.0))), || Some(lit(end(value()?, 0.0))));
    Some(match (kind, negated) {
        ("is-null", false) | ("not-null", true) => column.is_null(),
        ("not-null", false) | ("is-null", true) => column.is_not_null(),
        ("lt", false) | ("gt-eq", true) => column.lt(high()?),
        ("lt-eq", false) | ("gt", true) => column.lt_eq(high()?),
        ("gt", false) | ("lt-eq", true) => column.gt(low()?),
        ("gt-eq", false) | ("lt", true) => column.gt_eq(low()?),
        ("eq", false) => one_of(column, vec![value()?])?,
        ("in", false) => {
            let values = &filter["values"];
            let values = values.get("values").unwrap_or(values).as_array()?;
            one_of(column, values.iter().map(|value| literal(value, &ty)).collect::<Option<_>>()?)?
        }
        ("starts-with", false) => {
            let ScalarValue::Utf8(Some(prefix)) = value()? else { return None };
            let not_before = column.clone().gt_eq(lit(prefix.as_str()));
            match after(&prefix) {
                Some(end) => not_before.and(column.lt(lit(end))),
                None => not_before,
            }
        }
        _ => return None,
    })
}

fn one_of(column: Expr, mut values: Vec<ScalarValue>) -> Option<Expr> {
    if values.iter().any(is_zero) {
        values.extend([-0.0, 0.0].map(ScalarValue::from));
    }
    if values.len() <= MAX_COMPARED {
        return Some(column.in_list(values.into_iter().map(lit).collect(), false));
    }
    let (mut low, mut high) = (values.first()?, values.first()?);
    for value in &values {
        low = if value.partial_cmp(low)?.is_lt() { value } else { low };
        high = if value.partial_cmp(high)?.is_gt() { value } else { high };
    }
    Some(column.between(lit(end(low.clone(), -0.0)), lit(end(high.clone(), 0.0))))
}

/// Whether it is 0.0 or -0.0: one number to a client, and two in the bounds of a file, where -0.0 is below 0.0.
fn is_zero(value: &ScalarValue) -> bool {
    matches!(value, ScalarValue::Float64(Some(number)) if *number == 0.0)
}

/// The end of a range that `value` is, with `zero` as the zero that is outermost.
fn end(value: ScalarValue, zero: f64) -> ScalarValue {
    if is_zero(&value) { zero.into() } else { value }
}

/// The column that an operand is: a name, or a reference by name or field id. `None` for a function of a column.
fn find(operand: &Value, columns: &impl Columns) -> Option<(Column, DataType)> {
    if let Some(name) = operand.as_str() {
        return columns.by_name(name);
    }
    if operand["type"] != "reference" {
        return None;
    }
    operand["id"].as_i64().map_or_else(|| columns.by_name(operand["name"].as_str()?), |id| columns.by_id(id))
}

/// A literal as a column of the type `ty` has it. `None` if it isn't exactly one of its values, or if the type isn't
/// one that files are chosen by.
///
/// `real` isn't: whether a client rounds a number before it compares it is up to the client.
fn literal(value: &Value, ty: &DataType) -> Option<ScalarValue> {
    let value = if value["type"] == "literal" { &value["value"] } else { value };
    let text = match (value, ty) {
        (Value::Bool(value), DataType::Boolean) => return Some(ScalarValue::from(*value)),
        (Value::String(text), DataType::Utf8) => return Some(ScalarValue::from(text.as_str())),
        (Value::Number(number), DataType::Int32 | DataType::Int64 | DataType::Float64) => number.to_string(),
        // PyIceberg sends a number that it has read from a text so.
        (Value::String(text), DataType::Int32 | DataType::Int64 | DataType::Float64) => text.clone(),
        (Value::String(text), DataType::Date32) if text.len() == "2026-01-01".len() => text.clone(),
        (Value::String(text), DataType::Timestamp(TimeUnit::Microsecond, _)) if fraction_digits(text) <= 6 => {
            text.clone()
        }
        (Value::String(text), DataType::Timestamp(TimeUnit::Nanosecond, _)) if fraction_digits(text) <= 9 => {
            text.clone()
        }
        _ => return None,
    };
    let value = ScalarValue::try_from_string(text, ty).ok()?;
    let is_nan = matches!(value, ScalarValue::Float64(Some(number)) if number.is_nan());
    (!value.is_null() && !is_nan).then_some(value)
}

/// How many digits a time has after its decimal point.
fn fraction_digits(time: &str) -> usize {
    time.split_once('.').map_or(0, |(_, rest)| rest.bytes().take_while(u8::is_ascii_digit).count())
}

/// The first text after all that start with `prefix`. `None` if there is no such one.
fn after(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        // The next character: between two of them there can be numbers that are none.
        if let Some(next) = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32) {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}
