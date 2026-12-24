//! Schemas written as text, and mapping Arrow schemas onto what a table can store, on create.
//! Batches are fitted to a table's schema on write by `timelake_format::rows::align_batch`.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use timelake_format::IcebergType;

use crate::error::{Error, Result};

/// The time zone timestamps with any zone are stored in.
pub(crate) const UTC: &str = timelake_format::rows::UTC;

/// Maps Arrow types to ones with a lossless Iceberg equivalent: any timestamp → microseconds,
/// small ints → int, dictionaries → their value type, large/view strings → strings. The time
/// column is made NOT NULL, and a text time column (CSV, JSON) becomes a UTC timestamp.
pub(crate) fn normalize_schema(schema: &Schema, time_column: Option<&str>) -> Result<Schema> {
    let fields = schema
        .fields()
        .iter()
        .map(|f| {
            let is_time = Some(f.name().as_str()) == time_column;
            let data_type = match normalize_type(f.data_type())? {
                DataType::Utf8 if is_time => DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
                dt => dt,
            };
            Ok(Field::new(f.name(), data_type, f.is_nullable() && !is_time))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Schema::new(fields))
}

fn normalize_type(dt: &DataType) -> Result<DataType> {
    Ok(match dt {
        DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::Float16 => DataType::Float32,
        DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.as_ref().map(|_| UTC.into())),
        DataType::Date64 => DataType::Date32,
        DataType::Dictionary(_, v) => normalize_type(v)?,
        DataType::LargeUtf8 | DataType::Utf8View => DataType::Utf8,
        DataType::LargeBinary | DataType::BinaryView => DataType::Binary,
        DataType::UInt64 => return Err(Error::invalid("UInt64 columns are not supported by Iceberg; cast to Int64")),
        other => other.clone(),
    })
}

/// The schema written as `name:type,…`, as `timelake create --schema` takes it: every column
/// nullable, with an Iceberg type (`long`, `timestamptz`, `decimal(10,2)`) or one of a few SQL
/// spellings of them (`bigint`, `text`, `bool`), in any case. A name can be given once.
pub fn parse_schema(s: &str) -> Result<SchemaRef> {
    let field = |f: &str| {
        let (name, ty) =
            f.trim().split_once(':').ok_or_else(|| Error::invalid(format!("expected name:type, got {f:?}")))?;
        Ok(Field::new(name.trim(), column_type(ty)?, true))
    };
    let fields: Vec<_> = columns(s).into_iter().map(field).collect::<Result<_>>()?;
    let mut names = HashSet::new();
    if let Some(twice) = fields.iter().find(|f| !names.insert(f.name().as_str())) {
        return Err(Error::invalid(format!("column {:?} is given twice", twice.name())));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// `s` split at the commas outside parentheses, so `decimal(10,2)` stays whole.
fn columns(s: &str) -> Vec<&str> {
    let (mut parts, mut start, mut depth) = (vec![], 0, 0_usize);
    for (i, c) in s.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    parts
}

fn column_type(name: &str) -> Result<DataType> {
    let name = name.trim().to_ascii_lowercase();
    let ty = match name.as_str() {
        "integer" | "int32" => IcebergType::Int,
        "bigint" | "int64" => IcebergType::Long,
        "real" | "float32" => IcebergType::Float,
        "float64" => IcebergType::Double,
        "text" | "varchar" => IcebergType::String,
        "bool" => IcebergType::Boolean,
        other => IcebergType::named(other),
    };
    ty.arrow_type().ok_or_else(|| Error::invalid(format!("unknown type {name:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_schema_strings() {
        let s = parse_schema("time:timestamptz, device:INT, value:double, price:decimal(10, 2), n:bigint").unwrap();
        let types: Vec<_> = s.fields().iter().map(|f| (f.name().as_str(), f.data_type().clone())).collect();
        let expected = [
            ("time", IcebergType::Timestamptz),
            ("device", IcebergType::Int),
            ("value", IcebergType::Double),
            ("price", IcebergType::Decimal { precision: 10, scale: 2 }),
            ("n", IcebergType::Long),
        ];
        assert_eq!(types, expected.map(|(name, ty)| (name, ty.arrow_type().unwrap())));
        assert!(parse_schema("time").is_err());
        assert!(parse_schema("x:decimal").is_err());
        assert!(parse_schema("x:list").is_err());
        assert!(parse_schema("x:int, y:int, x:int").unwrap_err().to_string().contains("\"x\" is given twice"));
    }

    #[test]
    fn normalizes_types_iceberg_cannot_store() {
        let schema = Schema::new(vec![
            Field::new("t", DataType::Timestamp(TimeUnit::Nanosecond, Some("Europe/Kyiv".into())), true),
            Field::new("local", DataType::Timestamp(TimeUnit::Millisecond, None), true),
            Field::new("small", DataType::UInt8, false),
            Field::new("u32", DataType::UInt32, true),
            Field::new("tag", DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::LargeUtf8)), true),
            Field::new("day", DataType::Date64, true),
        ]);
        let n = normalize_schema(&schema, Some("t")).unwrap();
        let types: Vec<_> = n.fields().iter().map(|f| f.data_type().clone()).collect();
        assert_eq!(
            types,
            [
                DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                DataType::Int32,
                DataType::Int64,
                DataType::Utf8,
                DataType::Date32,
            ]
        );
        // The time column is required; other columns keep their nullability.
        assert!(!n.field(0).is_nullable() && !n.field(2).is_nullable() && n.field(3).is_nullable());
    }

    #[test]
    fn text_time_column_becomes_a_timestamp() {
        let schema = Schema::new(vec![Field::new("time", DataType::Utf8, true), Field::new("s", DataType::Utf8, true)]);
        let n = normalize_schema(&schema, Some("time")).unwrap();
        assert_eq!(n.field(0).data_type(), &DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())));
        assert_eq!(n.field(1).data_type(), &DataType::Utf8);
    }

    #[test]
    fn rejects_uint64() {
        let schema = Schema::new(vec![Field::new("n", DataType::UInt64, true)]);
        assert!(normalize_schema(&schema, None).is_err());
    }
}
