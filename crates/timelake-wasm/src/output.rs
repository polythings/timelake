//! Query results as JSON.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, MapArray, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_cast::cast;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_json::writer::{Encoder, EncoderFactory, EncoderOptions, JsonArray, NullableEncoder, make_encoder};
use arrow_ord::sort::{SortOptions, sort_to_indices};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema, SchemaRef};
use arrow_select::concat::concat;
use arrow_select::interleave::interleave_record_batch;

use crate::error::{Error, Result};
use crate::spec::QuerySpec;

/// RFC 3339 in UTC, like the engine's JSON output (`2026-01-03T23:00:00Z`).
pub(crate) fn iso(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros)
        .map_or_default(|t| t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

/// Batches as one JSON array of objects, with nulls written out.
pub(crate) fn to_json(batches: &[RecordBatch]) -> Result<String> {
    let mut buf = vec![];
    let options = arrow_json::WriterBuilder::new().with_explicit_nulls(true);
    let mut writer = options.with_encoder_factory(Arc::new(KeysAsText)).build::<_, JsonArray>(&mut buf);
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    drop(writer);
    String::from_utf8(buf).map_err(|e| Error::invalid(e.to_string()))
}

/// Writes maps whose keys aren't text as objects, too, since JSON has no other keys. Arrow's writer refuses them.
#[derive(Debug)]
struct KeysAsText;

impl EncoderFactory for KeysAsText {
    fn make_default_encoder<'a>(
        &self,
        _field: &'a FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        let Some(map) = array.as_map_opt() else { return Ok(None) };
        if matches!(map.key_type(), DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
            return Ok(None);
        }
        let object = Object {
            map,
            keys: ArrayFormatter::try_new(map.keys(), &FormatOptions::default())?,
            values: make_encoder(&map.entries().fields()[1], map.values(), options)?,
        };
        Ok(Some(NullableEncoder::new(Box::new(object), map.nulls().cloned())))
    }
}

/// The objects for the values of `map`.
struct Object<'a> {
    map: &'a MapArray,
    keys: ArrayFormatter<'a>,
    values: NullableEncoder<'a>,
}

impl Encoder for Object<'_> {
    fn encode(&mut self, row: usize, out: &mut Vec<u8>) {
        // Offsets are never negative.
        let offset = |row: usize| usize::try_from(self.map.value_offsets()[row]).unwrap_or(0);
        let (start, end) = (offset(row), offset(row + 1));
        out.push(b'{');
        for entry in start..end {
            if entry > start {
                out.push(b',');
            }
            out.extend_from_slice(serde_json::Value::from(self.keys.value(entry).to_string()).to_string().as_bytes());
            out.push(b':');
            if self.values.is_null(entry) {
                out.extend_from_slice(b"null");
            } else {
                self.values.encode(entry, out);
            }
        }
        out.push(b'}');
    }
}

/// The wider of two types of one column in different files, as Iceberg's type promotions widen
/// them (`int` to `long`, `float` to `double`, a decimal's precision).
pub(crate) fn wider(one: &DataType, other: &DataType) -> Option<DataType> {
    use DataType::{Decimal128, Float32, Float64, Int32, Int64};
    Some(match (one, other) {
        _ if one == other => one.clone(),
        (Int32 | Int64, Int32 | Int64) => Int64,
        (Float32 | Float64, Float32 | Float64) => Float64,
        (Decimal128(p1, scale), Decimal128(p2, scale2)) if scale == scale2 => Decimal128(*p1.max(p2), *scale),
        _ => return None,
    })
}

/// `batches` in one schema, columns matched by name: files written with different schemas, or
/// projected to different columns, hold different columns or narrower types. A column a batch
/// lacks is null there. One with nulls only has any type, since it can be of a file without the
/// column.
pub(crate) fn unify(batches: Vec<RecordBatch>) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let Some(first) = batches.first() else { return Ok((Arc::new(Schema::empty()), vec![])) };
    let schema = first.schema();
    if batches.iter().all(|b| b.schema() == schema) {
        return Ok((schema, batches));
    }
    // Each column, and whether a batch has a value in it.
    let mut fields: Vec<(Field, bool)> = vec![];
    for (f, column) in batches.iter().flat_map(|b| b.schema_ref().fields().iter().zip(b.columns())) {
        let has_values = !only_nulls(column);
        let Some((g, had_values)) = fields.iter_mut().find(|(g, _)| g.name() == f.name()) else {
            // Nullable: a batch without the column fills it with nulls.
            fields.push((f.as_ref().clone().with_nullable(true), has_values));
            continue;
        };
        let ty = match wider(g.data_type(), f.data_type()) {
            Some(ty) => ty,
            None if !has_values => g.data_type().clone(),
            None if !*had_values => f.data_type().clone(),
            None => {
                let (name, one, other) = (f.name(), g.data_type(), f.data_type());
                return Err(Error::invalid(format!("column {name} is {one} in one file and {other} in another")));
            }
        };
        *g = g.clone().with_data_type(ty);
        *had_values |= has_values;
    }
    let schema = Arc::new(Schema::new(fields.into_iter().map(|(f, _)| f).collect::<Vec<_>>()));
    let aligned = batches
        .iter()
        .map(|b| {
            let columns = schema
                .fields()
                .iter()
                .map(|f| match b.column_by_name(f.name()) {
                    Some(c) if c.data_type() == f.data_type() => Ok(c.clone()),
                    Some(c) if !only_nulls(c) => Ok(cast(c, f.data_type())?),
                    _ => Ok(new_null_array(f.data_type(), b.num_rows())),
                })
                .collect::<Result<Vec<ArrayRef>>>()?;
            let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &options)?)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((schema, aligned))
}

fn only_nulls(column: &ArrayRef) -> bool {
    column.null_count() == column.len()
}

/// The rows a query returns, in its order and within its limit: by time when the batches have the time column,
/// else as they came. Takes the batches, so each is freed once its rows are copied out.
pub(crate) fn top_rows(batches: Vec<RecordBatch>, spec: &QuerySpec) -> Result<Vec<RecordBatch>> {
    let (schema, batches) = unify(batches)?;
    let Some(time) = spec.time_column.as_ref().and_then(|tc| schema.index_of(tc).ok()) else {
        return Ok(first_rows(batches, spec.limit));
    };
    // Sort the time column alone, then copy the rows out in that order: no copy of every row first.
    let times: Vec<&dyn Array> = batches.iter().map(|b| b.column(time).as_ref()).collect();
    let options = SortOptions { descending: spec.descending, nulls_first: false };
    let order = sort_to_indices(&concat(&times)?, Some(options), spec.limit)?;
    let starts: Vec<usize> = batches
        .iter()
        .scan(0, |start, b| {
            let this = *start;
            *start += b.num_rows();
            Some(this)
        })
        .collect();
    let picks: Vec<(usize, usize)> = order
        .values()
        .iter()
        .map(|&row| {
            let row = row as usize;
            let batch = starts.partition_point(|&start| start <= row) - 1;
            (batch, row - starts[batch])
        })
        .collect();
    let refs: Vec<&RecordBatch> = batches.iter().collect();
    Ok(vec![interleave_record_batch(&refs, &picks)?])
}

/// The first `limit` rows of `batches`, in order.
pub(crate) fn first_rows(batches: Vec<RecordBatch>, limit: Option<usize>) -> Vec<RecordBatch> {
    let mut left = limit.unwrap_or(usize::MAX);
    let mut out = Vec::with_capacity(batches.len());
    for b in batches {
        if left == 0 {
            break;
        }
        let n = b.num_rows().min(left);
        left -= n;
        out.push(if n < b.num_rows() { b.slice(0, n) } else { b });
    }
    out
}

/// Rows ordered by time, limited and projected as the query asks, as a JSON array of objects.
pub(crate) fn rows_json(batches: Vec<RecordBatch>, spec: &QuerySpec) -> Result<String> {
    let rows = top_rows(batches, spec)?;
    let projected = rows
        .iter()
        .map(|b| {
            if spec.columns.is_empty() {
                return Ok(b.clone());
            }
            let schema = b.schema();
            let indices: Vec<usize> = spec.columns.iter().filter_map(|c| schema.index_of(c).ok()).collect();
            Ok(b.project(&indices)?)
        })
        .collect::<Result<Vec<_>>>()?;
    drop(rows);
    to_json(&projected)
}

#[cfg(test)]
mod tests {
    use arrow_array::builder::{
        ArrayBuilder, BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, ListBuilder,
        MapBuilder, StringBuilder, StructBuilder, TimestampMicrosecondBuilder,
    };
    use arrow_array::{Int32Array, Int64Array, StringArray};
    use timelake_format::rows::UTC;

    use super::*;

    /// Files with different columns, or a column at a narrower type, give one table of rows.
    #[test]
    fn rows_of_files_with_different_columns() {
        let old = RecordBatch::try_from_iter([("v", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]).unwrap();
        let new = RecordBatch::try_from_iter([
            ("tag", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
            ("v", Arc::new(Int64Array::from(vec![1 << 40]))),
        ])
        .unwrap();
        let json = rows_json(vec![old, new], &QuerySpec::default()).unwrap();
        assert_eq!(json, r#"[{"v":1,"tag":null},{"v":1099511627776,"tag":"a"}]"#);
    }

    /// `builder` with what `fill` adds.
    fn filled<B>(mut builder: B, fill: impl FnOnce(&mut B)) -> B {
        fill(&mut builder);
        builder
    }

    /// A map of the two `keys` to 0 and null.
    fn map(keys: impl ArrayBuilder) -> ArrayRef {
        let values = filled(Int32Builder::new(), |v| v.append_slice(&[0]));
        let mut map = MapBuilder::new(None, keys, filled(values, Int32Builder::append_null));
        map.append(true).unwrap();
        Arc::new(map.finish())
    }

    #[test]
    fn map_keys_are_text() {
        let times = TimestampMicrosecondBuilder::new().with_timezone(UTC);
        let points =
            StructBuilder::new(vec![Field::new("x", DataType::Int32, true)], vec![Box::new(Int32Builder::new())]);
        let points = filled(points, |points| {
            for x in [1, 2] {
                points.field_builder::<Int32Builder>(0).unwrap().append_value(x);
                points.append(true);
            }
        });
        let texts = filled(StringBuilder::new(), |b| ["a", "\""].iter().for_each(|v| b.append_value(v)));
        let bytes = filled(BinaryBuilder::new(), |b| [b"\"", b"\xff"].iter().for_each(|v| b.append_value(v)));
        for (column, expected) in [
            (map(texts), r#"{"a":0,"\"":null}"#),
            (map(filled(Int32Builder::new(), |b| b.append_slice(&[-1, 10]))), r#"{"-1":0,"10":null}"#),
            // More digits than a number has in JavaScript.
            (
                map(filled(Int64Builder::new(), |b| b.append_slice(&[i64::MAX, 0]))),
                r#"{"9223372036854775807":0,"0":null}"#,
            ),
            (map(filled(Float64Builder::new(), |b| b.append_slice(&[0.5, f64::NAN]))), r#"{"0.5":0,"NaN":null}"#),
            (map(filled(BooleanBuilder::new(), |b| b.append_slice(&[true, false]))), r#"{"true":0,"false":null}"#),
            (
                map(filled(times, |b| b.append_slice(&[0, 1_500]))),
                r#"{"1970-01-01T00:00:00Z":0,"1970-01-01T00:00:00.001500Z":null}"#,
            ),
            (map(bytes), r#"{"22":0,"ff":null}"#),
            (map(points), r#"{"{x: 1}":0,"{x: 2}":null}"#),
        ] {
            let batch = RecordBatch::try_from_iter([("m", column)]).unwrap();
            assert_eq!(to_json(&[batch]).unwrap(), format!(r#"[{{"m":{expected}}}]"#));
        }
    }

    /// Maps in a list, with maps in them, some empty or null.
    #[test]
    fn map_keys_inside_a_column_are_text() {
        let inner = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        let mut lists = ListBuilder::new(MapBuilder::new(None, Int32Builder::new(), inner));
        let maps = lists.values();
        maps.keys().append_slice(&[1, 2]);
        maps.values().keys().append_slice(&[3, 4]);
        maps.values().values().append_slice(&[5, 6]);
        maps.values().append(true).unwrap();
        maps.values().append(false).unwrap();
        maps.append(true).unwrap();
        lists.append(true);
        let maps = lists.values();
        maps.append(true).unwrap();
        maps.append(false).unwrap();
        maps.keys().append_value(7);
        maps.values().append(true).unwrap();
        maps.append(true).unwrap();
        lists.append(true);
        lists.append(false);
        let batch = RecordBatch::try_from_iter([("l", Arc::new(lists.finish()) as ArrayRef)]).unwrap();
        let expected = r#"[{"l":[{"1":{"3":5,"4":6},"2":null}]},{"l":[{},null,{"7":{}}]},{"l":null}]"#;
        assert_eq!(to_json(std::slice::from_ref(&batch)).unwrap(), expected);
        assert_eq!(to_json(&[batch.slice(1, 1)]).unwrap(), r#"[{"l":[{},null,{"7":{}}]}]"#);
    }

    #[test]
    fn formats_times_like_the_engine() {
        assert_eq!(iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso(1_767_225_600_000_000), "2026-01-01T00:00:00Z");
        assert_eq!(iso(1_500), "1970-01-01T00:00:00.001500Z");
        assert_eq!(iso(-1_000_000), "1969-12-31T23:59:59Z");
    }
}
