//! Statistics from Iceberg manifests: per-file min/max/null counts for pruning and planning.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::common::stats::Precision;
use datafusion::common::{Column, ColumnStatistics, ScalarValue, Statistics};
use datafusion::error::Result as DfResult;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::{PruningPredicateBuilder, PruningStatistics};
use iceberg::spec::{Datum, PrimitiveLiteral};

use crate::table::LiveEntry;

/// Converts an Iceberg bound to a scalar of the Arrow column type (`None` if the types don't
/// match or aren't used for pruning).
pub(super) fn datum_to_scalar(d: &Datum, dt: &DataType) -> Option<ScalarValue> {
    use PrimitiveLiteral as L;
    let v = match (d.literal(), dt) {
        (L::Boolean(b), DataType::Boolean) => ScalarValue::Boolean(Some(*b)),
        (L::Int(i), DataType::Int32) => ScalarValue::Int32(Some(*i)),
        (L::Int(i), DataType::Date32) => ScalarValue::Date32(Some(*i)),
        (L::Long(i), DataType::Int64) => ScalarValue::Int64(Some(*i)),
        (L::Long(i), DataType::Timestamp(TimeUnit::Microsecond, tz)) => {
            ScalarValue::TimestampMicrosecond(Some(*i), tz.clone())
        }
        (L::Long(i), DataType::Timestamp(TimeUnit::Nanosecond, tz)) => {
            ScalarValue::TimestampNanosecond(Some(*i), tz.clone())
        }
        (L::Float(f), DataType::Float32) => ScalarValue::Float32(Some(f.0)),
        (L::Double(f), DataType::Float64) => ScalarValue::Float64(Some(f.0)),
        (L::String(s), DataType::Utf8) => ScalarValue::Utf8(Some(s.clone())),
        _ => return None,
    };
    Some(v)
}

/// The Iceberg field id of a column (carried as Parquet field id metadata).
pub(super) fn field_id(schema: &SchemaRef, idx: usize) -> Option<i32> {
    schema.field(idx).metadata().get(parquet::arrow::PARQUET_FIELD_ID_META_KEY)?.parse().ok()
}

fn exact(n: u64) -> Precision<usize> {
    usize::try_from(n).map_or(Precision::Absent, Precision::Exact)
}

/// Statistics of one data file, for DataFusion's planner.
pub(super) fn file_statistics(schema: &SchemaRef, f: &LiveEntry) -> Statistics {
    let df = &f.data_file;
    let columns = (0..schema.fields().len())
        .map(|i| {
            let mut cs = ColumnStatistics::new_unknown();
            if let Some(id) = field_id(schema, i) {
                let dt = schema.field(i).data_type();
                let bound = |bound: Option<&Datum>| bound.and_then(|d| datum_to_scalar(d, dt));
                let (lower, upper) = f.bounds(id);
                if let Some(v) = bound(lower) {
                    cs.min_value = Precision::Inexact(v);
                }
                if let Some(v) = bound(upper) {
                    cs.max_value = Precision::Inexact(v);
                }
                if let Some(n) = df.null_value_counts().get(&id) {
                    cs.null_count = exact(*n);
                }
            }
            cs
        })
        .collect();
    Statistics {
        num_rows: exact(df.record_count()),
        total_byte_size: exact(df.file_size_in_bytes()).to_inexact(),
        column_statistics: columns,
    }
}

/// Which of `files` can have rows that `predicate` is true for, by the bounds and null counts of their columns.
/// `predicate` is about the columns of `schema`, the table's.
pub(super) fn can_match(
    schema: &SchemaRef,
    files: &[LiveEntry],
    predicate: Arc<dyn PhysicalExpr>,
) -> DfResult<Vec<bool>> {
    let predicate = PruningPredicateBuilder::new().with_file_schema(schema.clone()).try_build(predicate)?;
    predicate.prune(&FileStats::new(schema, files))
}

/// Per-file min/max/null/row counts for `PruningPredicate`, one container per file.
#[derive(Debug)]
struct FileStats {
    mins: HashMap<String, ArrayRef>,
    maxs: HashMap<String, ArrayRef>,
    nulls: HashMap<String, ArrayRef>,
    rows: ArrayRef,
    files: usize,
}

impl FileStats {
    fn new(schema: &SchemaRef, files: &[LiveEntry]) -> Self {
        let (mut mins, mut maxs, mut nulls) = (HashMap::new(), HashMap::new(), HashMap::new());
        for (i, field) in schema.fields().iter().enumerate() {
            let Some(id) = field_id(schema, i) else { continue };
            let dt = field.data_type();
            let Ok(null) = ScalarValue::try_from(dt) else { continue };
            let column = |bound: &dyn Fn(&LiveEntry) -> Option<&Datum>| {
                let values =
                    files.iter().map(|f| bound(f).and_then(|d| datum_to_scalar(d, dt)).unwrap_or_else(|| null.clone()));
                ScalarValue::iter_to_array(values).ok()
            };
            if let Some(a) = column(&|f| f.bounds(id).0) {
                mins.insert(field.name().clone(), a);
            }
            if let Some(a) = column(&|f| f.bounds(id).1) {
                maxs.insert(field.name().clone(), a);
            }
            let counts: UInt64Array = files.iter().map(|f| f.data_file.null_value_counts().get(&id).copied()).collect();
            nulls.insert(field.name().clone(), Arc::new(counts) as ArrayRef);
        }
        let rows: UInt64Array = files.iter().map(|f| Some(f.data_file.record_count())).collect();
        Self { mins, maxs, nulls, rows: Arc::new(rows), files: files.len() }
    }
}

impl PruningStatistics for FileStats {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.mins.get(&column.name).cloned()
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.maxs.get(&column.name).cloned()
    }

    fn num_containers(&self) -> usize {
        self.files
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        self.nulls.get(&column.name).cloned()
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        Some(self.rows.clone())
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Array, AsArray, Float32Array, Float64Array, Int32Array, RecordBatch, StructArray, TimestampMicrosecondArray,
    };
    use arrow::compute::concat_batches;
    use arrow::datatypes::{Field, Float64Type, Int64Type, Schema};
    use datafusion::prelude::SessionContext;

    use crate::testing::{T0, append_without_nan_counts, faulty_lake, no_maintenance, opts, reopen};
    use crate::{Lake, MaintainOptions, Session, TableOptions, property};

    const DAY: i64 = 86_400_000_000;
    /// Rows of a data page in the tables with NaN.
    const PAGE: usize = 100;

    /// Readings of one device, or null: a time, the value as `value` (double) and as `small` (real).
    fn readings(rows: &[(i64, Option<f64>)]) -> RecordBatch {
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let schema = Schema::new(vec![
            Field::new("time", utc, false),
            Field::new("device", DataType::Int32, true),
            Field::new("value", DataType::Float64, true),
            Field::new("small", DataType::Float32, true),
        ]);
        #[expect(clippy::cast_possible_truncation, reason = "small numbers and NaN")]
        let small = rows.iter().map(|r| r.1.map(|v| v as f32)).collect::<Float32Array>();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.0)).with_timezone("UTC")),
            Arc::new(Int32Array::from(vec![1; rows.len()])),
            Arc::new(rows.iter().map(|r| r.1).collect::<Float64Array>()),
            Arc::new(small),
        ];
        RecordBatch::try_new(Arc::new(schema), columns).unwrap()
    }

    /// The values of a file each: without NaN, with some, and with nothing else, of both signs; and of three pages.
    fn values() -> Vec<Vec<Option<f64>>> {
        let (nan, negative) = (f64::NAN, f64::NAN.copysign(-1.0));
        let files: [&[f64]; 16] = [
            &[1.0, 2.0, 3.0],
            &[9.0, 10.0],
            &[5.0, 5.0],
            &[1.0, nan],
            &[9.0, nan],
            &[5.0, 5.0, nan],
            &[1.0, negative],
            &[9.0, negative],
            &[nan],
            &[negative],
            &[nan, negative],
            &[1.0, 9.0, nan, negative],
            &[-0.0],
            &[0.0],
            &[-0.0, 1.0],
            &[-1.0, 0.0],
        ];
        let mut files: Vec<Vec<Option<f64>>> = files.iter().map(|f| f.iter().copied().map(Some).collect()).collect();
        files.extend([vec![None], vec![None, Some(nan)]]);
        let mut pages = vec![Some(1.0); 3 * PAGE];
        pages[PAGE + 1] = Some(nan);
        pages[PAGE + 2] = Some(negative);
        pages[2 * PAGE..].fill(Some(9.0));
        files.push(pages);
        files
    }

    /// A table of [`values`], `apart` in a day for each file, or all files over the same hours of one day. Without `counts`,
    /// the manifests don't say how many values are NaN, as those of other engines may not.
    async fn table_with_nan(apart: bool, counts: bool) -> (Lake, Lake) {
        let (lake, store) = faulty_lake();
        let mut options = opts();
        options.properties.insert(property::DATA_PAGE_ROWS.into(), PAGE.to_string());
        let mut table = lake.create_table("iot.r", readings(&[]).schema().as_ref(), options).await.unwrap();
        for (file, values) in (0i32..).zip(values()) {
            let start = T0 + if apart { i64::from(file) * DAY } else { i64::from(file) };
            let rows: Vec<_> = values.into_iter().zip(0..).map(|(v, i)| (start + i * 1_000_000, v)).collect();
            let rows = readings(&rows);
            table = if counts {
                table.append(&[rows], no_maintenance()).await.unwrap().0
            } else {
                let day = i32::try_from(T0 / DAY).unwrap() + if apart { file } else { 0 };
                append_without_nan_counts(&table, Some(day), rows).await
            };
        }
        crate::flush().await;
        (lake, reopen(&store))
    }

    /// Queries of a float column `$c` of table `$t` that could skip files, row groups, or pages by their bounds.
    fn queries() -> Vec<String> {
        let (nan, minus_zero) = ("'NaN'::double", "'-0'::double");
        let long_list = (0..30).map(|i| format!("{}", 5 + i * 10)).collect::<Vec<_>>().join(", ");
        let mut filters = vec![
            "NOT $c <= 7".into(),
            "$c BETWEEN 2 AND 9".into(),
            "$c NOT BETWEEN 2 AND 9".into(),
            "$c NOT IN (5)".into(),
            "$c IS DISTINCT FROM 5".into(),
            "$c IS NULL".into(),
            "isnan($c)".into(),
            "-$c < -7".into(),
            format!("$c IN (5, {nan})"),
            format!("$c IN ({long_list})"),
            format!("$c IN ({long_list}, {nan})"),
            format!("$c IN ({long_list}, 0)"),
            format!("$c IN ({long_list}, {minus_zero})"),
        ];
        for value in ["5", "7", "0", minus_zero, nan] {
            filters.extend([">", ">=", "<", "<=", "=", "<>"].map(|op| format!("$c {op} {value}")));
        }
        let mut queries: Vec<String> =
            filters.iter().map(|f| format!("SELECT time, $c FROM $t WHERE {f} ORDER BY time")).collect();
        for order in ["", "NULLS FIRST", "NULLS LAST", "DESC", "DESC NULLS LAST"] {
            queries.extend([1, 5, 50].map(|k| format!("SELECT $c FROM $t ORDER BY $c {order} LIMIT {k}")));
        }
        // DataFusion skips by the least or greatest value so far only if nothing else is asked for.
        let extremes = ["min($c)", "max($c)", "min($c), max($c)", "min($c), max($c), count(DISTINCT $c)"];
        queries.extend(extremes.map(|values| format!("SELECT {values} FROM $t")));
        for values in ["(9)", "('NaN')", "('NaN'), ('2')", "('-NaN'), ('2')", "(0)", "('-0'), ('5')"] {
            let build = format!("(SELECT x::double AS x FROM (VALUES {values}) AS v(x)) AS v");
            queries.push(format!("SELECT time, $c FROM $t JOIN {build} ON $c = x ORDER BY time"));
        }
        queries
    }

    async fn rows(ctx: &SessionContext, sql: &str) -> RecordBatch {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let schema = batches.first().map_or_else(|| Arc::new(Schema::empty()), RecordBatch::schema);
        concat_batches(&schema, &batches).unwrap()
    }

    /// NaN is above every number, or below them with its sign bit set, and bounds leave it out: skipping by them must
    /// not lose it. Every answer is that of the same rows in memory, where nothing is skipped.
    #[tokio::test]
    async fn pruning_keeps_nan() {
        /// How the table's files are spread, whether manifests count NaN, whether footers come from the head, and which
        /// columns to ask for.
        const CASES: [(bool, bool, bool, &[&str]); 4] = [
            (true, true, false, &["value", "small"]),
            (true, true, true, &["value"]),
            (true, false, false, &["value"]),
            (false, true, false, &["value"]),
        ];
        for (apart, counts, from_head, columns) in CASES {
            let (warm, cold) = table_with_nan(apart, counts).await;
            let session = Session::new(if from_head { cold } else { warm });
            session.sql("SET datafusion.execution.target_partitions = 2").await.unwrap();
            let all = rows(session.context(), "SELECT * FROM iot.r").await;
            assert_eq!(all.num_rows(), values().iter().map(Vec::len).sum::<usize>());
            let memory = SessionContext::new();
            memory.register_batch("r", all).unwrap();
            for (query, column) in queries().iter().flat_map(|q| columns.iter().map(move |c| (q, c))) {
                let of = |table| query.replace("$t", table).replace("$c", column);
                let answer = rows(session.context(), &of("iot.r")).await;
                let expected = rows(&memory, &of("r")).await;
                let case = format!("{}, apart: {apart}, counts: {counts}, from the head: {from_head}", of("iot.r"));
                assert_eq!(answer.columns(), expected.columns(), "{case}");
            }
        }
    }

    /// What the documentation says of zeros and NaN ("NaN" on the page about querying).
    #[tokio::test]
    async fn zeros_and_nan_compare_as_documented() {
        let (lake, _store) = faulty_lake();
        let mut table = lake.create_table("iot.r", readings(&[]).schema().as_ref(), opts()).await.unwrap();
        let values = ["-0", "0", "1", "NaN", "-NaN"].map(|v| Some(v.parse::<f64>().unwrap()));
        table = table
            .append(&[readings(&(0..).zip(values).map(|(i, v)| (T0 + i, v)).collect::<Vec<_>>())], no_maintenance())
            .await
            .unwrap()
            .0;
        assert_eq!(table.files().await.unwrap().len(), 1);
        let session = Session::new(lake);
        for (filter, expected) in [
            ("value = 0", "-0 0"),
            ("value = '-0'::double", "-0 0"),
            ("value < 0", "-NaN"),
            ("value > '-0'::double", "1 NaN"),
            ("value IN (0, 2, 3)", "-0 0"),
            ("value IN (0, 2, 3, 4)", "-0 0"),
            ("value > 7", "NaN"),
            ("value = 'NaN'", "NaN"),
            ("isnan(value)", "-NaN NaN"),
        ] {
            let answer =
                rows(session.context(), &format!("SELECT value FROM iot.r WHERE {filter} ORDER BY value")).await;
            let answer = answer.columns().first().map_or(vec![], |c| c.as_primitive::<Float64Type>().values().to_vec());
            assert_eq!(answer.iter().map(|v| named(*v)).collect::<Vec<_>>().join(" "), expected, "{filter}");
        }
        for (query, expected) in [
            ("SELECT count(DISTINCT value) FROM iot.r", 4),
            ("SELECT count(*) FROM (SELECT value FROM iot.r GROUP BY value)", 4),
            ("SELECT count(*) FROM iot.r a JOIN iot.r b ON a.value = b.value", 7),
        ] {
            let count = rows(session.context(), query).await;
            assert_eq!(count.column(0).as_primitive::<Int64Type>().value(0), expected, "{query}");
        }
    }

    /// The two zeros are the same number, but not in the bounds of files, row groups, and pages, which are in the order
    /// of the bits: a file with one of them is read for the other, however a query asks.
    #[tokio::test]
    async fn no_file_with_the_other_zero_is_skipped() {
        let (lake, _store) = faulty_lake();
        let mut table = lake.create_table("iot.r", readings(&[]).schema().as_ref(), opts()).await.unwrap();
        for (day, values) in (0..).zip([[-0.0, -0.0], [0.0, 0.0], [-2.0, -0.0], [0.0, 2.0], [5.0, 6.0]]) {
            let rows: Vec<_> = (0..).zip(values).map(|(i, v)| (T0 + day * DAY + i, Some(v))).collect();
            table = table.append(&[readings(&rows)], no_maintenance()).await.unwrap().0;
        }
        assert_eq!(table.files().await.unwrap().len(), 5);
        let list = |zero: &str, values: usize| {
            let others = (1..values).map(|i| format!(", {}", i + 100));
            format!("$c IN ({zero}{})", others.collect::<String>())
        };
        let mut filters: Vec<String> =
            ["$c = 0", "$c = '-0'::double", "$c >= 0", "$c <= 0", "$c <= '-0'::double", "$c BETWEEN 0 AND 1", "$c < 0"]
                .map(String::from)
                .into();
        for values in [1, 3, 4, 20, 21, 100] {
            filters.extend([list("0", values), list("'-0'::double", values)]);
        }
        let joined = "SELECT r.time, z.$c FROM $t r JOIN (SELECT $c FROM $t WHERE time = $time) z ON r.$c = z.$c";
        let of_days = (0..2).map(|day| {
            let time = format!("to_timestamp_micros({})", T0 + day * DAY);
            format!("{} ORDER BY 1, 2", joined.replace("$time", &time))
        });
        let mut queries: Vec<String> =
            filters.iter().map(|f| format!("SELECT time, $c FROM $t WHERE {f} ORDER BY time")).collect();
        queries.extend(of_days);
        queries.extend(filters.iter().map(|f| format!("SELECT count(*), min($c), max($c) FROM $t WHERE {f}")));
        queries.extend(filters.iter().map(|f| {
            format!("SELECT device, last_value($c ORDER BY time) FROM $t WHERE {f} GROUP BY device ORDER BY device")
        }));
        for (pushdown, runtime) in [(false, true), (true, true), (false, false)] {
            let session = Session::new(lake.clone());
            for (setting, on) in [
                ("execution.parquet.pushdown_filters", pushdown),
                ("optimizer.enable_dynamic_filter_pushdown", runtime),
            ] {
                session.sql(&format!("SET datafusion.{setting} = {on}")).await.unwrap();
            }
            let all = rows(session.context(), "SELECT * FROM iot.r").await;
            assert_eq!(all.num_rows(), 10);
            let memory = SessionContext::new();
            memory.register_batch("r", all).unwrap();
            for (query, column) in queries.iter().flat_map(|q| ["value", "small"].map(|c| (q, c))) {
                let of = |table| query.replace("$t", table).replace("$c", column);
                let (answer, expected) = (rows(session.context(), &of("iot.r")).await, rows(&memory, &of("r")).await);
                assert_eq!(answer.columns(), expected.columns(), "pushdown: {pushdown}, {runtime}: {}", of("iot.r"));
            }
        }
        // A file without zeros is still skipped.
        let sql = format!("SELECT time FROM iot.r WHERE {}", list("0", 4).replace("$c", "value"));
        let scan = Session::new(lake).sql_with_stats(&sql).await.unwrap().stats.scan;
        assert_eq!((scan.files, scan.files_pruned), (5, 1));
    }

    /// A value with its sign, that of NaN included.
    fn named(value: f64) -> String {
        format!("{}{}", if value.is_sign_negative() { "-" } else { "" }, value.abs())
    }

    /// Up to 0.7.0, Timelake's files of a table with a nested column have no NaN counts, whether they hold NaN or not.
    /// They are read until compaction writes the counts, and files written now are skipped by theirs.
    #[tokio::test]
    async fn old_files_beside_a_nested_column_are_read() {
        let state = |rows: usize| {
            let sum = Arc::new(Field::new("sum", DataType::Float64, true));
            StructArray::from(vec![(sum, Arc::new(Float64Array::from(vec![0.0; rows])) as ArrayRef)])
        };
        let with_state = |values: &[f64]| {
            let rows: Vec<_> = (0..).zip(values).map(|(i, v)| (T0 + i, Some(*v))).collect();
            let columns = readings(&rows);
            let mut fields = columns.schema().fields().to_vec();
            fields.insert(1, Arc::new(Field::new("state", state(0).data_type().clone(), true)));
            let mut arrays = columns.columns().to_vec();
            arrays.insert(1, Arc::new(state(values.len())));
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
        };
        let (lake, _store) = faulty_lake();
        let options = TableOptions { series_key: vec![], ..opts() };
        let mut table = lake.create_table("iot.r", with_state(&[]).schema().as_ref(), options).await.unwrap();
        let day = i32::try_from(T0 / DAY).unwrap();
        for values in [[1.0, f64::NAN], [2.0, 3.0]] {
            table = append_without_nan_counts(&table, Some(day), with_state(&values)).await;
        }
        for values in [[4.0, f64::NAN], [5.0, 6.0]] {
            table = table.append(&[with_state(&values)], no_maintenance()).await.unwrap().0;
        }
        let session = Session::new(lake);
        let above = async || {
            let result = session.sql_with_stats("SELECT count(*) FROM iot.r WHERE value > 7").await.unwrap();
            let count = result.batches[0].column(0).as_primitive::<Int64Type>().value(0);
            (count, result.stats.scan.files, result.stats.scan.files_pruned)
        };
        assert_eq!(above().await, (2, 4, 1), "only the new file without NaN is skipped");

        let (table, _) = table.maintain(MaintainOptions::default()).await.unwrap();
        let value = table.metadata().current_schema().field_id_by_name("value").unwrap();
        let files = table.files().await.unwrap();
        let counts: Vec<_> = files.iter().map(|f| f.data_file.nan_value_counts().get(&value).copied()).collect();
        assert_eq!(counts, [Some(2)]);
        assert_eq!(above().await, (2, 1, 0));
    }

    /// Files whose bounds on a float series key don't overlap can still hold the same key, if it is NaN.
    #[tokio::test]
    async fn a_nan_key_is_deduplicated() {
        let (lake, _store) = faulty_lake();
        let mut options = opts();
        options.series_key = vec!["value".into()];
        let mut table = lake.create_table("iot.r", readings(&[]).schema().as_ref(), options).await.unwrap();
        for number in [1.0, 5.0] {
            let rows = readings(&[(T0, Some(number)), (T0, Some(f64::NAN))]);
            table = table.append(&[rows], no_maintenance()).await.unwrap().0;
        }
        let count = rows(Session::new(lake).context(), "SELECT count(*) FROM iot.r").await;
        assert_eq!(count.column(0).as_primitive::<Int64Type>().values(), &[3]);
    }

    #[test]
    fn bounds_convert_to_the_column_type() {
        let utc = Some(Arc::from(timelake_format::rows::UTC));
        let cases = [
            (Datum::bool(true), DataType::Boolean, ScalarValue::Boolean(Some(true))),
            (Datum::int(7), DataType::Int32, ScalarValue::Int32(Some(7))),
            (Datum::date(20_000), DataType::Date32, ScalarValue::Date32(Some(20_000))),
            (Datum::long(-3), DataType::Int64, ScalarValue::Int64(Some(-3))),
            (
                Datum::timestamptz_micros(1_700_000_000_000_000),
                DataType::Timestamp(TimeUnit::Microsecond, utc.clone()),
                ScalarValue::TimestampMicrosecond(Some(1_700_000_000_000_000), utc.clone()),
            ),
            (
                Datum::timestamp_micros(5),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                ScalarValue::TimestampMicrosecond(Some(5), None),
            ),
            (
                Datum::timestamp_nanos(5),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                ScalarValue::TimestampNanosecond(Some(5), None),
            ),
            (Datum::float(0.5_f32), DataType::Float32, ScalarValue::Float32(Some(0.5))),
            (Datum::double(1.5), DataType::Float64, ScalarValue::Float64(Some(1.5))),
            (Datum::string("truck_1"), DataType::Utf8, ScalarValue::Utf8(Some("truck_1".into()))),
        ];
        for (datum, dt, expected) in cases {
            assert_eq!(datum_to_scalar(&datum, &dt), Some(expected), "{datum:?} as {dt}");
        }
    }

    #[test]
    fn mismatched_or_unsupported_types_are_not_used() {
        assert_eq!(datum_to_scalar(&Datum::int(7), &DataType::Int64), None);
        assert_eq!(datum_to_scalar(&Datum::long(7), &DataType::Timestamp(TimeUnit::Millisecond, None)), None);
        assert_eq!(datum_to_scalar(&Datum::string("x"), &DataType::LargeUtf8), None);
        assert_eq!(datum_to_scalar(&Datum::double(1.0), &DataType::Float32), None);
    }
}
