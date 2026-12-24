//! Tables with a float column in the series key. Files and merges order such a column by its bits, which puts `-0.0`
//! before `0.0`; SQL takes the two for equal.
#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::util::pretty::pretty_format_batches;
use common::{DAY, T0, no_maintenance, opts, temp_lake};
use timelake::datafusion::prelude::SessionContext;
use timelake::{Lake, Session, TableOptions};

/// The key's values.
const LEVELS: [f64; 7] = [-0.0, 0.0, -1.5, 2.5, f64::NAN, f64::INFINITY, 1e-300];
/// Times per level and day: more than there are rows in a batch, so each zero's rows come in batches of their own.
const TIMES: i64 = 400;
const BATCH_ROWS: i64 = 128;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("site", DataType::Int32, false),
        Field::new("level", DataType::Float64, true),
        Field::new("value", DataType::Float64, true),
    ]))
}

/// A row's site, the bits of its level, and its time, with its value.
type Rows = BTreeMap<(i32, u64, i64), f64>;

/// Every level at each time of `day`, from the `from`th on.
fn readings(day: i64, from: i64, value: f64) -> Rows {
    let times = (from..TIMES).flat_map(|i| LEVELS.map(|level| (i, level)));
    times.map(|(i, level)| ((i32::from(level > 2.0), level.to_bits(), T0 + day * DAY + i * 1_000_000), value)).collect()
}

fn batch(rows: &Rows) -> RecordBatch {
    let times = TimestampMicrosecondArray::from_iter_values(rows.keys().map(|k| k.2)).with_timezone("UTC");
    let sites = Int32Array::from_iter_values(rows.keys().map(|k| k.0));
    let levels = Float64Array::from_iter_values(rows.keys().map(|k| f64::from_bits(k.1)));
    let values = Float64Array::from_iter_values(rows.values().copied());
    RecordBatch::try_new(schema(), vec![Arc::new(times), Arc::new(sites), Arc::new(levels), Arc::new(values)]).unwrap()
}

const QUERIES: [&str; 16] = [
    "SELECT level, time, count(*), sum(value) FROM $t GROUP BY level, time",
    "SELECT time, level, count(*), sum(value) FROM $t GROUP BY time, level",
    "SELECT site, level, time, count(*), sum(value) FROM $t GROUP BY site, level, time",
    "SELECT level, date_bin(INTERVAL '1 hour', time) AS hour, count(*), sum(value) FROM $t GROUP BY level, hour",
    "SELECT site, time, count(*), sum(value) FROM $t GROUP BY site, time",
    "SELECT level, count(*), sum(value), min(time), max(time) FROM $t GROUP BY level",
    "SELECT site, level, count(*) FROM $t GROUP BY site, level",
    "SELECT count(*), sum(value) FROM $t",
    "SELECT count(*), sum(value) FROM $t WHERE level = 0",
    "SELECT time, count(*), sum(value) FROM $t WHERE level = 0 GROUP BY time",
    "SELECT level, time, count(*), sum(value) FROM $t WHERE level = '-0'::double AND site = 0 GROUP BY level, time",
    "SELECT level, time, count(*), sum(value) FROM $t WHERE level IN (0, 2.5) GROUP BY level, time",
    "SELECT count(*), sum(value) FROM $t WHERE level < 1e-200",
    "SELECT count(*), sum(a.value) FROM $t AS a JOIN $t AS b ON a.level = b.level AND a.time = b.time",
    "SELECT count(*) FROM (SELECT DISTINCT level, time FROM $t)",
    "SELECT max(n), sum(n) FROM (SELECT row_number() OVER (PARTITION BY site, level ORDER BY time) AS n FROM $t)",
];

/// The rows of a query's answer as text, sorted: with one text for both zeros.
async fn answer(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let text = |b: &RecordBatch| {
        let columns = b.columns().iter().map(|c| cast(c, &DataType::Utf8).unwrap()).collect::<Vec<_>>();
        let batch = RecordBatch::try_from_iter((0..).map(|i: usize| i.to_string()).zip(columns)).unwrap();
        pretty_format_batches(&[batch]).unwrap().to_string().replace("-0.0 ", "0.0 ")
    };
    let mut rows: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            text(b).lines().skip(3).map(|l| l.split_whitespace().collect::<Vec<_>>().join(" ")).collect::<Vec<_>>()
        })
        .filter(|l| !l.starts_with('+'))
        .collect();
    rows.sort();
    rows
}

async fn assert_answers(lake: &Lake, rows: &Rows, what: &str) {
    let memory = SessionContext::new();
    memory.register_batch("r", batch(rows)).unwrap();
    let mut expected = vec![];
    for query in QUERIES {
        expected.push(answer(&memory, &query.replace("$t", "r")).await);
    }
    let mut wrong = vec![];
    for (partitions, strategy) in [(1, "merge"), (2, "merge"), (3, "keys-first"), (8, "merge")] {
        let session = Session::new(lake.clone());
        session.sql(&format!("SET datafusion.execution.target_partitions = {partitions}")).await.unwrap();
        session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
        session.sql(&format!("SET datafusion.execution.batch_size = {BATCH_ROWS}")).await.unwrap();
        for (query, expected) in QUERIES.iter().zip(&expected) {
            let found = answer(session.context(), &query.replace("$t", "iot.r")).await;
            if &found != expected {
                let i = found.iter().zip(expected).position(|(a, b)| a != b).unwrap_or(found.len().min(expected.len()));
                let (n, m) = (found.len(), expected.len());
                wrong.push(format!(
                    "{partitions} {strategy} {query}: {n} rows, not {m}; {:?}, not {:?}",
                    found.get(i),
                    expected.get(i)
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{what}:\n{}", wrong.join("\n"));
}

/// A file, two that share keys, another one beside them, and one compacted file for each day.
#[tokio::test(flavor = "multi_thread")]
async fn both_zeros_are_one_group() {
    for key in [&["level"][..], &["site", "level"], &["level", "site"]] {
        let (_dir, lake) = temp_lake();
        let options = TableOptions { series_key: key.iter().map(ToString::to_string).collect(), ..opts() };
        let mut table = lake.create_table("iot.r", &schema(), options).await.unwrap();
        let mut all = Rows::new();
        for (what, day, from, value) in
            [("one file", 0, 0, 1.0), ("copies", 0, 150, 2.0), ("copies, and a file without", 1, 0, 4.0)]
        {
            let rows = readings(day, from, value);
            table = table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
            all.extend(rows);
            assert_answers(&lake, &all, &format!("{key:?}, {what}")).await;
        }
        table.maintain(timelake::MaintainOptions::default()).await.unwrap();
        assert_answers(&lake, &all, &format!("{key:?}, compacted")).await;
    }
}
