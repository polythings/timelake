use arrow::array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{Field, Schema};

use super::*;
use crate::testing::{answer, faulty_lake, no_maintenance};
use crate::{Session, TableOptions};

const HALF_HOUR: i64 = 1_800_000_000;
/// Three days from 2026-03-28 and three from 2026-10-24, in UTC. In the night of each second one, Berlin changes its clock.
const STARTS: [i64; 2] = [1_774_656_000_000_000, 1_792_800_000_000_000];

/// Conditions, and for how many rows DuckDB 2.0.1 with `SET TimeZone = 'UTC'` finds them true, and the sum of their `id`.
const ANSWERS: &[(&str, i64, i64)] = &[
    ("time {Berlin} >= TIMESTAMP '2026-03-29 00:00:00' AND time {Berlin} < TIMESTAMP '2026-03-30 00:00:00'", 46, 3151),
    ("time {Berlin} >= '2026-10-25' AND time {Berlin} < '2026-10-26'", 50, 10625),
    ("time {Berlin} BETWEEN TIMESTAMP '2026-10-25 00:00:00' AND TIMESTAMP '2026-10-25 12:00:00'", 27, 5427),
    ("date_trunc('day', time {Berlin}) = TIMESTAMP '2026-03-29 00:00:00'", 46, 3151),
    ("time >= TIMESTAMP '2026-10-25 00:00:00' {Berlin} AND time < TIMESTAMP '2026-10-26 00:00:00' {Berlin}", 50, 10625),
    ("time {Berlin} = TIMESTAMP '2026-07-01 12:00:00'", 0, 0),
    ("time {Berlin} = TIMESTAMP '2026-10-25 12:00:00'", 1, 214),
    ("time {Berlin} <> TIMESTAMP '2026-10-25 12:00:00'", 287, 41114),
    ("time {Berlin} IN (TIMESTAMP '2026-10-25 12:00:00', TIMESTAMP '2026-03-29 12:30:00')", 2, 283),
    ("time {Berlin} = TIMESTAMP '2026-10-25 02:30:00'", 2, 388),
    ("time {Berlin} < TIMESTAMP '2026-10-25 02:30:00'", 194, 18722),
    ("time {Berlin} <= TIMESTAMP '2026-10-25 02:30:00'", 196, 19110),
    ("time {Berlin} > TIMESTAMP '2026-10-25 02:30:00'", 92, 22218),
    ("time {Berlin} >= TIMESTAMP '2026-10-25 02:30:00'", 94, 22606),
    ("time {Berlin} = TIMESTAMP '2026-03-29 02:30:00'", 0, 0),
    ("time {Berlin} < TIMESTAMP '2026-03-29 02:30:00'", 50, 1225),
    ("time {Berlin} <= TIMESTAMP '2026-03-29 02:30:00'", 50, 1225),
    ("time {Berlin} > TIMESTAMP '2026-03-29 02:30:00'", 238, 40103),
    ("time {Berlin} >= TIMESTAMP '2026-03-29 02:30:00'", 238, 40103),
    ("time {Berlin} <> TIMESTAMP '2026-03-29 02:30:00'", 288, 41328),
    ("time {Berlin} = TIMESTAMP '2026-03-29 03:00:00'", 1, 50),
    ("time {Berlin} < TIMESTAMP '2026-03-29 03:00:00'", 50, 1225),
    ("time {Berlin} <= TIMESTAMP '2026-03-29 03:00:00'", 51, 1275),
    ("time {Berlin} > TIMESTAMP '2026-03-29 03:00:00'", 237, 40053),
    ("time {Berlin} >= TIMESTAMP '2026-03-29 03:00:00'", 238, 40103),
    ("time AT TIME ZONE 'America/Havana' >= TIMESTAMP '2026-10-25 12:00:00'", 64, 16352),
    (
        "plain AT TIME ZONE 'UTC' {Berlin} >= TIMESTAMP '2026-10-25 00:00:00' AND plain AT TIME ZONE 'UTC' {Berlin} < TIMESTAMP '2026-10-26 00:00:00'",
        50,
        10625,
    ),
    (
        "plain >= TIMESTAMP '2026-10-25 00:00:00' {Berlin} AND plain < TIMESTAMP '2026-10-26 00:00:00' {Berlin}",
        50,
        10625,
    ),
    ("plain BETWEEN TIMESTAMP '2026-10-25 00:00:00' {Berlin} AND TIMESTAMP '2026-10-25 12:00:00' {Berlin}", 27, 5427),
    ("plain IN (TIMESTAMP '2026-10-25 12:00:00' {Berlin}, TIMESTAMP '2026-03-29 12:30:00')", 2, 287),
    (
        "plain {Berlin} >= TIMESTAMP '2026-03-29 00:00:00' AND plain {Berlin} < TIMESTAMP '2026-03-30 00:00:00'",
        50,
        3725,
    ),
    ("plain {Berlin} >= '2026-10-25' AND plain {Berlin} < '2026-10-26'", 46, 10051),
    ("plain {Berlin} >= DATE '2026-10-25' AND plain {Berlin} < DATE '2026-10-26'", 46, 10051),
    ("plain {Berlin} < time", 288, 41328),
    ("plain {Berlin} = plain - INTERVAL '2 hours'", 142, 17679),
    ("plain = time", 288, 41328),
    ("date_part('hour', time {Berlin}) = 2", 12, 1746),
    ("date_part('hour', plain AT TIME ZONE 'UTC' {Berlin}) = 2", 12, 1746),
];

/// Rows of every half hour of [`STARTS`]: `id`, `time` with a zone, and the same as `plain` without one.
fn rows() -> RecordBatch {
    let times: Vec<i64> = STARTS.iter().flat_map(|start| (0..144).map(move |i| start + i * HALF_HOUR)).collect();
    let plain = TimestampMicrosecondArray::from(times);
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())), false),
        Field::new("plain", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]);
    let ids = Int64Array::from_iter_values(0..288);
    let columns = vec![Arc::new(ids) as _, Arc::new(plain.clone().with_timezone(UTC)) as _, Arc::new(plain) as _];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

/// A lake with [`rows`] in `t`, by days of `time`, and in `p`, by days of `plain`.
async fn lake_of_days() -> Session {
    let (lake, _) = faulty_lake();
    for (name, time) in [("t", "time"), ("p", "plain")] {
        let options = TableOptions { time_column: Some(time.into()), ..TableOptions::default() };
        let table = lake.create_table(name, &rows().schema(), options).await.unwrap();
        table.append(&[rows()], no_maintenance()).await.unwrap();
    }
    Session::new(lake)
}

fn in_berlin(sql: &str) -> String {
    sql.replace("{Berlin}", "AT TIME ZONE 'Europe/Berlin'")
}

/// The first row of `sql`, which has two numbers.
async fn two(s: &Session, sql: &str) -> (i64, i64) {
    let rows = s.sql(sql).await.unwrap().collect().await.unwrap();
    let number = |i: usize| rows[0].column(i).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    (number(0), number(1))
}

#[tokio::test]
async fn filters_by_local_time_find_the_same_rows_as_duckdb() {
    let s = lake_of_days().await;
    let mut wrong = vec![];
    for table in ["t", "p"] {
        for (condition, count, sum) in ANSWERS {
            let condition = in_berlin(condition);
            let sums = "count(*), coalesce(sum(id), 0)";
            for sql in [
                format!("SELECT {sums} FROM {table} WHERE {condition}"),
                // The same without a filter that files are skipped by.
                format!("SELECT {sums} FROM (SELECT id, {condition} AS found FROM {table}) WHERE found"),
            ] {
                let found = two(&s, &sql).await;
                if found != (*count, *sum) {
                    wrong.push(format!("{sql}: {found:?}, not {:?}", (count, sum)));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Days of 23 and 25 hours among them, as DuckDB has them.
#[tokio::test]
async fn local_days_over_a_change_of_the_clock() {
    let s = lake_of_days().await;
    let days = [
        ("2026-03-28T00:00:00", "2026-03-27T23:00:00Z", 46, 1035),
        ("2026-03-29T00:00:00", "2026-03-28T23:00:00Z", 46, 3151),
        ("2026-03-30T00:00:00", "2026-03-29T22:00:00Z", 48, 5544),
        ("2026-03-31T00:00:00", "2026-03-30T22:00:00Z", 4, 566),
        ("2026-10-24T00:00:00", "2026-10-23T22:00:00Z", 44, 7282),
        ("2026-10-25T00:00:00", "2026-10-24T22:00:00Z", 50, 10625),
        ("2026-10-26T00:00:00", "2026-10-25T23:00:00Z", 48, 12552),
        ("2026-10-27T00:00:00", "2026-10-26T23:00:00Z", 2, 573),
    ];
    for (time, table) in [("time", "t"), ("plain AT TIME ZONE 'UTC'", "p")] {
        for day in ["date_trunc('day', {} {Berlin})", "time_bucket(INTERVAL '1 day', {} {Berlin})"] {
            let day = in_berlin(&day.replace("{}", time));
            let start = in_berlin(&format!("arrow_cast({day} {{Berlin}}, 'Timestamp(Microsecond, Some(\"UTC\"))')"));
            let sql = format!(
                "SELECT {day} AS day, {start} AS start, count(*) AS n, sum(id) AS ids FROM {table} GROUP BY 1 ORDER BY 1"
            );
            let expected = days.map(|(day, start, n, ids)| format!("('{day}', '{start}', {n}, {ids})")).join(", ");
            let expected = format!(
                "SELECT CAST(a AS TIMESTAMP) AS day, arrow_cast(b, 'Timestamp(Microsecond, Some(\"UTC\"))') AS start, \
                 c AS n, d AS ids FROM (VALUES {expected}) AS v(a, b, c, d) ORDER BY 1"
            );
            assert_eq!(answer(&s, &sql).await.unwrap(), answer(&s, &expected).await.unwrap(), "{sql}");
        }
    }
}

/// A filter on the local time opens the same files as one on the time, and a rollup answers it.
#[tokio::test]
async fn files_are_skipped_and_rollups_used_by_local_time() {
    let s = lake_of_days().await;
    let of_the_day = "count(*) AS n, sum(id) AS ids";
    for (table, time, local) in [("t", "time", "time {Berlin}"), ("p", "plain", "plain AT TIME ZONE 'UTC' {Berlin}")] {
        let filters = [
            format!("{local} >= TIMESTAMP '2026-10-25 00:00:00' AND {local} < TIMESTAMP '2026-10-26 00:00:00'"),
            format!("{local} >= '2026-10-25' AND {local} < '2026-10-26'"),
            format!("date_trunc('day', {local}) = TIMESTAMP '2026-10-25 00:00:00'"),
            format!(
                "{time} >= TIMESTAMP '2026-10-25 00:00:00' {{Berlin}} AND {time} < TIMESTAMP '2026-10-26 00:00:00' {{Berlin}}"
            ),
        ];
        let sql = |filter: &str| in_berlin(&format!("SELECT {of_the_day} FROM {table} WHERE {filter}"));
        for filter in &filters {
            let result = s.sql_with_stats(&sql(filter)).await.unwrap();
            assert_eq!(result.stats.scan.files_opened, 2, "{filter}");
        }
        let hours = format!(
            "CREATE MATERIALIZED ROLLUP {table}_hour AS SELECT time_bucket(INTERVAL '1 hour', {time}) AS bucket, \
             {of_the_day} FROM {table} GROUP BY 1"
        );
        answer(&s, &hours).await.unwrap();
        for filter in &filters {
            let plan = answer(&s, &format!("EXPLAIN {}", sql(filter))).await.unwrap();
            assert!(plan.contains(&format!("{table}_hour")), "{filter}\n{plan}");
            assert_eq!(two(&s, &sql(filter)).await, (50, 10625), "{filter}");
        }
    }
}

#[test]
fn the_range_of_a_local_time() {
    let at = |text: &str| DateTime::parse_from_rfc3339(text).unwrap().timestamp();
    for (zone, wanted, range) in [
        ("Europe/Berlin", "2026-07-01T12:00:00Z", Some(("2026-07-01T10:00:00Z", 1))),
        ("+05:30", "2026-07-01T12:00:00Z", Some(("2026-07-01T06:30:00Z", 1))),
        // Skipped, and twice.
        ("Europe/Berlin", "2026-03-29T02:30:00Z", Some(("2026-03-29T01:00:00Z", 0))),
        ("Europe/Berlin", "2026-10-25T02:30:00Z", None),
        ("Europe/Berlin", "2026-10-25T01:59:59Z", Some(("2026-10-24T23:59:59Z", 1))),
        ("Europe/Berlin", "2026-10-25T03:00:00Z", Some(("2026-10-25T02:00:00Z", 1))),
        // A day that begins at 01:00, one whose midnight comes twice, and one that there wasn't.
        ("Africa/Cairo", "2026-04-24T00:00:00Z", Some(("2026-04-23T22:00:00Z", 0))),
        ("America/Havana", "2026-11-01T00:00:00Z", None),
        ("Pacific/Apia", "2011-12-30T00:00:00Z", Some(("2011-12-30T10:00:00Z", 0))),
    ] {
        let zone: Tz = zone.parse().unwrap();
        for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            let found = at_local_time(at(wanted) * per_second(unit), zone, unit);
            let range = range.map(|(first, wide)| (at(first) * per_second(unit), at(first) * per_second(unit) + wide));
            assert_eq!(found, range, "{wanted} in {zone:?} by {unit:?}");
        }
    }
    // Nothing overflows.
    for value in [i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX] {
        for unit in [TimeUnit::Second, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            at_local_time(value, "Europe/Berlin".parse().unwrap(), unit);
        }
    }
}
