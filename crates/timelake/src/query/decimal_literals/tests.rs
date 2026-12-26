use std::sync::Arc;

use arrow::array::{Array, AsArray, Decimal128Array, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};

use super::*;
use crate::testing::{answer, faulty_lake, no_maintenance};
use crate::{Session, TableOptions};

/// `(id, price decimal(10, 2), fine decimal(38, 9))`, each a file of its own. The numbers are without their points.
const ROWS: [(i32, Option<i128>, Option<i128>); 9] = [
    (1, Some(123_456_789), Some(1_234_567_890_000_000)),
    (2, Some(-123_456_789), Some(-1)),
    (3, Some(1_00), Some(1_005_000_000)),
    (4, Some(1_01), Some(1_004_999_999)),
    (5, Some(70), Some(700_000_000)),
    (6, Some(9_999_999_999), Some(12_345_678_901_234_567_890_123_456_789)),
    (7, Some(100_000_000), Some(1_000_000_000_000_001)),
    (8, Some(-1), Some(123_456_789_012_345)),
    (9, None, None),
];

/// Conditions, and the ids of the rows for which DuckDB 2.0.1 finds them true.
const ANSWERS: &[(&str, &[i32])] = &[
    ("price = 1234567.89", &[1]),
    ("1234567.89 = price", &[1]),
    ("price <> 1234567.89", &[2, 3, 4, 5, 6, 7, 8]),
    ("price < 1234567.89", &[2, 3, 4, 5, 7, 8]),
    ("price <= 1234567.89", &[1, 2, 3, 4, 5, 7, 8]),
    ("price > 1234567.89", &[6]),
    ("price >= 1234567.89", &[1, 6]),
    ("1234567.89 > price", &[2, 3, 4, 5, 7, 8]),
    ("price = -1234567.89", &[2]),
    ("price > -1234567.89", &[1, 3, 4, 5, 6, 7, 8]),
    ("price = -(1234567.89)", &[2]),
    ("price IS DISTINCT FROM 1234567.89", &[2, 3, 4, 5, 6, 7, 8, 9]),
    ("price IS NOT DISTINCT FROM 1234567.89", &[1]),
    ("price BETWEEN 0.70 AND 1234567.89", &[1, 3, 4, 5, 7]),
    ("price NOT BETWEEN 0.70 AND 1234567.89", &[2, 6, 8]),
    ("1234567.89 BETWEEN price AND fine", &[1]),
    ("price IN (0.7, 1234567.89)", &[1, 5]),
    ("price NOT IN (0.7, 1234567.89)", &[2, 3, 4, 6, 7, 8]),
    ("price IN (0.7, 1234567.89, NULL)", &[1, 5]),
    ("1234567.89 IN (price, fine)", &[1]),
    // More digits than the column has: nothing is rounded.
    ("price = 1.005", &[]),
    ("price <> 1.005", &[1, 2, 3, 4, 5, 6, 7, 8]),
    ("price > 1.005", &[1, 4, 6, 7]),
    ("price >= 1.005", &[1, 4, 6, 7]),
    ("price < 1.005", &[2, 3, 5, 8]),
    ("price <= 1.005", &[2, 3, 5, 8]),
    ("price BETWEEN 1.001 AND 1.009", &[]),
    ("price IN (1.005, 1.01)", &[4]),
    ("price = 1e6", &[7]),
    ("price > 1.5e6", &[6]),
    ("price = 0.7", &[5]),
    ("price < 1e20", &[1, 2, 3, 4, 5, 6, 7, 8]),
    ("price > 1e-20", &[1, 3, 4, 5, 6, 7]),
    ("fine = 1234567.89", &[1]),
    ("fine = 1.005", &[3]),
    ("fine < 1.005", &[2, 4, 5]),
    // 39 digits and more, for both sides of the point.
    ("fine > 1.0049999995", &[1, 3, 6, 7, 8]),
    ("fine = 123456.789012345", &[8]),
    ("fine >= 123456.789012345", &[1, 6, 7, 8]),
    ("fine > 1e-9", &[1, 3, 4, 5, 6, 7, 8]),
    ("fine >= -1e-9", &[1, 2, 3, 4, 5, 6, 7, 8]),
    ("fine < -0.00000000099", &[2]),
    ("fine > 1e-40", &[1, 3, 4, 5, 6, 7, 8]),
    ("fine > 12345678901234.5", &[6]),
    ("fine = 1000000.000000001", &[7]),
    // What isn't a decimal compared with a literal stays as it is.
    ("price * 1.0 > 1234567.5", &[1, 6]),
    ("CASE price WHEN 1234567.89 THEN true WHEN 0.7 THEN true ELSE false END", &[1, 5]),
    ("CASE WHEN price > 1234567.88 THEN true ELSE false END", &[1, 6]),
    ("price + 0 = 1234567.89", &[1]),
];

fn decimals(values: impl Iterator<Item = Option<i128>>, precision: u8, scale: i8) -> Arc<dyn Array> {
    Arc::new(values.collect::<Decimal128Array>().with_precision_and_scale(precision, scale).unwrap())
}

fn prices(rows: &[(i32, Option<i128>, Option<i128>)]) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("price", DataType::Decimal128(10, 2), true),
        Field::new("fine", DataType::Decimal128(38, 9), true),
    ]);
    let ids = Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0)));
    let columns = vec![ids as _, decimals(rows.iter().map(|r| r.1), 10, 2), decimals(rows.iter().map(|r| r.2), 38, 9)];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

/// A lake with [`ROWS`] in `t`, which has a file for each, and in `one`, which has one for all.
async fn lake_of_prices() -> Session {
    let (lake, _) = faulty_lake();
    for (name, files) in [("t", ROWS.chunks(1)), ("one", ROWS.chunks(ROWS.len()))] {
        let mut table = lake.create_table(name, &prices(&ROWS).schema(), TableOptions::default()).await.unwrap();
        for rows in files {
            table = table.append(&[prices(rows)], no_maintenance()).await.unwrap().0;
        }
    }
    Session::new(lake)
}

async fn ids(s: &Session, sql: &str) -> Vec<i32> {
    let rows = s.sql(sql).await.unwrap().collect().await.unwrap();
    rows.iter().flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec()).collect()
}

#[tokio::test]
async fn a_decimal_is_compared_with_the_number_in_the_query() {
    let s = lake_of_prices().await;
    for table in ["t", "one"] {
        for (condition, expected) in ANSWERS {
            let found = ids(&s, &format!("SELECT id FROM {table} WHERE {condition} ORDER BY id")).await;
            assert_eq!(&found, expected, "WHERE {condition} on {table}");
            // The same without a filter that files are skipped by.
            let sql = format!("SELECT id FROM (SELECT id, {condition} AS found FROM {table}) WHERE found ORDER BY id");
            assert_eq!(&ids(&s, &sql).await, expected, "SELECT {condition} on {table}");
        }
    }
}

/// By the statistics in the footers. Timelake doesn't use a decimal's bounds in the table's metadata yet.
#[tokio::test]
async fn row_groups_are_skipped_by_the_number_in_the_query() {
    let s = lake_of_prices().await;
    for (condition, read) in [
        ("price = 1234567.89", 1),
        ("price > 1234567.89", 1),
        ("price >= 1234567.89", 2),
        ("price > 1.005", 4),
        ("price IN (0.7, 1.01)", 2),
        ("price BETWEEN 0.5 AND 1.005", 2),
        ("fine >= 123456.789012345", 4),
    ] {
        let stats = s.sql_with_stats(&format!("SELECT id FROM t WHERE {condition}")).await.unwrap().stats;
        assert_eq!(stats.scan.row_groups_read, read, "{condition}: {stats:?}");
    }
}

#[tokio::test]
async fn joins_groups_and_subqueries_compare_numbers_as_they_are_written() {
    let s = lake_of_prices().await;
    for (sql, expected) in [
        ("SELECT a.id FROM t a JOIN t b ON a.id = b.id AND a.price = 1234567.89", vec![1]),
        ("SELECT a.id FROM t a JOIN t b ON a.id + 1 = b.id AND b.price = -1234567.89", vec![1]),
        (
            "SELECT a.id FROM t a LEFT JOIN t b ON a.id = b.id AND b.price >= 1234567.89 WHERE b.id IS NOT NULL ORDER BY 1",
            vec![1, 6],
        ),
        ("SELECT id FROM t GROUP BY id HAVING max(price) = 1234567.89", vec![1]),
        ("SELECT id FROM t WHERE EXISTS (SELECT 1 FROM one WHERE t.price = 1234567.89 AND one.id = t.id)", vec![1]),
        ("SELECT id FROM t WHERE id IN (SELECT id FROM one WHERE price = 1234567.89)", vec![1]),
        ("WITH c AS (SELECT * FROM t) SELECT id FROM c WHERE price = 1234567.89", vec![1]),
        ("SELECT CAST(count(*) FILTER (WHERE price = 1234567.89) AS INT) FROM t", vec![1]),
        ("SELECT id FROM t ORDER BY price = 1234567.89 DESC NULLS LAST, id LIMIT 1", vec![1]),
    ] {
        assert_eq!(ids(&s, sql).await, expected, "{sql}");
    }
}

#[tokio::test]
async fn the_names_of_columns_stay_the_same() {
    let s = lake_of_prices().await;
    let sql = "SELECT price = 1234567.89, count(*) FROM t GROUP BY price = 1234567.89";
    let names: Vec<String> = s.sql(sql).await.unwrap().schema().fields().iter().map(|f| f.name().clone()).collect();
    let rows = s.sql(sql).await.unwrap().collect().await.unwrap();
    let found: Vec<String> = rows[0].schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!((names[0].as_str(), &found), ("t.price = Float64(1234567.89)", &names));
}

/// A parameter has no text. It counts as the shortest one, which is what Python and JavaScript print, too.
#[tokio::test]
async fn a_parameter_counts_as_the_number_it_is_printed_as() {
    let s = lake_of_prices().await;
    for (value, expected) in [(1_234_567.89, vec![1]), (0.7, vec![5]), (7.0 / 10.0, vec![5]), (0.8 - 0.1, vec![])] {
        let query = s.sql("SELECT id FROM t WHERE price = $1").await.unwrap();
        let rows = query.with_param_values(vec![ScalarValue::from(value)]).unwrap().collect().await.unwrap();
        let found: Vec<i32> =
            rows.iter().flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec()).collect();
        assert_eq!(found, expected, "{value}");
    }
}

/// Up to 15 digits, a decimal is the number whose text was read as a `double`.
#[test]
fn numbers_of_15_digits_are_what_their_text_says() {
    use rand::{RngExt, SeedableRng};
    let mut random = rand::rngs::StdRng::seed_from_u64(1);
    let with = Digits { before_the_point: 20, after_the_point: 10 };
    for _ in 0..20_000 {
        let digits = random.random_range(1..=15);
        let number = random.random_range(0..10_i128.pow(digits));
        let after = random.random_range(0..=18_u32);
        let sign = if random.random_bool(0.5) { "-" } else { "" };
        let text = format!("{sign}{number}e-{after}");
        let Some(ScalarValue::Decimal128(Some(found), _, scale)) = as_written(text.parse().unwrap(), with) else {
            panic!("{text} isn't a decimal of 38 digits");
        };
        // The same number, in the digits that were written.
        let missing = 18 - u32::try_from(scale).unwrap();
        let expected = number * 10_i128.pow(18 - after) * if sign == "-" { -1 } else { 1 };
        assert_eq!(found * 10_i128.pow(missing), expected, "{text}");
    }
}

#[test]
fn a_number_with_too_many_digits_stays_a_double() {
    let with = Digits { before_the_point: 8, after_the_point: 2 };
    let digits = |value| as_written(value, with).map(|decimal| decimal.data_type());
    assert_eq!(digits(0.0), Some(DataType::Decimal128(1, 0)));
    assert_eq!(digits(-0.0), Some(DataType::Decimal128(1, 0)));
    assert_eq!(digits(0.005), Some(DataType::Decimal128(3, 3)));
    assert_eq!(digits(1e35), Some(DataType::Decimal128(36, 0)));
    assert_eq!(digits(1e36), Some(DataType::Decimal256(37, 0)));
    assert_eq!(digits(1e73), Some(DataType::Decimal256(74, 0)));
    assert_eq!(digits(1e-68), Some(DataType::Decimal256(68, 68)));
    for value in [1e74, 1e300, 1e-69, f64::MIN_POSITIVE, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert_eq!(digits(value), None, "{value}");
    }
}

#[tokio::test]
async fn numbers_that_are_compared_with_doubles_stay_doubles() {
    let s = lake_of_prices().await;
    let sql = "SELECT id FROM (SELECT id, CAST(price AS DOUBLE) AS d FROM t) WHERE d > 1e300 OR d = 0.7";
    assert_eq!(ids(&s, sql).await, [5]);
    // DataFusion has no decimal for it either.
    let too_large = answer(&s, "SELECT id FROM t WHERE price > 1e300").await.unwrap_err();
    assert!(too_large.to_string().contains("Overflowing on 1e300"), "{too_large}");
}
