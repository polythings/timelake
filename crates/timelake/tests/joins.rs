//! Random joins of small tables, compared with nested loops over their rows.
#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::util::display::array_value_to_string;
use common::{no_maintenance, session, temp_lake};
use futures::StreamExt;
use timelake::{Lake, Session, TableOptions};

const TABLES: usize = 5;
/// Two whole numbers and a time.
const COLUMNS: [&str; 3] = ["k", "v", "at"];
const TIME: usize = 2;
const HOUR: i64 = 3_600_000_000;
const ZONES: [&str; 3] = ["UTC", "America/Denver", "+05:30"];
/// Queries per run.
const SEEDS: u64 = 600;

/// Numbers that look random, the same ones in each run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).unwrap() % n
    }
}

/// The values of a row's columns, those of one table after those of another, and which tables they are of.
type Row = Vec<Option<i64>>;

/// A column: the table's position in the query, and the column's in the table.
type Column = (usize, usize);

/// `left = right`, `IS NOT DISTINCT FROM`, or `<`, where the right side can be the sum of two columns. Times are compared in
/// a zone each.
struct Condition {
    operator: &'static str,
    left: Column,
    right: Vec<Column>,
    zones: [&'static str; 2],
}

impl Condition {
    fn random(random: &mut Random, left: &[usize], right: &[usize]) -> Self {
        let (left, right) = if random.below(2) == 0 { (left, right) } else { (right, left) };
        let time = random.below(4) == 0;
        let column = |random: &mut Random, of: &[usize]| {
            (of[random.below(of.len())], if time { TIME } else { random.below(TIME) })
        };
        let operator = ["=", "=", "=", "IS NOT DISTINCT FROM", "<"][random.below(5)];
        let first = column(random, left);
        let right = (0..=if time { 0 } else { random.below(2) }).map(|_| column(random, right)).collect();
        let zones = [ZONES[random.below(3)], ZONES[random.below(3)]];
        Self { operator, left: first, right, zones }
    }

    /// In parentheses: an `AND` after `IS NOT DISTINCT FROM` would count as part of what it compares with.
    fn sql(&self) -> String {
        let name = |(table, column): &Column, zone: &str| match *column {
            TIME => format!("arrow_cast(t{table}.at, 'Timestamp(Microsecond, Some(\"{zone}\"))')"),
            column => format!("t{table}.{}", COLUMNS[column]),
        };
        let right: Vec<_> = self.right.iter().map(|c| name(c, self.zones[1])).collect();
        format!("({} {} ({}))", name(&self.left, self.zones[0]), self.operator, right.join(" + "))
    }

    fn holds(&self, row: &Row) -> bool {
        let value = |(table, column): &Column| row[table * COLUMNS.len() + column];
        let (left, right) = (value(&self.left), self.right.iter().map(value).sum::<Option<i64>>());
        match (self.operator, left, right) {
            ("IS NOT DISTINCT FROM", left, right) => left == right,
            ("=", Some(left), Some(right)) => left == right,
            ("<", Some(left), Some(right)) => left < right,
            _ => false,
        }
    }
}

/// Some tables joined: the positions of those whose columns it has, the SQL, and the rows, which have NULL for the others.
struct Joined {
    tables: Vec<usize>,
    sql: String,
    rows: Vec<Row>,
}

impl Joined {
    fn random(random: &mut Random, tables: &[usize], data: &[Vec<Row>]) -> Self {
        if let [table] = tables {
            return Self { tables: vec![*table], sql: format!("x.t{table} t{table}"), rows: data[*table].clone() };
        }
        let (left, right) = tables.split_at(1 + random.below(tables.len() - 1));
        let (left, right) = (Self::random(random, left, data), Self::random(random, right, data));
        let kind = match random.below(12) {
            0 => "LEFT JOIN",
            1 => "RIGHT JOIN",
            2 => "FULL JOIN",
            3 => "LEFT SEMI JOIN",
            4 => "LEFT ANTI JOIN",
            _ => "JOIN",
        };
        let one_side = matches!(kind, "LEFT SEMI JOIN" | "LEFT ANTI JOIN");
        // How many columns USING (k) or NATURAL have. Only of two tables, or a name could be a column of several.
        let two_tables = left.tables.len() + right.tables.len() == 2;
        let short = if two_tables && !one_side { [1, COLUMNS.len(), 0, 0, 0, 0][random.below(6)] } else { 0 };
        let on: Vec<_> = if short > 0 {
            let equal = |c| Condition {
                operator: "=",
                left: (left.tables[0], c),
                right: vec![(right.tables[0], c)],
                zones: ["UTC"; 2],
            };
            (0..short).map(equal).collect()
        } else {
            (0..=random.below(2)).map(|_| Condition::random(random, &left.tables, &right.tables)).collect()
        };
        let both = |l: &Row, r: &Row| -> Row { l.iter().zip(r).map(|(l, r)| l.or(*r)).collect() };
        let mut rows = vec![];
        let mut found = vec![false; right.rows.len()];
        for l in &left.rows {
            let before = rows.len();
            for (r, found) in right.rows.iter().zip(&mut found) {
                let row = both(l, r);
                if on.iter().all(|c| c.holds(&row)) {
                    rows.push(row);
                    *found = true;
                }
            }
            let matched = rows.len() > before;
            match kind {
                "LEFT JOIN" | "FULL JOIN" if !matched => rows.push(l.clone()),
                "LEFT SEMI JOIN" | "LEFT ANTI JOIN" => {
                    rows.truncate(before);
                    if matched == (kind == "LEFT SEMI JOIN") {
                        rows.push(l.clone());
                    }
                }
                _ => {}
            }
        }
        if matches!(kind, "RIGHT JOIN" | "FULL JOIN") {
            rows.extend(right.rows.iter().zip(&found).filter(|(_, found)| !**found).map(|(r, _)| r.clone()));
        }
        let on: Vec<_> = on.iter().map(Condition::sql).collect();
        let sql = match short {
            0 => format!("({} {kind} {} ON {})", left.sql, right.sql, on.join(" AND ")),
            1 => format!("({} {kind} {} USING (k))", left.sql, right.sql),
            _ => format!("({} NATURAL {kind} {})", left.sql, right.sql),
        };
        let seen = if one_side { &[][..] } else { &right.tables };
        Self { tables: [&left.tables, seen].concat(), sql, rows }
    }
}

/// The rows of `sql`, sorted.
async fn answer(ctx: &Session, sql: &str) -> Vec<Row> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = vec![];
    for batch in &batches {
        let columns: Vec<&Int64Array> = batch.columns().iter().map(|c| c.as_any().downcast_ref().unwrap()).collect();
        rows.extend(
            (0..batch.num_rows())
                .map(|i| -> Row { columns.iter().map(|c| c.is_valid(i).then(|| c.value(i))).collect() }),
        );
    }
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn random_joins_match_nested_loops() {
    let (_dir, lake) = temp_lake();
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let types = [DataType::Int64, DataType::Int64, utc];
    let fields: Vec<_> = COLUMNS.iter().zip(types).map(|(name, of)| Field::new(*name, of, true)).collect();
    let schema = Arc::new(Schema::new(fields));
    let mut random = Random(1);
    let row = |random: &mut Random| -> Row {
        let units = [1, 1, HOUR];
        units.map(|unit| i64::try_from(random.below(5)).ok().filter(|v| *v > 0).map(|v| v * unit)).to_vec()
    };
    let mut data = vec![];
    for table in 0..TABLES {
        // Few values, so that rows match, and NULL among them.
        let rows: Vec<Row> = (0..5).map(|_| row(&mut random)).collect();
        let column = |(c, field): (usize, &Arc<Field>)| {
            cast(&rows.iter().map(|r| r[c]).collect::<Int64Array>(), field.data_type()).unwrap()
        };
        let columns = schema.fields().iter().enumerate().map(column).collect();
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let table_of = lake.create_table(&format!("x.t{table}"), &schema, TableOptions::default()).await.unwrap();
        table_of.append(&[batch], no_maintenance()).await.unwrap();
        let place = |row: &Row| -> Row {
            let mut all = vec![None; TABLES * COLUMNS.len()];
            all[table * COLUMNS.len()..(table + 1) * COLUMNS.len()].copy_from_slice(row);
            all
        };
        data.push(rows.iter().map(place).collect::<Vec<_>>());
    }
    // What a join tells the scans to look for must not change its rows.
    let without = session(lake.clone());
    let off = "SET datafusion.optimizer.enable_join_dynamic_filter_pushdown = false";
    without.sql(off).await.unwrap();
    let with = session(lake);
    let mut wrong = vec![];
    for seed in 0..SEEDS {
        let mut random = Random(seed);
        random.below(2);
        let tables: Vec<usize> = (0..2 + random.below(TABLES - 1)).collect();
        let joined = Joined::random(&mut random, &tables, &data);
        let (mut sql, mut expected) = (String::new(), joined.rows);
        let tables = joined.tables;
        if tables.len() > 1 && random.below(3) == 0 {
            let condition = Condition::random(&mut random, &tables[..1], &tables[1..]);
            expected.retain(|row| condition.holds(row));
            sql = format!(" WHERE {}", condition.sql());
        }
        let of_tables =
            |row: &Row| tables.iter().flat_map(|t| &row[t * COLUMNS.len()..][..COLUMNS.len()]).copied().collect();
        let mut expected: Vec<Row> = expected.iter().map(of_tables).collect();
        expected.sort_unstable();
        let columns: Vec<_> =
            tables.iter().flat_map(|t| COLUMNS.map(|c| format!("CAST(t{t}.{c} AS BIGINT)"))).collect();
        let sql = format!("SELECT {} FROM {}{sql}", columns.join(", "), joined.sql);
        // The gates that keep filters from the wrong columns are for planning only.
        let plan = with.sql(&sql).await.unwrap().create_physical_plan().await.unwrap();
        let plan = timelake::datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        assert!(!plan.contains("Gate"), "{sql}: {plan}");
        for (ctx, filters) in [(&with, "with"), (&without, "without")] {
            let rows = answer(ctx, &sql).await;
            if rows != expected {
                wrong.push(format!("{seed}, {filters} filters: {} rows, not {}: {sql}", rows.len(), expected.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "{} answers to {SEEDS} joins are wrong:\n{}", wrong.len(), wrong.join("\n"));
}

/// Keys that are NULL on both sides, among rows that a scan could leave out by the least and the greatest key.
#[tokio::test]
async fn null_is_found_where_it_is_equal() {
    let (_dir, lake) = temp_lake();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    for table in ["x.a", "x.b"] {
        let mut table = lake.create_table(table, &schema, TableOptions::default()).await.unwrap();
        for keys in [vec![Some(1), None], vec![None], vec![Some(7)]] {
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(keys))]).unwrap();
            table = table.append(&[batch], no_maintenance()).await.unwrap().0;
        }
    }
    let ctx = session(lake);
    for (sql, right) in [
        (
            "SELECT a.k FROM x.a a JOIN x.b b ON a.k IS NOT DISTINCT FROM b.k",
            vec![None, None, None, None, Some(1), Some(7)],
        ),
        ("SELECT k FROM x.a INTERSECT SELECT k FROM x.b", vec![None, Some(1), Some(7)]),
        ("SELECT a.k FROM x.a a JOIN x.b b ON a.k = b.k", vec![Some(1), Some(7)]),
    ] {
        assert_eq!(answer(&ctx, sql).await.concat(), right, "{sql}");
    }
}

/// A key of two tables' columns, which was lost, and one that is all there is to join by.
#[tokio::test]
async fn a_key_of_two_tables_is_kept() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake);
    let values = "(VALUES (1, 1), (1, 2), (1, 3)) r(device, x)";
    let targets = "(VALUES (1, 11), (1, 12), (1, 99)) t(device, y)";
    for on in ["t.device = r.device AND t.y = r.x + s.plus", "t.y = r.x + s.plus"] {
        let inner = format!("({values} JOIN (VALUES (1, 10)) s(device, plus) ON s.device = r.device)");
        let sql = format!("SELECT r.x, t.y FROM {targets} JOIN {inner} ON {on}");
        let rows = answer(&ctx, &sql).await;
        assert_eq!(rows, [[Some(1), Some(11)], [Some(2), Some(12)]], "{sql}");
        // Still found by its hash, not by trying each row with each other one.
        let plan = ctx.sql(&sql).await.unwrap().create_physical_plan().await.unwrap();
        let plan = timelake::datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
        assert!(!plan.contains("NestedLoopJoinExec") && !plan.contains("CrossJoinExec"), "{plan}");
    }
}

/// A table of whole numbers with the rows of a query.
async fn create(lake: &Lake, ctx: &Session, table: &str, columns: &[&str], rows: &str) {
    let fields: Vec<_> = columns.iter().map(|name| Field::new(*name, DataType::Int64, true)).collect();
    let schema = Arc::new(Schema::new(fields));
    let batches = ctx.sql(rows).await.unwrap().collect().await.unwrap();
    let named = |b: &RecordBatch| RecordBatch::try_new(schema.clone(), b.columns().to_vec()).unwrap();
    let batches: Vec<_> = batches.iter().map(named).collect();
    let table = lake.create_table(&format!("x.{table}"), &schema, TableOptions::default()).await.unwrap();
    table.append(&batches, no_maintenance()).await.unwrap();
}

/// A join by columns that both sides have, `id`, and what it tells the scans to look for.
#[tokio::test]
async fn columns_of_one_name_are_told_apart() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake.clone());
    for (table, columns, rows) in [
        ("machines", vec!["id"], "SELECT value FROM generate_series(0, 9)"),
        ("readings", vec!["id", "machine"], "SELECT value, (value + 1) % 10 FROM generate_series(0, 999)"),
        ("picked", vec!["id"], "SELECT column1 FROM (VALUES (5), (500))"),
    ] {
        create(&lake, &ctx, table, &columns, rows).await;
    }
    ctx.sql("SET datafusion.execution.target_partitions = 4").await.unwrap();
    for from in [
        "x.machines m JOIN (x.readings r JOIN x.picked p ON r.id = p.id) ON r.machine = m.id",
        "(x.machines m JOIN x.readings r ON r.machine = m.id) JOIN x.picked p ON r.id = p.id",
    ] {
        let rows = answer(&ctx, &format!("SELECT m.id, r.id, p.id FROM {from}")).await;
        assert_eq!(rows, [[Some(1), Some(500), Some(500)], [Some(6), Some(5), Some(5)]], "{from}");
    }
    // A semi join gives a filter on its key to the other side, where the key has another name.
    let sql = "SELECT m.id FROM x.picked p JOIN (x.machines m LEFT SEMI JOIN x.readings r ON r.machine = m.id AND r.id > m.id) ON m.id = p.id";
    assert_eq!(answer(&ctx, sql).await, [[Some(5)]], "{sql}");
    // The scan still learns what is looked for.
    let sql = "SELECT r.machine FROM x.readings r JOIN x.picked p ON r.id = p.id";
    let plan = ctx.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
    let plan = timelake::datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
    assert!(plan.contains("DynamicFilter"), "{plan}");
}

/// The values of `rows` in their order, `-` for NULL, and a space between rows.
async fn in_order(ctx: &Session, sql: &str) -> String {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let row = |batch: &RecordBatch, at: usize| -> String {
        let value = |column: &Arc<dyn Array>| {
            if column.is_valid(at) { array_value_to_string(column, at).unwrap() } else { "-".into() }
        };
        batch.columns().iter().map(value).collect()
    };
    batches.iter().flat_map(|b| (0..b.num_rows()).map(move |at| row(b, at))).collect::<Vec<_>>().join(" ")
}

/// Grouped by `id` and then by another column too, or with a list taken apart, `id` is in several rows (#747, #793).
#[tokio::test]
async fn a_key_in_several_rows_is_no_key() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake);
    let machines = "(SELECT id, max(v) AS v FROM (VALUES (1, 5), (1, 6), (2, 7)) m(id, v) GROUP BY id) m";
    let days = "(VALUES (1, 2), (1, 1), (1, 1), (2, 1)) r(id, day)";
    let per_day = format!("(SELECT m.id, r.day FROM {machines} JOIN {days} ON r.id = m.id GROUP BY m.id, r.day) d");
    let taken_apart = format!(
        "(SELECT id, day FROM (SELECT id, unnest([2, 1]) AS day FROM {machines}) u WHERE NOT (id = 2 AND day = 2)) d"
    );
    for d in [per_day, taken_apart] {
        for (sql, right) in [
            (format!("SELECT DISTINCT id FROM {d} ORDER BY id"), "1 2"),
            (format!("SELECT count(*) FROM (SELECT DISTINCT id FROM {d})"), "2"),
            (format!("SELECT id, sum(day) FROM {d} GROUP BY id ORDER BY id"), "13 21"),
            (format!("SELECT id, count(DISTINCT day) FROM {d} GROUP BY id, day ORDER BY id, day"), "11 11 21"),
            (format!("SELECT id, day FROM {d} ORDER BY id, day DESC"), "12 11 21"),
            (format!("SELECT id, day FROM {d} ORDER BY id, day LIMIT 1"), "11"),
            (format!("SELECT count(*) FROM (VALUES (1), (1), (3)) a(id) JOIN {d} ON a.id = d.id"), "4"),
            (format!("SELECT count(*) FROM (VALUES (1), (1), (3)) a(id) LEFT JOIN {d} ON a.id = d.id"), "5"),
            (format!("WITH w AS (SELECT * FROM {d}) SELECT count(*) FROM w a JOIN w b ON a.id = b.id"), "5"),
            // Rows with the same id count together.
            (format!("SELECT id, sum(day) OVER (ORDER BY id) AS s FROM {d} ORDER BY id, s"), "13 13 24"),
        ] {
            assert_eq!(in_order(&ctx, &sql).await, right, "{sql}");
        }
    }
}

/// What is a key still saves work.
#[tokio::test]
async fn a_key_is_still_one() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake);
    let machines = "(SELECT id, max(v) AS v FROM (VALUES (1, 5), (1, 6), (2, 7)) m(id, v) GROUP BY id) m";
    let days = "(VALUES (1, 2), (1, 1), (2, 1)) r(id, day)";
    // `v` follows from `id`, which is a key again once the rows are grouped by both.
    let d = format!("(SELECT m.id, m.v FROM {machines} JOIN {days} ON r.id = m.id GROUP BY m.id, m.v) d");
    let groupings = async |sql: String| {
        let plan = common::plan(&ctx, &sql).await;
        plan.operators.iter().filter(|name| *name == "AggregateExec").count()
    };
    assert_eq!(groupings(format!("SELECT DISTINCT id FROM {d}")).await, groupings(format!("SELECT id FROM {d}")).await);
    assert_eq!(in_order(&ctx, &format!("SELECT DISTINCT id FROM {d} ORDER BY id")).await, "1 2");
    // And a query may name a column that follows from what it is grouped by.
    let sql = format!("SELECT id, v, count(*) FROM {machines} GROUP BY id ORDER BY id");
    assert_eq!(in_order(&ctx, &sql).await, "161 271");
}

/// A column with one value only, which an outer join or grouping sets fill with NULL, is still sorted by (#764, #795).
#[tokio::test]
async fn a_constant_with_null_among_it_is_sorted() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake);
    let a = "(VALUES (1), (3), (2), (4), (1)) a(id)";
    let found = "(SELECT v AS id, 2 AS k FROM (VALUES (1), (2)) t(v)) b";
    let filtered = "(SELECT id, k FROM (VALUES (1, 2), (2, 2), (3, 5)) t(id, k) WHERE k = 2) b";
    let computed = "(SELECT id, coalesce(k, 2) AS k FROM (VALUES (1, 2), (2, 2)) t(id, k) WHERE coalesce(k, 2) = 2) b";
    for b in [found, filtered, computed] {
        for from in [format!("{a} LEFT JOIN {b} ON a.id = b.id"), format!("{b} RIGHT JOIN {a} ON a.id = b.id")] {
            for (sql, right) in [
                (format!("SELECT b.k FROM {from} ORDER BY b.k"), "2 2 2 - -"),
                (format!("SELECT b.k FROM {from} ORDER BY b.k NULLS FIRST"), "- - 2 2 2"),
                (format!("SELECT b.k, a.id FROM {from} ORDER BY b.k NULLS FIRST, a.id LIMIT 3"), "-3 -4 21"),
                (format!("SELECT b.k, count(*) OVER (ORDER BY b.k) AS n FROM {from} ORDER BY n"), "23 23 23 -5 -5"),
                (format!("SELECT b.k, rank() OVER (ORDER BY b.k) AS n FROM {from} ORDER BY n"), "21 21 21 -4 -4"),
                (format!("SELECT b.k, count(*) AS n FROM {from} GROUP BY b.k ORDER BY n"), "-2 23"),
            ] {
                assert_eq!(in_order(&ctx, &sql).await, right, "{sql}");
            }
        }
        // Both sides have rows of their own.
        let sql =
            format!("SELECT b.k FROM (VALUES (1), (3)) a(id) FULL JOIN {b} ON a.id = b.id ORDER BY b.k NULLS FIRST");
        assert_eq!(in_order(&ctx, &sql).await, "- 2 2", "{sql}");
        // By no columns.
        let sql = format!(
            "SELECT b.k, count(*) OVER (ORDER BY b.k) AS n FROM {a} LEFT JOIN {b} ON a.id > b.id + 1 ORDER BY n"
        );
        assert_eq!(in_order(&ctx, &sql).await, "23 23 23 -6 -6 -6", "{sql}");
    }
    let constant = "(SELECT 2 AS k, v FROM (VALUES (1), (3)) t(v)) c";
    for (sql, right) in [
        (format!("SELECT k, v FROM {constant} GROUP BY ROLLUP (k, v) ORDER BY k NULLS FIRST, v"), "-- 21 23 2-"),
        (
            format!(
                "SELECT k, v, count(*) OVER (ORDER BY k) AS n FROM (SELECT k, v FROM {constant} GROUP BY CUBE (k, v)) ORDER BY n, v"
            ),
            "213 233 2-3 -16 -36 --6",
        ),
        (format!("SELECT k, v FROM {constant} GROUP BY GROUPING SETS ((k), (v)) ORDER BY k, v"), "2- -1 -3"),
        // Aggregates that need their input sorted.
        (
            format!("SELECT k, array_agg(v ORDER BY v DESC) AS l FROM {constant} GROUP BY ROLLUP (k) ORDER BY k"),
            "2[3, 1] -[3, 1]",
        ),
        (
            format!("SELECT k, array_agg(v ORDER BY k, v) AS l FROM {constant} GROUP BY CUBE (k) ORDER BY k"),
            "2[1, 3] -[1, 3]",
        ),
    ] {
        assert_eq!(in_order(&ctx, &sql).await, right, "{sql}");
    }
    // A join that needs both sides sorted by the key, which has one value only on one of them.
    ctx.sql("SET datafusion.optimizer.prefer_hash_join = false").await.unwrap();
    let sql = "SELECT a.k, b.v FROM (VALUES (1), (2), (3)) a(k) \
               LEFT JOIN (SELECT * FROM (VALUES (2, 5), (1, 6), (2, 4)) t(k, v) WHERE k = 2) b ON a.k = b.k ORDER BY b.k, b.v, a.k";
    assert_eq!(in_order(&ctx, sql).await, "24 25 1- 3-", "{sql}");
}

/// An expression that a filter makes constant can be grouped by above a join by a part of it.
#[tokio::test]
async fn a_sum_that_a_filter_fixes_is_grouped_by() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake.clone());
    create(&lake, &ctx, "a", &["x", "y"], "VALUES (1, 1), (2, 0), (3, 1), (1, 1)").await;
    create(&lake, &ctx, "b", &["x"], "VALUES (1), (2), (2)").await;
    let from = "x.b b JOIN x.a a ON a.x = b.x WHERE a.x + a.y = 2";
    for partitions in [1, 4] {
        ctx.sql(&format!("SET datafusion.execution.target_partitions = {partitions}")).await.unwrap();
        for (sql, right) in [
            (
                format!("SELECT b.x, a.y, a.x + a.y AS s FROM {from} GROUP BY b.x, a.y, a.x + a.y ORDER BY b.x"),
                "112 202",
            ),
            (format!("SELECT DISTINCT b.x, a.x + a.y AS s FROM {from} ORDER BY b.x"), "12 22"),
            (
                format!("SELECT a.x + a.y AS s, b.x, count(*) FROM {from} GROUP BY a.x + a.y, b.x ORDER BY b.x"),
                "212 222",
            ),
            (
                format!("SELECT b.x, array_agg(a.y ORDER BY a.x + a.y, a.y) FROM {from} GROUP BY b.x ORDER BY b.x"),
                "1[1, 1] 2[0, 0]",
            ),
        ] {
            assert_eq!(in_order(&ctx, &sql).await, right, "{partitions}: {sql}");
        }
    }
}

/// Rows that are equal in the order of one side of a join each get their matches from the start of the other side, so the
/// rows aren't sorted by the columns of both (#809).
#[tokio::test]
async fn a_join_isnt_sorted_by_both_sides() {
    let (_dir, lake) = temp_lake();
    let ctx = session(lake);
    both_sides(&ctx).await;
    // Then it is a sort-merge join, which keeps the order of the other side.
    ctx.sql("SET datafusion.optimizer.prefer_hash_join = false").await.unwrap();
    both_sides(&ctx).await;
}

async fn both_sides(ctx: &Session) {
    // The side with more rows is the one whose order a hash join keeps. Two of its rows have `a` = 1.
    let p = "(SELECT * FROM (VALUES (1, 10), (1, 20), (2, 10), (3, 30), (3, 31)) v(a, id) ORDER BY a LIMIT 5) p";
    let q = "(SELECT * FROM (VALUES (10, 1), (20, 1), (10, 2), (20, 2)) v(id, b) ORDER BY b LIMIT 4) q";
    for (from, unmatched) in [
        (format!("{p} JOIN {q} ON p.id = q.id"), ""),
        (format!("{q} JOIN {p} ON p.id = q.id"), ""),
        (format!("{p} LEFT JOIN {q} ON p.id = q.id"), " 3- 3-"),
        (format!("{q} RIGHT JOIN {p} ON p.id = q.id"), " 3- 3-"),
    ] {
        for (sql, right) in [
            (format!("SELECT p.a, q.b FROM {from} ORDER BY p.a, q.b"), format!("11 11 12 12 21 22{unmatched}")),
            (format!("SELECT p.a, q.b FROM {from} ORDER BY p.a, q.b LIMIT 2"), "11 11".into()),
            (format!("SELECT q.b, p.a FROM {from} WHERE q.b > 0 ORDER BY q.b, p.a"), "11 11 12 21 21 22".into()),
            (
                format!("SELECT a, b, rank() OVER (ORDER BY p.a, q.b) AS n FROM {from} WHERE q.b > 0 ORDER BY n"),
                "111 111 123 123 215 226".into(),
            ),
            (
                format!("SELECT a, b, sum(1) OVER (ORDER BY p.a, q.b) AS n FROM {from} WHERE q.b > 0 ORDER BY n"),
                "112 112 124 124 215 226".into(),
            ),
        ] {
            assert_eq!(in_order(ctx, &sql).await, right, "{sql}");
        }
    }
    // Both sorted by the key first.
    let p = "(SELECT * FROM (VALUES (1, 1), (1, 2), (2, 3)) v(id, a) ORDER BY id LIMIT 5) p";
    let q = "(SELECT * FROM (VALUES (1, 1), (1, 2), (2, 1)) v(id, b) ORDER BY id, b LIMIT 4) q";
    for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN"] {
        for from in [format!("{p} {join} {q} ON p.id = q.id"), format!("{q} {join} {p} ON p.id = q.id")] {
            let sql = format!("SELECT p.id, q.b FROM {from} ORDER BY p.id, q.b");
            assert_eq!(in_order(ctx, &sql).await, "11 11 12 12 21", "{sql}");
        }
    }
}

/// A join whose build side is empty in some partitions ends there without a look at its other side. A join below it that
/// has one build side for all partitions must not wait for those (#796).
#[tokio::test]
async fn a_join_ends_if_a_partition_of_it_is_skipped() {
    let (_dir, lake) = temp_lake();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    for (name, ids) in [("few", 1..4), ("many", 0..40)] {
        let table = lake.create_table(&format!("x.{name}"), &schema, TableOptions::default()).await.unwrap();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(ids))]).unwrap();
        table.append(&[batch], no_maintenance()).await.unwrap();
    }
    let ctx = Session::with_config(lake, Session::config().with_target_partitions(4));
    // The planner doesn't know how many rows a join on `<` gives, so it reads both sides of the join above in partitions.
    // `a` has the ids 1, 1, and 2, so two or three of its four partitions are empty.
    let a = "(SELECT l.id FROM x.few l JOIN x.few r ON l.id < r.id) a";
    let more = "(SELECT l.id FROM x.many l JOIN x.few r ON l.id < r.id) o";
    let counts = format!("(SELECT m.id, count(*) AS n FROM x.many m LEFT JOIN {more} ON m.id = o.id GROUP BY m.id) c");
    let b = format!("(SELECT c.id, c.n FROM x.few f JOIN {counts} ON f.id = c.id) b");
    let in_time = async |sql: &str| {
        let answer =
            tokio::time::timeout(Duration::from_secs(60), async { ctx.sql(sql).await.unwrap().collect().await });
        answer.await.unwrap_or_else(|_| panic!("never ends: {sql}"))
    };
    for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN"] {
        let sql = format!("SELECT a.id, b.n FROM {a} {join} {b} ON a.id = b.id");
        let all = if join == "RIGHT JOIN" { 4 } else { 3 };
        for (end, expected) in [("", all), ("ORDER BY a.id", all), ("LIMIT 1", 1), ("LIMIT 50", all)] {
            let rows = in_time(&format!("{sql} {end}")).await.unwrap();
            assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), expected, "{join} {end}");
        }
        // An error in one partition ends the others, and so does a reader that leaves.
        in_time(&format!("SELECT 1 / (n - 2) FROM ({sql}) d")).await.unwrap_err();
        let mut rows = ctx.sql(&sql).await.unwrap().execute_stream().await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(60), rows.next()).await.expect("never ends");
        assert!(first.is_some_and(|rows| rows.is_ok()), "{join}");
        drop(rows);
        assert!(in_time(&sql).await.is_ok(), "{join}");
    }
}
