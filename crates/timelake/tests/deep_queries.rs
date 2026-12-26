//! However deep a query is, it has an answer or an error (spec 21). A thread whose stack is used up ends the whole
//! process, so each query runs in a process of its own: this program again, with the test `one_query`.

#![expect(clippy::unwrap_used, reason = "test code")]

pub mod common;

use std::fmt::Write as _;
use std::process::Command;
use std::sync::Arc;

use arrow::util::display::array_value_to_string;
use arrow::util::pretty::pretty_format_batches;
use common::DAY;
use timelake::datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider};
use timelake::datafusion::common::TableReference;
use timelake::datafusion::error::DataFusionError;
use timelake::datafusion::prelude::{col, lit};
use timelake::{Error, Result, Session};

/// The stack of Tokio's threads.
const STACK: usize = 2 << 20;

/// A query that gets longer with `n`.
struct Kind {
    name: &'static str,
    sql: fn(usize) -> String,
}

/// Queries that also get deeper, by the same number of levels for each `n`.
const DEEP: &[Kind] = &[
    Kind { name: "and", sql: |n| filtered(&join(n, " AND ", |i| format!("device <> {}", i + 9))) },
    Kind { name: "plus", sql: |n| format!("SELECT max({}) FROM iot.r", join(n, " + ", |_| "value".into())) },
    Kind {
        name: "plus after parentheses",
        sql: |n| {
            let terms = |level: usize| " + value".repeat((n + level) / 20);
            format!("SELECT max({}) FROM iot.r", (0..20).fold("value".into(), |sum, i| format!("({sum}{})", terms(i))))
        },
    },
    Kind { name: "concat", sql: |n| format!("SELECT {} FROM iot.r", join(n, " || ", |_| "'x'".into())) },
    Kind { name: "cast", sql: |n| format!("SELECT device{} FROM iot.r", "::INT".repeat(n)) },
    Kind { name: "is null", sql: |n| format!("SELECT device{} FROM iot.r", " IS NULL".repeat(n)) },
    Kind { name: "at time zone", sql: |n| format!("SELECT time{} FROM iot.r", " AT TIME ZONE 'UTC'".repeat(n)) },
    Kind { name: "union all", sql: |n| join(n, " UNION ALL ", |i| format!("SELECT {i}")) },
    Kind { name: "unions of types", sql: |n| join(n, " UNION ALL ", |i| format!("SELECT {i}{}", [".5", ""][i % 2])) },
    Kind { name: "union", sql: |n| join(n, " UNION ", |i| format!("SELECT {i}")) },
    Kind { name: "except", sql: |n| join(n, " EXCEPT ", |i| format!("SELECT {i}")) },
    Kind { name: "intersect", sql: |n| join(n, " INTERSECT ", |_| "SELECT device FROM iot.r".into()) },
    Kind { name: "ctes", sql: |n| ctes(n, |i| format!("SELECT device FROM c{i}")) },
    Kind { name: "sums in ctes", sql: |n| ctes(n, |i| format!("SELECT device + 1 AS device FROM c{i}")) },
    Kind { name: "filters in ctes", sql: |n| ctes(n, |i| format!("SELECT * FROM c{i} WHERE device <> {}", i + 9)) },
    Kind {
        name: "groups in ctes",
        sql: |n| ctes(n, |i| format!("SELECT max(device) AS device FROM c{i} GROUP BY device")),
    },
    Kind {
        name: "windows in ctes",
        sql: |n| {
            ctes(n, |i| {
                format!("SELECT sum(device) OVER (PARTITION BY device ORDER BY device + {i}) AS device FROM c{i}")
            })
        },
    },
    Kind {
        name: "limits in ctes",
        sql: |n| ctes(n, |i| format!("SELECT device FROM c{i} ORDER BY device + {i} LIMIT 9")),
    },
    Kind {
        name: "asof joins",
        sql: |n| {
            joined(n, |i| {
                format!("ASOF JOIN iot.r t{i} MATCH_CONDITION (t.time >= t{i}.time) ON t.device = t{i}.device")
            })
        },
    },
    Kind { name: "joins", sql: |n| joined(n, |i| format!("JOIN iot.r t{i} ON t.device = t{i}.device")) },
    Kind {
        name: "left joins",
        sql: |n| joined(n, |i| format!("LEFT JOIN iot.r t{i} ON t.device = t{i}.device + {i}")),
    },
    Kind { name: "cross joins", sql: |n| joined(n, |i| format!("CROSS JOIN (SELECT 1 AS a) t{i}")) },
    Kind { name: "tables", sql: |n| format!("SELECT 1 FROM {}", join(n, ", ", |i| format!("(SELECT 1 AS a) t{i}"))) },
];

/// `n` terms with `by` between them.
fn join(n: usize, by: &str, term: impl Fn(usize) -> String) -> String {
    (0..n).map(term).collect::<Vec<_>>().join(by)
}

/// Common table expressions that read each other.
fn ctes(n: usize, query: impl Fn(usize) -> String) -> String {
    let ctes = join(n, ", ", |i| format!("c{} AS ({})", i + 1, query(i)));
    format!("WITH c0 AS (SELECT device FROM iot.r), {ctes} SELECT count(*) FROM c{n}")
}

fn filtered(by: &str) -> String {
    format!("SELECT count(*) FROM iot.r WHERE {by}")
}

fn joined(n: usize, with: impl Fn(usize) -> String) -> String {
    format!("SELECT count(*) FROM iot.r t {}", join(n, " ", with))
}

/// Queries that only get longer: their text and plan have a few levels for any `n`.
const LONG: &[Kind] = &[
    Kind { name: "or", sql: |n| filtered(&join(n, " OR ", |i| format!("device = {i}"))) },
    Kind { name: "or of and", sql: |n| filtered(&join(n, " OR ", |i| format!("(device = {i} AND value > {i})"))) },
    Kind { name: "in", sql: |n| filtered(&format!("device IN ({})", join(n, ", ", |i| i.to_string()))) },
    Kind { name: "values", sql: |n| format!("SELECT count(*) FROM (VALUES {})", join(n, ", ", |i| format!("({i})"))) },
    Kind {
        name: "case",
        sql: |n| {
            let whens = join(n, " ", |i| format!("WHEN device = {i} THEN {i}"));
            format!("SELECT max(CASE {whens} END) FROM iot.r")
        },
    },
];

/// What the parser has to give up on, or reads by recursion that it doesn't count, and what only the planner refuses.
const WRONG: &[Kind] = &[
    Kind { name: "chain that doesn't end", sql: |n| format!("SELECT 1 {} +", " + 1".repeat(n)) },
    Kind { name: "unions that don't end", sql: |n| format!("SELECT 1 {} UNION", " UNION SELECT 1".repeat(n)) },
    Kind { name: "subscripts", sql: |n| format!("SELECT device{} FROM iot.r", "[1]".repeat(n)) },
    Kind { name: "fields", sql: |n| format!("SELECT device{} FROM iot.r", ".a".repeat(n)) },
    Kind { name: "explain", sql: |n| format!("{} SELECT 1", "EXPLAIN ".repeat(n)) },
    Kind { name: "arrays of arrays", sql: |n| format!("SELECT NULL::{}INT{}", "ARRAY<".repeat(n), ">".repeat(n)) },
    Kind { name: "type with suffixes", sql: |n| format!("SELECT NULL::INT{}", "[]".repeat(n)) },
    Kind { name: "parentheses", sql: |n| format!("SELECT {}1{}", "(".repeat(n), ")".repeat(n)) },
    Kind { name: "open parentheses", sql: |n| format!("SELECT {}", "(".repeat(n)) },
    Kind { name: "not", sql: |n| format!("SELECT {}true", "NOT ".repeat(n)) },
    Kind { name: "minus", sql: |n| format!("SELECT {}1", "- ".repeat(n)) },
    Kind { name: "pivot", sql: |n| format!("SELECT * FROM iot.r{}", " PIVOT (max(a) FOR b IN (1))".repeat(n)) },
    Kind {
        name: "pattern",
        sql: |n| {
            format!(
                "SELECT * FROM iot.r MATCH_RECOGNIZE (PATTERN ({}a{}) DEFINE a AS true)",
                "(".repeat(n),
                ")".repeat(n)
            )
        },
    },
    Kind {
        name: "joins in parentheses",
        sql: |n| format!("SELECT * FROM {}iot.r{}", "(".repeat(n), " CROSS JOIN iot.r)".repeat(n)),
    },
];

#[derive(Clone, Copy, Debug)]
enum Length {
    /// So many times.
    Steps(usize),
    /// As long as `max-query-depth` allows.
    Longest,
}

/// Runs a query in a thread with `stack` bytes, in a new process. Returns what it printed about it.
fn in_a_process(kind: &str, length: Length, stack: usize) -> std::result::Result<String, String> {
    let length = match length {
        Length::Steps(n) => n.to_string(),
        Length::Longest => "longest".to_owned(),
    };
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "one_query", "--ignored", "--nocapture"])
        .envs([("DEEP_KIND", kind), ("DEEP_LENGTH", &length), ("DEEP_STACK", &stack.to_string())])
        .output()
        .unwrap();
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    match printed.lines().find_map(|line| line.strip_prefix(OUTCOME)) {
        Some(outcome) if output.status.success() => Ok(outcome.to_owned()),
        _ => Err(format!("{}, {}", output.status, String::from_utf8_lossy(&output.stderr))),
    }
}

const OUTCOME: &str = "outcome: ";

/// Runs `check` for each of `kinds`, some at the same time, and fails with all that is wrong.
fn for_each(kinds: &[Kind], check: impl Fn(&Kind) -> std::result::Result<(), String> + Sync) {
    let next = std::sync::atomic::AtomicUsize::new(0);
    let wrong = std::sync::Mutex::new(String::new());
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(1, usize::from).min(8) {
            scope.spawn(|| {
                while let Some(kind) = kinds.get(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)) {
                    if let Err(e) = check(kind) {
                        writeln!(wrong.lock().unwrap(), "{}: {e}", kind.name).unwrap();
                    }
                }
            });
        }
    });
    let wrong = wrong.into_inner().unwrap();
    assert!(wrong.is_empty(), "{wrong}");
}

/// Half of the stack that a thread of Tokio's has, since some of it is used when a query comes.
#[test]
fn the_deepest_queries_run_in_half_the_stack() {
    for_each(DEEP, |kind| {
        let outcome = in_a_process(kind.name, Length::Longest, STACK / 2)?;
        if outcome.starts_with("answer") { Ok(()) } else { Err(outcome) }
    });
}

#[test]
fn long_queries_have_an_answer() {
    for_each(LONG, |kind| {
        let outcome = in_a_process(kind.name, Length::Steps(5_000), STACK)?;
        if outcome.starts_with("answer") { Ok(()) } else { Err(outcome) }
    });
}

#[test]
fn what_the_parser_gives_up_on_is_an_error() {
    for_each(WRONG, |kind| {
        for n in [3_000, 100_000] {
            let outcome = in_a_process(kind.name, Length::Steps(n), STACK)?;
            if !outcome.starts_with("error") {
                return Err(outcome);
            }
        }
        Ok(())
    });
}

/// Views, and queries that somebody builds without SQL.
#[tokio::test]
async fn plans_from_elsewhere_are_refused_too() {
    let (_dir, lake) = common::temp_lake();
    lake.create_table("iot.r", &common::schema(), common::opts()).await.unwrap();
    let session = Session::new(lake);
    let context = session.context();
    let refused = |e: DataFusionError| match Error::from(e) {
        Error::LimitExceeded(why) => assert!(why.contains("more than timelake.max_query_depth"), "{why}"),
        e => panic!("{e}"),
    };

    let all = session.sql("SELECT * FROM iot.r").await.unwrap();
    let excluded = |n| (0..n).fold(lit(true), |filter, i| filter.and(col("device").not_eq(lit(i))));
    all.clone().filter(excluded(20)).unwrap().collect().await.unwrap();
    let deep = all.clone().filter(excluded(1_000)).unwrap();
    refused(deep.clone().collect().await.unwrap_err());
    refused(deep.explain(false, true).unwrap().collect().await.unwrap_err());

    let own = MemoryCatalogProvider::new();
    own.register_schema("views", Arc::new(MemorySchemaProvider::new())).unwrap();
    context.register_catalog("own", Arc::new(own));
    let mut deepest = all;
    for i in 0..200 {
        let name = TableReference::full("own", "views", format!("v{i}"));
        context.register_table(name, deepest.into_view()).unwrap();
        let query = format!("SELECT * FROM own.views.v{i} WHERE device <> {i}");
        deepest = match session.sql(&query).await {
            Ok(view) => view,
            Err(Error::LimitExceeded(_)) if i > 5 => return,
            Err(e) => panic!("view {i}: {e}"),
        };
    }
    panic!("200 views that read each other weren't refused");
}

/// Long chains of `OR` are read as a tree of a few levels.
#[tokio::test]
async fn long_chains_of_or_have_the_rows_of_short_ones() {
    let (_dir, lake) = common::temp_lake();
    let batches =
        [0, 2, 40].map(|day| common::batch(common::T0 + day * DAY, 50, 1_000_000, 60, |d, i| f64::from(d) + i as f64));
    let table = lake.create_table("iot.r", &batches[0].schema(), common::opts()).await.unwrap();
    for batch in batches {
        table.append(&[batch], common::no_maintenance()).await.unwrap();
    }
    let session = Session::new(lake);
    // True, false, or null.
    let terms = (0..100).map(|i| match i % 3 {
        0 => format!("nullif(device, {i}) = {}", i + 1),
        1 => format!("(value = {i} AND nullif(device, 7) < 40)"),
        _ => format!("time = TIMESTAMP '2026-01-03 00:00:{:02}'", i % 60),
    });
    let terms: Vec<String> = terms.collect();
    let parts: Vec<String> = terms.chunks(10).map(|part| format!("({})", part.join(" OR "))).collect();
    let (long, short) = (terms.join(" OR "), parts.join(" OR "));
    for (before, after) in
        [("", ""), ("NOT (", ")"), ("(", ") IS NULL"), ("device < 30 AND (", ")"), ("time < now() AND (", ")")]
    {
        let mut found = vec![];
        for chain in [&long, &short] {
            let sql = format!("SELECT device, time, value FROM iot.r WHERE {before}{chain}{after} ORDER BY 1, 2");
            let result = session.sql_with_stats(&sql).await.unwrap();
            found.push((pretty_format_batches(&result.batches).unwrap().to_string(), result.stats.scan.files_opened));
        }
        assert_eq!(found[0], found[1], "{before}…{after}");
        assert!(found[0].0.lines().count() > 5, "{before}…{after} has rows");
    }
}

#[test]
#[ignore = "the process that the tests above start"]
fn one_query() {
    let given = |name: &str| std::env::var(name).unwrap();
    let kind = [DEEP, LONG, WRONG].into_iter().flatten().find(|k| k.name == given("DEEP_KIND")).unwrap().sql;
    let (_dir, lake) = common::temp_lake();
    // With one partition, everything runs in one task, and so on one stack.
    let session = Session::with_config(lake.clone(), Session::config().with_target_partitions(1));
    let set = std::env::var("DEEP_LIMIT").map(|limit| format!("SET timelake.max_query_depth = {limit}"));
    block_on(async {
        let rows = common::batch(common::T0, 1, 1, 3, |device, _| f64::from(device));
        let table = lake.create_table("iot.r", &rows.schema(), common::opts()).await.unwrap();
        table.append(&[rows], common::no_maintenance()).await.unwrap();
        timelake::flush().await;
        if let Ok(set) = set {
            session.sql(&set).await.unwrap();
        }
    });
    let stack = given("DEEP_STACK").parse().unwrap();
    let n = given("DEEP_LENGTH").parse().unwrap_or_else(|_| {
        let asked = session.clone();
        let n = in_a_thread(1 << 30, move || longest(|n| refusal(&asked, &kind(n)).is_none()));
        let session = session.clone();
        in_a_thread(stack, move || {
            // Some kinds show only in the plan how deep they are. What is much deeper isn't planned.
            for n in [n + 1, 3 * n, 20_000] {
                for before in ["", "EXPLAIN ", "EXPLAIN ANALYZE "] {
                    let refused = refusal(&session, &format!("{before}{}", kind(n))).unwrap();
                    let by_the_setting = refused.contains("more than timelake.max_query_depth");
                    assert!(by_the_setting || refused.contains("are parsed"), "{refused}");
                }
            }
        });
        n
    });
    let outcome = in_a_thread(stack, move || match block_on(answer(&session, &kind(n))) {
        Ok(answer) => format!("answer {answer:.40}"),
        Err(e) => format!("error {:.400}", e.to_string()),
    });
    println!("\n{OUTCOME}{} ({n} steps)", outcome.replace('\n', " "));
}

fn in_a_thread<T: Send + 'static>(stack: usize, work: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new().stack_size(stack).spawn(work).unwrap().join().unwrap()
}

fn block_on<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(work)
}

async fn answer(session: &Session, sql: &str) -> Result<String> {
    let batches = session.sql(sql).await?.collect().await?;
    let first = batches.iter().find(|batch| batch.num_rows() > 0);
    Ok(first.map_or_else(|| "no rows".to_owned(), |batch| array_value_to_string(batch.column(0), 0).unwrap()))
}

/// Why a query is too deep, if it is. Known when it's planned, so nothing has run.
fn refusal(session: &Session, sql: &str) -> Option<String> {
    match block_on(session.sql(sql)) {
        Ok(_) => None,
        Err(Error::LimitExceeded(why)) => Some(why),
        Err(e) => panic!("{:.300}", e.to_string()),
    }
}

/// The largest number that is `accepted`.
fn longest(accepted: impl Fn(usize) -> bool) -> usize {
    let (mut yes, mut no) = (1, 2);
    while accepted(no) {
        (yes, no) = (no, no * 2);
    }
    while no - yes > 1 {
        let n = usize::midpoint(yes, no);
        if accepted(n) { yes = n } else { no = n }
    }
    yes
}
