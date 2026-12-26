use std::sync::Arc;

use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};

use crate::testing::{FaultyStore, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen, schema};
use crate::{Error, Lake, MaintainOptions, Session, Table};

const DAY: i64 = 86_400_000_000;
const HOUR: i64 = DAY / 24;
const ROWS: &str = "SELECT time, device, value FROM iot.r ORDER BY device, time";
const HOURS: &str = "SELECT time_bucket(INTERVAL '1 hour', time) AS hour, device, avg(value) AS mean, count(*) AS n
                     FROM iot.r GROUP BY hour, device ORDER BY device, hour";

type Row = (i64, i32, f64);

async fn table() -> (Table, Arc<FaultyStore>) {
    let (lake, store) = faulty_lake();
    (lake.create_table("iot.r", &schema(), opts()).await.unwrap(), store)
}

async fn append(lake: &Lake, rows: &[Row]) {
    lake.table("iot.r").await.unwrap().append(&[batch(rows)], no_maintenance()).await.unwrap();
}

async fn ask(lake: &Lake, sql: &str) -> String {
    answer(&Session::new(lake.clone()), sql).await.unwrap()
}

/// `days` days of a device, a reading an hour.
fn history(device: i32, days: i64) -> Vec<Row> {
    (0..days * 24).map(|hour| (T0 + hour * HOUR, device, f64::from(device) + hour as f64)).collect()
}

/// The objects below the state of all loads.
async fn state(store: &FaultyStore) -> Vec<String> {
    store.paths().await.into_iter().filter(|path| path.contains("/ingest/")).collect()
}

#[tokio::test]
async fn parts_are_published_at_once_with_one_file_a_day() {
    let (table, store) = table().await;
    let lake = table.lake().clone();
    append(&lake, &history(1, 3)).await;
    let before = ask(&lake, ROWS).await;
    let load = table.load("pump 2").await.unwrap();
    let rows = history(2, 3);
    for (i, part) in rows.chunks(30).enumerate() {
        let added = load.add(&i.to_string(), &[batch(part)]).await.unwrap();
        assert_eq!((added.rows, added.duplicate), (part.len() as u64, false));
    }
    assert_eq!(load.parts().await.unwrap().len(), 3);
    assert_eq!(ask(&lake, ROWS).await, before);

    let (published_table, published) = load.publish().await.unwrap();
    assert_eq!((published.rows, published.files, published.duplicate), (72, 3, false));
    assert_eq!(published_table.files().await.unwrap().len(), 6);
    assert_eq!(state(&store).await, Vec::<String>::new());
    let (other, _) = self::table().await;
    append(other.lake(), &[history(1, 3), rows].concat()).await;
    assert_eq!(ask(&lake, ROWS).await, ask(other.lake(), ROWS).await);
    let newest = "SELECT device, last_value(value ORDER BY time) AS v FROM iot.r GROUP BY device ORDER BY device";
    assert_eq!(ask(&lake, newest).await, ask(other.lake(), newest).await);
}

#[tokio::test]
async fn a_load_that_is_run_again_adds_nothing() {
    let (table, store) = table().await;
    let load = table.load("a").await.unwrap();
    assert!(!load.add("0", &[batch(&history(1, 2))]).await.unwrap().duplicate);
    let files = store.paths().await.len();
    let again = reopen(&store).table("iot.r").await.unwrap().load("a").await.unwrap();
    assert!(again.add("0", &[batch(&history(1, 2))]).await.unwrap().duplicate);
    assert_eq!(store.paths().await.len(), files);
    again.publish().await.unwrap();

    let third = reopen(&store).table("iot.r").await.unwrap().load("a").await.unwrap();
    assert!(third.is_published());
    assert!(third.add("1", &[batch(&history(9, 1))]).await.unwrap().duplicate);
    let (table, published) = third.publish().await.unwrap();
    assert!(published.duplicate);
    assert_eq!(table.files().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_load_that_is_being_published_takes_no_more_parts() {
    let (table, store) = table().await;
    let load = table.load("a").await.unwrap();
    load.add("0", &[batch(&history(1, 1))]).await.unwrap();
    load.close().await.unwrap();
    let objects = store.paths().await;
    assert!(matches!(load.add("1", &[batch(&history(2, 1))]).await, Err(Error::Conflict(_))));
    assert!(matches!(load.discard().await, Err(Error::Conflict(_))));
    assert_eq!(store.paths().await, objects);
}

#[tokio::test]
async fn a_discarded_load_leaves_nothing() {
    let (table, store) = table().await;
    let before = store.paths().await;
    let load = table.load("a").await.unwrap();
    load.add("0", &[batch(&history(1, 2))]).await.unwrap();
    load.discard().await.unwrap();
    assert_eq!(store.paths().await, before);
}

#[tokio::test]
async fn a_dropped_table_takes_its_loads_along() {
    let (table, store) = table().await;
    table.load("a").await.unwrap().add("0", &[batch(&history(1, 2))]).await.unwrap();
    assert!(!state(&store).await.is_empty());
    let lake = reopen(&store);
    lake.drop_table("iot.r").await.unwrap();
    assert_eq!(state(&store).await, Vec::<String>::new());
    let left: Vec<_> = store.paths().await.into_iter().filter(|path| path.contains("/data/")).collect();
    assert_eq!(left, Vec::<String>::new());

    let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    assert!(table.load("a").await.unwrap().parts().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_load_whose_file_was_deleted_is_not_published() {
    let (table, store) = table().await;
    append(table.lake(), &history(1, 1)).await;
    let before: Vec<_> = store.paths().await.into_iter().filter(|path| path.contains("/data/")).collect();
    let load = table.load("a").await.unwrap();
    load.add("0", &[batch(&history(2, 2))]).await.unwrap();
    let staged = store.paths().await.into_iter().find(|path| path.contains("/data/") && !before.contains(path));
    table.lake().storage().delete(&format!("memory://test/{}", staged.unwrap())).await.unwrap();
    let rows = ask(table.lake(), ROWS).await;
    let error = load.publish().await.unwrap_err();
    assert!(matches!(&error, Error::Conflict(message) if message.contains("was deleted")), "{error}");
    assert_eq!(ask(&reopen(&store), ROWS).await, rows);
}

#[tokio::test]
async fn more_parts_than_a_merge_takes_become_one_file() {
    let (table, _) = table().await;
    let load = table.load("a").await.unwrap();
    for i in 0..60 {
        // Each part replaces the first reading of the one before.
        let rows = [(T0, 1, f64::from(i)), (T0 + i64::from(i + 1), 1, 0.5)];
        load.add(&i.to_string(), &[batch(&rows)]).await.unwrap();
    }
    let (table, published) = load.publish().await.unwrap();
    assert_eq!((published.rows, published.files), (61, 1));
    let first = "SELECT value FROM iot.r ORDER BY time LIMIT 1";
    assert!(ask(table.lake(), first).await.contains("59.0"));
}

/// Loads, live appends, compactions, and refreshes in random order give the same rows and the same rollup as plain appends
/// of the same rows. The live rows and those of two loads replace each other, the one that was added last counts, and a
/// run that stops is started again from its first part.
async fn compare_with_plain_appends(seed: u64) {
    let mut random = StdRng::seed_from_u64(seed);
    let (loaded, store) = table().await;
    let (plain, _) = table().await;
    for lake in [loaded.lake(), plain.lake()] {
        let rollup = "CREATE MATERIALIZED ROLLUP iot.r_1h AS
                      SELECT device, time_bucket(INTERVAL '1 hour', time) AS bucket, sum(value) AS s, count(*) AS n
                      FROM iot.r GROUP BY device, bucket";
        Session::new(lake.clone()).sql(rollup).await.unwrap().collect().await.unwrap();
    }
    let mut parts: Vec<(&str, String, Vec<Row>)> = vec![];
    for (load, devices) in [("first", 0..3), ("second", 2..4)] {
        for device in devices {
            let mut rows = history(device, 3);
            rows.iter_mut().for_each(|row| row.2 = f64::from(random.random_range(0..1000)));
            rows.shuffle(&mut random);
            let size = random.random_range(20..60);
            let named = |(i, rows): (usize, &[Row])| (load, format!("{device}-{i}"), rows.to_vec());
            parts.extend(rows.chunks(size).enumerate().map(named));
        }
    }
    parts.shuffle(&mut random);
    for (i, (load, name, rows)) in parts.iter().enumerate() {
        // Every step is one of a new process, which can have the table as it was before the last ones.
        let table = reopen(&store).table("iot.r").await.unwrap();
        table.load(load).await.unwrap().add(name, &[batch(rows)]).await.unwrap();
        append(plain.lake(), rows).await;
        if random.random_bool(0.4) {
            let live: Vec<Row> = (0..5)
                .map(|_| {
                    (
                        T0 + random.random_range(0..96) * HOUR,
                        random.random_range(0..4),
                        random.random_range(0..9).into(),
                    )
                })
                .collect();
            append(&reopen(&store), &live).await;
            append(plain.lake(), &live).await;
        }
        if random.random_bool(0.2) {
            let steps = MaintainOptions { compact: random.random_bool(0.7), ..MaintainOptions::default() };
            table.refresh().await.unwrap().maintain(steps).await.unwrap();
        }
        if random.random_bool(0.2) {
            let (load, name, rows) = &parts[random.random_range(0..=i)];
            let again = reopen(&store).table("iot.r").await.unwrap().load(load).await.unwrap();
            assert!(again.add(name, &[batch(rows)]).await.unwrap().duplicate, "seed {seed}");
        }
    }
    let mut loads = ["first", "second"];
    loads.shuffle(&mut random);
    for load in loads {
        reopen(&store).table("iot.r").await.unwrap().load(load).await.unwrap().publish().await.unwrap();
        if random.random_bool(0.5) {
            reopen(&store).table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        }
    }
    let table = plain.refresh().await.unwrap();
    table.maintain(MaintainOptions::default()).await.unwrap();
    let lake = reopen(&store);
    for sql in [ROWS, HOURS, "SELECT device, bucket, s, n FROM iot.r_1h ORDER BY device, bucket"] {
        assert_eq!(ask(&lake, sql).await, ask(plain.lake(), sql).await, "seed {seed}: {sql}");
    }
}

#[tokio::test]
async fn random_orders_equal_plain_appends() {
    // More with `TIMELAKE_TEST_SEEDS=200`.
    let seeds = std::env::var("TIMELAKE_TEST_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(6);
    for seed in 0..seeds {
        compare_with_plain_appends(seed).await;
    }
}

/// A process that loads is killed at each of its requests in turn. The rows are all there or not at all, and the next
/// process that runs the load finishes it.
#[tokio::test]
async fn a_load_killed_at_any_request() {
    let rows = history(2, 2);
    let run = |lake: Lake, rows: Vec<Row>| async move {
        let load = lake.table("iot.r").await.unwrap().load("a").await.unwrap();
        for (i, part) in rows.chunks(20).enumerate() {
            load.add(&i.to_string(), &[batch(part)]).await.unwrap();
        }
        load.publish().await.unwrap();
        crate::flush().await;
    };
    let (table, start) = table().await;
    append(table.lake(), &history(1, 2)).await;
    crate::flush().await;
    let before = ask(table.lake(), ROWS).await;
    let whole = start.fork();
    run(reopen(&whole), rows.clone()).await;
    let after = ask(&reopen(&whole), ROWS).await;
    let mut unseen = 0;
    for request in 1.. {
        let store = start.fork();
        let (killed, lake, rows_too) = (Arc::clone(&store), reopen(&store), rows.clone());
        let finished = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let mut held = killed.hold_request(request);
                tokio::select! {
                    () = run(lake, rows_too) => true,
                    _ = held.arrived() => false,
                }
            })
        })
        .join()
        .unwrap();
        store.cut(None);
        let found = ask(&reopen(&store), ROWS).await;
        assert!(found == after || (!finished && found == before), "killed at request {request}");
        unseen += usize::from(found == before);
        run(reopen(&store), rows.clone()).await;
        assert_eq!(ask(&reopen(&store), ROWS).await, after, "killed at request {request}");
        assert_eq!(state(&store).await, Vec::<String>::new(), "killed at request {request}");
        if finished {
            break;
        }
    }
    assert!(unseen > 10, "{unseen}");
}
