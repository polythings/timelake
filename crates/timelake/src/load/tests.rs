use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use serde_json::json;

use super::OnConflict;
use crate::commit::{Change, commit};
use crate::storage::Uploads;
use crate::testing::{
    FaultyStore, T0, answer, append_inserted_at, batch, change_metadata, faulty_lake, new_files, no_maintenance, opts,
    reopen, schema,
};
use crate::{Error, Lake, MaintainOptions, Session, Table, TableOptions};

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
    assert_ne!(state(&store).await, Vec::<String>::new());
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

const LEVELS: [&str; 2] = ["1 hour", "1 day"];

/// A rollup of each of [`LEVELS`]: the wider one is computed from the narrower one.
async fn create_rollups(lake: &Lake) {
    for (i, width) in LEVELS.iter().enumerate() {
        let rollup = format!(
            "CREATE MATERIALIZED ROLLUP iot.r_{i} AS
             SELECT device, time_bucket(INTERVAL '{width}', time) AS bucket, sum(value) AS s, count(*) AS n,
                    avg(value) AS mean, min(value) AS low, max(value) AS high,
                    first_value(value ORDER BY time) AS f, last_value(value ORDER BY time) AS l
             FROM iot.r GROUP BY device, bucket"
        );
        Session::new(lake.clone()).sql(&rollup).await.unwrap().collect().await.unwrap();
    }
}

/// The answers of a table and its rollups to queries of all kinds: rows, buckets from rollups, the rollups themselves, and
/// the newest values, which come from the last-value index.
async fn answers(lake: &Lake) -> Vec<(String, String)> {
    let mut queries = vec![
        ROWS.to_owned(),
        HOURS.to_owned(),
        "SELECT count(*) AS n FROM iot.r".to_owned(),
        "SELECT device, max(time) AS t, last_value(value ORDER BY time) AS v FROM iot.r GROUP BY device ORDER BY device"
            .to_owned(),
        "SELECT DISTINCT ON (device) device, time, value FROM iot.r ORDER BY device, time DESC".to_owned(),
    ];
    for (i, width) in LEVELS.iter().enumerate() {
        queries
            .push(format!("SELECT device, bucket, s, n, mean, low, high, f, l FROM iot.r_{i} ORDER BY device, bucket"));
        queries.push(format!(
            "SELECT device, time_bucket(INTERVAL '{width}', time) AS b, min(value) AS low, max(value) AS high,
                    first_value(value ORDER BY time) AS f, last_value(value ORDER BY time) AS l
             FROM iot.r GROUP BY device, b ORDER BY device, b"
        ));
    }
    let mut answers = vec![];
    for sql in queries {
        let answer = ask(lake, &sql).await;
        answers.push((sql, answer));
    }
    answers
}

/// The rows that a table should have, by series and time.
type Model = BTreeMap<(i32, i64), f64>;

fn put(model: &mut Model, rows: &[Row]) {
    model.extend(rows.iter().map(|(time, device, value)| ((*device, *time), *value)));
}

/// `loaded`, in the order in which the parts were added, as publishing puts them into a table.
fn publish(model: &mut Model, loaded: &[Row], on_conflict: OnConflict) {
    let mut rows = Model::new();
    put(&mut rows, loaded);
    for (key, value) in rows {
        match on_conflict {
            OnConflict::Existing => _ = model.entry(key).or_insert(value),
            OnConflict::Loaded => _ = model.insert(key, value),
        }
    }
}

/// The answers of a new table with the rows of `model` in one append, and new rollups.
async fn like(model: &Model, options: &TableOptions) -> Vec<(String, String)> {
    let (new, _) = faulty_lake();
    new.create_table("iot.r", &schema(), options.clone()).await.unwrap();
    append(&new, &model.iter().map(|((device, time), value)| (*time, *device, *value)).collect::<Vec<_>>()).await;
    create_rollups(&new).await;
    answers(&new).await
}

async fn assert_answers(lake: &Lake, expected: &[(String, String)], what: &str) {
    for ((sql, found), (_, expected)) in answers(lake).await.iter().zip(expected) {
        let (found, expected): (Vec<_>, Vec<_>) = (found.lines().collect(), expected.lines().collect());
        let differences: Vec<_> = found.iter().zip(&expected).filter(|(a, b)| a != b).take(10).collect();
        assert!(found == expected, "{what}: {sql}: {} and {} lines, {differences:#?}", found.len(), expected.len());
    }
}

/// Asserts that `lake` answers as a new table with the rows of `model`.
async fn assert_like(lake: &Lake, model: &Model, options: TableOptions, what: &str) {
    assert_answers(lake, &like(model, &options).await, what).await;
}

/// Deletes the rows of `gone` from the table and from `model`, which has the table's rows, as programs do that write files
/// anew without them: PyIceberg, DuckDB, and Spark can. The rows that are left keep no insertion time.
async fn delete_as_another(store: &Arc<FaultyStore>, model: &mut Model, gone: impl Fn(i32, i64) -> bool) {
    let day = |time: i64| i32::try_from(time.div_euclid(DAY)).unwrap();
    let days: HashSet<_> =
        model.keys().filter(|(device, time)| gone(*device, *time)).map(|(_, time)| Some(day(*time))).collect();
    if days.is_empty() {
        return;
    }
    model.retain(|(device, time), _| !gone(*device, *time));
    let table = reopen(store).table("iot.r").await.unwrap();
    let files = table.files().await.unwrap();
    let removed: Vec<_> = files.iter().filter(|file| days.contains(&table.partition_of(file))).cloned().collect();
    let left = model.iter().filter(|((_, time), _)| days.contains(&Some(day(*time))));
    let left: Vec<Row> = left.map(|((device, time), value)| (*time, *device, *value)).collect();
    let uploads = Uploads::default();
    let added = if left.is_empty() { vec![] } else { new_files(&table, &[batch(&left)], 0, &uploads).await };
    let sequence_numbers = vec![table.metadata().last_sequence_number() + 1; added.len()];
    let change = Change::Replace { removed, added, sequence_numbers };
    let (table, _) = commit(&table, change, HashMap::new(), uploads).await.unwrap();
    change_metadata(&table, |metadata| {
        let id = metadata["current-snapshot-id"].clone();
        let mut snapshots = metadata["snapshots"].as_array_mut().unwrap().iter_mut();
        let snapshot = snapshots.find(|snapshot| snapshot["snapshot-id"] == id).unwrap();
        let entries = snapshot["summary"].as_object_mut().unwrap();
        entries.retain(|key, _| !key.starts_with("timelake."));
        entries.insert("operation".into(), json!("overwrite"));
    })
    .await;
    crate::flush().await;
}

/// Asserts that a snapshot refers to every data file.
async fn assert_no_orphans(store: &Arc<FaultyStore>, what: &str) {
    let lake = reopen(store);
    let mut known = HashSet::new();
    for name in ["iot.r", "iot.r_0", "iot.r_1"] {
        let Ok(table) = lake.table(name).await else { continue };
        for snapshot in table.metadata().snapshots() {
            let files = table.files_at(snapshot).await.unwrap();
            known.extend(
                files.iter().map(|file| file.data_file.file_path().trim_start_matches("memory://test/").to_owned()),
            );
        }
    }
    let files: Vec<_> = store.paths().await.into_iter().filter(|path| path.contains("/data/")).collect();
    let orphans: Vec<_> = files.into_iter().filter(|path| !known.contains(path)).collect();
    assert_eq!(orphans, Vec::<String>::new(), "{what}");
}

fn live_rows(random: &mut StdRng) -> Vec<Row> {
    let mut rows = Model::new();
    for _ in 0..5 {
        rows.insert(
            (random.random_range(0..4), T0 + random.random_range(0..96) * HOUR),
            random.random_range(0..9).into(),
        );
    }
    rows.into_iter().map(|((device, time), value)| (time, device, value)).collect()
}

/// The parts of two loads in the order in which they are added, with the load and the name of each. The loads share the
/// readings of a device, with other values.
fn random_parts(random: &mut StdRng) -> Vec<(&'static str, String, Vec<Row>)> {
    let mut parts: Vec<(&'static str, String, Vec<Row>)> = vec![];
    for (load, devices) in [("first", 0..3), ("second", 2..4)] {
        for device in devices {
            let mut rows = history(device, 3);
            for row in &mut rows {
                row.2 = random.random_range(0..1000).into();
            }
            if random.random_bool(0.3) {
                // The same readings twice, with other values.
                rows.extend(rows.clone().iter().map(|row| (row.0, row.1, row.2 + 0.5)));
            }
            rows.shuffle(random);
            let size = random.random_range(20..90);
            let named = |(i, rows): (usize, &[Row])| (load, format!("{device}-{i}"), rows.to_vec());
            parts.extend(rows.chunks(size).enumerate().map(named));
        }
    }
    parts.shuffle(random);
    parts
}

/// Two loads whose rows replace each other's and those of live appends, in random order with compactions and refreshes,
/// give the same answers as a table with the rows that should count. A run that stops is started again from its first
/// part, another program deletes rows, and live rows arrive while a load is published.
async fn compare_with_a_new_table(seed: u64) {
    let mut random = StdRng::seed_from_u64(seed);
    let options = TableOptions { ingest_time: random.random_bool(0.3).then_some(false), ..opts() };
    let (lake, store) = faulty_lake();
    lake.create_table("iot.r", &schema(), options.clone()).await.unwrap();
    let mut model = Model::new();
    if random.random_bool(0.7) {
        create_rollups(&lake).await;
    }
    // In every third order, another program deletes rows.
    let deletes = random.random_ratio(1, 3);
    let parts = random_parts(&mut random);
    for (i, (load, name, rows)) in parts.iter().enumerate() {
        // Every step is one of a new process, which can have the table as it was before the last ones.
        let table = reopen(&store).table("iot.r").await.unwrap();
        table.load(load).await.unwrap().add(name, &[batch(rows)]).await.unwrap();
        if random.random_bool(0.4) {
            let live = live_rows(&mut random);
            append(&reopen(&store), &live).await;
            put(&mut model, &live);
        }
        if deletes && random.random_bool(0.2) {
            let (device, from) = (random.random_range(0..4), T0 + random.random_range(0..96) * HOUR);
            delete_as_another(&store, &mut model, |of, time| of == device && time >= from).await;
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
    let mut done = vec![];
    for id in loads {
        let on_conflict = if random.random_bool(0.5) { OnConflict::Existing } else { OnConflict::Loaded };
        done.push((id, on_conflict));
        let rows: Vec<Row> =
            parts.iter().filter(|(load, ..)| *load == id).flat_map(|(.., rows)| rows.clone()).collect();
        let load = reopen(&store).table("iot.r").await.unwrap().load(id).await.unwrap().on_conflict(on_conflict);
        if random.random_bool(0.5) {
            // Others commit just before the load does.
            let mut held = store.hold(crate::testing::Op::Put, "metadata.json");
            let publishing = tokio::spawn(async move { load.publish().await });
            held.arrived().await;
            if deletes && random.random_bool(0.5) {
                let device = random.random_range(0..4);
                delete_as_another(&store, &mut model, |of, _| of == device).await;
            }
            let live = live_rows(&mut random);
            append(&reopen(&store), &live).await;
            held.release();
            publishing.await.unwrap().unwrap();
            // The live rows were inserted later, but committed earlier: that counts if the table has no insertion times.
            if options.ingest_time == Some(false) {
                put(&mut model, &live);
                publish(&mut model, &rows, on_conflict);
            } else {
                publish(&mut model, &rows, on_conflict);
                put(&mut model, &live);
            }
        } else {
            load.publish().await.unwrap();
            publish(&mut model, &rows, on_conflict);
        }
        if random.random_bool(0.5) {
            reopen(&store).table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
        }
    }
    let what = format!("seed {seed}, {done:?}, insertion times {:?}", options.ingest_time);
    let lake = reopen(&store);
    if lake.table("iot.r_0").await.is_err() {
        create_rollups(&lake).await;
    }
    lake.table("iot.r")
        .await
        .unwrap()
        .maintain(MaintainOptions { compact: false, ..Default::default() })
        .await
        .unwrap();
    assert_like(&lake, &model, options.clone(), &what).await;
    lake.table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
    assert_like(&lake, &model, options, &format!("{what}, compacted")).await;
    crate::flush().await;
    assert_no_orphans(&store, &what).await;
}

#[tokio::test]
async fn random_orders_equal_a_new_table() {
    // More with `TIMELAKE_TEST_SEEDS=200`.
    let seeds = std::env::var("TIMELAKE_TEST_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(6);
    for seed in 0..seeds {
        compare_with_a_new_table(seed).await;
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

/// A live append comes at each request of publishing in turn, with a row that the load has too. It is respected, whether it
/// is in the table when the load is committed or comes after that. Each request is tried with one of the four kinds of
/// tables and loads, and with all if `TIMELAKE_TEST_SEEDS` is set.
#[tokio::test]
async fn a_live_append_at_any_request_of_publishing() {
    let all = std::env::var_os("TIMELAKE_TEST_SEEDS").is_some();
    for (i, ingest_time) in [None, Some(false)].into_iter().enumerate() {
        for (j, on_conflict) in [OnConflict::Existing, OnConflict::Loaded].into_iter().enumerate() {
            let options = TableOptions { ingest_time, ..opts() };
            let (lake, start) = faulty_lake();
            let table = lake.create_table("iot.r", &schema(), options.clone()).await.unwrap();
            create_rollups(&lake).await;
            let before = [(T0, 2, -1.0), (T0 + DAY, 1, -2.0)];
            append(&lake, &before).await;
            let load = table.load("a").await.unwrap();
            let rows = history(2, 2);
            for (i, part) in rows.chunks(30).enumerate() {
                load.add(&i.to_string(), &[batch(part)]).await.unwrap();
            }
            crate::flush().await;
            let live = [(T0 + HOUR, 2, -3.0), (T0 + 47 * HOUR, 2, -4.0), (T0 + 47 * HOUR, 3, -5.0)];
            let (mut first, mut last) = (Model::new(), Model::new());
            for model in [&mut first, &mut last] {
                put(model, &before);
            }
            publish(&mut last, &rows, on_conflict);
            put(&mut last, &live);
            put(&mut first, &live);
            publish(&mut first, &rows, on_conflict);
            let (first, last) = (like(&first, &options).await, like(&last, &options).await);
            for request in (1 + i * 2 + j..).step_by(if all { 1 } else { 4 }) {
                let store = start.fork();
                let load = reopen(&store).table("iot.r").await.unwrap().load("a").await.unwrap();
                let load = load.on_conflict(on_conflict);
                let mut held = store.hold_request(request);
                let publishing = tokio::spawn(async move { load.publish().await.map(|_| ()) });
                let came = tokio::select! {
                    _ = held.arrived() => true,
                    () = async { while !publishing.is_finished() { tokio::time::sleep(Duration::from_millis(1)).await } } => false,
                };
                if came {
                    append(&reopen(&store), &live).await;
                    held.release();
                } else {
                    held.release();
                    append(&reopen(&store), &live).await;
                }
                publishing.await.unwrap().unwrap();
                let what = format!("request {request}, {on_conflict}, insertion times {ingest_time:?}");
                let lake = reopen(&store);
                let steps = MaintainOptions { compact: false, ..MaintainOptions::default() };
                lake.table("iot.r").await.unwrap().maintain(steps).await.unwrap();
                // Loaded rows count instead of those that are there when they are committed. If the row came meanwhile, it
                // can be either.
                let found = ask(&lake, ROWS).await;
                let model = if on_conflict == OnConflict::Loaded && found.contains("49.0") { &first } else { &last };
                assert_answers(&lake, model, &what).await;
                crate::flush().await;
                assert_no_orphans(&store, &what).await;
                if !came {
                    assert!(request > 15, "{what}");
                    break;
                }
            }
        }
    }
}

/// Rows that can't have the series and time of one in the table are published as they were written.
#[tokio::test]
async fn files_are_rewritten_only_where_rows_can_meet() {
    for on_conflict in [OnConflict::Existing, OnConflict::Loaded] {
        let (table, store) = table().await;
        append(table.lake(), &history(1, 4)).await;
        let load = table.load("new series").await.unwrap().on_conflict(on_conflict);
        load.add("0", &[batch(&history(2, 4))]).await.unwrap();
        let (_, published) = load.publish().await.unwrap();
        assert_eq!((published.files, published.files_merged), (4, 0), "{on_conflict}");

        // Later rows of a series that the table has.
        let load = table.load("later").await.unwrap().on_conflict(on_conflict);
        let rows: Vec<Row> = history(1, 6).into_iter().filter(|row| row.0 >= T0 + 4 * DAY).collect();
        load.add("0", &[batch(&rows)]).await.unwrap();
        append(table.lake(), &history(3, 6)).await;
        assert_eq!(load.publish().await.unwrap().1.files_merged, 0, "{on_conflict}");

        let load = table.load("same").await.unwrap().on_conflict(on_conflict);
        let rows: Vec<Row> = history(1, 6).into_iter().map(|row| (row.0, row.1, -row.2 - 1.0)).collect();
        load.add("0", &[batch(&rows[60..])]).await.unwrap();
        append(table.lake(), &rows[70..80]).await;
        let (_, published) = load.publish().await.unwrap();
        // All rows are there already, or only those that arrived after the part was added are in the way.
        let expected = if on_conflict == OnConflict::Existing { (0, 4, 84) } else { (84, 2, 0) };
        let found = (published.rows, published.files_merged, published.rows_left_out);
        assert_eq!(found, expected, "{on_conflict}");
        assert!(reopen(&store).table("iot.r").await.unwrap().load("same").await.unwrap().is_published());
        crate::flush().await;
        assert_no_orphans(&store, &on_conflict.to_string()).await;
    }
}

/// Retention drops days before, while, and after a load has rows of them: the rest is as if the rows had been appended.
#[tokio::test]
async fn retention_applies_to_loaded_rows() {
    let retention = Duration::from_hours(5 * 24);
    let options = TableOptions { retention: Some(retention), ..opts() };
    let today = chrono::Utc::now().timestamp_micros() / DAY * DAY;
    let rows = |device: i32| -> Vec<Row> {
        (0..9 * 24).map(|hour| (today - 8 * DAY + hour * HOUR, device, f64::from(device) + hour as f64)).collect()
    };
    for on_conflict in [OnConflict::Existing, OnConflict::Loaded] {
        for dropped in 0..3 {
            let (lake, store) = faulty_lake();
            let table = lake.create_table("iot.r", &schema(), options.clone()).await.unwrap();
            append(&lake, &rows(1)).await;
            create_rollups(&lake).await;
            let load = table.load("a").await.unwrap().on_conflict(on_conflict);
            let maintain = async |at: i32| {
                if at == dropped {
                    reopen(&store).table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
                }
            };
            maintain(0).await;
            load.add("0", &[batch(&rows(2)), batch(&rows(1))]).await.unwrap();
            maintain(1).await;
            load.publish().await.unwrap();
            maintain(2).await;
            let lake = reopen(&store);
            lake.table("iot.r").await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
            let oldest = "SELECT device, count(*) AS n, min(value) AS v FROM iot.r GROUP BY device ORDER BY device";
            let found = ask(&lake, oldest).await;
            let (plain, _) = faulty_lake();
            let table = plain.create_table("iot.r", &schema(), options.clone()).await.unwrap();
            append(&plain, &[rows(1), rows(2)].concat()).await;
            table.refresh().await.unwrap().maintain(MaintainOptions::default()).await.unwrap();
            assert_eq!(found, ask(&plain, oldest).await, "{on_conflict}, dropped {dropped}");
        }
    }
}

/// A rollback takes away the newest row of a series of which the load has one that is as new, or older: the last-value
/// index has that then. With insertion times, the load needn't look at the table's row, since that was inserted later.
#[tokio::test]
async fn the_index_has_loaded_series_whose_newer_rows_are_taken_away() {
    for (ingest_time, newer) in [(true, 9 * DAY), (true, 0), (false, 9 * DAY), (false, 0)] {
        let (lake, store) = faulty_lake();
        let options = TableOptions { ingest_time: Some(ingest_time), ..opts() };
        let table = lake.create_table("iot.r", &schema(), options).await.unwrap();
        append(&lake, &[(T0, 2, 1.0)]).await;
        let snapshot = lake.table("iot.r").await.unwrap().metadata().current_snapshot_id().unwrap();
        let load = table.load("a").await.unwrap();
        load.add("0", &[batch(&[(T0 + DAY, 1, 2.0)])]).await.unwrap();
        append(&lake, &[(T0 + DAY + newer, 1, 1.0)]).await;
        let mut held = store.hold(crate::testing::Op::Put, "metadata.json");
        let publishing = tokio::spawn(async move { load.publish().await.map(|_| ()) });
        held.arrived().await;
        reopen(&store).table("iot.r").await.unwrap().rollback(snapshot).await.unwrap();
        held.release();
        publishing.await.unwrap().unwrap();
        let s = Session::new(reopen(&store));
        let found = s.sql_with_stats("SELECT DISTINCT device FROM iot.r").await.unwrap();
        let devices: usize = found.batches.iter().map(arrow::array::RecordBatch::num_rows).sum();
        let case = format!("insertion times {ingest_time}, {newer} µs newer");
        assert_eq!((devices, found.stats.scan.files), (2, 0), "{case}");
    }
}

/// A rollback takes the live rows away against which a load was prepared: the loaded ones are there then.
#[tokio::test]
async fn rows_that_a_rollback_took_away_are_loaded() {
    let (table, store) = table().await;
    append(table.lake(), &[(T0, 1, 0.0)]).await;
    let first = table.refresh().await.unwrap();
    append(table.lake(), &[(T0 + HOUR, 1, -1.0)]).await;
    let load = table.load("a").await.unwrap();
    load.add("0", &[batch(&history(1, 1))]).await.unwrap();
    let mut held = store.hold(crate::testing::Op::Put, "metadata.json");
    let publishing = tokio::spawn(async move { load.publish().await });
    held.arrived().await;
    let snapshot = first.current_snapshot().unwrap().snapshot_id();
    reopen(&store).table("iot.r").await.unwrap().rollback(snapshot).await.unwrap();
    held.release();
    let (table, _) = publishing.await.unwrap().unwrap();
    let mut model = Model::new();
    put(&mut model, &history(1, 1));
    put(&mut model, &[(T0, 1, 0.0)]);
    create_rollups(table.lake()).await;
    assert_like(table.lake(), &model, opts(), "after the rollback").await;
}

/// Rows with an insertion time in the future, as a clock that is ahead gives them, are replaced all the same.
#[tokio::test]
async fn corrections_replace_rows_inserted_later() {
    let (table, _) = table().await;
    let ahead = chrono::Utc::now().timestamp_micros() + DAY;
    let table = append_inserted_at(&table, &[batch(&history(1, 2))], ahead).await;
    let corrected: Vec<Row> = history(1, 2).into_iter().map(|row| (row.0, row.1, -row.2)).collect();
    let load = table.load("a").await.unwrap().on_conflict(OnConflict::Loaded);
    load.add("0", &[batch(&corrected)]).await.unwrap();
    let (table, _) = load.publish().await.unwrap();
    let mut model = Model::new();
    put(&mut model, &corrected);
    create_rollups(table.lake()).await;
    assert_like(table.lake(), &model, opts(), "corrected").await;
}

#[tokio::test]
async fn loads_that_nobody_ends_are_listed_and_discarded() {
    let (table, store) = table().await;
    let before = store.paths().await;
    let abandoned = table.load("abandoned").await.unwrap();
    abandoned.add("0", &[batch(&history(1, 2))]).await.unwrap();
    abandoned.add("1", &[batch(&history(2, 1))]).await.unwrap();
    let begun = table.load("publishing").await.unwrap();
    begun.add("0", &[batch(&history(3, 1))]).await.unwrap();
    begun.close().await.unwrap();
    let table = reopen(&store).table("iot.r").await.unwrap();
    let loads = table.loads().await.unwrap();
    let found: Vec<_> = loads.iter().map(|load| (load.id.as_str(), load.parts, load.rows, load.publishing)).collect();
    assert_eq!(found, [("abandoned", 2, 72, false), ("publishing", 1, 24, true)]);
    assert_eq!(table.discard_loads(Duration::from_hours(1)).await.unwrap(), vec![]);
    let discarded = table.discard_loads(Duration::ZERO).await.unwrap();
    assert_eq!(discarded.iter().map(|load| load.id.as_str()).collect::<Vec<_>>(), ["abandoned"]);
    // The process that still adds parts to it learns of it, at the latest when it publishes.
    abandoned.add("2", &[batch(&history(1, 1))]).await.unwrap();
    assert!(matches!(abandoned.publish().await, Err(Error::Conflict(_))));
    abandoned.discard().await.unwrap();
    begun.publish().await.unwrap();
    assert_eq!(table.loads().await.unwrap(), vec![]);
    let left: Vec<_> = store.paths().await.into_iter().filter(|path| path.contains("/ingest/")).collect();
    assert_eq!(left, before.into_iter().filter(|path| path.contains("/ingest/")).collect::<Vec<_>>());
}

#[tokio::test]
async fn publishing_goes_on_with_the_choice_it_was_begun_with() {
    let (table, _) = table().await;
    let load = table.load("a").await.unwrap();
    load.add("0", &[batch(&history(1, 1))]).await.unwrap();
    load.close().await.unwrap();
    let error = load.clone().on_conflict(OnConflict::Loaded).publish().await.unwrap_err();
    assert!(error.to_string().contains("on-conflict existing"), "{error}");
    load.publish().await.unwrap();
}
