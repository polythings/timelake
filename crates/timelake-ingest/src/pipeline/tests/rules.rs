//! Rules over whole pipelines: the events they write, and that a crash doesn't change them.

use std::path::PathBuf;

use timelake::arrow::util::display::{ArrayFormatter, FormatOptions};

use super::*;

/// A reading of `device` at second `s`.
fn reading(device: &str, s: u32, value: f64) -> String {
    format!(r#"{{"time": "2026-01-01T00:{:02}:{:02}Z", "device": "{device}", "value": {value}}}"#, s / 60, s % 60)
}

/// Every event, in the order of their times: `second state rule device since value`, with `columns`
/// after them.
async fn events_with(dir: &TempDir, columns: &str) -> Vec<String> {
    let more = if columns.is_empty() { String::new() } else { format!(", {columns}") };
    let second = |column: &str| {
        format!("CAST(date_part('epoch', {column}) - date_part('epoch', TIMESTAMP '2026-01-01') AS BIGINT)")
    };
    let sql = format!(
        "SELECT {}, state, rule, device, {}, value{more} FROM iot.r_events ORDER BY time, rule, device, state",
        second("time"),
        second("since")
    );
    let lake = lake(dir);
    if lake.table("iot.r_events").await.is_err() {
        return vec![];
    }
    let batches = Session::new(lake).sql(&sql).await.unwrap().collect().await.unwrap();
    let mut lines = vec![];
    for batch in batches {
        let options = FormatOptions::default().with_null("-");
        let columns: Vec<_> = batch.columns().iter().map(|c| ArrayFormatter::try_new(c, &options).unwrap()).collect();
        let line = |row| columns.iter().map(|c| c.value(row).to_string()).collect::<Vec<_>>().join(" ");
        lines.extend((0..batch.num_rows()).map(line));
    }
    lines
}

async fn events(dir: &TempDir) -> Vec<String> {
    events_with(dir, "").await
}

/// The file with version `number` of the state of `part`.
fn state_file(dir: &TempDir, part: &str, number: u64) -> PathBuf {
    dir.path().join(format!("iot/r/ingest/p/rules/{part}/v{number}.parquet"))
}

/// Which version of the state of `part` is the newest, or 0 without one.
fn newest_state(dir: &TempDir, part: &str) -> u64 {
    (1..100).rev().find(|number| state_file(dir, part, *number).is_file()).unwrap_or(0)
}

const HOT: &str = "rules:\n  - {name: hot, severity: high, range: {column: value, max: 80, hysteresis: 5}}\n";

#[tokio::test]
async fn what_a_rule_finds_is_in_the_events_table_once_a_batch_is_acknowledged() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    let first = [reading("a", 1, 81.0), reading("b", 1, 20.0), reading("a", 2, 90.0), "bad".into()];
    commit(&pipeline, ndjson(&first)).await;
    assert_eq!(events(&dir).await, ["1 raised hot a 1 81.0"]);
    // 79 is under the limit, but not by the hysteresis.
    commit(&pipeline, ndjson(&[reading("a", 3, 79.0), reading("a", 4, 75.0)])).await;
    let columns = "severity, message, pipeline, source";
    let expected = [
        "1 raised hot a 1 81.0 high value is 81, over 80 p iot.r",
        "4 cleared hot a 1 75.0 high value is 75, back in its range p iot.r",
    ];
    assert_eq!(events_with(&dir, columns).await, expected);
    // One incident with two events, which a consumer can tell apart.
    let ids = "SELECT count(DISTINCT id) * 10 + count(DISTINCT incident) FROM iot.r_events";
    assert_eq!(count(&dir, ids).await, 21);
    let stats = pipeline.stats();
    assert_eq!((stats.events, stats.rule_skips, stats.rule_errors), (2, 0, 0));
}

#[tokio::test]
async fn each_kind_of_rule_looks_at_each_series_by_itself() {
    let dir = TempDir::new().unwrap();
    let rules = "rules:
  - {name: jump, where: device <> 'c', rate_of_change: {column: value, max: 10, per: 1s}}
  - {name: stuck, flatline: {column: value, for: 3s}}
  - {name: odd, sql: {when: 12 / value > 2 AND device = 'b', for: 1s, column: value}}\n";
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    let mut lines = vec![];
    for (s, a, b, c) in
        [(0, 1.0, 9.0, 0.0), (1, 30.0, 5.0, 50.0), (2, 30.0, 5.0, 0.0), (3, 30.0, 0.0, 50.0), (4, 30.0, 6.0, 0.0)]
    {
        lines.extend([reading("a", s, a), reading("b", s, b), reading("c", s, c)]);
    }
    // In commits of their own, or in one: what is remembered makes no difference.
    for line in &lines[..8] {
        commit(&pipeline, ndjson(std::slice::from_ref(line))).await;
    }
    commit(&pipeline, ndjson(&lines[8..])).await;
    let expected = [
        "1 raised jump a 1 30.0",
        "2 cleared jump a 1 30.0",
        "2 raised odd b 1 5.0",
        "4 cleared odd b 1 6.0",
        "4 raised stuck a 1 30.0",
    ];
    assert_eq!(events(&dir).await, expected);
    // A float divided by zero is infinite, and no error.
    assert_eq!(pipeline.stats().rule_errors, 0);
}

/// Readings of two devices in the order they arrive: some late, and two with one time.
fn arriving() -> Vec<String> {
    let of = |device: &'static str| move |(s, value): (u32, f64)| reading(device, s, value);
    let a = [(1, 70.0), (2, 85.0), (4, 90.0), (3, 60.0), (4, 60.0), (5, 74.0), (7, 99.0), (6, 10.0), (8, 95.0)]
        .map(of("a"));
    let b = [(1, 99.0), (2, 98.0), (3, 97.0), (5, 70.0), (4, 99.0), (6, 81.0), (7, 82.0), (8, 75.0), (9, 85.0)]
        .map(of("b"));
    a.into_iter().zip(b).flat_map(|(a, b)| [a, b]).collect()
}

/// Every batch of `lines`, cut to `size` lines each, is committed by one pipeline.
async fn deliver(dir: &TempDir, rules: &str, lines: &[String], size: usize) {
    let pipeline = Pipeline::open(config(dir, rules)).await.unwrap();
    for lines in lines.chunks(size) {
        commit(&pipeline, ndjson(lines)).await;
    }
    pipeline.close(LONG).await.unwrap();
}

const HELD: &str = "rules:
  - {name: hot, range: {column: value, max: 80, hysteresis: 5}}
  - {name: longer, range: {column: value, max: 80, for: 2s}}
  - {name: jump, rate_of_change: {column: value, max: 20, per: 1s}}\n";

/// What a process that ends while it commits a batch was about to store or to send.
#[derive(Clone, Copy, Debug)]
enum Stop {
    Rows,
    State,
    Events,
    Acknowledgement,
}

/// Puts a file in the place of the events table's data, or of the table if there is none. Nothing can
/// be written to it until the returned function is called.
fn block_events(dir: &TempDir) -> impl FnOnce() + use<> {
    let table = dir.path().join("iot/r_events");
    let (place, aside) =
        if table.is_dir() { (table.join("data"), table.join("aside")) } else { (table, dir.path().join("aside")) };
    let there = place.is_dir();
    if there {
        std::fs::rename(&place, &aside).unwrap();
    }
    std::fs::write(&place, "").unwrap();
    move || {
        std::fs::remove_file(&place).unwrap();
        if there {
            std::fs::rename(&aside, &place).unwrap();
        }
    }
}

/// A process that commits `before` and ends at `stop` while it commits `batch`.
fn process_that_ends(dir: &TempDir, stop: Stop, before: &[String], batch: &[String]) {
    let process = Runtime::new().unwrap();
    let unblock = process.block_on(async {
        deliver(dir, HELD, before, 3).await;
        let saved = newest_state(dir, "_all");
        let fault = match stop {
            Stop::Rows => Fault::HangBefore,
            Stop::State => Fault::HangAfter,
            Stop::Events | Stop::Acknowledgement => Fault::None,
        };
        let (pipeline, table) = open_faulty(dir, HELD, fault).await;
        let mut unblock = None;
        if matches!(stop, Stop::Events) {
            // The first thing it does is to write the events of the state that is there.
            if let Some(last) = before.last() {
                commit(&pipeline, ndjson(std::slice::from_ref(last))).await;
            }
            unblock = Some(block_events(dir));
        }
        let receipt = pipeline.push(ndjson(batch)).unwrap();
        match stop {
            Stop::Rows | Stop::State => reach(pipeline.clone(), table, receipt).await,
            Stop::Events => {
                let stored = async {
                    while newest_state(dir, "_all") == saved {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                tokio::select! {
                    flushed = pipeline.flush() => panic!("acknowledged without its events: {flushed:?}"),
                    stored = tokio::time::timeout(SOON, stored) => stored.expect("no state is stored"),
                }
            }
            Stop::Acknowledgement => pipeline.flush().await.unwrap(),
        }
        std::mem::forget(pipeline);
        let stored = matches!(stop, Stop::Events | Stop::Acknowledgement);
        assert_eq!(newest_state(dir, "_all"), saved + u64::from(stored), "{stop:?}");
        unblock
    });
    process.shutdown_background();
    if let Some(unblock) = unblock {
        unblock();
    }
}

/// Whatever a process was doing when it ended, and however the source cuts its records into batches
/// the next time, the events are the same: no other ones, none twice, with the same ids.
#[test]
fn the_events_are_the_same_wherever_a_process_ends() {
    let lines = arriving();
    let now = |dir: &TempDir| Runtime::new().unwrap().block_on(events_with(dir, "id, incident"));
    let undisturbed = TempDir::new().unwrap();
    Runtime::new().unwrap().block_on(deliver(&undisturbed, HELD, &lines, 1));
    let expected = now(&undisturbed);
    assert!(expected.len() > 8, "{expected:?}");
    for stop in [Stop::Rows, Stop::State, Stop::Events, Stop::Acknowledgement] {
        for (committed, size) in [(0, 5), (6, 4), (6, 7), (9, 18)] {
            let dir = TempDir::new().unwrap();
            process_that_ends(&dir, stop, &lines[..committed], &lines[committed..committed + 7]);
            // The source goes back to what was acknowledged, or further.
            for from in [committed, 0] {
                Runtime::new().unwrap().block_on(deliver(&dir, HELD, &lines[from..], size));
                assert_eq!(now(&dir), expected, "{stop:?} after {committed}, then batches of {size} from {from}");
            }
        }
    }
}

/// Only the state has them, and nobody may ever send the batch again.
#[test]
fn events_that_a_process_left_are_written_without_new_rows() {
    let dir = TempDir::new().unwrap();
    process_that_ends(&dir, Stop::Events, &[], &[reading("a", 1, 70.0), reading("a", 2, 90.0)]);
    Runtime::new().unwrap().block_on(async {
        assert_eq!(events(&dir).await, [""; 0]);
        let pipeline = Pipeline::open(config(&dir, HELD)).await.unwrap();
        let written = async {
            while pipeline.stats().events == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(SOON, written).await.expect("nobody writes them");
        assert_eq!(events(&dir).await, ["2 raised hot a 2 90.0"]);
        // The next ones come from the state, and none of these again.
        commit(&pipeline, ndjson(&[reading("a", 3, 60.0)])).await;
        assert_eq!(events(&dir).await.len(), 3);
        assert_eq!(pipeline.stats().events, 3);
    });
}

/// The state is what keeps rows from being looked at twice, and has the events, so it is stored before
/// anyone is told.
#[cfg(unix)]
#[tokio::test]
async fn nobody_is_told_before_the_state_is_stored() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, &format!("{HOT}buffer: {{max_rows: 1}}"))).await.unwrap();
    // A link to nothing: there is no state to read, and none can be created.
    let state = state_file(&dir, "_all", 1);
    std::fs::create_dir_all(state.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(dir.path().join("nowhere"), &state).unwrap();
    let receipt = pipeline.push(ndjson(&[reading("a", 1, 90.0)])).unwrap();
    begins_to_fail(&pipeline).await;
    assert_eq!(events(&dir).await, [""; 0]);
    assert_eq!(receipt.committed_within(Duration::ZERO).await, Err(WaitError::TimedOut(Duration::ZERO)));

    std::fs::remove_file(&state).unwrap();
    assert_eq!(receipt.committed_within(LONG).await.unwrap().rows, 1);
    assert_eq!(events(&dir).await, ["1 raised hot a 1 90.0"]);
}

/// Rows that are late, and rows from the future, would change what was found before.
#[tokio::test]
async fn rows_out_of_order_are_not_looked_at() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 5, 70.0), reading("a", 4, 99.0), reading("a", 5, 99.0)])).await;
    let future = r#"{"time": "2999-01-01T00:00:00Z", "device": "a", "value": 99}"#;
    commit(&pipeline, ndjson(&[future.into(), reading("a", 3, 99.0)])).await;
    assert_eq!((events(&dir).await, pipeline.stats().rule_skips), (vec![], 4));
    commit(&pipeline, ndjson(&[reading("a", 6, 99.0)])).await;
    assert_eq!(events(&dir).await, ["6 raised hot a 6 99.0"]);
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 5);
}

/// A device that couldn't send for half an hour sends its readings then, in their order. Another one, which
/// reached another process all the while, is far ahead by that time.
#[tokio::test]
async fn a_device_that_was_offline_raises_its_alarms_when_its_readings_arrive() {
    let dir = TempDir::new().unwrap();
    let rules = "rules:
  - {name: hot, range: {column: value, max: 80, hysteresis: 5}}
  - {name: longer, range: {column: value, max: 80, for: 1m}}\n";
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    let other = Pipeline::open(config(&dir, rules)).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 0, 20.0), reading("b", 0, 20.0)])).await;
    for (s, value) in [(600, 90.0), (900, 20.0), (1_800, 21.0)] {
        commit(&other, ndjson(&[reading("b", s, value)])).await;
    }
    // The time after the device is `since`. When an incident ends, it is still the time at which it began,
    // since both events are about the same incident, and its ids are made from that time.
    let ahead = ["600 raised hot b 600 90.0", "900 cleared hot b 600 20.0"];
    assert_eq!(events(&dir).await, ahead);

    let kept = [(60, 85.0), (90, 86.0), (120, 87.0), (300, 20.0), (900, 95.0), (1_200, 60.0)];
    for (n, readings) in kept.chunks(2).enumerate() {
        // Together with newer ones of the other device.
        let newer = reading("b", 1_801 + u32::try_from(n).unwrap(), 21.0);
        let lines: Vec<_> = readings.iter().map(|(s, value)| reading("a", *s, *value)).chain([newer]).collect();
        commit(&pipeline, ndjson(&lines)).await;
    }
    let expected = [
        "60 raised hot a 60 85.0",
        "120 raised longer a 60 87.0",
        "300 cleared hot a 60 20.0",
        "300 cleared longer a 60 20.0",
        ahead[0],
        "900 raised hot a 900 95.0",
        ahead[1],
        "1200 cleared hot a 900 60.0",
    ];
    assert_eq!(events(&dir).await, expected);
    assert_eq!((pipeline.stats().rule_skips, other.stats().rule_skips), (0, 0));
}

/// Such a device sends what it measures now first, and what it kept after that: this is stored, but late.
#[tokio::test]
async fn readings_that_were_kept_raise_nothing_after_a_newer_one() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 0, 20.0)])).await;
    commit(&pipeline, ndjson(&[reading("a", 1_800, 90.0), reading("a", 60, 95.0)])).await;
    commit(&pipeline, ndjson(&[reading("a", 120, 20.0), reading("a", 180, 99.0)])).await;
    commit(&pipeline, ndjson(&[reading("a", 1_860, 20.0)])).await;
    assert_eq!(events(&dir).await, ["1800 raised hot a 1800 90.0", "1860 cleared hot a 1800 20.0"]);
    assert_eq!((pipeline.stats().rule_skips, count(&dir, "SELECT count(*) FROM iot.r").await), (3, 6));
}

/// Processes that share a source by its parts each write the state of theirs.
#[tokio::test]
async fn each_part_of_a_source_has_its_own_state() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    let other = Pipeline::open(config(&dir, HOT)).await.unwrap();
    let from = |part: &str, device: &str, s, value| ndjson(&[reading(device, s, value)]).with_partition(part);
    commit(&pipeline, from("shard-1", "a", 1, 90.0)).await;
    commit(&other, from("shard-2", "b", 1, 90.0)).await;
    commit(&other, ndjson(&[reading("c", 1, 90.0)])).await;
    commit(&pipeline, from("shard-1", "a", 2, 91.0)).await;
    assert_eq!(events(&dir).await, ["1 raised hot a 1 90.0", "1 raised hot b 1 90.0", "1 raised hot c 1 90.0"]);
    for part in ["shard-1", "shard-2", "_all"] {
        assert!(newest_state(&dir, part) > 0, "{part}");
    }
    for name in ["", "_all", "../x", "a/b", ".", &"a".repeat(129)] {
        let refused = pipeline.push(from(name, "a", 3, 1.0)).unwrap_err();
        assert_eq!(refused, PushError::BadPartition, "{name:?}");
    }
}

#[tokio::test]
async fn a_series_without_new_rows_is_found_by_the_clock() {
    let dir = TempDir::new().unwrap();
    let rules = "rules:
  - {name: silent, missing_data: {after: 2h}, where: device <> 'spare'}
  - {name: longer, missing_data: {after: 1d, check_every: 10m}}\n";
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    pipeline.sweep().await.unwrap();
    assert_eq!(events(&dir).await, [""; 0]);

    let now = chrono::Utc::now();
    let ago = |device: &str, hours: i64| {
        let time = (now - chrono::Duration::hours(hours)).to_rfc3339();
        format!(r#"{{"time": "{time}", "device": "{device}", "value": 1}}"#)
    };
    commit(&pipeline, ndjson(&[ago("a", 30), ago("a", 3), ago("b", 1), ago("spare", 5), ago("c", 40)])).await;
    let found = "SELECT count(*) FROM iot.r_events WHERE ";
    for _ in 0..2 {
        pipeline.sweep().await.unwrap();
        assert_eq!(count(&dir, &format!("{found} true")).await, 3);
        assert_eq!(count(&dir, &format!("{found} device = 'c' AND state = 'raised'")).await, 2);
        // The time at which it was overdue, not the one at which somebody looked.
        let time = format!("{found} rule = 'silent' AND time = since + INTERVAL '2 hours'");
        assert_eq!(count(&dir, &time).await, 2);
    }
    assert!(newest_state(&dir, "_missing_data") > 0);

    commit(&pipeline, ndjson(&[ago("a", 1), ago("c", 25)])).await;
    pipeline.sweep().await.unwrap();
    // `a` is back. So is `c`, and by now overdue again.
    assert_eq!(count(&dir, &format!("{found} device = 'a' AND state = 'cleared'")).await, 1);
    assert_eq!(count(&dir, &format!("{found} device = 'c' AND state = 'cleared'")).await, 2);
    assert_eq!(count(&dir, &format!("{found} device = 'c' AND state = 'raised'")).await, 4);
    assert_eq!(pipeline.stats().events, 8);
}

/// The pipeline looks by itself. What came in while it didn't run gets the time to arrive.
#[tokio::test]
async fn missing_data_is_looked_for_while_the_pipeline_runs() {
    let dir = TempDir::new().unwrap();
    let rules = "rules: [{name: silent, missing_data: {after: 2s, check_every: 1s}}]\nbuffer: {max_age: 1s}\n";
    commit(&Pipeline::open(config(&dir, "")).await.unwrap(), ndjson(&[reading("a", 1, 1.0)])).await;
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(pipeline.stats().events, 0);
    let found = async {
        while pipeline.stats().events == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(SOON, found).await.expect("nothing looks for missing data");
    pipeline.close(LONG).await.unwrap();
}

/// A mistake in a rule is found when the pipeline is opened, not when nothing is reported.
#[tokio::test]
async fn a_rule_that_does_not_fit_the_table_is_refused() {
    let dir = TempDir::new().unwrap();
    for (rule, expected) in [
        ("range: {column: valeu, max: 1}", "no column \"valeu\""),
        ("flatline: {column: device, for: 1m}", "isn't a number"),
        ("where: devise = 'a', range: {column: value, max: 1}", "where: "),
        ("sql: {when: value}", "not a condition"),
        ("sql: {when: value > 1, clear_when: now() > time}", "sql.clear_when: "),
        ("where: random() > 0.5, missing_data: {after: 2h}", "random"),
    ] {
        let config = config(&dir, &format!("rules: [{{name: r1, {rule}}}]"));
        let error = Pipeline::open(config).await.expect_err(rule).to_string();
        assert!(error.contains("r1") && error.contains(expected), "{rule}: {error}");
    }
}

/// A table of that name with something else in it isn't taken for the events.
#[tokio::test]
async fn an_events_table_with_other_columns_is_refused() {
    let dir = TempDir::new().unwrap();
    let schema = timelake::parse_schema("time:timestamptz, note:string").unwrap();
    let options = TableOptions { time_column: Some("time".into()), ..TableOptions::default() };
    lake(&dir).create_table("iot.r_events", &schema, options).await.unwrap();
    let error = Pipeline::open(config(&dir, HOT)).await.unwrap_err().to_string();
    assert!(error.contains("outputs.events.table") && error.contains("iot.r_events"), "{error}");
    // Without rules nobody needs it, and another name helps.
    drop(Pipeline::open(config(&dir, "")).await.unwrap());
    let mut other = config(&dir, HOT);
    other.outputs.events.table = Some("iot.alarms".parse().unwrap());
    let pipeline = Pipeline::open(other).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 1, 90.0)])).await;
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.alarms WHERE device = 'a'").await, 1);
}

/// Beginning anew without being asked to could raise what was raised before.
#[tokio::test]
async fn a_state_that_cannot_be_read_stops_the_pipeline() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    let file = state_file(&dir, "_all", 1);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "damaged").unwrap();
    let receipt = pipeline.push(ndjson(&[reading("a", 1, 90.0)])).unwrap();
    assert_eq!(pipeline.flush().await, Err(WaitError::Stopped));
    assert_eq!(receipt.committed().await, Err(WaitError::Stopped));
    assert!(pipeline.stats().failing.unwrap().contains("_all/v1.parquet"), "{:?}", pipeline.stats());

    std::fs::remove_file(&file).unwrap();
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 1, 90.0)])).await;
    assert_eq!(events(&dir).await, ["1 raised hot a 1 90.0"]);
}
