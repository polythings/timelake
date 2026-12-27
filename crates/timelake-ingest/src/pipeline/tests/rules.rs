//! Rules over whole pipelines: the events they write, and that a crash doesn't change them.

use std::ops::Range;
use std::path::PathBuf;

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use timelake::arrow::util::display::{ArrayFormatter, FormatOptions};

use super::*;
use crate::commit::batch_key;
use crate::config::WhenReplaced;
use crate::rules::WHOLE;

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

/// The folder of what the rules keep for the table that has its name now.
fn kept_for_the_table(dir: &TempDir) -> PathBuf {
    let versions = std::fs::read_dir(dir.path().join("iot/r/metadata")).unwrap().map(Result::unwrap);
    let numbered = versions.filter_map(|file| {
        let name = file.file_name().into_string().ok()?;
        let number: u64 = name.strip_prefix('v')?.strip_suffix(".metadata.json")?.parse().ok()?;
        Some((number, file.path()))
    });
    let (_, newest) = numbered.max().unwrap();
    let newest: serde_json::Value = serde_json::from_slice(&std::fs::read(newest).unwrap()).unwrap();
    dir.path().join("iot/r/ingest/p/rules").join(newest["table-uuid"].as_str().unwrap())
}

/// The file with version `number` of the state of `part`.
fn state_file(dir: &TempDir, part: &str, number: u64) -> PathBuf {
    kept_for_the_table(dir).join(format!("{part}/v{number}.parquet"))
}

/// Which version of the state of `part` is the newest, or 0 without one.
fn newest_state(dir: &TempDir, part: &str) -> u64 {
    if !dir.path().join("iot/r/metadata").is_dir() {
        return 0;
    }
    (1..100).rev().find(|number| state_file(dir, part, *number).is_file()).unwrap_or(0)
}

const HOT: &str = "rules:\n  - {name: hot, severity: high, range: {column: value, max: 80, hysteresis: 5}}\n";
const SILENT: &str = "rules: [{name: silent, missing_data: {after: 2h}}]\n";

/// A reading of `device`, `minutes` before now.
fn ago(device: &str, minutes: i64) -> String {
    let time = (chrono::Utc::now() - chrono::Duration::minutes(minutes)).to_rfc3339();
    format!(r#"{{"time": "{time}", "device": "{device}", "value": 1}}"#)
}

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

/// Those of `lines` in `range`, cut to batches of `size`. With `ids`, a batch has the same id each time it is
/// cut in this way.
fn cut(lines: &[String], range: Range<usize>, size: usize, ids: bool) -> Vec<Batch> {
    let batch = |from: usize| {
        let until = range.end.min(from + size);
        let batch = ndjson(&lines[from..until]);
        if ids { batch.with_id(format!("{from}-{until}")) } else { batch }
    };
    range.clone().step_by(size).map(batch).collect()
}

/// One pipeline commits each of `batches`.
async fn deliver(dir: &TempDir, rules: &str, batches: Vec<Batch>) {
    let pipeline = Pipeline::open(config(dir, rules)).await.unwrap();
    for batch in batches {
        commit(&pipeline, batch).await;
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
fn process_that_ends(dir: &TempDir, stop: Stop, before: Vec<Batch>, batch: Batch) {
    let process = Runtime::new().unwrap();
    let unblock = process.block_on(async {
        let last = before.last().cloned();
        deliver(dir, HELD, before).await;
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
            if let Some(last) = last {
                commit(&pipeline, last).await;
            }
            unblock = Some(block_events(dir));
        }
        let receipt = pipeline.push(batch).unwrap();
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

/// Whatever a process was doing when it ended, the events are the same: no other ones, none twice, with the
/// same ids. That is so however the source cuts its records into batches the next time, and also if it sends
/// batches again that the table knows by their ids.
#[test]
fn the_events_are_the_same_wherever_a_process_ends() {
    let lines = arriving();
    let now = |dir: &TempDir| Runtime::new().unwrap().block_on(events_with(dir, "id, incident"));
    let undisturbed = TempDir::new().unwrap();
    Runtime::new().unwrap().block_on(deliver(&undisturbed, HELD, cut(&lines, 0..lines.len(), 1, false)));
    let expected = now(&undisturbed);
    assert!(expected.len() > 8, "{expected:?}");
    for stop in [Stop::Rows, Stop::State, Stop::Events, Stop::Acknowledgement] {
        // In the third case, the batch has two values for one time, and an older time between them.
        for (ids, committed, size) in
            [(false, 0, 5), (false, 6, 4), (false, 6, 7), (false, 9, 18), (true, 4, 3), (true, 6, 4), (true, 0, 18)]
        {
            let dir = TempDir::new().unwrap();
            let (before, batch) = (0..committed, committed..committed + 7);
            let [ended] = <[Batch; 1]>::try_from(cut(&lines, batch.clone(), 7, ids)).unwrap();
            process_that_ends(&dir, stop, cut(&lines, before.clone(), 3, ids), ended.clone());
            // The source goes back to what was acknowledged, or further.
            for from in [committed, 0] {
                let batches = if ids {
                    let mut batches = cut(&lines, from..committed, 3, ids);
                    batches.push(ended.clone());
                    batches.extend(cut(&lines, batch.end..lines.len(), size, ids));
                    batches
                } else {
                    cut(&lines, from..lines.len(), size, ids)
                };
                Runtime::new().unwrap().block_on(deliver(&dir, HELD, batches));
                let ids = if ids { "with" } else { "without" };
                let what = format!("{stop:?} after {committed}, then batches of {size} {ids} ids from {from}");
                assert_eq!(now(&dir), expected, "{what}");
            }
        }
    }
}

/// Only the state has them, and nobody may ever send the batch again.
#[test]
fn events_that_a_process_left_are_written_without_new_rows() {
    let dir = TempDir::new().unwrap();
    process_that_ends(&dir, Stop::Events, vec![], ndjson(&[reading("a", 1, 70.0), reading("a", 2, 90.0)]));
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

/// A pipeline that takes line protocol.
fn with_lines(dir: &TempDir) -> Config {
    let mut config = config(dir, HOT);
    let schema = "time:timestamptz, measurement:string, device:string, value:double";
    config.outputs.table.create.as_mut().unwrap().schema = schema.into();
    config
}

/// Lines with the time at the end, or without one, which get that of their arrival.
fn protocol(id: &str, lines: &str) -> Batch {
    Batch::new(Payload::LineProtocol { lines: lines.to_owned().into(), unit: EpochUnit::Seconds }).with_id(id)
}

/// Events, and those of them that are about a row in the table.
async fn events_and_rows(dir: &TempDir) -> (i64, i64) {
    let about_rows = "SELECT count(*) FROM iot.r_events e JOIN iot.r USING (time, device, value)";
    (count(dir, "SELECT count(*) FROM iot.r_events").await, count(dir, about_rows).await)
}

/// A record without a time gets that of its arrival, which is another one when its batch is sent again. The table
/// keeps the first, so an event is about that one, also if the first process ended before it got to the rules.
#[test]
fn a_batch_sent_again_is_looked_at_as_the_table_has_it() {
    let config = with_lines;
    let lines = |id: &str, device: &str, value: u8| protocol(id, &format!("m,device={device} value={value}"));
    for ends in [false, true] {
        let dir = TempDir::new().unwrap();
        if ends {
            let process = Runtime::new().unwrap();
            process.block_on(async {
                let (pipeline, table) = start_faulty(&dir, config(&dir), Fault::HangAfter).await;
                let receipt = pipeline.push(lines("one", "a", 90)).unwrap();
                reach(pipeline.clone(), table, receipt).await;
                std::mem::forget(pipeline);
            });
            process.shutdown_background();
        }
        Runtime::new().unwrap().block_on(async {
            let pipeline = Pipeline::open(config(&dir)).await.unwrap();
            assert_eq!(commit(&pipeline, lines("one", "a", 90)).await.duplicate, ends);
            assert_eq!(events_and_rows(&dir).await, (1, 1), "ended: {ends}");
            commit(&pipeline, lines("two", "a", 20)).await;
            // The sender got no answer to the first one.
            assert!(commit(&pipeline, lines("one", "a", 90)).await.duplicate);
            assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 2);
            assert_eq!(events_and_rows(&dir).await, (2, 2), "ended: {ends}");
        });
    }
}

/// `batch` is in the table, and its process ended before the rules looked at it.
async fn committed_without_rules(dir: &TempDir, batch: Batch) {
    let (pipeline, table) = start_faulty(dir, with_lines(dir), Fault::HangAfter).await;
    let receipt = pipeline.push(batch).unwrap();
    reach(pipeline.clone(), table, receipt).await;
    std::mem::forget(pipeline);
}

/// The table has its rows in the order of their times, and the rules go by that in which they were sent: what comes
/// after a newer row is late, also if it is over the limit.
#[tokio::test]
async fn rows_that_are_read_back_keep_the_order_in_which_they_were_sent() {
    let dir = TempDir::new().unwrap();
    let one = ndjson(&[reading("a", 5, 70.0), reading("a", 4, 99.0)]).with_id("one");
    let two = [reading("a", 7, 99.0), reading("b", 7, 70.0), reading("a", 6, 20.0), reading("b", 6, 99.0)];
    let two = ndjson(&two).with_id("two");
    // Their process ended before the rules looked at them.
    let without = Pipeline::open(config(&dir, "")).await.unwrap();
    for batch in [&one, &two] {
        commit(&without, batch.clone()).await;
    }
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    assert!(commit(&pipeline, one.clone()).await.duplicate);
    assert_eq!(events(&dir).await, [""; 0]);
    // Several batches in one flush, one of which is new.
    let three = ndjson(&[reading("a", 9, 20.0), reading("a", 8, 99.0)]).with_id("three");
    let receipts = [one, two, three].map(|batch| pipeline.push(batch).unwrap());
    pipeline.flush().await.unwrap();
    for (receipt, duplicate) in receipts.into_iter().zip([true, true, false]) {
        assert_eq!(receipt.committed().await.unwrap().duplicate, duplicate);
    }
    assert_eq!(events(&dir).await, ["7 raised hot a 7 99.0", "9 cleared hot a 7 20.0"]);
}

/// Otherwise the first of them would be late.
#[tokio::test]
async fn batches_of_one_flush_are_looked_at_in_the_order_in_which_they_arrived() {
    for ids in [false, true] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
        for (s, value) in [(1, 90.0), (2, 20.0), (3, 91.0), (4, 21.0)] {
            let batch = ndjson(&[reading("a", s, value)]);
            pipeline.push(if ids { batch.with_id(s.to_string()) } else { batch }).unwrap();
        }
        pipeline.flush().await.unwrap();
        let all =
            ["1 raised hot a 1 90.0", "2 cleared hot a 1 20.0", "3 raised hot a 3 91.0", "4 cleared hot a 3 21.0"];
        assert_eq!(events(&dir).await, all, "with ids: {ids}");
    }
}

/// A first attempt whose outcome isn't known, and one of another process that got the batch as well: the record without
/// a time has the time at which it arrived there.
#[tokio::test]
async fn a_batch_that_another_process_commits_meanwhile_is_looked_at_as_the_table_has_it() {
    let dir = TempDir::new().unwrap();
    let batch = protocol("one", "m,device=a value=90");
    let (pipeline, table) = start_faulty(&dir, with_lines(&dir), Fault::AnotherLands).await;
    let receipt = pipeline.push(batch.clone()).unwrap();
    reach(pipeline.clone(), table.clone(), pipeline.push(protocol("two", "m,device=b value=1")).unwrap()).await;
    committed_without_rules(&dir, batch).await;
    assert!(!receipt.committed().await.unwrap().duplicate);
    assert_eq!((table.looked_up.load(Ordering::SeqCst), events_and_rows(&dir).await), (1, (1, 1)));
}

/// A process ends after its first append, and rows of a later one are in the table by the time that another process
/// looks. They came after the first ones, so they say nothing about what was before.
#[tokio::test]
async fn the_first_append_comes_after_the_first_state() {
    let dir = TempDir::new().unwrap();
    let gated = "rules: [{name: hot, range: {column: value, max: 80}, \
                 while: {per: [], where: \"device = 'switch'\", when: value = 1}}]\n";
    let [one, two] = [("one", reading("a", 1, 90.0)), ("two", reading("switch", 2, 1.0))]
        .map(|(id, reading)| ndjson(&[reading]).with_id(id));
    let (pipeline, table) = open_faulty(&dir, gated, Fault::HangAfter).await;
    let first = pipeline.push(one.clone()).unwrap();
    reach(pipeline.clone(), table, first).await;
    assert_eq!(newest_state(&dir, WHOLE), 1);
    std::mem::forget(pipeline);
    let mut other = config(&dir, "");
    other.name = "q".into();
    commit(&Pipeline::open(other).await.unwrap(), two.clone()).await;

    let pipeline = Pipeline::open(config(&dir, gated)).await.unwrap();
    for batch in [one, two, ndjson(&[reading("a", 3, 91.0)]).with_id("three")] {
        commit(&pipeline, batch).await;
    }
    assert_eq!(events(&dir).await, ["3 raised hot a 3 91.0"]);
}

/// The processors make other rows of a batch when it comes again: they go by the clock, or the service has other ones
/// since it was started again.
#[tokio::test]
async fn rows_that_a_processor_leaves_out_the_second_time_are_looked_at() {
    for left in ["value > 1000", "value < 50", "value > 50"] {
        let dir = TempDir::new().unwrap();
        let batch = ndjson(&[reading("a", 0, 90.0), reading("a", 5, 20.0)]).with_id("one");
        let more = format!("{HOT}processors: [{{sql: 'SELECT * FROM batch WHERE {left}'}}]\n");
        let (pipeline, table) = open_faulty(&dir, &more, Fault::None).await;
        commit(&Pipeline::open(config(&dir, "")).await.unwrap(), batch.clone()).await;
        for _ in 0..2 {
            assert!(commit(&pipeline, batch.clone()).await.duplicate, "{left}");
            assert_eq!(events(&dir).await, ["0 raised hot a 0 90.0", "5 cleared hot a 0 20.0"], "{left}");
        }
        assert_eq!(table.looked_up.load(Ordering::SeqCst), 1, "{left}");
        // A new batch of which nothing is left has nothing in the table.
        let nothing = ndjson(&[reading("a", 9, if left == "value < 50" { 90.0 } else { 20.0 })]).with_id("two");
        let found = commit(&pipeline, nothing).await;
        assert_eq!((found.rows, found.duplicate), (0, false), "{left}");
    }
}

/// A processor joins a table that has changed since, and the series has another name now. It has later rows already.
#[tokio::test]
async fn a_batch_whose_series_has_another_name_the_second_time_is_looked_at() {
    let dir = TempDir::new().unwrap();
    let schema = timelake::parse_schema("time:timestamptz, id:string, name:string").unwrap();
    let options =
        TableOptions { time_column: Some("time".into()), series_key: vec!["id".into()], ..TableOptions::default() };
    let names = lake(&dir).create_table("iot.names", &schema, options).await.unwrap();
    let name = |name: &str| {
        let time = TimestampMicrosecondArray::from(vec![0]).with_timezone("+00:00");
        let [id, name] = ["a", name].map(|text| Arc::new(StringArray::from(vec![text])) as ArrayRef);
        [RecordBatch::try_new(schema.clone(), vec![Arc::new(time), id, name]).unwrap()]
    };
    let names = names.append(&name("old"), AppendOptions::default()).await.unwrap().0;
    let join = "processors: [{sql: 'SELECT b.time, n.name AS device, b.value FROM batch b \
                JOIN timelake.iot.names n ON b.device = n.id'}]\n";
    let one = ndjson(&[reading("a", 5, 90.0)]).with_id("one");
    commit(&Pipeline::open(config(&dir, join)).await.unwrap(), one.clone()).await;
    names.append(&name("new"), AppendOptions::default()).await.unwrap();
    let pipeline = Pipeline::open(config(&dir, &format!("{HOT}{join}"))).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 9, 20.0)]).with_id("two")).await;
    assert_eq!(events(&dir).await, [""; 0]);
    assert!(commit(&pipeline, one).await.duplicate);
    assert_eq!(events(&dir).await, ["5 raised hot old 5 90.0"]);
}

/// The rules get no rows of a batch that they have seen in this process. If one fails on what came with it, only that
/// has to be looked at again, besides a batch on which it failed the first time.
#[tokio::test]
async fn a_batch_that_comes_again_with_one_that_a_rule_fails_on_is_not_recorded_twice() {
    for first_fails in [false, true] {
        let dir = TempDir::new().unwrap();
        let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
        let rules = pipeline.shared.steps.current().rules.clone().unwrap();
        let one = ndjson(&[reading("a", 1, 90.0)]).with_id("one");
        rules.fail(if first_fails { u32::MAX } else { 0 });
        commit(&pipeline, one.clone()).await;
        rules.fail(u32::MAX);
        let again = pipeline.push(one).unwrap();
        let new = pipeline.push(ndjson(&[reading("b", 2, 91.0)]).with_id("two")).unwrap();
        pipeline.flush().await.unwrap();
        assert!(again.committed().await.unwrap().duplicate && !new.committed().await.unwrap().duplicate);
        let id = |id: &str| vec![Arc::<str>::from(batch_key("p", "push", id))];
        let left = if first_fails { vec![id("one"), id("two")] } else { vec![id("two")] };
        assert_eq!(rules.skipped(WHOLE).await, left);
        rules.fail(0);
        assert_eq!(rules.retry_all(Otherwise::Keep).await.unwrap(), 0);
        rules.publish(WHOLE).await.unwrap();
        assert_eq!(events(&dir).await, ["1 raised hot a 1 90.0", "2 raised hot b 2 91.0"]);
    }
}

/// Each reading of a batch takes some requests, and a source can send thousands of them again.
#[tokio::test]
async fn a_batch_is_read_from_the_table_once() {
    let dir = TempDir::new().unwrap();
    let (pipeline, table) = start_faulty(&dir, with_lines(&dir), Fault::None).await;
    let batches = [0, 60, 120].map(|s| protocol(&s.to_string(), &format!("m,device=a value=90 {}", 1_767_225_600 + s)));
    for _ in 0..2 {
        for batch in &batches {
            commit(&pipeline, batch.clone()).await;
        }
    }
    assert_eq!((pipeline.stats().duplicates, table.looked_up.load(Ordering::SeqCst)), (3, 0));
    let unseen = protocol("unseen", "m,device=a value=20 1767225900");
    committed_without_rules(&dir, unseen.clone()).await;
    for _ in 0..2 {
        assert!(commit(&pipeline, unseen.clone()).await.duplicate);
        assert_eq!(table.looked_up.load(Ordering::SeqCst), 1);
    }
    assert_eq!(events_and_rows(&dir).await, (2, 2));
    // Another process can't know whether the rules have seen them.
    let (pipeline, table) = start_faulty(&dir, with_lines(&dir), Fault::None).await;
    for _ in 0..2 {
        for batch in &batches {
            commit(&pipeline, batch.clone()).await;
        }
        assert_eq!(table.looked_up.load(Ordering::SeqCst), 3);
    }
    assert_eq!(events_and_rows(&dir).await, (2, 2));
}

/// The rules see the rows of all messages in their order, also when the batch comes again and they are read from the
/// table. A record that can't be read is between them.
#[tokio::test]
async fn the_rows_of_a_batch_of_several_messages_are_found_again() {
    let message = |lines: &[String]| Message::new(Payload::Ndjson(lines.join("\n").into())).with_source("topic");
    let messages = [
        message(&[reading("a", 1, 90.0)]),
        message(&["nonsense".into(), reading("a", 2, 20.0)]),
        message(&[reading("a", 3, 95.0), reading("b", 1, 91.0)]),
    ];
    let batch = messages.into_iter().collect::<Batch>().with_id("one");
    for is_known in [false, true] {
        let dir = TempDir::new().unwrap();
        if is_known {
            committed_without_rules(&dir, batch.clone()).await;
        }
        let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
        for again in [is_known, true] {
            let done = commit(&pipeline, batch.clone()).await;
            assert_eq!(
                (done.duplicate, done.rows, done.rejected),
                (again, if again { 0 } else { 4 }, 1),
                "{is_known}: {done:?}"
            );
            let raised =
                ["1 raised hot a 1 90.0", "1 raised hot b 1 91.0", "2 cleared hot a 1 20.0", "3 raised hot a 3 95.0"];
            assert_eq!(events(&dir).await, raised, "{is_known}, {again}");
        }
        assert_eq!(count(&dir, "SELECT count(DISTINCT source) FROM iot.r_dead_letter WHERE source = 'topic'").await, 1);
    }
}

/// Without an answer nobody is told, and the rules don't go on without the rows.
#[tokio::test]
async fn rows_that_cannot_be_read_right_now_are_read_again() {
    let dir = TempDir::new().unwrap();
    let batch = protocol("one", "m,device=a value=90");
    committed_without_rules(&dir, batch.clone()).await;
    let (pipeline, table) = start_faulty(&dir, with_lines(&dir), Fault::None).await;
    *table.history.lock().unwrap() = History::FailsOnce;
    assert!(commit(&pipeline, batch).await.duplicate);
    assert_eq!((table.looked_up.load(Ordering::SeqCst), events_and_rows(&dir).await), (2, (1, 1)));
}

/// The rows of a batch can't be told from others once its snapshot has expired. Those with a time of their own are
/// what they were, so nothing that the rules haven't seen is lost. The others have another time in the table.
#[tokio::test]
async fn rows_that_the_table_has_forgotten_count_if_they_have_a_time() {
    let dir = TempDir::new().unwrap();
    let batch = protocol("one", "m,device=a value=90 1767225600\nm,device=b value=95");
    committed_without_rules(&dir, batch.clone()).await;
    let (pipeline, table) = start_faulty(&dir, with_lines(&dir), Fault::None).await;
    *table.history.lock().unwrap() = History::Expired;
    assert!(commit(&pipeline, batch).await.duplicate);
    assert_eq!(events(&dir).await, ["0 raised hot a 0 90.0"]);
    let stats = pipeline.stats();
    assert_eq!((events_and_rows(&dir).await, stats.rule_unknown_times, stats.rule_skips), ((1, 1), 1, 0));
}

/// A table that was dropped has taken what the rules knew of it along, or left it there if whoever dropped it keeps
/// the files. Another one that gets the name has other rows, and a pipeline that still runs for the old one
/// doesn't touch what is kept for the new one.
#[tokio::test]
async fn a_table_created_again_begins_without_a_state() {
    let hot = [reading("a", 10, 90.0), reading("b", 10, 20.0)];
    let rules = format!("{HOT}  - {{name: silent, missing_data: {{after: 2h}}}}\n");
    for keeps_files in [false, true] {
        let dir = TempDir::new().unwrap();
        let old = Pipeline::open(config(&dir, &rules)).await.unwrap();
        commit(&old, ndjson(&hot)).await;
        old.sweep().await.unwrap();
        assert_eq!(events(&dir).await.len(), 3);
        let kept = kept_for_the_table(&dir).join("_all/v1.parquet");
        assert!(kept.is_file());
        if keeps_files {
            lake(&dir).drop_table_keeping_files("iot.r").await.unwrap();
        } else {
            lake(&dir).drop_table("iot.r").await.unwrap();
        }
        assert_eq!(kept.exists(), keeps_files);
        // As if there had been no incidents before.
        lake(&dir).drop_table("iot.r_events").await.unwrap();
        let new = Pipeline::open(config(&dir, &rules)).await.unwrap();
        commit(&new, ndjson(&[reading("a", 5, 90.0)])).await;
        assert_eq!(events(&dir).await, ["5 raised hot a 5 90.0"], "keeps files: {keeps_files}");
        let states = (newest_state(&dir, "_all"), newest_state(&dir, "_missing_data"));
        assert_eq!(states, (1, 0));

        // Each finds out anew that the table is another one, and none writes the old events again: the first one after a
        // failure would write them to the new table.
        for _ in 0..3 {
            old.sweep().await.unwrap();
            assert_eq!(events(&dir).await, ["5 raised hot a 5 90.0"], "keeps files: {keeps_files}");
        }
        assert!(old.push(ndjson(&[reading("a", 20, 20.0)])).is_err() || old.flush().await.is_err());
        assert_eq!((newest_state(&dir, "_all"), newest_state(&dir, "_missing_data")), states);
        commit(&new, ndjson(&[reading("a", 6, 20.0)])).await;
        assert_eq!(events(&dir).await, ["5 raised hot a 5 90.0", "6 cleared hot a 5 20.0"]);
    }
}

/// A table and its events table are dropped and created again, and pipelines for the old one still run: the one that found
/// its incidents, and one that only sees the states that this one stored. None writes an old event into the new
/// events table, however often they look, and also not after a failure.
#[tokio::test]
async fn a_new_events_table_gets_no_events_of_the_old_table() {
    let dir = TempDir::new().unwrap();
    let rules = format!("{HOT}  - {{name: silent, missing_data: {{after: 2h}}}}\n");
    let old = Pipeline::open(config(&dir, &rules)).await.unwrap();
    let other = Pipeline::open(config(&dir, &rules)).await.unwrap();
    commit(&old, ndjson(&[reading("a", 10, 90.0)]).with_partition("p")).await;
    old.sweep().await.unwrap();
    assert_eq!(events(&dir).await.len(), 2);
    lake(&dir).drop_table_keeping_files("iot.r").await.unwrap();
    lake(&dir).drop_table("iot.r_events").await.unwrap();
    let new = Pipeline::open(config(&dir, &rules)).await.unwrap();
    commit(&new, ndjson(&[reading("b", 5, 90.0)])).await;
    for _ in 0..4 {
        for pipeline in [&old, &other] {
            // The clock goes on after a failure, so this does, too.
            let swept = pipeline.sweep().await;
            assert_eq!(events(&dir).await, ["5 raised hot b 5 90.0"], "{swept:?}");
            swept.unwrap();
        }
    }
}

/// Looking for a batch of which the processors leave nothing finds the table that has the name now. Whether the pipeline
/// goes on with that one is decided as for any other batch, and the batches that it has aren't those of the old one.
#[tokio::test]
async fn looking_for_a_batch_does_not_take_another_table_for_the_first_one() {
    for when_replaced in [WhenReplaced::Stop, WhenReplaced::Continue] {
        let dir = TempDir::new().unwrap();
        let mut config_of =
            config(&dir, &format!("{HOT}processors: [{{sql: 'SELECT * FROM batch WHERE value > 50'}}]\n"));
        config_of.outputs.table.when_replaced = when_replaced;
        let pipeline = Pipeline::open(config_of).await.unwrap();
        commit(&pipeline, ndjson(&[reading("a", 1, 90.0)])).await;
        lake(&dir).drop_table("iot.r").await.unwrap();
        lake(&dir).drop_table("iot.r_events").await.unwrap();
        let nothing = ndjson(&[reading("b", 2, 20.0)]).with_id("one");
        commit(&Pipeline::open(config(&dir, "")).await.unwrap(), nothing.clone()).await;

        // The new table has a batch with this id, which this pipeline never sent.
        let found = commit(&pipeline, nothing).await;
        assert_eq!((found.rows, found.duplicate), (0, false), "{when_replaced:?}");
        let receipt = pipeline.push(ndjson(&[reading("a", 3, 90.0)])).unwrap();
        let flushed = tokio::time::timeout(SOON, pipeline.flush()).await.expect("the pipeline stalls");
        let stops = when_replaced == WhenReplaced::Stop;
        assert_eq!((flushed.is_err(), receipt.committed().await.is_err()), (stops, stops), "{when_replaced:?}");
        assert_eq!(stored(&dir).await, if stops { 1 } else { 2 }, "{when_replaced:?}");
    }
}

/// What the rules do with a batch has a step of its own among the times.
#[tokio::test]
async fn the_time_that_the_rules_take_is_counted() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 1, 90.0)])).await;
    assert_eq!(pipeline.stats().spent.judging, Duration::ZERO);
    let pipeline = Pipeline::open(config(&dir, HOT)).await.unwrap();
    commit(&pipeline, ndjson(&[reading("a", 2, 90.0)])).await;
    assert!(pipeline.stats().spent.judging > Duration::ZERO);
}

/// A batch goes back to its sender since a column of the table was dropped, and comes again. The rules have seen nothing
/// of it before its rows are in the table, and see them once: neither the events nor what is kept has anything of the
/// first time.
#[tokio::test]
async fn a_batch_that_goes_back_is_looked_at_once_it_is_stored() {
    let columns = "time:timestamptz, device:string, value:double, extra:double";
    let more = format!("inputs: [{{type: push, name: push, decode: {{unknown_fields: ignore}}}}]\n{HELD}");
    let batches = |device: &str| {
        // The second one brings the first as far as `longer` needs, and `jump` compares it with the last value.
        let first = reading(device, 1, 90.0).replace('}', r#", "extra": 5}"#);
        [
            ndjson(&[first]).with_id(format!("{device}-1")),
            ndjson(&[reading(device, 3, 95.0)]).with_id(format!("{device}-2")),
        ]
    };
    // What the same rows give if nothing goes back.
    let calm = TempDir::new().unwrap();
    let pipeline = Pipeline::open(changes::with_columns(&calm, &more, columns, "device")).await.unwrap();
    for batch in batches("a") {
        commit(&pipeline, batch).await;
    }
    let expected = events(&calm).await;
    assert!(expected.len() >= 2, "{expected:?}");

    let dir = TempDir::new().unwrap();
    let permits = Arc::new(Semaphore::new(0));
    let fault = Fault::HangUntilPermitted(permits.clone());
    let (pipeline, table) = start_faulty(&dir, changes::with_columns(&dir, &more, columns, "device"), fault).await;
    let [first, second] = batches("a");
    let receipt = pipeline.push(first.clone()).unwrap();
    let flush = {
        let pipeline = pipeline.clone();
        tokio::spawn(async move { pipeline.flush().await })
    };
    table.attempted(1).await;
    changes::drop_column(&dir, "extra").await;
    permits.add_permits(100);
    tokio::time::timeout(SOON, flush).await.expect("the pipeline stalls").unwrap().unwrap();
    assert_eq!(receipt.committed().await, Err(WaitError::SchemaChanged));
    assert_eq!((stored(&dir).await, events(&dir).await), (0, vec![]));
    assert_eq!((pipeline.stats().returned, pipeline.stats().events), (1, 0));
    assert!(!state_file(&dir, "_all", 1).exists(), "a state knows of rows that aren't stored");

    for (batch, number) in [first.clone(), second].into_iter().zip(1..) {
        let done = commit(&pipeline, batch).await;
        assert_eq!((done.rows, done.duplicate), (1, false));
        assert!(state_file(&dir, "_all", number).exists() && !state_file(&dir, "_all", number + 1).exists());
    }
    assert_eq!(events(&dir).await, expected);
    // Once more, now that they have seen it.
    assert!(commit(&pipeline, first).await.duplicate);
    pipeline.close(LONG).await.unwrap();
    assert_eq!(events(&dir).await, expected);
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

/// A device whose clock is wrong is as silent as before, or as heard of.
#[tokio::test]
async fn a_row_from_the_future_neither_begins_nor_ends_missing_data() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, SILENT)).await.unwrap();
    commit(&pipeline, ndjson(&[ago("a", 300), ago("b", 60)])).await;
    pipeline.sweep().await.unwrap();
    let open = events(&dir).await;
    assert_eq!(open.len(), 1, "{open:?}");
    let future = |device: &str| format!(r#"{{"time": "2999-01-01T00:00:00Z", "device": "{device}", "value": 1}}"#);
    commit(&pipeline, ndjson(&[future("a"), future("b"), future("c")])).await;
    let state = newest_state(&dir, "_missing_data");
    pipeline.sweep().await.unwrap();
    assert_eq!((events(&dir).await, newest_state(&dir, "_missing_data")), (open, state));
    // Such rows can be kept out.
    let processor = "processors: [{sql: \"SELECT * FROM batch WHERE time < now() + INTERVAL '1 hour'\"}]\n";
    let pipeline = Pipeline::open(config(&dir, processor)).await.unwrap();
    assert_eq!(commit(&pipeline, ndjson(&[future("d"), ago("d", 1)])).await.rows, 1);
}

/// `config` for a table of which a process may use what it knows for an hour. That is a setting for queries.
fn with_old_versions(dir: &TempDir, rules: &str) -> Config {
    let mut config = config(dir, rules);
    let properties = &mut config.outputs.table.create.as_mut().unwrap().properties;
    properties.insert("timelake.version-check-interval".into(), "1h".into());
    config
}

#[tokio::test]
async fn a_sweep_sees_what_another_writer_has_just_committed() {
    let dir = TempDir::new().unwrap();
    let (sweeps, writes) = (
        Pipeline::open(with_old_versions(&dir, SILENT)).await.unwrap(),
        Pipeline::open(with_old_versions(&dir, SILENT)).await.unwrap(),
    );
    commit(&sweeps, ndjson(&[ago("a", 300), ago("b", 300)])).await;
    commit(&writes, ndjson(&[ago("a", 1)])).await;
    sweeps.sweep().await.unwrap();
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events WHERE device = 'b'").await, 1);
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events").await, 1);
}

/// By an older view, the first device is silent again, and cleared again later, at another time. That the second one
/// comes back with it makes the append another one: the events table would know the same one.
#[tokio::test]
async fn a_process_that_saw_the_table_earlier_does_not_repeat_an_incident() {
    let dir = TempDir::new().unwrap();
    let one = Pipeline::open(with_old_versions(&dir, SILENT)).await.unwrap();
    let two = Pipeline::open(with_old_versions(&dir, SILENT)).await.unwrap();
    commit(&one, ndjson(&[ago("a", 300), ago("c", 299)])).await;
    one.sweep().await.unwrap();
    // The table as the second one knows it from now on.
    commit(&two, ndjson(&[ago("b", 0)])).await;
    commit(&one, ndjson(&[ago("a", 60)])).await;
    one.sweep().await.unwrap();
    two.sweep().await.unwrap();
    commit(&one, ndjson(&[ago("a", 30), ago("c", 30)])).await;
    one.sweep().await.unwrap();
    let events = events(&dir).await;
    assert_eq!(events.len(), 4, "{events:#?}");
}

/// Each commits rows of two devices, sweeps, now and then at the same time as the other, and starts again. An
/// incident that is raised or cleared twice has two events that differ, or none is there to end it.
#[tokio::test(flavor = "multi_thread")]
async fn two_processes_that_sweep_raise_and_clear_every_incident_once() {
    let rules =
        "rules:\n  - {name: silent, missing_data: {after: 2h}}\n  - {name: hot, range: {column: value, max: 80}}\n";
    let mut incidents = 0;
    for seed in 0..20 {
        let mut rng = StdRng::seed_from_u64(seed);
        let dir = TempDir::new().unwrap();
        let open = async || Pipeline::open(with_old_versions(&dir, rules)).await.unwrap();
        let mut both = [open().await, open().await];
        let (mut minutes, mut over, mut times_over) = (6_000, HashSet::new(), 0);
        for _ in 0..16 {
            let (who, device) = (rng.random_range(0..2), ["a", "b"][rng.random_range(0..2)]);
            match rng.random_range(0..12) {
                0..5 => {
                    minutes -= rng.random_range(1..350);
                    let is_over = rng.random_bool(0.5);
                    let value = if is_over { "\"value\": 90" } else { "\"value\": 1" };
                    commit(&both[who], ndjson(&[ago(device, minutes).replace("\"value\": 1", value)])).await;
                    times_over += i64::from(is_over && !over.contains(device));
                    if is_over {
                        over.insert(device)
                    } else {
                        over.remove(device)
                    };
                }
                5..9 => both[who].sweep().await.unwrap(),
                9 | 10 => drop(tokio::try_join!(both[0].sweep(), both[1].sweep()).unwrap()),
                _ => both[who] = open().await,
            }
        }
        commit(&both[0], ndjson(&[ago("a", 1), ago("b", 1)])).await;
        both[0].sweep().await.unwrap();
        let of_each = "SELECT incident FROM iot.r_events GROUP BY incident";
        let wrong = "HAVING count(*) <> 2 OR count(DISTINCT state) <> 2";
        let wrong = count(&dir, &format!("SELECT count(*) FROM ({of_each} {wrong})")).await;
        let hot = count(&dir, "SELECT count(DISTINCT incident) FROM iot.r_events WHERE rule = 'hot'").await;
        assert_eq!((wrong, hot), (0, times_over), "history {seed}: {:#?}", events(&dir).await);
        incidents += count(&dir, &format!("SELECT count(*) FROM ({of_each})")).await;
    }
    assert!(incidents > 40, "{incidents}");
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

/// A row that didn't come: no other row says so, and nobody has to ask.
#[tokio::test]
async fn a_deadline_is_noticed_while_the_pipeline_runs() {
    let dir = TempDir::new().unwrap();
    let rules = "rules:
  - {name: no-answer, settle: 0s, expected: {start: value = 1, expect: value = 2, within: 1s}}
  - {name: any, per: [], range: {column: value, max: 80, count: 2}}\n";
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    let state = async |s| count(&dir, &format!("SELECT count(*) FROM iot.r_events WHERE state = '{s}'")).await;
    let rows = [ago("a", 0), ago("b", 0).replace("\"value\": 1", "\"value\": 90")];
    commit(&pipeline, ndjson(&rows)).await;
    commit(&pipeline, ndjson(&[ago("c", 0).replace("\"value\": 1", "\"value\": 95")])).await;
    // Two devices are too hot, one after the other.
    let of_all = "SELECT count(*) FROM iot.r_events WHERE rule = 'any' AND device IS NULL AND rows = 2";
    // The deadline of the first row can be over by now.
    assert_eq!(count(&dir, of_all).await, 1);
    let found = async {
        while state("raised").await < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(SOON, found).await.expect("nobody looks at the clock");
    let second = "SELECT count(*) FROM iot.r_events WHERE reason = 'overdue' AND time = since + INTERVAL '1 second'";
    assert_eq!(count(&dir, second).await, 1);
    pipeline.close(LONG).await.unwrap();
}

/// A process ended while a rule waited, in a part of the source that nobody else has.
#[tokio::test]
async fn a_sweep_ends_the_waits_in_every_part_of_the_source() {
    let dir = TempDir::new().unwrap();
    let rules = "rules: [{name: often, settle: 1h, too_often: {count: 2, within: 2s}}]\n";
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    let now = chrono::Utc::now();
    let rows = [now - chrono::Duration::milliseconds(1), now]
        .map(|time| format!(r#"{{"time": "{}", "device": "a", "value": 1}}"#, time.to_rfc3339()));
    commit(&pipeline, ndjson(&rows).with_partition("shard-1")).await;
    pipeline.sweep().await.unwrap();
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events").await, 1);
    drop(pipeline);
    // Nobody waits so long for late rows any more.
    let rules = rules.replace("1h", "0s");
    let sweeps = Pipeline::open(config(&dir, &rules)).await.unwrap();
    let cleared = "SELECT count(*) FROM iot.r_events WHERE state = 'cleared' AND part = 'shard-1'";
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    // One is enough: it doesn't leave the part to a process that may be there.
    sweeps.sweep().await.unwrap();
    assert_eq!(count(&dir, cleared).await, 1);
    sweeps.sweep().await.unwrap();
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events").await, 2);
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
        ("per: [site], range: {column: value, max: 1}", "per: \"site\" isn't in the table's series key (device)"),
        ("per: [value], missing_data: {after: 2h}", "per: \"value\""),
        ("too_often: {when: valeu = 1, count: 2, within: 1m}", "too_often.when: "),
        ("expected: {start: value = 1, expect: device, within: 1m}", "expected.expect: "),
    ] {
        let config = config(&dir, &format!("rules: [{{name: r1, {rule}}}]"));
        let error = Pipeline::open(config).await.expect_err(rule).to_string();
        assert!(error.contains("r1") && error.contains(expected), "{rule}: {error}");
    }
    assert!(lake(&dir).table("iot.r_events").await.is_err(), "there are no rules to write events");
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

/// Nobody is told of a batch before its events are written. So a table that can't take them would be found out
/// with the first event, and hold up every batch from then on.
#[tokio::test]
async fn an_events_table_that_cannot_be_created_is_an_error_at_the_start() {
    let dir = TempDir::new().unwrap();
    let place = dir.path().join("iot/r_events");
    std::fs::create_dir_all(&place).unwrap();
    std::fs::write(place.join("notes.txt"), "of another program").unwrap();
    let error = Pipeline::open(config(&dir, HOT)).await.unwrap_err();
    assert!(matches!(error, Error::Config(_)), "{error:?}");
    let error = error.to_string();
    assert!(error.contains("outputs.events.table") && error.contains("notes.txt"), "{error}");
}

/// A pipeline whose events go to a table that others share.
fn sharing(dir: &TempDir, name: &str, key: &str) -> Config {
    let mut config = config(dir, HOT);
    config.name = name.into();
    config.outputs.table.name = format!("iot.{name}").parse().unwrap();
    config.outputs.events.table = Some("iot.alarms".parse().unwrap());
    let create = config.outputs.table.create.as_mut().unwrap();
    create.schema = format!("time:timestamptz, {key}:string, value:double");
    create.series_key = vec![key.into()];
    config
}

/// Two pipelines whose series keys differ share a table that isn't there yet.
#[tokio::test]
async fn an_events_table_without_the_series_key_is_refused_before_there_are_events() {
    let dir = TempDir::new().unwrap();
    let one = Pipeline::open(sharing(&dir, "one", "device")).await.unwrap();
    let error = Pipeline::open(sharing(&dir, "two", "site")).await.unwrap_err().to_string();
    assert!(error.contains("iot.alarms") && error.contains("site"), "{error}");
    drop(Pipeline::open(sharing(&dir, "three", "device")).await.unwrap());
    commit(&one, ndjson(&[reading("a", 1, 90.0)])).await;
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.alarms WHERE source = 'iot.one'").await, 1);
}

/// Both find that the table isn't there. The one that comes second to create it has to look at the other's.
#[tokio::test(flavor = "multi_thread")]
async fn of_two_pipelines_that_create_one_events_table_the_second_is_refused() {
    for _ in 0..20 {
        let dir = TempDir::new().unwrap();
        let [one, two] = [("one", "device"), ("two", "site")].map(|(name, key)| {
            let config = sharing(&dir, name, key);
            tokio::spawn(async move { Pipeline::open(config).await })
        });
        let (one, two) = tokio::try_join!(one, two).unwrap();
        let refused = [&one, &two].map(|opened| opened.as_ref().err().map(ToString::to_string));
        let whys: Vec<_> = refused.iter().flatten().collect();
        assert!(whys.len() == 1 && whys[0].contains("iot.alarms"), "{refused:?}");
        let (pipeline, key) = if let Ok(one) = one { (one, "device") } else { (two.unwrap(), "site") };
        commit(&pipeline, ndjson(&[reading("a", 1, 90.0).replace("device", key)])).await;
        assert_eq!(count(&dir, "SELECT count(*) FROM iot.alarms").await, 1);
    }
}

/// A column that gets another name in the events table, since its own is taken there, could get that of the next.
#[tokio::test]
async fn columns_of_the_series_key_keep_apart_in_the_events_table() {
    let dir = TempDir::new().unwrap();
    let mut config = config(&dir, HOT);
    let create = config.outputs.table.create.as_mut().unwrap();
    create.schema = "time:timestamptz, state:string, series_state:string, Rule:long, value:double".into();
    create.series_key = vec!["state".into(), "series_state".into(), "Rule".into()];
    let pipeline = Pipeline::open(config).await.unwrap();
    let row = r#"{"time": "2026-01-01T00:00:01Z", "state": "x", "series_state": "y", "Rule": 7, "value": 90}"#;
    commit(&pipeline, ndjson(&[row.into()])).await;
    let sql = "SELECT count(*) FROM iot.r_events WHERE state = 'raised' AND series_series_state = 'x' AND \
               series_state = 'y' AND \"series_Rule\" = 7";
    assert_eq!(count(&dir, sql).await, 1);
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

/// Review of #517: the panic isn't caught, and comes again with each attempt.
#[tokio::test]
async fn review_the_pipeline_goes_on_with_too_many_occurrences() {
    let dir = TempDir::new().unwrap();
    let rules = "limits: {max_rule_series: 2}
rules:
  - {name: all, late_rows: count, too_often: {count: 20, within: 1h}}
  - {name: signals, too_often: {count: 3, within: 1h}}\n";
    let pipeline = Pipeline::open(config(&dir, rules)).await.unwrap();
    commit(&pipeline, ndjson(&[ago("a", 100), ago("a", 99)])).await;
    let many: Vec<_> = (0..40).map(|n| ago("b", 90 - n)).collect();
    let committed = tokio::time::timeout(Duration::from_secs(20), commit(&pipeline, ndjson(&many))).await;
    assert!(committed.is_ok(), "{:?}", pipeline.stats());
}

fn rules_of(pipeline: &Pipeline) -> Arc<crate::rules::Rules> {
    pipeline.shared.steps.current().rules.clone().unwrap()
}

/// A rule fails on a batch. The process ends before it answers, so the batch comes again to another one, where the
/// rule fails (or not) once more. Then it comes a third time, after the retry.
#[tokio::test]
async fn review_a_batch_that_comes_again_after_a_failure_counts_once() {
    let mut wrong = vec![];
    for rule in [
        "{name: r, settle: 9000h, too_often: {count: 2, within: 1h}}",
        "{name: r, settle: 9000h, late_rows: count, too_often: {count: 2, within: 1h}}",
        "{name: r, range: {column: value, max: 80, count: 2}}",
        "{name: r, range: {column: value, max: 80}}",
    ] {
        for fails_again in [false, true] {
            let dir = TempDir::new().unwrap();
            let config = config(&dir, &format!("rules: [{rule}]\n"));
            let one = ndjson(&[reading("a", 1, 90.0)]).with_id("one");
            for fails in [true, fails_again] {
                let pipeline = Pipeline::open(config.clone()).await.unwrap();
                rules_of(&pipeline).fail(if fails { u32::MAX } else { 0 });
                commit(&pipeline, one.clone()).await;
            }
            let pipeline = Pipeline::open(config).await.unwrap();
            let left = rules_of(&pipeline).retry_all(Otherwise::Keep).await.unwrap();
            rules_of(&pipeline).publish(WHOLE).await.unwrap();
            commit(&pipeline, one).await;
            let expected = usize::from(rule.ends_with("80}}"));
            let events = events(&dir).await;
            if left != 0 || events.len() != expected {
                wrong.push(format!("{rule} fails again: {fails_again}, left: {left}, {events:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The batches of a flush are appended one by one, and the rules look at them together. A rule that failed on them looks
/// at all of them again, also if they come again meanwhile.
#[tokio::test]
async fn a_retry_has_the_rows_of_all_batches_of_a_flush() {
    let rule = "rules: [{name: r, range: {column: value, max: 80, count: 4}}]\n";
    for comes_again in [false, true] {
        let dir = TempDir::new().unwrap();
        let flush = async |pipeline: &Pipeline| {
            // With and without an id.
            for (minute, id) in [(1, Some("one")), (2, None), (3, Some("three")), (4, Some("four"))] {
                let batch = ndjson(&[reading("a", minute, 90.0)]);
                pipeline.push(if let Some(id) = id { batch.with_id(id) } else { batch }).unwrap();
            }
            pipeline.flush().await.unwrap();
        };
        let pipeline = Pipeline::open(config(&dir, rule)).await.unwrap();
        rules_of(&pipeline).fail(u32::MAX);
        flush(&pipeline).await;
        assert_eq!((pipeline.stats().commits, events(&dir).await.len()), (4, 0));
        let pipeline = Pipeline::open(config(&dir, rule)).await.unwrap();
        if comes_again {
            rules_of(&pipeline).fail(u32::MAX);
            flush(&pipeline).await;
            rules_of(&pipeline).fail(0);
        }
        let left = rules_of(&pipeline).retry_all(Otherwise::Keep).await.unwrap();
        rules_of(&pipeline).publish(WHOLE).await.unwrap();
        assert_eq!((left, events(&dir).await.len()), (0, 1), "comes again: {comes_again}");
    }
}

/// Two processes, failures, restarts, and batches that come again, with and without ids. Each row counts once.
#[tokio::test]
async fn review_each_row_counts_once_in_any_order_of_failures() {
    let mut wrong = vec![];
    for seed in 0..40 {
        let mut random = StdRng::seed_from_u64(seed);
        let count = 12 + u32::try_from(seed % 2).unwrap();
        let rule = format!("{{name: r, settle: 9000h, late_rows: count, too_often: {{count: {count}, within: 1h}}}}");
        let dir = TempDir::new().unwrap();
        let config = config(&dir, &format!("rules: [{rule}]\n"));
        let batches: Vec<Batch> = (0..6_u32)
            .map(|n| {
                let batch = ndjson(&[reading("a", n, 1.0), reading("a", n + 100, 1.0)]);
                if n % 3 == 0 { batch } else { batch.with_id(format!("b{n}")) }
            })
            .collect();
        let mut open = [Pipeline::open(config.clone()).await.unwrap(), Pipeline::open(config.clone()).await.unwrap()];
        for step in 0..14 {
            let at = random.random_range(0..2);
            if random.random_bool(0.2) {
                open[at] = Pipeline::open(config.clone()).await.unwrap();
            }
            let pipeline = &open[at];
            rules_of(pipeline).fail(if random.random_bool(0.4) { u32::MAX } else { 0 });
            let first = if step < 6 { step } else { random.random_range(0..6) };
            let pushed = [first, random.random_range(0..6)].map(|n| pipeline.push(batches[n].clone()).unwrap());
            pipeline.flush().await.unwrap();
            for one in pushed {
                one.committed().await.unwrap();
            }
            rules_of(pipeline).fail(0);
            if random.random_bool(0.2) {
                rules_of(pipeline).retry_all(Otherwise::Keep).await.unwrap();
            }
        }
        let last = Pipeline::open(config).await.unwrap();
        let left = rules_of(&last).retry_all(Otherwise::Keep).await.unwrap();
        rules_of(&last).publish(WHOLE).await.unwrap();
        let events = events(&dir).await;
        if left != 0 || events.len() != usize::from(count == 12) {
            wrong.push(format!("seed {seed}, left {left}: {events:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// As `process_that_ends`, with any rules. The first of them fails on `batch` if `fails`.
fn review_process_that_ends(dir: &TempDir, rules: &str, stop: Stop, before: Vec<Batch>, batch: Batch, fails: bool) {
    let process = Runtime::new().unwrap();
    let unblock = process.block_on(async {
        let last = before.last().cloned();
        deliver(dir, rules, before).await;
        let saved = newest_state(dir, "_all");
        let fault = match stop {
            Stop::Rows => Fault::HangBefore,
            Stop::State => Fault::HangAfter,
            Stop::Events | Stop::Acknowledgement => Fault::None,
        };
        let (pipeline, table) = open_faulty(dir, rules, fault).await;
        let mut unblock = None;
        if matches!(stop, Stop::Events) {
            if let Some(last) = last {
                commit(&pipeline, last).await;
            }
            unblock = Some(block_events(dir));
        }
        rules_of(&pipeline).fail(if fails { u32::MAX } else { 0 });
        let receipt = pipeline.push(batch).unwrap();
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
        unblock
    });
    process.shutdown_background();
    if let Some(unblock) = unblock {
        unblock();
    }
}

/// What the source sends after a process ended: what wasn't acknowledged, or all of it. Batches with ids are cut as
/// before, and others by `size`.
fn review_again(lines: &[String], from: usize, committed: usize, ended: &Batch, size: usize, ids: bool) -> Vec<Batch> {
    if !ids {
        return cut(lines, from..lines.len(), size, false);
    }
    let mut batches = cut(lines, from..committed, 3, true);
    batches.push(ended.clone());
    batches.extend(cut(lines, committed + 7..lines.len(), size, true));
    batches
}

const REVIEW_STOPS: [Stop; 4] = [Stop::Rows, Stop::State, Stop::Events, Stop::Acknowledgement];

/// The new kinds give the same events, with the same ids, wherever a process ends.
#[test]
fn review_the_new_kinds_give_the_same_events_wherever_a_process_ends() {
    let rules = format!(
        "{HELD}  - {{name: often, settle: 9000h, late_rows: count, too_often: {{count: 4, within: 3s}}}}
  - {{name: signals, settle: 9000h, too_often: {{when: value > 80, count: 2, within: 2s}}}}
  - {{name: answer, settle: 9000h, expected: {{start: value > 90, expect: value < 75, within: 1s}}}}
  - {{name: twice, range: {{column: value, max: 80, count: 2}}}}
  - {{name: rare, settle: 9000h, min_interval: 3s, range: {{column: value, max: 80}}}}\n"
    );
    let lines = arriving();
    let now = |dir: &TempDir| Runtime::new().unwrap().block_on(events_with(dir, "id, incident"));
    let undisturbed = TempDir::new().unwrap();
    Runtime::new().unwrap().block_on(deliver(&undisturbed, &rules, cut(&lines, 0..lines.len(), 1, false)));
    let expected = now(&undisturbed);
    for rule in ["often", "signals", "answer", "twice", "rare"] {
        assert!(expected.iter().any(|event| event.contains(rule)), "{rule}: {expected:#?}");
    }
    let mut wrong = vec![];
    for stop in REVIEW_STOPS {
        for (ids, committed, size) in [(false, 0, 5), (false, 6, 4), (false, 9, 18), (true, 6, 4), (true, 0, 18)] {
            let dir = TempDir::new().unwrap();
            let [ended] = <[Batch; 1]>::try_from(cut(&lines, committed..committed + 7, 7, ids)).unwrap();
            review_process_that_ends(&dir, &rules, stop, cut(&lines, 0..committed, 3, ids), ended.clone(), false);
            for from in [committed, 0] {
                let batches = review_again(&lines, from, committed, &ended, size, ids);
                Runtime::new().unwrap().block_on(deliver(&dir, &rules, batches));
                let events = now(&dir);
                if events != expected {
                    let more: Vec<_> = events.iter().filter(|event| !expected.contains(event)).collect();
                    let less: Vec<_> = expected.iter().filter(|event| !events.contains(event)).collect();
                    wrong.push(format!("{stop:?} {committed} {size} ids {ids} from {from}: + {more:?} - {less:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A rule fails on the commit in which the process ends, and maybe once more when the batch comes again. Each device
/// has nine rows, and each counts once: nine are reached, and ten never are.
#[test]
fn review_a_failed_commit_counts_once_wherever_a_process_ends() {
    let times = [1, 2, 4, 3, 5, 7, 6, 8, 9];
    let values = [70.0, 99.0, 60.0, 95.0, 70.0, 99.0, 10.0, 96.0, 70.0];
    let lines: Vec<String> =
        times.iter().zip(values).flat_map(|(s, v)| [reading("a", *s, v), reading("b", *s, 100.0 - v)]).collect();
    let mut wrong = vec![];
    for count in [9, 10] {
        let often = format!(
            "  - {{name: often, settle: 9000h, late_rows: count, too_often: {{count: {count}, within: 1h}}}}\n"
        );
        let rules = HELD.replacen("rules:\n", &format!("rules:\n{often}"), 1);
        for stop in REVIEW_STOPS {
            for (ids, committed, size) in [(false, 0, 5), (false, 6, 4), (true, 6, 4), (true, 0, 18)] {
                for fails_again in [false, true] {
                    let dir = TempDir::new().unwrap();
                    let [ended] = <[Batch; 1]>::try_from(cut(&lines, committed..committed + 7, 7, ids)).unwrap();
                    let before = cut(&lines, 0..committed, 3, ids);
                    review_process_that_ends(&dir, &rules, stop, before, ended.clone(), true);
                    let events = Runtime::new().unwrap().block_on(async {
                        for from in [committed, 0] {
                            let pipeline = Pipeline::open(config(&dir, &rules)).await.unwrap();
                            for batch in review_again(&lines, from, committed, &ended, size, ids) {
                                rules_of(&pipeline).fail(if fails_again { u32::MAX } else { 0 });
                                commit(&pipeline, batch).await;
                            }
                            rules_of(&pipeline).fail(0);
                            assert_eq!(rules_of(&pipeline).retry_all(Otherwise::Keep).await.unwrap(), 0);
                            rules_of(&pipeline).publish(WHOLE).await.unwrap();
                            pipeline.close(LONG).await.unwrap();
                        }
                        events(&dir).await
                    });
                    let often = events.iter().filter(|event| event.contains("often")).count();
                    let mut once = events.clone();
                    once.dedup();
                    if often != if count == 9 { 2 } else { 0 } || once != events {
                        wrong.push(format!("{count} {stop:?} {committed} {size} ids {ids} {fails_again}: {events:?}"));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A pipeline without rules has appended batches of several parts together, or each by itself. Then it gets a rule, and
/// some come again. What the rule finds is the same: it judges the rows of a batch in the state of its part, and none of
/// other batches.
#[tokio::test]
async fn batches_that_shared_an_append_come_again_as_if_each_had_its_own() {
    let rules = [
        "range: {column: value, max: 80}",
        "range: {column: value, max: 80, count: 3}",
        "per: [], range: {column: value, max: 80, count: 3}",
        "settle: 0s, too_often: {when: value > 80, count: 3, within: 1h}",
        "settle: 0s, late_rows: count, too_often: {when: value > 80, count: 3, within: 1h}",
        "settle: 0s, expected: {start: value > 80, expect: value = 2, within: 30s}",
    ];
    // Part, device, minute, value.
    let before = [
        ("p1", "a", 1, 90.0),
        ("p2", "b", 2, 90.0),
        ("p1", "a", 3, 91.0),
        ("p2", "b", 4, 92.0),
        ("p1", "a", 5, 93.0),
        ("p2", "b", 6, 94.0),
    ];
    let later = [("p1", "a", 20, 2.0), ("p2", "b", 21, 2.0), ("p1", "a", 40, 2.0), ("p2", "b", 41, 2.0)];
    let (mut wrong, mut found_any) = (vec![], 0);
    for (rule, has_parts) in rules.iter().flat_map(|rule| [(rule, false), (rule, true)]) {
        let batch = |(part, device, minute, value): (&str, &str, u32, f64)| {
            let batch = ndjson(&[reading(device, minute * 60, value)]).with_id(format!("{minute}"));
            if has_parts { batch.with_partition(part) } else { batch }
        };
        for again in [&before[..], &before[..1], &before[5..]] {
            let mut found = vec![];
            for together in [false, true] {
                let dir = TempDir::new().unwrap();
                let pipeline = Pipeline::open(config(&dir, "")).await.unwrap();
                for one in before {
                    pipeline.push(batch(one)).unwrap();
                    if !together {
                        pipeline.flush().await.unwrap();
                    }
                }
                pipeline.flush().await.unwrap();
                assert_eq!(pipeline.stats().commits, if together { 1 } else { 6 });
                let with_rule = format!("rules: [{{name: r, {rule}}}]\n");
                let pipeline = Pipeline::open(config(&dir, &with_rule)).await.unwrap();
                let receipts: Vec<_> = again.iter().map(|one| pipeline.push(batch(*one)).unwrap()).collect();
                pipeline.flush().await.unwrap();
                for receipt in receipts {
                    assert!(receipt.committed().await.unwrap().duplicate);
                }
                for one in later {
                    commit(&pipeline, batch(one)).await;
                }
                found.push(events(&dir).await);
            }
            found_any += usize::from(!found[0].is_empty());
            if found[0] != found[1] {
                wrong.push(format!("{rule}, parts: {has_parts}, {} again: {found:#?}", again.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong:\n{}", wrong.len(), wrong.join("\n"));
    assert!(found_any >= 12, "{found_any}");
}

/// Reading an append for each of its batches would take the memory of all their rows as many times.
#[tokio::test]
async fn batches_that_shared_an_append_are_not_read_when_they_come_again() {
    let dir = TempDir::new().unwrap();
    let batch = |n: usize| {
        let lines: Vec<_> = (0..20).map(|second| reading(&format!("d{n}"), second, 90.0)).collect();
        ndjson(&lines).with_id(n.to_string())
    };
    let push_all = async |pipeline: &Pipeline| {
        let receipts: Vec<_> = (0..400).map(|n| pipeline.push(batch(n)).unwrap()).collect();
        pipeline.flush().await.unwrap();
        for receipt in receipts {
            receipt.committed().await.unwrap();
        }
        pipeline.stats()
    };
    let without = push_all(&Pipeline::open(config(&dir, "")).await.unwrap()).await;
    assert_eq!(without.commits, 1);
    let (pipeline, table) = open_faulty(&dir, HOT, Fault::None).await;
    let stats = push_all(&pipeline).await;
    assert_eq!((stats.commits, stats.duplicates), (0, 400));
    assert_eq!((table.looked_up.load(Ordering::SeqCst), table.rows_read.load(Ordering::SeqCst)), (400, 0));
    assert_eq!(events(&dir).await.len(), 400);
}

/// The table has the time at which a record without one arrived first, and doesn't say which rows were whose.
#[tokio::test]
async fn rows_without_a_time_of_a_batch_that_shared_an_append_are_counted() {
    let dir = TempDir::new().unwrap();
    let batches = [("one", "m,device=a value=90 1767225600\nm,device=b value=95"), ("two", "m,device=c value=96")];
    let push_all = async |pipeline: &Pipeline| {
        for (id, lines) in batches {
            pipeline.push(protocol(id, lines)).unwrap();
        }
        pipeline.flush().await.unwrap();
        pipeline.stats()
    };
    let mut without = with_lines(&dir);
    without.rules.clear();
    assert_eq!(push_all(&Pipeline::open(without).await.unwrap()).await.commits, 1);
    let stats = push_all(&Pipeline::open(with_lines(&dir)).await.unwrap()).await;
    assert_eq!((stats.duplicates, stats.rule_unknown_times, stats.rule_skips), (2, 2, 0));
    assert_eq!(events(&dir).await, ["0 raised hot a 0 90.0"]);
}

/// The change comes from another program. No pipeline is opened again, and one of them gets no rows.
#[tokio::test]
async fn pipelines_that_run_learn_of_a_change_and_do_it_once() {
    let dir = TempDir::new().unwrap();
    let more = format!("{HOT}rule_engine: {{look_every: 1s}}\n");
    let open = async || Pipeline::open(config(&dir, &more)).await.unwrap();
    let (one, two) = (open().await, open().await);
    commit(&one, ndjson(&[reading("a", 1, 90.0), reading("b", 1, 90.0)])).await;
    let sets = RuleSets::open(config(&dir, &more)).await.unwrap();
    let set = r#"{"settings": [{"rule": "hot", "for": [{"device": "a"}], "limits": {"max": 100}}],
                  "retired": [{"device": "b"}]}"#;
    assert!(sets.replace("north", serde_json::from_str(set).unwrap()).await.unwrap().changed);
    let both = async {
        while one.stats().events + two.stats().events < 4 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_mins(1), both).await.unwrap();
    // Long enough for the other one to look, too.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let reasons = "SELECT count(*) FROM iot.r_events WHERE state = 'cleared' AND reason = 'change'";
    assert_eq!((count(&dir, reasons).await, count(&dir, "SELECT count(*) FROM iot.r_events").await), (2, 4));
    assert_eq!(one.stats().events + two.stats().events, 4);
    commit(&two, ndjson(&[reading("a", 2, 95.0)])).await;
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r_events").await, 4);
}

/// The file of the pipeline that opened last counts, also for one that still runs with another file.
#[tokio::test]
async fn the_file_of_the_pipeline_that_opened_last_counts_for_all() {
    let dir = TempDir::new().unwrap();
    let rule = |max: u32| format!("rules: [{{name: hot, range: {{column: value, max: {max}}}}}]\n");
    let old = Pipeline::open(config(&dir, &rule(80))).await.unwrap();
    commit(&old, ndjson(&[reading("a", 1, 90.0)])).await;
    let new = Pipeline::open(config(&dir, &rule(95))).await.unwrap();
    commit(&new, ndjson(&[reading("a", 2, 91.0)])).await;
    commit(&old, ndjson(&[reading("a", 3, 92.0)])).await;
    let states =
        events(&dir).await.iter().map(|event| event.split(' ').nth(1).unwrap().to_string()).collect::<Vec<_>>();
    assert_eq!(states, ["raised", "cleared"]);
    // A mistake in a file isn't stored, so the others go on.
    let wrong = "rules: [{name: hot, range: {column: valu, max: 1}}]\n";
    let why = Pipeline::open(config(&dir, wrong)).await.unwrap_err().to_string();
    assert!(why.contains("valu"), "{why}");
    assert_eq!(new.rule_sets().get("_file").await.unwrap().rules, config(&dir, &rule(95)).rules);
}

/// How many appends each commit of the table has, the newest one first.
async fn appends(dir: &TempDir) -> Vec<u64> {
    let table = lake(dir).table("iot.r").await.unwrap();
    table.info().await.unwrap().snapshots.iter().map(|snapshot| u64::try_from(snapshot.appends).unwrap()).collect()
}

/// The parts of one pipeline share its worker, so its appends never wait for each other, and each is a commit of its own.
#[tokio::test(flavor = "multi_thread")]
async fn no_two_parts_of_a_pipeline_share_a_commit() {
    let dir = TempDir::new().unwrap();
    let pipeline = Pipeline::open(config(&dir, &format!("{HOT}buffer: {{max_rows: 1}}\n"))).await.unwrap();
    let deliver = |part: u32| {
        let pipeline = pipeline.clone();
        async move {
            for n in 0..5 {
                let batch = ndjson(&[reading(&format!("d{part}"), n, 90.0)]).with_id(format!("{part}/{n}"));
                commit(&pipeline, batch.with_partition(format!("p{part}"))).await;
            }
        }
    };
    futures::future::join_all((0..6).map(deliver).map(tokio::spawn)).await;
    let appends = appends(&dir).await;
    assert_eq!((appends.iter().sum::<u64>(), appends.iter().max()), (30, Some(&1)));
    assert_eq!(count(&dir, "SELECT count(*) FROM iot.r").await, 30);
}

/// The line of a device, at a second, with a value.
type Line = dyn Fn(u32, u32, u32) -> String;

/// Pipelines that share an open lake can have their rows in one commit.
#[test]
fn batches_of_a_commit_that_pipelines_shared_come_again() {
    let rules = [
        "range: {column: value, max: 80}",
        "range: {column: value, max: 80, count: 2}",
        "per: [], range: {column: value, max: 80, count: 3}",
        "settle: 0s, late_rows: count, too_often: {when: value > 80, count: 2, within: 1h}",
        "settle: 0s, expected: {start: value > 80, expect: value = 2, within: 30s}",
    ];
    let has_time = |n: u32, second: u32, value: u32| format!("m,device=d{n} value={value} {}", 1_767_225_600 + second);
    let no_time = |n: u32, _: u32, value: u32| format!("m,device=d{n} value={value}");
    let lines: [(&str, &Line); 2] = [("with times", &has_time), ("without", &no_time)];
    let (mut shared, mut report) = (0, vec![]);
    for (rule, (kind, line)) in rules.iter().flat_map(|rule| lines.map(|line| (rule, line))) {
        let config = |dir: &TempDir| {
            let mut config = with_lines(dir);
            config.rules = super::config(dir, &format!("rules: [{{name: r, {rule}}}]\n")).rules;
            config
        };
        let batch = |n: u32, second: u32, value: u32| {
            protocol(&format!("{n}/{second}"), &line(n, second, value)).with_partition(format!("p{n}"))
        };
        let mut found = vec![];
        // Without an end, with one after a commit for each batch, and with one after a commit that they share.
        for ends in [None, Some("one-by-one"), Some("on"), Some("on, and goes on")] {
            let dir = TempDir::new().unwrap();
            let process = Runtime::new().unwrap();
            process.block_on(async {
                let pipeline = Pipeline::open(config(&dir)).await.unwrap();
                for n in 0..6 {
                    commit(&pipeline, batch(n, n, 90)).await;
                }
                pipeline.close(SOON).await.unwrap();
                if let Some(queue) = ends {
                    let options = [(
                        "timelake_commit_queue".to_string(),
                        queue[..queue.find(',').unwrap_or(queue.len())].to_string(),
                    )];
                    let lake = Lake::open(&dir.path().display().to_string(), options.into()).unwrap();
                    let goes_on = queue != "on" && queue != "one-by-one";
                    let mut all = vec![];
                    for _ in 0..6 {
                        let fault = if goes_on { Fault::None } else { Fault::HangAfter };
                        all.push(start_faulty_in(&lake, config(&dir), fault).await);
                    }
                    let one = async |n: u32, (pipeline, table): &(Pipeline, Arc<Faulty>)| {
                        if goes_on {
                            commit(pipeline, batch(n, 10 + n, 95)).await;
                            return pipeline.close(SOON).await.unwrap();
                        }
                        let receipt = pipeline.push(batch(n, 10 + n, 95)).unwrap();
                        reach(pipeline.clone(), table.clone(), receipt).await;
                    };
                    futures::future::join_all((0..).zip(&all).map(|(n, pipeline)| one(n, pipeline))).await;
                    for (pipeline, _) in all {
                        std::mem::forget(pipeline);
                    }
                }
            });
            process.shutdown_background();
            Runtime::new().unwrap().block_on(async {
                let most = appends(&dir).await.into_iter().max().unwrap();
                if ends.is_some_and(|queue| queue != "one-by-one") {
                    shared += usize::from(most > 1);
                } else {
                    assert_eq!(most, 1);
                }
                let pipeline = Pipeline::open(config(&dir)).await.unwrap();
                for n in 0..6 {
                    commit(&pipeline, batch(n, 10 + n, 95)).await;
                }
                for n in 0..6 {
                    commit(&pipeline, batch(n, 20 + n, 2)).await;
                }
                let unknown = pipeline.stats().rule_unknown_times;
                let without_times = "SELECT state, device, count(*) FROM iot.r_events GROUP BY 1, 2 ORDER BY 1, 2";
                let count = count(&dir, &format!("SELECT count(*) FROM ({without_times})")).await;
                let events = if kind == "without" { vec![] } else { events(&dir).await };
                found.push((count, self::count(&dir, "SELECT count(*) FROM iot.r_events").await, events, unknown));
            });
        }
        let of = |n: usize| (found[n].0, found[n].1, &found[n].2);
        let same = of(0) == of(1) && of(0) == of(2) && of(0) == of(3);
        report.push(format!(
            "{kind}: {rule}: same {same}, events {} / {} / {} / {}, times unknown {} / {} / {} / {}",
            found[0].1, found[1].1, found[2].1, found[3].1, found[0].3, found[1].3, found[2].3, found[3].3
        ));
    }
    println!("{shared} of {} had a shared commit\n{}", rules.len() * 4, report.join("\n"));
    assert_eq!(shared, rules.len() * 4);
    assert!(report.iter().all(|line| line.contains("same true")), "{}", report.join("\n"));
}
