//! Tests that the review of the rules that count and wait (#517) brought. Each `finding_*` was a mistake.

use super::kinds::{Kind, Row};
use super::*;

/// Keeps the ids of incidents, too.
#[derive(Debug, Default)]
struct Ids(Mutex<HashSet<String>>, Mutex<Vec<(String, String, String, i64)>>);

#[async_trait]
impl EventLog for Ids {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        if !self.0.lock().unwrap().insert(id.into()) {
            return Ok(false);
        }
        for rows in rows {
            let times = rows["time"].as_primitive::<TimestampMicrosecondType>();
            for row in 0..rows.num_rows() {
                let text = |name| column(rows, name).value(row).to_string();
                self.1.lock().unwrap().push((text("state"), text("incident"), text("rule"), times.value(row)));
            }
        }
        Ok(true)
    }
}

fn row(time: i64, device: &'static str, kind: &'static str, value: f64) -> Row {
    Row { time, arrives: time, site: "x", device, kind, value }
}

fn log() -> (Arc<InMemory>, Arc<kinds::Log>) {
    (Arc::new(InMemory::new()), Arc::default())
}

fn fail(kind: &Kind, rule: usize, times: u32) {
    kind.rules.in_force().readings[rule].failures.store(times, Ordering::SeqCst);
}

#[tokio::test]
async fn finding_1_too_many_occurrences_beside_a_rule_that_ignores_late_rows() {
    let rules = "{name: all, late_rows: count, too_often: {count: 20, within: 1h}}, \
                 {name: signals, too_often: {count: 3, within: 1h}}";
    let kind = Kind::with_limits(rules, "{max_rule_series: 2}").await;
    let (objects, log) = log();
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(1, "a", "", 0.0), row(2, "a", "", 0.0)], 2).await;
    let many: Vec<Row> = (3..40).map(|time| row(time, "b", "", 0.0)).collect();
    kind.look(&journal, &many, 40).await;
}

#[tokio::test]
async fn finding_2_a_retry_counts_rows_that_were_counted_before() {
    // Four rows, of which three were sent twice.
    let rule = "{name: r, too_often: {count: 5, within: 1h}}";
    let mut events = vec![];
    for fails in [false, true] {
        let mut kind = Kind::new(rule).await;
        let (objects, log) = log();
        kind.rules.journal = kind.journal(&objects, &log);
        kind.commit("one", &[1, 2, 3].map(|time| row(time, "a", "", 0.0))).await;
        fail(&kind, 0, if fails { 3 } else { 0 });
        kind.commit("two", &[1, 2, 3, 4].map(|time| row(time, "a", "", 0.0))).await;
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        events.push(log.lines());
    }
    assert_eq!(events[0], [""; 0]);
    assert_eq!(events[1], events[0]);
}

#[tokio::test]
async fn finding_3_a_retry_waits_for_an_answer_that_has_come() {
    let rule = "{name: r, settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";
    let mut events = vec![];
    for fails in [false, true] {
        let mut kind = Kind::new(rule).await;
        let (objects, log) = log();
        kind.rules.journal = kind.journal(&objects, &log);
        fail(&kind, 0, if fails { 3 } else { 0 });
        kind.commit("one", &[row(1, "a", "cmd", 0.0)]).await;
        kind.commit("two", &[row(5, "a", "ok", 0.0)]).await;
        kind.commit("three", &[row(100, "a", "other", 0.0)]).await;
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        // A year later.
        kind.rules.look(&kind.rules.journal, WHOLE, &[], &[], now() + 31_536_000 * SECOND).await.unwrap();
        kind.rules.publish(WHOLE).await.unwrap();
        events.push(log.lines());
    }
    assert_eq!(events[0], [""; 0]);
    assert_eq!(events[1], events[0]);
}

#[tokio::test]
async fn finding_4_a_retry_judges_a_repeated_reading_again() {
    let rule = "{name: r, range: {column: value, max: 80, count: 2}}";
    let mut events = vec![];
    for fails in [false, true] {
        let mut kind = Kind::new(rule).await;
        let (objects, log) = log();
        kind.rules.journal = kind.journal(&objects, &log);
        kind.commit("one", &[row(1, "a", "", 90.0)]).await;
        fail(&kind, 0, if fails { 3 } else { 0 });
        kind.commit("two", &[row(1, "a", "", 90.0), row(1, "b", "", 20.0)]).await;
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        events.push(log.lines());
    }
    assert_eq!(events[0], [""; 0]);
    assert_eq!(events[1], events[0]);
}

#[tokio::test]
async fn finding_5_retry_says_that_nothing_is_left() {
    let mut kind = Kind::new("{name: r, range: {column: value, max: 80}}").await;
    let (objects, log) = log();
    kind.rules.journal = kind.journal(&objects, &log);
    fail(&kind, 0, 3);
    kind.commit("one", &[row(1, "a", "", 90.0)]).await;
    // `timelake-ingest rules retry` is another process.
    kind.rules.counters = Arc::default();
    kind.rules.journal = kind.journal(&objects, &log);
    fail(&kind, 0, 1);
    assert_eq!(kind.rules.retry_all(Otherwise::Keep).await.unwrap(), 1);
}

#[tokio::test]
async fn finding_6_two_incidents_of_a_group_have_one_id() {
    // Three sensors of a pump, read at the same time.
    let kind = Kind::new("{name: r, per: [site], range: {column: value, max: 80}}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Ids>::default());
    let id = kind.table.metadata().uuid().to_string();
    let journal = Journal::new(objects, Path::from("rules"), id, log.clone(), Arc::default());
    let rows = [row(5, "a", "", 90.0), row(5, "b", "", 20.0), row(5, "c", "", 90.0)];
    kind.look(&journal, &rows, 5).await;
    journal.publish(WHOLE).await.unwrap();
    let events = log.1.lock().unwrap().clone();
    let states: Vec<&str> = events.iter().map(|event| event.0.as_str()).collect();
    assert_eq!(states, ["raised", "cleared", "raised"]);
    assert_ne!(events[0].1, events[2].1, "the docs' query for open incidents misses the second one");
}

/// In seconds.
const YEAR: i64 = 31_536_000;

#[tokio::test]
async fn finding_7_a_clock_that_was_ahead_stops_a_wait_for_as_long() {
    let rule = "{name: r, settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";
    let kind = Kind::new(rule).await;
    let (objects, log) = log();
    let journal = kind.journal(&objects, &log);
    // The clock of the process that took the row is a year ahead, and then right again.
    kind.look(&journal, &[row(1, "a", "cmd", 0.0)], YEAR).await;
    // Nobody knows when it came, so an answer has its time from here on.
    for (after, events) in [(0, 0), (19, 0), (20, 1)] {
        kind.look(&journal, &[], YEAR / 2 + after).await;
        journal.publish(WHOLE).await.unwrap();
        assert_eq!(log.lines().len(), events, "{after}");
    }
}

#[tokio::test]
async fn finding_8_a_deadline_that_another_process_left_is_missed() {
    let rules = "{name: high, range: {column: value, max: 80}}, \
                 {name: r, settle: 1s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";
    let (mut one, other) = (Kind::new(rules).await, Kind::new(rules).await);
    let (objects, log) = log();
    one.rules.journal = one.journal(&objects, &log);
    let of_other = one.journal(&objects, &log);
    // The first process has stored an event, and the other one goes on from there and ends.
    assert_eq!(one.look(&one.rules.journal, &[row(1, "a", "", 90.0)], 1).await, 1);
    other.look(&of_other, &[row(2, "b", "cmd", 0.0)], 2).await;
    one.rules.publish(WHOLE).await.unwrap();
    for _ in 0..5 {
        one.rules.look_around(true).await.unwrap();
        one.rules.on_time(now()).await.unwrap();
    }
    assert!(log.lines().iter().any(|line| line.contains("overdue")), "{:?}", log.lines());
}

#[tokio::test]
async fn finding_10_numbers_that_json_does_not_have_are_one_occurrence() {
    let kind = Kind::new("{name: r, late_rows: count, too_often: {count: 2, within: 1h}}").await;
    let (objects, log) = log();
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(1, "a", "", f64::INFINITY), row(1, "a", "", f64::NEG_INFINITY)], 1).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines().len(), 1);
}

#[tokio::test]
async fn finding_11_a_count_that_is_never_reached_is_an_error() {
    let open = |rule: &str| {
        let output = "name: p\nwarehouse: /tmp/w\noutputs: {table: {name: iot.r}}";
        Config::from_yaml(&format!("{output}\nlimits: {{max_rule_series: 5}}\nrules: [{rule}]"))
    };
    let error = open("{name: r, late_rows: count, too_often: {count: 51, within: 1h}}").unwrap_err().to_string();
    for part in ["\"r\"", "too_often.count", "50", "limits.max_rule_series"] {
        assert!(error.contains(part), "{part}: {error}");
    }
    open("{name: r, late_rows: count, too_often: {count: 50, within: 1h}}").unwrap();
    // Only occurrences are limited for all series together.
    open("{name: r, too_often: {count: 51, within: 1h}}").unwrap();
}

const DEVICES: [&str; 21] =
    ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u"];

#[tokio::test]
async fn finding_12_a_retry_brings_back_a_forgotten_series_without_its_time() {
    let mut kind = Kind::with_limits("{name: r, too_often: {count: 2, within: 1h}}", "{max_rule_series: 20}").await;
    let (objects, log) = log();
    kind.rules.journal = kind.journal(&objects, &log);
    fail(&kind, 0, 3);
    kind.commit("one", &[row(10, "a", "", 0.0)]).await;
    let others: Vec<Row> = (11..).zip(&DEVICES[1..]).map(|(time, device)| row(time, device, "", 0.0)).collect();
    kind.commit("two", &others).await;
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    // The first batch is sent again. It is one row.
    kind.commit("one", &[row(10, "a", "", 0.0)]).await;
    assert_eq!(log.lines(), [""; 0]);
}

/// The pipeline didn't run for longer than `within` and `settle`. The answer came meanwhile, and waits to be sent.
#[tokio::test]
async fn finding_14_a_pipeline_that_starts_gives_no_time_to_rows_that_waited_for_it() {
    let rule = "{name: r, settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";
    let mut kind = Kind::new(rule).await;
    let (objects, log) = log();
    kind.look(&kind.journal(&objects, &log), &[row(1, "a", "cmd", 0.0)], 1).await;
    kind.rules.journal = kind.journal(&objects, &log);
    kind.rules.publish_left().await.unwrap();
    kind.commit("late", &[row(5, "a", "ok", 0.0)]).await;
    assert_eq!(log.lines(), [""; 0]);
}

/// The setting `late_rows` changes while a batch waits for its acknowledgement.
#[tokio::test]
async fn finding_13_rows_count_again_after_a_change_of_late_rows() {
    let of = |late| format!("{{name: r, late_rows: {late}, settle: 20s, too_often: {{count: 2, within: 10s}}}}");
    let (before, after) = (Kind::new(&of("ignore")).await, Kind::new(&of("count")).await);
    let (objects, log) = log();
    let rows = [row(1, "a", "", 0.0), row(2, "a", "", 0.0)];
    before.look(&before.journal(&objects, &log), &rows, 2).await;
    let journal = before.journal(&objects, &log);
    after.look(&journal, &rows, 3).await;
    after.look(&journal, &[], 1_000).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines()[1], "11 cleared x/a 1-11 2 x1 overdue", "{:?}", log.lines());
}

/// Each occurrence counts once: with other cuts, repeats, two processes, and a rule that fails and looks again.
async fn occurrences_count_once(seeds: std::ops::Range<u64>) {
    let mut failed = 0;
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut kind = Kind::new("{name: r, late_rows: count, too_often: {count: 2, within: 10h}}").await;
        let (objects, log) = log();
        kind.rules.journal = kind.journal(&objects, &log);
        // The first two are the start of the only incident.
        kind.commit("first", &[row(0, "a", "", 0.0), row(1, "a", "", 0.0)]).await;
        let rows: Vec<Row> = (0..30).map(|n| row(rng.random_range(2..200), "a", "", f64::from(n))).collect();
        let mut done = 0;
        for batch in 0.. {
            if done == rows.len() {
                break;
            }
            let end = (done + rng.random_range(1..6)).min(rows.len());
            let from = rng.random_range(0..=done);
            if rng.random_bool(0.3) {
                failed += 1;
                fail(&kind, 0, 3);
            }
            kind.commit(&batch.to_string(), &rows[from..end]).await;
            fail(&kind, 0, 0);
            if rng.random_bool(0.3) {
                kind.rules.journal = kind.journal(&objects, &log);
            }
            if rng.random_bool(0.3) {
                kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
            }
            done = end;
        }
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        kind.rules.look(&kind.rules.journal, WHOLE, &[], &[], now() + 86_400 * SECOND).await.unwrap();
        kind.rules.publish(WHOLE).await.unwrap();
        let lines = log.lines();
        assert_eq!(lines.len(), 2, "{seed}: {lines:?}");
        assert!(lines[1].contains(" 32 x1 "), "{seed}: {lines:?}");
    }
    assert!(failed > 10);
}

#[tokio::test]
async fn occurrences_count_once_whatever_fails() {
    occurrences_count_once(0..40).await;
}

/// With few places: each `raised` has its `cleared`, and rows that are sent again say nothing new.
#[tokio::test]
async fn nothing_is_raised_twice_beyond_the_limits() {
    const MANY: &[&str] = &["a", "b", "c", "d", "e", "f"];
    let mut forgotten = 0;
    for rule in [
        "{name: r, range: {column: value, max: 80}}",
        "{name: r, per: [device], range: {column: value, max: 80}}",
        "{name: r, min_interval: 30s, settle: 5s, range: {column: value, max: 80}}",
        "{name: r, late_rows: count, settle: 5s, too_often: {count: 2, within: 20s}}",
        "{name: r, per: [device], late_rows: count, settle: 5s, too_often: {count: 2, within: 20s}}",
        "{name: r, settle: 5s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}",
        "{name: r, late_rows: count, settle: 5s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}",
    ] {
        let kind = Kind::with_limits(rule, "{max_rule_series: 3, max_occurrences: 4}").await;
        for seed in 0..60 {
            let mut rng = StdRng::seed_from_u64(seed);
            let (objects, log) = log();
            let mut journal = kind.journal(&objects, &log);
            let (mut time, mut all) = (0, vec![]);
            for _ in 0..25 {
                let batch: Vec<Row> = (0..rng.random_range(1..5))
                    .map(|_| {
                        time += rng.random_range(1..9);
                        let what = ["cmd", "ok"][rng.random_range(0..2)];
                        let value = if rng.random_bool(0.6) { 90.0 } else { 20.0 };
                        row(time, MANY[rng.random_range(0..MANY.len())], what, value)
                    })
                    .collect();
                kind.look(&journal, &batch, time).await;
                all.extend(batch.clone());
                if rng.random_bool(0.3) {
                    journal = kind.journal(&objects, &log);
                }
                journal.publish(WHOLE).await.unwrap();
                let before = log.lines();
                let from = rng.random_range(0..all.len());
                assert_eq!(kind.look(&journal, &all[from..], time).await, 0, "{rule} {seed}: {before:#?}");
            }
            let mut open = BTreeSet::new();
            for line in log.lines() {
                let [_, state, group, ..] = line.split(' ').collect::<Vec<_>>()[..] else { panic!("{line}") };
                let fits = if state == "raised" { open.insert(group.to_string()) } else { open.remove(group) };
                assert!(fits, "{rule} {seed}: {:#?}", log.lines());
                forgotten += usize::from(line.ends_with("forgotten"));
            }
        }
    }
    assert!(forgotten > 100, "{forgotten}");
}

/// Two things that happened at the same time, told apart by a value. The table keeps one of them.
#[tokio::test]
async fn finding_15_a_retry_misses_occurrences_with_the_same_time() {
    let mut events = vec![];
    for fails in [false, true] {
        let mut kind = Kind::new("{name: r, late_rows: count, too_often: {count: 2, within: 1h}}").await;
        let (objects, log) = log();
        kind.rules.journal = kind.journal(&objects, &log);
        fail(&kind, 0, if fails { 3 } else { 0 });
        kind.commit("one", &[row(1, "a", "", 1.0), row(1, "a", "", 2.0)]).await;
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        events.push(log.lines().len());
    }
    assert_eq!(events, [1, 1]);
}

/// The same commit has rows of a named part and of none.
#[tokio::test]
async fn finding_16_a_retry_counts_rows_of_another_part() {
    let mut kind = Kind::new("{name: r, settle: 20s, too_often: {count: 2, within: 10s}}").await;
    let (objects, log) = log();
    kind.rules.journal = kind.journal(&objects, &log);
    let (of_part, of_none) = ([row(1, "a", "", 0.0), row(2, "a", "", 0.0)], [row(1, "b", "", 0.0)]);
    let all: Vec<Row> = of_part.iter().chain(&of_none).copied().collect();
    let options = AppendOptions { batch_id: Some("flush".into()), ..AppendOptions::default() };
    kind.table.append(&kind.batch(&all), options).await.unwrap();
    let ids = ["flush".into()];
    kind.rules.watch("shard-1", &kind.batch(&of_part), &ids).await.unwrap();
    kind.rules.publish("shard-1").await.unwrap();
    fail(&kind, 0, 3);
    kind.rules.watch(WHOLE, &kind.batch(&of_none), &ids).await.unwrap();
    assert_eq!(log.lines().len(), 1);
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    let state = kind.rules.journal.read(WHOLE).await.unwrap().state;
    let known: Vec<_> = state.series.keys().filter(|name| name.contains("\"a\"")).collect();
    assert!(known.is_empty(), "_all knows a series of shard-1: {known:?}");
}
