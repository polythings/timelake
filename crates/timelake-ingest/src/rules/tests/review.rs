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
    kind.look(&journal, &[], YEAR / 2).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines().len(), 1);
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
