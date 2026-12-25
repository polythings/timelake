//! Tests that the review of the rules that count and wait (#517) brought. Each `finding_*` was a mistake.

use super::kinds::{Kind, Row};
use super::*;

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
