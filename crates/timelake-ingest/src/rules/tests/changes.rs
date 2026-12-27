//! Rules that change while they run: settings, conditions on other series, known series, and what becomes of what is
//! open. Also with two processes that learn of a change at different times.

use serde_json::json;

use super::kinds::{Kind, Log, Row};
use super::*;

const HIGH: &str = "{name: high, range: {column: value, max: 80}}";

fn row(time: i64, device: &'static str, value: f64) -> Row {
    Row { time, arrives: time, site: "x", device, kind: "cmd", value }
}

/// A process with a table of its own, and what it writes.
struct Alone {
    kind: Kind,
    log: Arc<Log>,
    commits: i64,
}

impl Alone {
    async fn new(rules: &str) -> Self {
        Self::of(Kind::new(rules).await)
    }

    fn of(mut kind: Kind) -> Self {
        let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
        kind.rules.journal = kind.journal(&objects, &log);
        Self { kind, log, commits: 0 }
    }

    async fn commit(&mut self, rows: &[Row]) {
        self.commits += 1;
        self.kind.commit(&format!("b{}", self.commits), rows).await;
    }

    /// Stores the rule set, and lets the rules look as a pipeline does then.
    async fn set(&self, set: serde_json::Value) {
        self.kind.set(&set.to_string()).await;
        self.settle().await;
    }

    async fn settle(&self) {
        self.kind.rules.look_around(false).await.unwrap();
        self.kind.rules.sweep(i64::MIN).await.unwrap();
    }

    /// The events since the last time.
    fn new_events(&self) -> Vec<String> {
        let events = self.log.story();
        self.log.clear();
        events
    }
}

fn high(limits: &serde_json::Value) -> serde_json::Value {
    json!({"settings": [{"rule": "high", "for": [{"device": "a"}], "limits": limits}]})
}

#[tokio::test]
async fn an_incident_goes_on_after_a_change_as_long_as_the_newest_row_is_one() {
    let mut one = Alone::new(HIGH).await;
    one.commit(&[row(1, "a", 90.0), row(1, "b", 90.0), row(1, "c", 70.0)]).await;
    assert_eq!(one.new_events(), ["high x/a raised rows", "high x/b raised rows"]);
    one.set(high(&json!({"max": 85}))).await;
    assert_eq!(one.new_events(), [""; 0]);
    one.set(high(&json!({"max": 95}))).await;
    assert_eq!(one.new_events(), ["high x/a cleared change"]);
    one.set(json!({"settings": [{"rule": "high", "for": [{"device": "c"}], "limits": {"max": 60}}]})).await;
    let mut events = one.new_events();
    events.sort();
    assert_eq!(events, ["high x/a raised change", "high x/c raised change"]);
    // Nothing is found twice.
    one.settle().await;
    one.commit(&[row(2, "c", 65.0), row(2, "a", 85.0)]).await;
    assert_eq!(one.new_events(), [""; 0]);
    one.commit(&[row(3, "c", 55.0)]).await;
    assert_eq!(one.new_events(), ["high x/c cleared rows"]);
}

#[tokio::test]
async fn a_rule_that_changes_begins_anew_if_it_says_so_or_is_about_something_else() {
    let mut one = Alone::new(HIGH).await;
    let rule = |max: u32, more: serde_json::Value| {
        let mut rule = json!({"name": "low", "range": {"column": "value", "min": max}});
        rule.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({"rules": [rule]})
    };
    one.set(rule(50, json!({}))).await;
    one.commit(&[row(1, "a", 10.0)]).await;
    assert_eq!(one.new_events(), ["low x/a raised rows"]);
    // What only goes into the events changes nothing.
    one.set(rule(50, json!({"severity": "critical", "target": "t", "params": {"job": 1}}))).await;
    assert_eq!(one.new_events(), [""; 0]);
    one.set(rule(40, json!({"on_change": "restart"}))).await;
    assert_eq!(one.new_events(), ["low x/a cleared change", "low x/a raised change"]);
    one.set(rule(40, json!({"where": "kind = 'cmd'"}))).await;
    assert_eq!(one.new_events(), ["low x/a cleared change", "low x/a raised change"]);
    one.set(rule(40, json!({"where": "kind = 'cmd'", "enabled": false}))).await;
    assert_eq!(one.new_events(), ["low x/a cleared change"]);
    one.set(rule(40, json!({"where": "kind = 'cmd'"}))).await;
    assert_eq!(one.new_events(), ["low x/a raised change"]);
    one.set(json!({})).await;
    assert_eq!(one.new_events(), ["low x/a cleared change"]);
}

/// The events table keeps one row for each time, so what comes after a rule or a setting is there again has to be later
/// than what ended when it went away.
#[tokio::test]
async fn the_last_event_of_a_rule_or_setting_that_is_gone_is_remembered() {
    let mut one = Alone::new(HIGH).await;
    one.set(json!({
        "rules": [{"name": "low", "range": {"column": "value", "min": 50}}],
        "settings": [{"rule": "high", "key": "very", "for": [{"device": "a"}], "limits": {"max": 5}}],
    }))
    .await;
    one.commit(&[row(1, "a", 10.0)]).await;
    let began = Utc::now().timestamp_micros();
    one.set(json!({})).await;
    assert_eq!(one.new_events().len(), 4);
    let without = one.kind.rules.journal.read(WHOLE).await.unwrap().state;
    let name = without.series.keys().next().unwrap();
    for which in [Which::new("low", None), Which::new("high", Some("very"))] {
        assert!(without.whole.told(false, &which, name).is_some_and(|time| time >= began), "{which:?}");
    }
    assert_eq!(without.whole.told(false, &Which::new("high", None), name), None);
}

#[tokio::test]
async fn settings_with_keys_apply_side_by_side_and_the_closest_one_counts() {
    let mut one = Alone::new(HIGH).await;
    let of = |key: Option<&str>, group: serde_json::Value, max: f64| json!({"rule": "high", "key": key, "for": [group], "limits": {"max": max}});
    one.set(json!({"settings": [
        of(None, json!({"device": {"like": "a%"}}), 200.0),
        of(None, json!({"device": "a"}), 100.0),
        of(None, json!({"site": "x", "device": {"like": "%b"}}), 50.0),
        of(Some("very"), json!({"site": "x"}), 150.0),
        of(Some("very"), json!({"site": "x", "device": "c"}), 10.0),
    ]}))
    .await;
    let rows = [("a", 110.0), ("ab", 60.0), ("b", 160.0), ("c", 20.0)];
    one.commit(&rows.map(|(device, value)| row(1, device, value))).await;
    let mut events = one.new_events();
    events.sort();
    let expected =
        ["high x/a raised", "high x/ab raised", "high x/b raised", "high:very x/b raised", "high:very x/c raised"];
    assert_eq!(events, expected.map(|event| format!("{event} rows")));
}

#[tokio::test]
async fn a_rule_only_for_settings_looks_nowhere_else() {
    let mut one = Alone::new("{name: high, settings_only: true, range: {column: value, max: 80}}").await;
    one.commit(&[row(1, "a", 90.0), row(1, "b", 90.0)]).await;
    assert_eq!(one.new_events(), [""; 0]);
    one.set(json!({"settings": [{"rule": "high", "for": [{"device": "b"}], "severity": "bad"}]})).await;
    assert_eq!(one.new_events(), ["high x/b raised change"]);
}

/// Rows are counted again with the new limits, as far as they are remembered, and a wait has another end.
#[tokio::test]
async fn kinds_that_count_or_wait_go_on_with_new_limits() {
    let rules = "{name: often, late_rows: count, too_often: {when: kind = 'cmd', count: 3, within: 1h}}, \
                 {name: due, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 30d}}";
    let mut one = Alone::new(rules).await;
    let now = (Utc::now().timestamp_micros() - START) / SECOND;
    one.commit(&[row(now - 1_000, "a", 1.0), row(now - 900, "a", 2.0)]).await;
    assert_eq!(one.new_events(), [""; 0]);
    let limits = |count: i64, within: &str| {
        json!({"settings": [
            {"rule": "often", "for": [{"device": "a"}], "limits": {"count": count}},
            {"rule": "due", "for": [{"device": "a"}], "limits": {"within": within}, "settle": "0s"},
        ]})
    };
    one.set(limits(2, "30d")).await;
    assert_eq!(one.new_events(), ["often x/a raised change"]);
    one.set(limits(2, "10m")).await;
    // Its time was over long ago.
    assert_eq!(one.new_events(), ["due x/a raised overdue"]);
    one.set(limits(5, "10m")).await;
    assert_eq!(one.new_events(), ["often x/a cleared change"]);
    one.commit(&[1, 2, 3].map(|i| row(now - 800 + i, "a", 3.0))).await;
    assert_eq!(one.new_events(), ["often x/a raised rows"]);
}

const GATED: &str = "{name: high, where: kind = 'cmd', range: {column: value, max: 80}, \
                     while: {per: [site], where: device = 'switch', when: value = 1}}";

#[tokio::test]
async fn a_rule_looks_only_while_the_condition_of_another_series_is_true() {
    let mut one = Alone::new(GATED).await;
    // Unknown is as good as off.
    one.commit(&[row(1, "a", 90.0)]).await;
    assert_eq!(one.new_events(), [""; 0]);
    one.commit(&[row(2, "switch", 1.0), row(3, "a", 90.0)]).await;
    assert_eq!(one.new_events(), ["high x/a raised rows"]);
    one.commit(&[row(4, "switch", 0.0)]).await;
    assert_eq!(one.new_events(), [""; 0], "the next row of the series says so");
    one.commit(&[row(5, "a", 90.0)]).await;
    assert_eq!(one.new_events(), ["high x/a cleared while"]);
    // Within one batch, each row goes by what came before it.
    one.commit(&[
        row(6, "a", 90.0),
        row(7, "switch", 1.0),
        row(8, "a", 91.0),
        row(9, "switch", 0.0),
        row(10, "a", 92.0),
    ])
    .await;
    assert_eq!(one.new_events(), ["high x/a raised rows", "high x/a cleared while"]);
}

/// The table knows what the switch was before the rule was there.
#[tokio::test]
async fn a_new_rule_knows_the_condition_of_the_other_series_from_the_table() {
    let mut one = Alone::new(HIGH).await;
    one.commit(&[row(1, "switch", 1.0), row(2, "a", 70.0)]).await;
    let rule = json!({"name": "gated", "where": "device <> 'switch'", "range": {"column": "value", "max": 60},
                      "while": {"per": ["site"], "where": "device = 'switch'", "when": "value = 1"}});
    one.set(json!({"rules": [rule]})).await;
    assert_eq!(one.new_events(), ["gated x/a raised change"]);
    one.commit(&[row(3, "switch", 0.0), row(4, "a", 70.0)]).await;
    assert_eq!(one.new_events(), ["gated x/a cleared while"]);
}

/// The table has the rows of a commit before the rules look at them. What the switch says there isn't what it said
/// before, and the last row before is still in the table.
#[tokio::test]
async fn a_change_that_a_commit_finds_out_about_goes_by_the_condition_before_its_rows() {
    let limits = json!({"settings": [{"rule": "high", "for": [{"device": "c"}], "limits": {"max": 70}}]});
    let other = json!({"rules": [{"name": "other", "range": {"column": "value", "max": 1000}}]});
    let gated: serde_json::Value = yaml_serde::from_str(GATED).unwrap();
    // The rows of the commit, and what comes of them if the switch was on before, and if nobody knows.
    let both = |state: [&str; 2]| state.map(|state| format!("high x/a {state}")).to_vec();
    let turns_on = [row(9, "a", 90.0), row(10, "switch", 1.0), row(11, "a", 10.0)];
    let turns_off = [row(9, "a", 90.0), row(10, "switch", 0.0), row(11, "a", 90.0)];
    for (was, rows, expected) in [(0.0, turns_on, vec![]), (1.0, turns_off, both(["raised rows", "cleared while"]))] {
        for (rules, change) in
            [(GATED, json!({})), (GATED, limits.clone()), (GATED, other.clone()), (HIGH, json!({"rules": [gated]}))]
        {
            let is_new = rules == HIGH;
            let rules = if is_new { "{name: first, range: {column: value, max: 1000}}" } else { rules };
            let mut one = Alone::new(rules).await;
            one.commit(&[row(1, "switch", was), row(2, "a", 10.0)]).await;
            one.kind.set(&change.to_string()).await;
            one.commit(&rows).await;
            assert_eq!(one.new_events(), expected, "{was} {change}");
        }
        // Nobody knows what it was before the first row that the rules see.
        let mut one = Alone::new(GATED).await;
        one.commit(&rows).await;
        assert_eq!(one.new_events(), [""; 0], "{was}");
        one.commit(&[row(12, "switch", 1.0), row(13, "a", 90.0)]).await;
        assert_eq!(one.new_events(), ["high x/a raised rows"]);
    }
}

/// A look at the clock between the first append and the look at its rows knows nothing of them.
#[tokio::test]
async fn the_clock_does_not_learn_a_condition_from_rows_that_nobody_has_looked_at() {
    let one = Alone::new(GATED).await;
    let rows = one.kind.rows(&[row(1, "a", 90.0), row(2, "switch", 1.0), row(3, "a", 10.0)]);
    let options = AppendOptions { batch_id: Some("b".into()), ..AppendOptions::default() };
    one.kind.table.append(&rows, options).await.unwrap();
    one.kind.look(&one.kind.rules.journal, &[], 5).await;
    one.kind.rules.watch(WHOLE, &rows, &["b".into()]).await.unwrap();
    one.kind.rules.publish(WHOLE).await.unwrap();
    assert_eq!(one.new_events(), [""; 0]);
}

/// Whether a change is noticed by the clock before a commit or by the commit makes no difference, as long as no row
/// from before the change is an incident. What the switch does in the commit is the same for both.
async fn conditions_at_a_change(seeds: std::ops::Range<u64>) {
    const DEVICES: [&str; 4] = ["a", "b", "switch", "other"];
    let mut count = 0;
    for seed in seeds {
        let mut stories = vec![];
        for is_noticed_before in [true, false] {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut one = Alone::new("{name: first, range: {column: value, max: 1000}}").await;
            let mut time = 0;
            for step in 0..12 {
                let some = (0..rng.random_range(1..8)).map(|_| {
                    let device = DEVICES[rng.random_range(0..DEVICES.len())];
                    (device, if device == "switch" || device == "other" { 0..2 } else { 0..100 })
                });
                let some: Vec<_> = some.collect();
                let rows: Vec<Row> = some
                    .into_iter()
                    .map(|(device, values)| {
                        time += 1;
                        row(time, device, f64::from(rng.random_range(values)))
                    })
                    .collect();
                one.commit(&rows).await;
                if step == 11 || rng.random_bool(0.3) {
                    continue;
                }
                time += 1;
                one.commit(&[row(time, "a", 0.0), row(time, "b", 0.0)]).await;
                let switch = ["switch", "other"][rng.random_range(0..2)];
                let rule = |name: &str, max: u32| {
                    json!({
                        "name": name, "where": "device IN ('a', 'b')", "range": {"column": "value", "max": max},
                        "while": {"per": ["site"], "where": format!("device = '{switch}'"), "when": "value = 1"},
                    })
                };
                let rules: Vec<_> = ["one", "two"].into_iter().filter(|_| rng.random_bool(0.7)).collect();
                let rules: Vec<_> =
                    rules.into_iter().map(|name| rule(name, [30, 60][rng.random_range(0..2)])).collect();
                one.kind.set(&json!({"rules": rules}).to_string()).await;
                if is_noticed_before {
                    one.settle().await;
                }
            }
            stories.push(one.new_events());
        }
        count += stories[0].iter().filter(|event| event.ends_with("while") || event.ends_with("rows")).count();
        assert_eq!(stories[0], stories[1], "{seed}");
    }
    assert!(count > 0);
}

#[tokio::test]
async fn it_does_not_matter_who_notices_a_change_first() {
    Box::pin(conditions_at_a_change(0..20)).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn it_does_not_matter_who_notices_a_change_first_with_many_seeds() {
    Box::pin(conditions_at_a_change(1_000..2_000)).await;
}

/// What `min_interval` holds goes out with the change that takes the rule away, at the time of the clock. With a shorter
/// interval it goes out when that is over, and no earlier than what it is about.
#[tokio::test]
async fn an_event_that_is_held_replaces_none_when_the_rule_changes() {
    let low = |more: serde_json::Value| {
        let mut rule = json!({"name": "low", "min_interval": "1m", "range": {"column": "value", "min": 50}});
        rule.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
        json!({"rules": [rule]})
    };
    let retired = json!({"rules": low(json!({}))["rules"], "retired": [{"device": "a"}]});
    for (then, reason) in [
        (json!({}), "change"),
        (low(json!({"enabled": false})), "change"),
        (retired, "change"),
        (low(json!({"where": "device <> 'b'"})), "change"),
        (low(json!({"min_interval": "0s"})), "delay"),
        (low(json!({"min_interval": "1s"})), "delay"),
    ] {
        let mut one = Alone::new(HIGH).await;
        one.set(low(json!({}))).await;
        // The third one is held until 170.
        for (time, value) in [(110, 0.0), (112, 60.0), (141, 0.0)] {
            one.commit(&[row(time, "a", value)]).await;
        }
        assert_eq!(one.new_events(), ["low x/a raised rows", "low x/a cleared rows"]);
        let before = Utc::now().timestamp_micros();
        one.set(then.clone()).await;
        one.commit(&[row(142, "a", 0.0)]).await;
        // Once rows that are on their way have had their time.
        one.kind.look(&one.kind.rules.journal, &[], (before - START) / SECOND + 3_600).await;
        one.kind.rules.publish(WHOLE).await.unwrap();
        let events = one.log.lines();
        let (time, held) = events.get(2).unwrap_or_else(|| panic!("{then}: {events:?}")).split_once(' ').unwrap();
        assert!(held.starts_with("raised") && held.ends_with(reason), "{then}: {events:?}");
        let time: f64 = time.parse().unwrap();
        match reason {
            "change" => assert!(time * 1e6 >= (before - START) as f64 - 1e6, "{then}: {events:?}"),
            _ => assert_eq!(time.trunc(), 141.0, "{then}: {events:?}"),
        }
    }
}

/// Rows that came while the switch was off don't count, also if they are sent again once it is on.
#[tokio::test]
async fn a_commit_that_is_sent_again_after_the_condition_has_become_true_counts_as_it_did() {
    let gate = "late_rows: count, while: {per: [site], where: device = 'switch', when: value = 1}";
    for rule in [
        "too_often: {when: device <> 'switch', count: 2, within: 1h}",
        "settle: 0s, expected: {start: device <> 'switch', expect: value = 7, within: 1s}",
    ] {
        let mut one = Alone::new(&format!("{{name: one, {gate}, {rule}}}")).await;
        one.commit(&[row(1, "switch", 0.0)]).await;
        let off = [row(2, "a", 1.0), row(3, "a", 1.0), row(4, "a", 1.0)];
        one.commit(&off).await;
        one.commit(&[row(5, "switch", 1.0)]).await;
        // The state is read again, and has them.
        one.kind.rules.journal.forget(WHOLE);
        for _ in 0..2 {
            one.kind.rules.watch(WHOLE, &one.kind.rows(&off), &["b2".into()]).await.unwrap();
        }
        one.settle().await;
        assert_eq!(one.new_events(), [""; 0], "{rule}");
        one.commit(&[row(6, "a", 1.0), row(7, "a", 1.0)]).await;
        one.settle().await;
        assert_eq!(
            one.new_events(),
            if rule.starts_with("too") { ["one x/a raised rows"; 1] } else { ["one x/a raised overdue"; 1] },
            "{rule}"
        );
    }
}

#[tokio::test]
async fn a_known_series_that_never_sends_is_missing_until_it_does_or_is_retired() {
    let mut one =
        Alone::of(Kind::with_limits("{name: silent, missing_data: {after: 1h}}", "{}\nbuffer: {max_age: 1s}").await);
    let now = (Utc::now().timestamp_micros() - START) / SECOND;
    one.commit(&[row(now - 60, "a", 1.0)]).await;
    let series = |after: &str| {
        let series = ["a", "new", "other"].map(|device| json!({"site": "x", "device": device}));
        json!({"series": series,
               "settings": [{"rule": "silent", "for": [{"site": "x"}], "limits": {"after": after}}]})
    };
    one.set(series("1h")).await;
    assert_eq!(one.new_events(), [""; 0]);
    // Known for longer than two seconds, but not for an hour. The one with a row was heard of 60 s ago.
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    one.set(series("2s")).await;
    let mut events = one.new_events();
    events.sort();
    let expected = ["silent x/a raised overdue", "silent x/new raised never_sent", "silent x/other raised never_sent"];
    assert_eq!(events, expected);
    one.settle().await;
    assert_eq!(one.new_events(), [""; 0]);
    let mut all = series("2s");
    all["retired"] = json!([{"device": "other"}, {"device": {"like": "a%"}}]);
    one.set(all).await;
    let mut events = one.new_events();
    events.sort();
    assert_eq!(events, ["silent x/a cleared change", "silent x/other cleared change"]);
    let now = (Utc::now().timestamp_micros() - START) / SECOND;
    one.commit(&[row(now + 1, "new", 1.0)]).await;
    one.settle().await;
    assert_eq!(one.new_events(), ["silent x/new cleared rows"]);
}

#[tokio::test]
async fn a_retired_series_is_not_looked_at() {
    let mut one = Alone::new(HIGH).await;
    one.commit(&[row(1, "a", 90.0), row(1, "b", 90.0)]).await;
    one.new_events();
    one.set(json!({"retired": [{"device": "a"}]})).await;
    assert_eq!(one.new_events(), ["high x/a cleared change"]);
    one.commit(&[row(2, "a", 95.0), row(2, "b", 10.0)]).await;
    assert_eq!(one.new_events(), ["high x/b cleared rows"]);
    assert_eq!(one.kind.rules.counters.snapshot().rule_skips, 0);
}

/// The one that learns of it later finds a state that was made with the new rules.
#[tokio::test]
async fn a_process_that_has_not_heard_of_a_change_does_not_undo_it() {
    let one = Alone::new(HIGH).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let (first, second) = (one.kind.process(&objects, &log).await, one.kind.process(&objects, &log).await);
    let commit = async |rules: &Rules, id: &str, rows: &[Row]| {
        let rows = one.kind.rows(rows);
        let options = AppendOptions { batch_id: Some(id.into()), ..AppendOptions::default() };
        one.kind.table.append(&rows, options).await.unwrap();
        rules.watch(WHOLE, &rows, &[id.into()]).await.unwrap();
        rules.publish(WHOLE).await.unwrap();
    };
    commit(&second, "one", &[row(1, "a", 90.0)]).await;
    let set = high(&json!({"max": 95})).to_string();
    first.change_set("set", |_| whole("set", set.as_bytes())).await.unwrap();
    // It goes on with the old limits as long as nobody has used the new ones.
    commit(&second, "two", &[row(2, "a", 91.0)]).await;
    assert_eq!(second.changes(), 0);
    // A row that nobody has looked at yet is judged as such.
    commit(&first, "three", &[row(3, "a", 92.0)]).await;
    assert_eq!(log.story(), ["high x/a raised rows", "high x/a cleared rows"]);
    commit(&second, "four", &[row(4, "a", 93.0)]).await;
    assert_eq!(second.changes(), 1);
    assert_eq!(log.story().len(), 2);
}

/// An empty rule set was never stored, so somebody has removed the files: by mistake, or with the wrong tool.
#[tokio::test]
async fn a_rule_set_whose_files_are_gone_clears_nothing() {
    let set = json!({
        "rules": [{"name": "low", "range": {"column": "value", "min": 50}}],
        "settings": [{"rule": "high", "key": "k", "for": [{"device": "a"}], "limits": {"max": 5}}],
    });
    // Also a pipeline that has no rules without them finds that out.
    for (own, is_back) in [(HIGH, true), (HIGH, false), ("", true), ("", false)] {
        let mut one = Alone::new(HIGH).await;
        let log = Arc::<Log>::default();
        let first = Rules { journal: one.kind.journal_in_lake(&log), ..one.kind.process(&Arc::default(), &log).await };
        let set = set.to_string();
        first.change_set("set", |_| whole("set", set.as_bytes())).await.unwrap();
        let rows = one.kind.rows(&[row(1, "a", 10.0)]);
        first.watch(WHOLE, &rows, &["one".into()]).await.unwrap();
        first.publish(WHOLE).await.unwrap();
        let raised = ["high:k x/a raised rows", "low x/a raised rows"];
        let story = || {
            let mut story = log.story();
            story.sort();
            story
        };
        assert_eq!(story(), raised);
        let (folder, away) = (one.kind.folder("_timelake"), one.kind.folder("away"));
        std::fs::rename(&folder, &away).unwrap();

        // Whoever has read it goes on with it.
        first.reload().await.unwrap();
        assert!(first.counters.snapshot().failing_rules["rule set \"set\""].contains("gone"));
        let rows = one.kind.rows(&[row(2, "b", 10.0)]);
        first.watch(WHOLE, &rows, &["two".into()]).await.unwrap();
        first.publish(WHOLE).await.unwrap();
        assert_eq!(log.story().len(), 3);
        log.clear();

        one.kind.config.rules.retain(|_| !own.is_empty());
        let second = Rules { journal: one.kind.journal_in_lake(&log), ..one.kind.process(&Arc::default(), &log).await };
        let rows = one.kind.rows(&[row(3, "a", 60.0), row(3, "c", 10.0)]);
        second.watch(WHOLE, &rows, &["three".into()]).await.unwrap();
        second.publish(WHOLE).await.unwrap();
        assert_eq!(log.story(), [""; 0], "{own}");
        let failing = second.counters.snapshot().failing_rules;
        assert_eq!(failing.keys().collect::<Vec<_>>(), ["rule set \"set\""]);
        assert_eq!(second.left_out().len(), 1);
        if is_back {
            std::fs::remove_dir_all(&folder).ok();
            std::fs::rename(&away, &folder).unwrap();
            assert!(second.reload().await.unwrap());
        } else {
            assert!(second.change_set("set", |_| Ok(RuleSet::default())).await.unwrap());
            assert!(!second.change_set("set", |_| Ok(RuleSet::default())).await.unwrap());
        }
        assert_eq!((second.left_out(), second.counters.snapshot().failing_rules.len()), (vec![], 0));
        second.look_around(false).await.unwrap();
        if is_back {
            // The limits hold again, and nobody judges a row that it hasn't looked at with them.
            assert_eq!(log.story(), [""; 0], "{own}");
            let rows = one.kind.rows(&[row(4, "a", 60.0)]);
            second.watch(WHOLE, &rows, &["four".into()]).await.unwrap();
            second.publish(WHOLE).await.unwrap();
            assert_eq!(log.story(), ["low x/a cleared rows"], "{own}");
        } else {
            assert_eq!(story(), ["high:k x/a", "low x/a", "low x/b"].map(|of| format!("{of} cleared change")), "{own}");
        }
    }
}

/// One that never was there has the wrong name in the file, or somebody has opened another lake.
#[tokio::test]
async fn a_pipeline_that_needs_a_rule_set_does_not_open_without_it() {
    let mut one = Alone::new(HIGH).await;
    one.kind.config.rule_engine.rule_sets = vec!["set".into()];
    let open = async |one: &Alone| {
        let Kind { lake, config, table, .. } = &one.kind;
        Rules::new(lake, config, &Arc::default(), table, Opening::First).await
    };
    let error = open(&one).await.unwrap_err().to_string();
    assert!(
        error.contains("there is no rule set \"set\" in ") && error.contains("/_timelake/ingest/iot.r/p/rule-sets")
    );
    one.set(json!({"retired": [{"device": "b"}]})).await;
    open(&one).await.unwrap();
    one.set(json!({})).await;
    open(&one).await.unwrap();
}

/// Rule sets are for a table's name. What the rules remember is for the table.
#[tokio::test]
async fn rule_sets_stay_when_the_table_is_dropped_and_belong_to_one_table() {
    let mut one = Alone::new(HIGH).await;
    one.set(high(&json!({"max": 95}))).await;
    let options = || TableOptions {
        time_column: Some("time".into()),
        series_key: vec!["site".into(), "device".into()],
        ..TableOptions::default()
    };
    let schema = one.kind.table.schema();
    let columns: Vec<_> = (0..schema.fields().len()).filter(|i| schema.field(*i).name() != "_ingest_ts").collect();
    let columns = Arc::new(schema.project(&columns).unwrap());
    let other = one.kind.lake.create_table("iot.other", &columns, options()).await.unwrap();
    let open = async |one: &Alone, table: &Table| {
        let Kind { lake, config, .. } = &one.kind;
        Rules::new(lake, config, &Arc::default(), table, Opening::First).await.unwrap().unwrap()
    };
    assert_eq!(open(&one, &other).await.rule_sets(), [("_file".to_string(), 1)]);
    one.kind.lake.drop_table("iot.r").await.unwrap();
    one.kind.table = one.kind.lake.create_table("iot.r", &columns, options()).await.unwrap();
    let again = open(&one, &one.kind.table).await;
    assert_eq!(again.rule_sets(), [("_file".to_string(), 1), ("set".to_string(), 1)]);
    // No other program takes the folder for tables.
    assert_eq!(one.kind.lake.namespaces().await.unwrap(), ["iot"]);
}

#[tokio::test]
async fn an_event_says_which_version_of_a_rule_set_made_it() {
    let mut one = Alone::new(HIGH).await;
    one.commit(&[row(1, "a", 90.0)]).await;
    let more = json!({"rules": [{"name": "low", "range": {"column": "value", "min": 50}}]});
    one.set(more).await;
    let settings = json!({"settings": [
        {"rule": "low", "for": [{"device": "b"}], "limits": {"min": 60}},
        {"rule": "high", "for": [{"device": "b"}], "limits": {"max": 70}},
    ]});
    let settings = settings.to_string();
    one.kind.rules.change_set("limits", |_| whole("limits", settings.as_bytes())).await.unwrap();
    one.commit(&[row(2, "a", 10.0), row(2, "b", 10.0), row(2, "c", 10.0), row(3, "b", 75.0)]).await;
    let mut versions = one.log.versions();
    versions.sort();
    assert_eq!(
        versions,
        [
            "high x/a cleared -",
            "high x/a raised -",
            "high x/b raised limits/v1",
            "low x/a raised set/v1",
            "low x/b cleared set/v1, limits/v1",
            "low x/b raised set/v1, limits/v1",
            "low x/c raised set/v1",
        ]
    );
}

/// The commit that the rule goes on without can have said that the switch is off, or on.
#[tokio::test]
async fn nobody_knows_a_condition_after_a_commit_that_was_missed() {
    for is_missed in [false, true] {
        let mut one = Alone::new(GATED).await;
        one.commit(&[row(1, "switch", 1.0), row(2, "a", 90.0), row(2, "b", 10.0)]).await;
        assert_eq!(one.new_events(), ["high x/a raised rows"]);
        if is_missed {
            super::limits::fail(&one.kind, 0, u32::MAX);
        }
        one.commit(&[row(3, "c", 10.0)]).await;
        if is_missed {
            one.kind.rules.retry(WHOLE, Otherwise::Forget).await.unwrap();
            super::limits::fail(&one.kind, 0, 0);
        }
        let known = one.kind.rules.journal.read(WHOLE).await.unwrap();
        assert_eq!(known.state.whole.skipped, []);
        one.kind.rules.journal.keep(WHOLE, known);
        one.commit(&[row(4, "a", 10.0), row(4, "b", 90.0)]).await;
        let expected = if is_missed { &[][..] } else { &["high x/a cleared rows", "high x/b raised rows"] };
        assert_eq!(one.new_events(), expected);
        one.commit(&[row(5, "switch", 0.0), row(6, "a", 90.0), row(6, "b", 90.0)]).await;
        let still_open = if is_missed { "high x/a cleared while" } else { "high x/b cleared while" };
        assert_eq!(one.new_events(), [still_open]);
    }
}

/// Two processes commit rows and change limits in any order, learn of changes when they happen to look, and end. In the
/// end, exactly those incidents are open that the newest rows give with the last limits.
async fn changes_at_any_moment(seeds: std::ops::Range<u64>) {
    const DEVICES: [&str; 4] = ["a", "ab", "b", "c"];
    let mut learned_from_the_state = 0;
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let one = Alone::new(HIGH).await;
        let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
        let mut processes = [one.kind.process(&objects, &log).await, one.kind.process(&objects, &log).await];
        let mut newest = HashMap::new();
        let mut settings: Vec<(Option<&str>, &str, bool, f64)> = vec![];
        for step in 1..25 {
            let at = rng.random_range(0..2);
            let rules = &processes[at];
            match rng.random_range(0..10) {
                0..5 => {
                    let rows: Vec<Row> = (0..rng.random_range(1..4))
                        .map(|i| {
                            let device = DEVICES[rng.random_range(0..DEVICES.len())];
                            row(step * 10 + i, device, f64::from(rng.random_range(0..12) * 10))
                        })
                        .collect();
                    newest.extend(rows.iter().map(|row| (row.device, row.value)));
                    let rows = one.kind.rows(&rows);
                    let id = format!("{step}");
                    let options = AppendOptions { batch_id: Some(id.clone()), ..AppendOptions::default() };
                    one.kind.table.append(&rows, options).await.unwrap();
                    let changes = rules.changes();
                    rules.watch(WHOLE, &rows, &[id.as_str().into()]).await.unwrap();
                    learned_from_the_state += usize::from(rules.changes() > changes);
                    if rng.random_bool(0.7) {
                        rules.publish(WHOLE).await.unwrap();
                    }
                }
                5..8 => {
                    settings = (0..rng.random_range(0..4))
                        .map(|_| {
                            let key = [None, None, Some("k")][rng.random_range(0..3)];
                            let device = ["a", "ab", "b", "a%", "%b", "%"][rng.random_range(0..6)];
                            (key, device, rng.random_bool(0.85), f64::from(rng.random_range(1..12) * 10) - 5.0)
                        })
                        .collect();
                    settings.sort_by_key(|(key, device, ..)| (*key, *device));
                    settings.dedup_by_key(|(key, device, ..)| (*key, *device));
                    let all = settings.iter().map(|(key, device, enabled, max)| {
                        let device = if device.contains('%') { json!({"like": device}) } else { json!(device) };
                        json!({"rule": "high", "key": key, "for": [{"device": device}], "enabled": enabled,
                               "limits": {"max": max}})
                    });
                    let set = json!({"settings": all.collect::<Vec<_>>()}).to_string();
                    rules.change_set("set", |_| whole("set", set.as_bytes())).await.unwrap();
                }
                8 => rules.look_around(false).await.unwrap(),
                _ => processes[at] = one.kind.process(&objects, &log).await,
            }
        }
        for rules in &processes {
            rules.reload().await.unwrap();
            rules.look_around(false).await.unwrap();
            rules.publish(WHOLE).await.unwrap();
        }
        let mut expected = BTreeSet::new();
        for (device, value) in &newest {
            for key in [None, Some("k")] {
                let matches = |pattern: &str| match pattern.trim_matches('%') {
                    text if text == pattern => text == *device,
                    text if pattern.starts_with('%') => device.ends_with(text),
                    text => device.starts_with(text),
                };
                let of_key = settings.iter().filter(|(k, pattern, ..)| *k == key && matches(pattern));
                // An exact value first, and then the longest pattern. Of `a%` and `%b`, the first one counts.
                let best = of_key.min_by_key(|(_, pattern, ..)| (pattern.contains('%'), usize::MAX - pattern.len()));
                let max = match best {
                    Some((.., enabled, max)) => enabled.then_some(*max),
                    None => key.is_none().then_some(80.0),
                };
                if max.is_some_and(|max| *value > max) {
                    expected.insert(format!("high{} x/{device}", key.map_or(String::new(), |key| format!(":{key}"))));
                }
            }
        }
        let mut open = BTreeSet::new();
        for event in log.story() {
            let (what, state) = event.rsplit_once(' ').unwrap().0.rsplit_once(' ').unwrap();
            let is_new = if state == "raised" { open.insert(what.to_string()) } else { open.remove(what) };
            assert!(is_new, "{seed}: {event} twice in {:#?}", log.story());
        }
        assert_eq!(open, expected, "{seed}: {settings:?} {newest:?} {:#?}", log.story());
    }
    assert!(learned_from_the_state > 0);
}

#[tokio::test]
async fn whatever_changes_when_the_newest_rows_and_the_last_limits_say_what_is_open() {
    Box::pin(changes_at_any_moment(0..25)).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn whatever_changes_with_many_seeds() {
    Box::pin(changes_at_any_moment(1_000..1_600)).await;
}

/// What a newer Timelake has stored under a key of its own is no reason to leave out the rest, but it is reported.
#[tokio::test]
async fn a_key_of_a_rule_set_that_nobody_knows_is_left_out_and_reported() {
    let mut one = Alone::new(HIGH).await;
    let folder = one.kind.folder("_timelake/ingest/iot.r/p/rule-sets/set");
    std::fs::create_dir_all(&folder).unwrap();
    let set =
        json!({"schedules": [{"name": "night"}], "rules": [{"name": "low", "range": {"column": "value", "min": 50}}]});
    std::fs::write(folder.join("v1.json"), set.to_string()).unwrap();
    one.kind.rules.reload().await.unwrap();
    let left_out = one.kind.rules.left_out();
    let [LeftOut { rule_set, rule: None, what, reason }] = &left_out[..] else { panic!("{left_out:?}") };
    assert_eq!((&**rule_set, &**what), ("set", "the key \"schedules\""));
    assert!(reason.contains("doesn't know"), "{reason}");
    one.commit(&[row(1, "a", 10.0)]).await;
    assert_eq!(one.new_events(), ["low x/a raised rows"]);
}

/// Two states of a pipeline know nothing of each other, and `missing_data` has one of its own. So a rule that becomes one
/// of another kind can have an event at the time of an earlier one.
#[tokio::test]
async fn a_rule_of_another_kind_replaces_no_event_of_the_one_before() {
    let mut one = Alone::new(HIGH).await;
    one.set(json!({"rules": [{"name": "r", "missing_data": {"after": "1h"}}]})).await;
    one.commit(&[row(10, "a", 0.0)]).await;
    one.settle().await;
    let r = |kind: &str, limits: serde_json::Value| json!({"rules": [{"name": "r", kind: limits}]});
    one.set(r("range", json!({"column": "value", "max": 50}))).await;
    one.commit(&[row(3_610, "a", 60.0)]).await;
    let mut raised = one.log.lines();
    raised.retain(|line| line.contains(" raised "));
    // The log refuses two events with one key and time, or with one id.
    assert_eq!(raised.len(), 2, "{raised:?}");
    assert!(raised.iter().all(|line| line.starts_with("3610 raised x/a")), "{raised:?}");
}

/// If a pipeline ends after its first commits and before it has stored what the rules found, their rows aren't taken
/// for what was there before.
#[tokio::test]
async fn the_first_commits_of_a_process_that_ended_are_not_what_was_before() {
    for is_there_before in [false, true] {
        let one = Alone::new(GATED).await;
        let append = async |id: &str, rows: &[Row]| {
            let rows = one.kind.rows(rows);
            let options = AppendOptions { batch_id: Some(id.into()), ..AppendOptions::default() };
            one.kind.table.append(&rows, options).await.unwrap();
            rows
        };
        if is_there_before {
            append("other", &[row(1, "switch", 1.0)]).await;
        }
        assert!(one.kind.rules.is_unprepared(WHOLE));
        one.kind.rules.prepare(WHOLE).await.unwrap();
        assert!(!one.kind.rules.is_unprepared(WHOLE));
        let first = append("one", &[row(2, "a", 90.0)]).await;
        let second = append("two", &[row(3, "switch", f64::from(u8::from(!is_there_before)))]).await;

        // Another one goes on.
        one.kind.rules.journal.forget(WHOLE);
        one.kind.rules.prepare(WHOLE).await.unwrap();
        for (id, rows) in [("one", first), ("two", second)] {
            one.kind.rules.watch(WHOLE, &rows, &[id.into()]).await.unwrap();
            one.kind.rules.publish(WHOLE).await.unwrap();
        }
        let mut raised = one.new_events();
        raised.retain(|event| event.contains("raised"));
        assert_eq!(raised.len(), usize::from(is_there_before), "{raised:?}");
    }
}

/// Whether the switch goes on or off in the commit in which a change is noticed makes no difference to what came before.
#[tokio::test]
async fn a_switch_in_the_commit_of_a_change_is_only_for_the_rows_after_it() {
    let rule: serde_json::Value = yaml_serde::from_str(GATED).unwrap();
    for (before, during) in [(0.0, 1.0), (1.0, 0.0)] {
        let rows = [row(9, "a", 90.0), row(10, "switch", during), row(11, "a", if during > 0.0 { 1.0 } else { 90.0 })];
        // Off, the first row is no incident. On, it is one, which ends with the switch.
        let expected = if before > 0.0 { vec!["high x/a raised rows", "high x/a cleared while"] } else { vec![] };
        for change in ["none", "limits", "another rule", "the rule is new", "the first commit"] {
            let mut one = Alone::new(if change == "the rule is new" {
                "{name: low, range: {column: value, min: -1}}"
            } else {
                GATED
            })
            .await;
            if change != "the first commit" {
                one.commit(&[row(1, "switch", before), row(2, "a", 1.0)]).await;
            }
            // Only stored: the commit is the first to notice.
            let set = match change {
                "limits" => json!({"settings": [{"rule": "high", "for": [{"device": "z"}], "limits": {"max": 4}}]}),
                "another rule" => json!({"rules": [{"name": "o", "range": {"column": "value", "max": 1e9}}]}),
                "the rule is new" => json!({"rules": [rule]}),
                _ => json!({}),
            };
            one.kind.set(&set.to_string()).await;
            one.commit(&rows).await;
            // Nobody has seen the switch before the first commit, so nothing is known until its next row.
            let expected = if change == "the first commit" { &[][..] } else { &expected };
            assert_eq!(one.new_events(), expected, "{change}, from {before}");
        }
    }
}

/// A group has an incident as long as one of its series is looked at.
#[tokio::test]
async fn the_incident_of_a_group_ends_with_its_last_series() {
    let mut one = Alone::new(
        "{name: group, per: [site], range: {column: value, max: 80}}, \
         {name: silent, per: [site], missing_data: {after: 1h}}",
    )
    .await;
    one.commit(&[row(1, "b", 1.0), row(2, "a", 90.0)]).await;
    one.settle().await;
    let mut raised = one.new_events();
    raised.sort();
    assert_eq!(raised, ["group x/* raised rows", "silent x/* raised overdue"]);
    one.set(json!({"retired": [{"device": "a"}]})).await;
    assert_eq!(one.new_events(), [""; 0]);
    one.set(json!({"retired": [{"device": "a"}, {"device": "b"}]})).await;
    let mut cleared = one.new_events();
    cleared.sort();
    assert_eq!(cleared, ["group x/* cleared change", "silent x/* cleared change"]);
    // A new series of the group begins anew.
    one.commit(&[row(3, "c", 90.0)]).await;
    assert_eq!(one.new_events(), ["group x/* raised rows"]);
}

/// Rows came before the first rule that looks at rows did. The newest of each series is judged at once, as for every
/// other rule that comes later, and the next ones are compared with it.
#[tokio::test]
async fn the_first_rule_that_looks_at_rows_judges_the_newest_ones() {
    let low = json!({"rules": [{"name": "low", "range": {"column": "value", "min": 50}}]});
    for parts in [&[WHOLE][..], &["shard-1"], &[WHOLE, "shard-1"]] {
        let mut one = Alone::new("{name: silent, missing_data: {after: 100000d}}").await;
        let rows = one.kind.rows(&[row(1, "a", 90.0), row(2, "a", 10.0), row(2, "b", 90.0)]);
        let options = AppendOptions { batch_id: Some("one".into()), ..AppendOptions::default() };
        one.kind.table.append(&rows, options).await.unwrap();
        for part in parts {
            one.kind.rules.watch(part, &rows, &["one".into()]).await.unwrap();
        }
        one.set(low.clone()).await;
        if parts != [WHOLE] {
            // Nobody knows of which part the rows are.
            assert_eq!(one.new_events(), [""; 0]);
            continue;
        }
        assert_eq!(one.new_events(), ["low x/a raised change"]);
        one.commit(&[row(1, "b", 10.0), row(3, "a", 90.0)]).await;
        assert_eq!(one.new_events(), ["low x/a cleared rows"]);

        // The same if they come back after rows that nobody looked at.
        one.set(json!({})).await;
        one.commit(&[row(5, "a", 10.0)]).await;
        one.set(low.clone()).await;
        assert_eq!(one.new_events(), ["low x/a raised change"]);
    }
}

/// Whoever gets to the first rules about rows first, the newest row of a series that sends nothing more is judged: the
/// clock, a commit without a row of it, or the clock between the append of such a commit and the rules' look at it.
#[tokio::test]
async fn the_first_rules_judge_the_newest_rows_whoever_comes_first() {
    let on = json!({"per": ["site"], "where": "device = 'switch'", "when": "value = 1"});
    let not_the_switch = "device <> 'switch'";
    let low = json!({"name": "low", "where": not_the_switch, "range": {"column": "value", "min": 50}});
    let gated = json!({"name": "gated", "where": not_the_switch, "range": {"column": "value", "min": 50}, "while": on});
    for rules in [json!([low]), json!([gated]), json!([low, gated])] {
        for first in ["the clock", "a commit", "the clock within a commit"] {
            let mut one = Alone::new("{name: silent, missing_data: {after: 100000d}}").await;
            one.commit(&[row(1, "switch", 1.0), row(2, "a", 10.0), row(2, "b", 90.0)]).await;
            one.kind.set(&json!({"rules": rules}).to_string()).await;
            let next = [row(3, "b", 10.0), row(5, "b", 90.0), row(5, "c", 90.0)];
            if first == "the clock within a commit" {
                let process = &one.kind.rules;
                if process.is_unprepared(WHOLE) {
                    process.prepare(WHOLE).await.unwrap();
                }
                let rows = one.kind.rows(&next);
                let options = AppendOptions { batch_id: Some("next".into()), ..AppendOptions::default() };
                one.kind.table.append(&rows, options).await.unwrap();
                process.look_around(false).await.unwrap();
                process.watch(WHOLE, &rows, &["next".into()]).await.unwrap();
                process.publish(WHOLE).await.unwrap();
            } else {
                if first == "the clock" {
                    one.settle().await;
                }
                one.commit(&next).await;
            }
            one.settle().await;
            let events = one.new_events();
            for rule in rules.as_array().unwrap() {
                let expected = format!("{} x/a raised change", rule["name"].as_str().unwrap());
                let found = events.iter().filter(|event| **event == expected).count();
                assert_eq!(found, 1, "{first} first: {events:?}");
            }
            assert!(!events.iter().any(|event| event.contains("x/a cleared")), "{first} first: {events:?}");
        }
    }
}

/// The clock looks between the append of a commit and the rules' look at its rows, which is the first since there are
/// rules about rows. What was beyond a limit only within that commit is found all the same.
#[tokio::test]
async fn the_clock_within_the_first_commit_loses_none_of_its_rows() {
    let low = json!({"rules": [{"name": "low", "range": {"column": "value", "min": 50}}]});
    for had_rules_before in [false, true] {
        let mut one = Alone::new("{name: silent, missing_data: {after: 100000d}}").await;
        one.commit(&[row(1, "a", 90.0)]).await;
        if had_rules_before {
            one.set(low.clone()).await;
            one.commit(&[row(2, "a", 91.0)]).await;
            one.set(json!({})).await;
            one.commit(&[row(3, "a", 92.0)]).await;
        }
        one.kind.set(&low.to_string()).await;
        let process = &one.kind.rules;
        assert!(process.is_unprepared(WHOLE));
        process.prepare(WHOLE).await.unwrap();
        assert!(!process.is_unprepared(WHOLE));
        let rows = one.kind.rows(&[row(4, "a", 10.0), row(5, "a", 90.0)]);
        let options = AppendOptions { batch_id: Some("next".into()), ..AppendOptions::default() };
        one.kind.table.append(&rows, options).await.unwrap();
        process.look_around(false).await.unwrap();
        process.watch(WHOLE, &rows, &["next".into()]).await.unwrap();
        process.publish(WHOLE).await.unwrap();
        assert_eq!(one.new_events(), ["low x/a raised rows", "low x/a cleared rows"], "{had_rules_before}");
    }
}

/// Whoever can't read a rule set, or a setting, doesn't know what it says. So nothing ends by it, and nobody goes by
/// other limits instead.
#[tokio::test]
async fn what_nobody_can_read_ends_nothing() {
    let settings = json!([
        {"rule": "high", "for": [{"device": "a"}], "limits": {"max": 200}},
        {"rule": "high", "key": "k", "for": [{"device": "a"}], "limits": {"max": 5}},
    ]);
    let set = json!({"rules": [{"name": "low", "range": {"column": "value", "min": 50}}], "settings": settings});
    let text = set.to_string();
    let newer_setting = text.replace("\"limits\"", "\"sinks\":[],\"limits\"");
    for (what, file) in [
        ("damaged", "{\"rules".to_string()),
        ("of another form", json!({"rules": {"low": {}}}).to_string()),
        ("a newer setting", newer_setting.clone()),
        ("a setting for nobody knows what", newer_setting.replace("\"for\":[", "\"for\":[[],")),
        ("a limit that nobody knows", text.replace("\"max\":", "\"most\":1,\"max\":")),
    ] {
        let mut one = Alone::new(HIGH).await;
        one.set(set.clone()).await;
        one.commit(&[row(1, "a", 10.0)]).await;
        one.commit(&[row(2, "a", 100.0), row(2, "b", 10.0)]).await;
        let raised = ["high:k x/a raised rows", "low x/a raised rows", "low x/a cleared rows", "low x/b raised rows"];
        assert_eq!(one.new_events().into_iter().collect::<BTreeSet<_>>(), raised.map(String::from).into(), "{what}");
        let path = one.kind.folder("_timelake/ingest/iot.r/p/rule-sets/set/v2.json");
        std::fs::write(&path, &file).unwrap();
        // Both one that runs and one that starts.
        one.kind.rules.reload().await.unwrap();
        one.settle().await;
        assert_eq!(one.new_events(), [""; 0], "{what}");
        assert_ne!(one.kind.rules.left_out(), [], "{what}");
        let other = one.kind.journal(&Arc::default(), &one.log);
        let journal = std::mem::replace(&mut one.kind.rules.journal, other);
        let new = Rules::new(&one.kind.lake, &one.kind.config, &Arc::default(), &one.kind.table, Opening::First).await;
        one.kind.rules = Rules { journal, ..new.unwrap().unwrap() };
        one.settle().await;
        // Without the rule set, the limits of its settings are gone, too.
        let is_whole = !what.contains("setting") && !what.contains("limit");
        let expected = if is_whole { &["high x/a raised change"][..] } else { &[] };
        assert_eq!(one.new_events(), expected, "{what}, by one that starts");
        assert_ne!(one.kind.rules.left_out(), [], "{what}");
        // Of a series with a setting that can't be used, the rule's own limits say nothing.
        if !is_whole {
            one.commit(&[row(3, "a", 101.0), row(3, "b", 60.0)]).await;
            assert_eq!(one.new_events(), ["low x/b cleared rows"], "{what}");
        }
        // Once it can be read, all goes on.
        std::fs::write(path.with_file_name("v3.json"), &text).unwrap();
        one.kind.rules.reload().await.unwrap();
        one.settle().await;
        assert_eq!(one.kind.rules.left_out(), [], "{what}");
        one.new_events();
        one.commit(&[row(4, "a", 1.0)]).await;
        let events = one.new_events();
        assert!(events.contains(&"high:k x/a cleared rows".into()), "{what}: {events:?}");
    }
}

/// One process can read the newer version of a rule set and has gone by it, and another one can't. It doesn't go back to
/// the version before, or the two would raise and clear in turns.
#[tokio::test]
async fn whoever_cannot_read_a_newer_version_leaves_the_rules_to_others() {
    let kind = Kind::new(HIGH).await;
    let (objects, log) = <(Arc<InMemory>, Arc<Log>)>::default();
    let [one, other] = [kind.process(&objects, &log).await, kind.process(&objects, &log).await];
    let low = |min: i64| json!({"rules": [{"name": "low", "range": {"column": "value", "min": min}}]}).to_string();
    let store = async |min| {
        one.change_set("set", |_| whole("set", low(min).as_bytes())).await.unwrap();
        one.look_around(false).await.unwrap();
        one.publish(WHOLE).await.unwrap();
    };
    let sees = async |rules: &Rules, time: i64, value| {
        let (id, rows) = (time.to_string(), kind.rows(&[row(time, "a", value)]));
        let options = AppendOptions { batch_id: Some(id.clone()), ..AppendOptions::default() };
        kind.table.append(&rows, options).await.unwrap();
        rules.watch(WHOLE, &rows, &[id.into()]).await.unwrap();
        rules.publish(WHOLE).await.unwrap();
    };
    store(50).await;
    other.reload().await.unwrap();
    sees(&other, 1, 10.0).await;
    assert_eq!(log.story().len(), 1);
    store(5).await;
    assert_eq!(log.story().len(), 2);
    let path = kind.folder("_timelake/ingest/iot.r/p/rule-sets/set/v2.json");
    let good = std::fs::read(&path).unwrap();
    std::fs::write(&path, "{").unwrap();
    other.reload().await.unwrap();
    for time in 2..4 {
        sees(&other, time, 10.0).await;
        sees(&one, 10 * time, 10.0).await;
    }
    assert_eq!(log.story().len(), 2, "{:?}", log.story());
    assert_ne!(other.left_out(), []);
    std::fs::write(&path, good).unwrap();
    other.reload().await.unwrap();
    assert_eq!(other.left_out(), []);
    sees(&other, 40, 1.0).await;
    assert_eq!(log.story().len(), 3, "{:?}", log.story());
}

/// The newest rows come from the last-value index. Without its files, a change goes by the rows of the table.
#[tokio::test]
async fn a_change_needs_no_index() {
    fn remove_index(folder: &std::path::Path) -> usize {
        let files = std::fs::read_dir(folder).unwrap().map(|file| file.unwrap().path());
        let remove = |path: std::path::PathBuf| {
            if path.is_dir() {
                return remove_index(&path);
            }
            let is_index = path.file_name().unwrap().to_string_lossy().contains("lvi-");
            if is_index {
                std::fs::remove_file(&path).unwrap();
            }
            usize::from(is_index)
        };
        files.map(remove).sum()
    }
    for appends in [false, true] {
        let mut one = Alone::new(HIGH).await;
        one.commit(&[row(1, "a", 90.0), row(1, "b", 97.0)]).await;
        assert_eq!(one.new_events().len(), 2);
        assert!(remove_index(&one.kind.folder("iot")) > 0);
        let low = json!({"rules": [{"name": "low", "range": {"column": "value", "min": 95}}]});
        one.kind.set(&low.to_string()).await;
        if appends {
            one.commit(&[row(2, "a", 91.0)]).await;
        } else {
            one.settle().await;
        }
        // The newest row of `a` is one that the commit brings.
        let reason = if appends { "rows" } else { "change" };
        assert_eq!(one.new_events(), [format!("low x/a raised {reason}")]);
        one.commit(&[row(3, "a", 96.0)]).await;
        assert_eq!(one.new_events(), ["low x/a cleared rows"], "{appends}");
    }
}

/// Somebody else gets to the state at every step of whoever stores the first one, also between the state and its events:
/// the clock of the same process, or another process with rows. The first state is stored once, and never over a newer one.
/// That is so without the lock, too, since the store creates each file once. The lock saves the clock's work: it adds no
/// request as long as the first one isn't done.
#[tokio::test]
async fn the_first_state_is_stored_once_and_replaces_none() {
    for is_other in [false, true] {
        let mut held_up = 0;
        for steps in 0.. {
            let kind = Kind::new(GATED).await;
            let (gate, seen, log) = <(Arc<Gate>, Arc<Mutex<Seen>>, Arc<Log>)>::default();
            let store = Arc::new(InMemory::new());
            let id = kind.table.metadata().uuid().to_string();
            let process = async |gate: &Arc<Gate>| {
                let (gate, faults) = (gate.clone(), Faults::new(0, 0.0));
                let objects = GatedStore {
                    table: id.clone(),
                    gate: gate.clone(),
                    faults: faults.clone(),
                    objects: store.clone(),
                    seen: seen.clone(),
                    doing: Arc::default(),
                };
                let log = GatedLog { gate, faults, log: log.clone(), seen: seen.clone() };
                let folder = Path::from("rules");
                let journal = Journal::new(Arc::new(objects), folder, id.clone(), Arc::new(log), Arc::default());
                Rules { journal, ..kind.process(&store, &Arc::default()).await }
            };
            let rules = process(&gate).await;
            let free = Arc::<Gate>::default();
            free.permits.store(1_000, Ordering::SeqCst);
            let other = process(&free).await;

            gate.permits.store(steps, Ordering::SeqCst);
            let mut work = std::pin::pin!(rules.prepare(WHOLE));
            tokio::select! {
                biased;
                _ = &mut work => break,
                () = gate.arrival() => {}
            }
            held_up += 1;
            if is_other {
                let rows = [row(1, "switch", 1.0), row(2, "a", 90.0)];
                other.watch(WHOLE, &kind.rows(&rows), &["one".into()]).await.unwrap();
                gate.permits.store(1_000, Ordering::SeqCst);
                work.await.unwrap();
                other.publish(WHOLE).await.unwrap();
            } else {
                // It doesn't get to the store before the first one is done, and then comes before the events are told.
                let waiting = gate.waiting.load(Ordering::SeqCst);
                let mut clock = std::pin::pin!(rules.look_at_clock(WHOLE, i64::MIN));
                assert!(tokio::time::timeout(Duration::from_millis(5), &mut clock).await.is_err());
                assert_eq!(gate.waiting.load(Ordering::SeqCst), waiting, "at step {steps}");
                gate.permits.store(1_000, Ordering::SeqCst);
                let (work, clock) = tokio::join!(work, clock);
                work.and(clock).unwrap();
            }
            let newest = rules.journal.read(WHOLE).await.unwrap();
            assert_eq!(newest.number(), seen.lock().unwrap().states.len() as u64, "at step {steps}");
            assert!(!newest.state.whole.made.is_empty());
            assert_eq!(newest.state.series.len(), if is_other { 2 } else { 0 }, "at step {steps}");
            assert_eq!(log.story(), if is_other { vec!["high x/a raised rows"] } else { vec![] }, "at step {steps}");
        }
        assert!(held_up > 2, "{held_up}");
    }
}
