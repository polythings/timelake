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
