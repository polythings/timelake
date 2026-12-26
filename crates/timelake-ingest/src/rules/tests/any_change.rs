//! Any rules, changed at any moment, while two processes look at rows, get some again, and end.

use serde_json::{Value, json};

use super::kinds::{Kind, Log, Row, rows};
use super::select::parsed;
use super::*;

const GATED: &str = "\
    {name: low, where: device <> 'switch', range: {column: value, min: 50, count: 2}, while: GATE}, \
    {name: group, per: [site], where: device <> 'switch', range: {column: value, min: 50}, while: GATE}, \
    {name: often, late_rows: count, where: device <> 'switch', too_often: {count: 2, within: 20s}, while: GATE}, \
    {name: due, late_rows: count, settle: 20s, where: device <> 'switch', while: GATE, \
     expected: {start: kind = 'cmd', expect: kind = 'ok', abort: kind = 'stop', within: 15s}}";
const GATE: &str = "{per: [site], where: device = 'switch', when: value > 50}";

/// With a condition on another series, too, it doesn't matter how rows are cut into commits, whether some are sent
/// again after the condition has changed, and which process looks.
async fn conditions_in_all_cuts(seeds: std::ops::Range<u64>) {
    let kind = Kind::new(&GATED.replace("GATE", GATE)).await;
    let devices = &[("x", "a"), ("x", "b"), ("x", "switch"), ("y", "a"), ("y", "switch")];
    let mut count = 0;
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let rows = rows(&mut rng, devices);
        let mut expected = None;
        for cut in 0..4 {
            let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
            let mut journal = kind.journal(&objects, &log);
            let mut done = 0;
            while done < rows.len() {
                let mut end = (done + if cut == 0 { 1 } else { rng.random_range(1..8) }).min(rows.len());
                // Nothing in a commit is as late as a wait takes.
                while rows[done..end].iter().any(|row| rows[end - 1].arrives - row.time > 15) {
                    end -= 1;
                }
                let now = rows[end - 1].arrives;
                if cut == 0 || rng.random_bool(0.3) {
                    kind.look(&journal, &[], now).await;
                }
                let is_again = cut > 0 && rng.random_bool(0.3);
                let from = if is_again { rng.random_range(0..=done) } else { done };
                kind.look(&journal, &rows[from..end], now).await;
                if cut > 0 && rng.random_bool(0.3) {
                    journal = kind.journal(&objects, &log);
                }
                done = end;
            }
            for hours in 1..6 {
                kind.look(&journal, &[], rows.last().unwrap().arrives + hours * 3_600).await;
            }
            journal.publish(WHOLE).await.unwrap();
            let events = log.keys();
            count += events.len();
            assert_eq!(expected.get_or_insert_with(|| events.clone()), &events, "{seed}, cut {cut}: {rows:#?}");
        }
    }
    assert!(count > 0);
}

#[tokio::test]
async fn conditions_on_other_series_give_the_same_events_in_all_cuts() {
    conditions_in_all_cuts(0..40).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn conditions_on_other_series_give_the_same_events_with_many_seeds() {
    conditions_in_all_cuts(1_000..3_000).await;
}

/// A rule set with rules of all kinds, settings, and series.
fn some_set(rng: &mut StdRng) -> Value {
    let limit = |rng: &mut StdRng| f64::from(rng.random_range(1..12) * 10) - 5.0;
    let after = |rng: &mut StdRng| ["1h", "100000d"][rng.random_range(0..2)];
    let gate = json!({"per": ["site"], "where": "device = 'switch'", "when": "value > 50"});
    let (max, min, count) = (limit(rng), limit(rng), rng.random_range(2..4));
    let span = format!("{}s", rng.random_range(10..60));
    let often = json!({"when": "value > 40", "count": count, "within": span});
    let all = [
        json!({"name": "low", "range": {"column": "value", "min": min}}),
        json!({"name": "gated", "range": {"column": "value", "min": min}, "while": gate}),
        json!({"name": "group", "per": ["site"], "range": {"column": "value", "max": max}}),
        json!({"name": "run", "range": {"column": "value", "max": max, "count": count}}),
        json!({"name": "long", "range": {"column": "value", "max": max, "for": span}}),
        json!({"name": "often", "settle": "0s", "late_rows": "count", "too_often": often, "while": gate}),
        json!({"name": "groups", "settle": "0s", "per": ["site"], "too_often": often}),
        json!({"name": "due", "settle": "0s", "expected": {"start": "kind = 'cmd'", "expect": "kind = 'ok'", "within": span}}),
        json!({"name": "rate", "rate_of_change": {"column": "value", "max": max, "per": "10s"}}),
        json!({"name": "flat", "flatline": {"column": "value", "for": span, "tolerance": min}}),
        json!({"name": "sql", "sql": {"when": format!("value > {max}"), "column": "value"}}),
        json!({"name": "silent", "missing_data": {"after": after(rng)}}),
        json!({"name": "silents", "per": ["site"], "missing_data": {"after": after(rng)}}),
    ];
    let mut rules: Vec<Value> = all.into_iter().filter(|_| rng.random_bool(0.6)).collect();
    for rule in &mut rules {
        rule["on_change"] = json!(if rng.random_bool(0.3) { "restart" } else { "continue" });
        rule["enabled"] = json!(rng.random_bool(0.9));
        if rule.get("missing_data").is_none() && rng.random_bool(0.2) {
            rule["where"] = json!("kind = 'cmd'");
        }
        if rng.random_bool(0.3) {
            rule["min_interval"] = json!(["1m", "20s"][rng.random_range(0..2)]);
        }
    }
    let names: Vec<String> = rules.iter().map(|rule| rule["name"].as_str().unwrap().into()).collect();
    let mut settings: Vec<Value> = vec![];
    for _ in 0..rng.random_range(0..6) {
        let rule = names.get(rng.random_range(0..=names.len())).map_or("high", String::as_str);
        let group = match (rule, rng.random_range(0..4)) {
            ("group" | "groups" | "silents", _) | (_, 0) => json!({"site": "x"}),
            (_, 1) => json!({"device": "a"}),
            (_, 2) => json!({"device": {"like": "a%"}}),
            _ => json!({"site": "x", "device": {"like": "%b"}}),
        };
        let limits = match rule {
            "high" | "group" | "run" | "long" | "rate" => json!({"max": limit(rng)}),
            "low" | "gated" => json!({"min": limit(rng)}),
            "often" | "groups" => json!({"count": rng.random_range(2..5)}),
            "due" => json!({"within": format!("{}s", rng.random_range(5..100))}),
            "flat" => json!({"for": format!("{}s", rng.random_range(5..100))}),
            "silent" | "silents" => json!({"after": after(rng)}),
            _ => json!({}),
        };
        let key = [Value::Null, json!("k")][rng.random_range(0..2)].clone();
        if !settings.iter().any(|other| other["rule"] == rule && other["key"] == key && other["for"][0] == group) {
            settings.push(
                json!({"rule": rule, "key": key, "for": [group], "limits": limits, "enabled": rng.random_bool(0.85)}),
            );
        }
    }
    let mut set = json!({"rules": rules, "settings": settings});
    if rng.random_bool(0.25) {
        let one = if rng.random_bool(0.5) { json!({"device": "a"}) } else { json!({"site": "y"}) };
        set["retired"] = json!([one]);
    }
    if rng.random_bool(0.4) {
        set["series"] = json!([{"site": "x", "device": "never"}, {"site": "z", "device": "b"}]);
    }
    set
}

/// What is open by the state.
async fn open_by_the_state(rules: &Rules) -> BTreeSet<String> {
    let mut open = BTreeSet::new();
    for part in [WHOLE, MISSING] {
        let known = rules.journal.read(part).await.unwrap();
        for (name, series) in known.state.series.iter().chain(&known.state.groups) {
            let name = parsed(name);
            let text = |column: &str| name.get(column).and_then(Value::as_str).unwrap_or("*");
            for (Which { rule, key, .. }, memory) in &series.rules {
                if memory.joined.as_ref().map_or(memory.raised, |joined| joined.open.is_some()) {
                    let key = key.as_ref().map_or(String::new(), |key| format!(":{key}"));
                    open.insert(format!("{rule}{key} {}/{}", text("site"), text("device")));
                }
            }
        }
        rules.journal.keep(part, known);
    }
    open
}

/// What is open by the events, each of which is raised and cleared in turn.
fn open_by_the_events(log: &Log, seed: u64) -> BTreeSet<String> {
    let mut open = BTreeSet::new();
    for event in log.story() {
        let (what, state) = event.rsplit_once(' ').unwrap().0.rsplit_once(' ').unwrap();
        let is_new = if state == "raised" { open.insert(what.to_string()) } else { open.remove(what) };
        assert!(is_new, "{seed}: {event} twice in {:#?}", log.story());
    }
    open
}

/// No event replaces another one, each incident is raised and cleared in turn, the state and the events say the same of
/// what is open, and nothing stays open that nobody looks at.
async fn any_change(seeds: std::ops::Range<u64>) {
    let mut count = [0; 3];
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let kind = Kind::new("{name: high, range: {column: value, max: 80}}").await;
        let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
        let mut processes = [kind.process(&objects, &log).await, kind.process(&objects, &log).await];
        let mut commits: Vec<(Arc<str>, [RecordBatch; 1])> = vec![];
        for step in 1..=22 {
            let at = rng.random_range(0..2);
            let (rules, other) = (&processes[at], &processes[1 - at]);
            match rng.random_range(0..12) {
                0..5 => {
                    let rows: Vec<Row> = (0..rng.random_range(1..5))
                        .map(|i| Row {
                            time: step * 10 + i,
                            arrives: 0,
                            site: ["x", "x", "y"][rng.random_range(0..3)],
                            device: ["a", "ab", "b", "switch"][rng.random_range(0..4)],
                            kind: ["cmd", "ok", "other"][rng.random_range(0..3)],
                            value: f64::from(rng.random_range(0..12) * 10),
                        })
                        .collect();
                    let (id, rows) = (step.to_string(), kind.rows(&rows));
                    let options = AppendOptions { batch_id: Some(id.clone()), ..AppendOptions::default() };
                    kind.table.append(&rows, options).await.unwrap();
                    commits.push((id.into(), rows));
                    let (id, rows) = commits.last().unwrap();
                    let ids = std::slice::from_ref(id);
                    if rng.random_bool(0.3) {
                        // One has the rows, and the other one looks at the clock meanwhile.
                        let (watched, looked) = tokio::join!(rules.watch(WHOLE, rows, ids), other.look_around(false));
                        watched.unwrap();
                        looked.unwrap();
                    } else {
                        rules.watch(WHOLE, rows, ids).await.unwrap();
                    }
                    if rng.random_bool(0.3) {
                        let (id, rows) = &commits[rng.random_range(0..commits.len())];
                        other.watch(WHOLE, rows, std::slice::from_ref(id)).await.unwrap();
                        count[0] += 1;
                    }
                    if rng.random_bool(0.7) {
                        rules.publish(WHOLE).await.unwrap();
                    }
                }
                5..9 => {
                    let set = if rng.random_bool(0.2) { json!({}) } else { some_set(&mut rng) }.to_string();
                    let known = rules.journal.read(WHOLE).await.unwrap();
                    let mut memories = known.state.series.values().flat_map(|series| series.rules.values());
                    count[1] += usize::from(memories.any(|m| m.joined.as_ref().is_some_and(|j| j.held.is_some())));
                    rules.journal.keep(WHOLE, known);
                    rules.change_set("set", |_| whole("set", set.as_bytes())).await.unwrap();
                    assert_eq!(rules.left_out(), [], "{set}");
                }
                9 => rules.look_around(false).await.unwrap(),
                10 => _ = rules.sweep(i64::MIN).await.unwrap(),
                _ => {
                    processes[at] = kind.process(&objects, &log).await;
                }
            }
        }
        for rules in processes.iter().chain(&processes) {
            rules.reload().await.unwrap();
            rules.look_around(false).await.unwrap();
            rules.sweep(i64::MIN).await.unwrap();
            rules.publish(WHOLE).await.unwrap();
            rules.publish(MISSING).await.unwrap();
        }
        assert_eq!(open_by_the_events(&log, seed), open_by_the_state(&processes[0]).await, "{seed}");
        let all = json!({"retired": [{"site": {"like": "%"}}]}).to_string();
        processes[1].change_set("set", |_| whole("set", all.as_bytes())).await.unwrap();
        for rules in &processes {
            rules.look_around(false).await.unwrap();
            rules.sweep(i64::MIN).await.unwrap();
        }
        assert_eq!(open_by_the_events(&log, seed), BTreeSet::new(), "{seed}");
        count[2] += log.story().len();
    }
    // Commits that were sent again, changes while an event was held, and events.
    assert!(count.iter().all(|count| *count > 0), "{count:?}");
}

#[tokio::test]
async fn whatever_the_rules_become_each_incident_is_raised_and_cleared_once() {
    Box::pin(any_change(0..25)).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn whatever_the_rules_become_with_many_seeds() {
    Box::pin(any_change(1_000..1_800)).await;
}
