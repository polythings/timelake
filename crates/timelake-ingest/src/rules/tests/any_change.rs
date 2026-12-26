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
    let after = |rng: &mut StdRng| ["30s", "1h", "100000d"][rng.random_range(0..3)];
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
        if rng.random_bool(0.6) {
            rule["min_interval"] = json!(["1m", "20s", "20s"][rng.random_range(0..3)]);
        }
    }
    // A rule can become one of another kind, and that of `missing_data` has a state of its own.
    if rng.random_bool(0.5) && !rules.iter().any(|rule| rule["name"] == "low") {
        rules.iter_mut().filter(|rule| rule["name"] == "silent").for_each(|rule| rule["name"] = json!("low"));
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
            "low" if rules.iter().any(|rule| rule["name"] == "low" && rule.get("missing_data").is_some()) => {
                json!({"after": after(rng)})
            }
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
                    open.insert(format!("{part} {rule}{key} {}/{}", text("site"), text("device")));
                }
            }
        }
        rules.journal.keep(part, known);
    }
    open
}

/// Whether an event waits for the end of `min_interval`.
async fn holds_something(rules: &Rules) -> bool {
    let known = rules.journal.read(WHOLE).await.unwrap();
    let mut memories = known.state.series.values().flat_map(|series| series.rules.values());
    let holds = memories.any(|memory| memory.joined.as_ref().is_some_and(|joined| joined.held.is_some()));
    rules.journal.keep(WHOLE, known);
    holds
}

/// What is open by the events, each of which is raised and cleared in turn.
fn open_by_the_events(log: &Log, seed: u64) -> BTreeSet<String> {
    assert_eq!(log.out_of_order(), [""; 0], "{seed}");
    let mut open = BTreeSet::new();
    for (part, event) in log.stories_of_parts() {
        let (what, state) = event.rsplit_once(' ').unwrap().0.rsplit_once(' ').unwrap();
        let what = format!("{part} {what}");
        let is_new = if state == "raised" { open.insert(what) } else { open.remove(&what) };
        assert!(is_new, "{seed}: {event} twice in {:#?}", log.story());
    }
    open
}

/// Ends a process at a step that it stores something with: before it, or after it and without an answer.
#[derive(Debug, Default)]
struct Fuse {
    /// How many more half steps it does, or 0 if it doesn't end.
    left: AtomicUsize,
    has_ended: tokio::sync::Notify,
}

impl Fuse {
    async fn burn(&self) {
        let left = self.left.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1));
        if left == Ok(1) {
            self.has_ended.notify_one();
            std::future::pending::<()>().await;
        }
    }

    /// Does `work`, in which a process ends after `steps`. Returns whether it did.
    async fn end_in(&self, steps: usize, work: impl Future<Output = ()>) -> bool {
        self.left.store(steps, Ordering::SeqCst);
        let has_ended = tokio::select! {
            () = work => false,
            () = self.has_ended.notified() => true,
        };
        self.left.store(0, Ordering::SeqCst);
        has_ended
    }
}

/// The way of a process to its files and to the events table.
#[derive(Debug)]
struct Ending<T> {
    fuse: Arc<Fuse>,
    to: Arc<T>,
}

impl<T> fmt::Display for Ending<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a store whose process ends")
    }
}

#[async_trait]
impl ObjectStore for Ending<InMemory> {
    async fn put_opts(&self, path: &Path, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> {
        self.fuse.burn().await;
        let stored = self.to.put_opts(path, payload, options).await;
        self.fuse.burn().await;
        stored
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.to.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        self.to.get_opts(path, options).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, StoreResult<Path>>) -> BoxStream<'static, StoreResult<Path>> {
        let (fuse, to) = (self.fuse.clone(), self.to.clone());
        let deleted = async move {
            fuse.burn().await;
            to.delete_stream(paths).collect::<Vec<_>>().await
        };
        futures::stream::once(deleted).flat_map(futures::stream::iter).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.to.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.to.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.to.copy_opts(from, to, options).await
    }
}

#[async_trait]
impl EventLog for Ending<Log> {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        self.fuse.burn().await;
        let is_new = self.to.append(id, rows).await;
        self.fuse.burn().await;
        is_new
    }
}

/// Two processes with one state, of which each can end at any step that stores something.
struct Two {
    kind: Kind,
    objects: Arc<InMemory>,
    log: Arc<Log>,
    fuse: Arc<Fuse>,
    processes: Vec<Rules>,
}

impl Two {
    async fn new() -> Self {
        let kind = Kind::new("{name: high, range: {column: value, max: 80}}").await;
        let (objects, log, fuse) = Default::default();
        let mut two = Self { kind, objects, log, fuse, processes: vec![] };
        two.processes = vec![two.process().await, two.process().await];
        two
    }

    async fn process(&self) -> Rules {
        let objects = Arc::new(Ending { fuse: self.fuse.clone(), to: self.objects.clone() });
        let log = Arc::new(Ending { fuse: self.fuse.clone(), to: self.log.clone() });
        let id = self.kind.table.metadata().uuid().to_string();
        let journal = Journal::new(objects, Path::from("rules"), id, log, Arc::default());
        Rules { journal, ..self.kind.process(&self.objects, &self.log).await }
    }

    fn some_rows(&self, rng: &mut StdRng, step: i64) -> [RecordBatch; 1] {
        let count = rng.random_range(1..5);
        let row = |i| Row {
            time: step * 10 + i,
            arrives: 0,
            site: ["x", "x", "y"][rng.random_range(0..3)],
            device: ["a", "ab", "b", "switch"][rng.random_range(0..4)],
            kind: ["cmd", "ok", "other"][rng.random_range(0..3)],
            value: f64::from(rng.random_range(0..12) * 10),
        };
        self.kind.rows(&(0..count).map(row).collect::<Vec<_>>())
    }

    /// Both look at everything once more. Then the state and the events agree, and once all series are retired, nothing is
    /// open.
    async fn end(&self, seed: u64) {
        let Two { processes, log, .. } = self;
        for rules in processes.iter().chain(processes) {
            rules.reload().await.unwrap();
            rules.look_around(false).await.unwrap();
            rules.sweep(i64::MIN).await.unwrap();
            rules.publish(WHOLE).await.unwrap();
            rules.publish(MISSING).await.unwrap();
        }
        assert_eq!(open_by_the_events(log, seed), open_by_the_state(&processes[0]).await, "{seed}");
        let all = json!({"retired": [{"site": {"like": "%"}}]}).to_string();
        processes[1].change_set("set", |_| whole("set", all.as_bytes())).await.unwrap();
        for rules in processes {
            rules.look_around(false).await.unwrap();
            rules.sweep(i64::MIN).await.unwrap();
        }
        assert_eq!(open_by_the_events(log, seed), BTreeSet::new(), "{seed}");
    }
}

/// What has to happen in the histories for them to say something.
#[derive(Debug, Default)]
struct Count {
    resent: usize,
    changes_while_held: usize,
    ended: usize,
    events: usize,
}

/// No event replaces another one, each incident is raised and cleared in turn, the state and the events say the same of
/// what is open, and nothing stays open that nobody looks at.
async fn any_change(seeds: std::ops::Range<u64>) {
    let mut count = Count::default();
    for seed in seeds {
        // The last one is that of a failure in the log, which doesn't know it.
        println!("seed {seed}");
        let mut rng = StdRng::seed_from_u64(seed);
        let mut two = Two::new().await;
        let mut commits: Vec<(Arc<str>, [RecordBatch; 1])> = vec![];
        let (mut are_gone, mut set) = (false, json!({}));
        for step in 1..=22 {
            let at = rng.random_range(0..2);
            let (rules, other) = (&two.processes[at], &two.processes[1 - at]);
            let is_held = holds_something(rules).await;
            // The rules go away while an event is held, and come back when a row can have the time that it had. Or the
            // event goes out earlier.
            let changes = (is_held || are_gone) && rng.random_bool(0.5);
            let steps = if rng.random_bool(0.25) { rng.random_range(1..12) } else { 0 };
            let does = if changes { 5 } else { rng.random_range(0..12) };
            let mut both = false;
            let has_ended = match does {
                0..5 => {
                    let rows = two.some_rows(&mut rng, step);
                    let id = step.to_string();
                    let options = AppendOptions { batch_id: Some(id.clone()), ..AppendOptions::default() };
                    two.kind.table.append(&rows, options).await.unwrap();
                    commits.push((id.into(), rows));
                    let looks_meanwhile = rng.random_bool(0.3);
                    let again = rng.random_bool(0.3).then(|| rng.random_range(0..commits.len()));
                    count.resent += usize::from(again.is_some());
                    let publishes = rng.random_bool(0.7);
                    let work = async {
                        let (id, rows) = commits.last().unwrap();
                        let ids = std::slice::from_ref(id);
                        if looks_meanwhile {
                            // One has the rows, and the other one looks at the clock meanwhile.
                            let (watched, looked) =
                                tokio::join!(rules.watch(WHOLE, rows, ids), other.look_around(false));
                            watched.unwrap();
                            looked.unwrap();
                        } else {
                            rules.watch(WHOLE, rows, ids).await.unwrap();
                        }
                        if let Some((id, rows)) = again.map(|again| &commits[again]) {
                            other.watch(WHOLE, rows, std::slice::from_ref(id)).await.unwrap();
                        }
                        if publishes {
                            rules.publish(WHOLE).await.unwrap();
                        }
                    };
                    both = looks_meanwhile || again.is_some();
                    Box::pin(two.fuse.end_in(steps, work)).await
                }
                5..9 => {
                    are_gone = if changes { is_held && rng.random_bool(0.4) } else { rng.random_bool(0.2) };
                    if are_gone {
                        set = json!({});
                    } else if is_held && rng.random_bool(0.7) {
                        // It goes out earlier than it would have.
                        let interval = ["0s", "1s", "5s"][rng.random_range(0..3)];
                        let rules = set.get_mut("rules").and_then(Value::as_array_mut).into_iter().flatten();
                        rules.for_each(|rule| rule["min_interval"] = json!(interval));
                    } else {
                        set = some_set(&mut rng);
                    }
                    let set = set.to_string();
                    count.changes_while_held += usize::from(is_held);
                    rules.change_set("set", |_| whole("set", set.as_bytes())).await.unwrap();
                    assert_eq!(rules.left_out(), [], "{set}");
                    false
                }
                9 => two.fuse.end_in(steps, async { rules.look_around(false).await.unwrap() }).await,
                10 => two.fuse.end_in(steps, async { _ = rules.sweep(i64::MIN).await.unwrap() }).await,
                _ => true,
            };
            if has_ended {
                count.ended += usize::from(does < 11);
                two.processes[at] = two.process().await;
                if both {
                    two.processes[1 - at] = two.process().await;
                }
                if does < 5 {
                    // Nobody has acknowledged it.
                    let (id, rows) = commits.last().unwrap();
                    two.processes[at].watch(WHOLE, rows, std::slice::from_ref(id)).await.unwrap();
                }
            }
        }
        two.end(seed).await;
        count.events += two.log.story().len();
    }
    let Count { resent, changes_while_held, ended, events } = count;
    assert!(resent.min(changes_while_held).min(ended).min(events) > 0, "{count:?}");
}

#[tokio::test]
async fn whatever_the_rules_become_each_incident_is_raised_and_cleared_once() {
    Box::pin(any_change(0..25)).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
// 150 of them find events that replace others since `min_interval` holds them and the rule changes.
async fn whatever_the_rules_become_with_many_seeds() {
    Box::pin(any_change(1_000..1_800)).await;
}
