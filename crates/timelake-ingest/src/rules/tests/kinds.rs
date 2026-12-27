//! Each kind of rule that counts rows, waits for them, or is about groups: the same rows give the same events,
//! however they are cut into batches, sent again, and looked at by processes that end. And two processes at
//! once do what one would have done alone.

use std::ops::Range;
use std::sync::atomic::AtomicI64;

use timelake::arrow::array::Array;

use super::*;

/// A row, in seconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Row {
    pub time: i64,
    /// When it comes to the pipeline.
    pub arrives: i64,
    pub site: &'static str,
    pub device: &'static str,
    /// `cmd`, `ok`, `stop`, or something that no rule is about.
    pub kind: &'static str,
    pub value: f64,
}

/// The clock waits so long for rows that are on their way. Each is looked at within it.
const SETTLE: i64 = 20;

pub(super) struct Kind {
    dir: TempDir,
    pub lake: Lake,
    pub config: Config,
    pub table: Table,
    pub rules: Rules,
}

impl Kind {
    pub(super) async fn new(rule: &str) -> Self {
        Self::with_limits(rule, "{}").await
    }

    pub(super) async fn with_limits(rule: &str, limits: &str) -> Self {
        let dir = TempDir::new().unwrap();
        let warehouse = dir.path().display().to_string();
        let lake = Lake::open(&warehouse, HashMap::new()).unwrap();
        let schema = "time:timestamptz, site:string, device:string, kind:string, value:double";
        let options = TableOptions {
            time_column: Some("time".into()),
            series_key: vec!["site".into(), "device".into()],
            ..TableOptions::default()
        };
        let table = lake.create_table("iot.r", &timelake::parse_schema(schema).unwrap(), options).await.unwrap();
        let yaml = format!(
            "name: p\nwarehouse: {warehouse}\noutputs: {{table: {{name: iot.r}}}}\nlimits: {limits}\nrules: [{rule}]"
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let rules = Rules::new(&lake, &config, &Arc::default(), &table, Opening::First).await.unwrap().unwrap();
        Self { dir, lake, config, table, rules }
    }

    /// A folder of the lake.
    pub(super) fn folder(&self, name: &str) -> std::path::PathBuf {
        self.dir.path().join(name)
    }

    /// Another process with the same rules, whose state and events are in `objects` and `log`.
    pub(super) async fn process(&self, objects: &Arc<InMemory>, log: &Arc<Log>) -> Rules {
        let rules = Rules::new(&self.lake, &self.config, &Arc::default(), &self.table, Opening::First).await;
        Rules { journal: self.journal(objects, log), ..rules.unwrap().unwrap() }
    }

    /// Stores the rule set `set`, and goes by it.
    pub(super) async fn set(&self, set: &str) {
        self.rules.change_set("set", |_| whole("set", set.as_bytes())).await.unwrap();
        assert_eq!(self.rules.left_out(), []);
    }

    pub(super) fn rows(&self, rows: &[Row]) -> [RecordBatch; 1] {
        let text =
            |of: fn(&Row) -> &'static str| -> ArrayRef { Arc::new(StringArray::from_iter_values(rows.iter().map(of))) };
        let time = |of: fn(&Row) -> i64| -> ArrayRef {
            let times = TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| START + of(row) * SECOND));
            Arc::new(times.with_timezone("UTC"))
        };
        let columns: [(_, ArrayRef); 6] = [
            // Another one each time, as a batch that is sent again has.
            ("_ingest_ts", time(|_| rand::random_range(0..1_000_000))),
            ("time", time(|row| row.time)),
            ("site", text(|row| row.site)),
            ("device", text(|row| row.device)),
            ("kind", text(|row| row.kind)),
            ("value", Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.value)))),
        ];
        [timelake::align_batch(&RecordBatch::try_from_iter(columns).unwrap(), &self.table.schema()).unwrap()]
    }

    pub(super) fn journal(&self, objects: &Arc<InMemory>, log: &Arc<Log>) -> Journal {
        let id = self.table.metadata().uuid().to_string();
        Journal::new(objects.clone(), Path::from("rules"), id, log.clone(), Arc::default())
    }

    /// Where a pipeline keeps the states.
    pub(super) fn journal_in_lake(&self, log: &Arc<Log>) -> Journal {
        Journal::of(&self.table, "p", log.clone(), Arc::default()).unwrap()
    }

    pub(super) async fn look(&self, journal: &Journal, rows: &[Row], second: i64) -> usize {
        let looked = self.rules.look(journal, WHOLE, &self.batch(rows), &["b".into()], START + second * SECOND).await;
        match looked.unwrap() {
            Looked::Stored { events } => events,
            Looked::Refused => panic!("nobody else is there"),
        }
    }

    /// Appends `rows` under `id`, and lets the rules look at them.
    pub(super) async fn commit(&self, id: &str, rows: &[Row]) {
        let options = AppendOptions { batch_id: Some(id.into()), ..AppendOptions::default() };
        let rows = self.rows(rows);
        if self.rules.is_unprepared(WHOLE) {
            self.rules.prepare(WHOLE).await.unwrap();
        }
        self.table.append(&rows, options).await.unwrap();
        self.rules.watch(WHOLE, &rows, &[id.into()]).await.unwrap();
        self.rules.publish(WHOLE).await.unwrap();
    }

    /// Nothing, if there are no `rows`.
    pub(super) fn batch(&self, rows: &[Row]) -> Vec<RecordBatch> {
        if rows.is_empty() { vec![] } else { self.rows(rows).into() }
    }
}

/// An events table that keeps each event as a line, and its number. An event that is written in two batches is a
/// mistake, and so is another one with the same key and time.
#[derive(Debug, Default)]
pub(super) struct Log {
    batches: Mutex<HashSet<String>>,
    events: Mutex<Vec<(i64, String)>>,
    keys: Mutex<HashSet<(String, String)>>,
    ids: Mutex<HashSet<String>>,
    /// The number, the part, what it is, and its time.
    stories: Mutex<Vec<(i64, String, String, f64)>>,
    versions: Mutex<Vec<String>>,
}

impl Log {
    /// In the order of their numbers, `time state group since-until rows xperiods reason`.
    pub(super) fn lines(&self) -> Vec<String> {
        let mut events = self.events.lock().unwrap().clone();
        events.sort();
        assert!(events.windows(2).all(|pair| pair[0].0 < pair[1].0), "two events with one number");
        events.into_iter().map(|(_, line)| line).collect()
    }

    /// The rule, group, and state of each event, in the order of their numbers, with the reason at the end.
    pub(super) fn story(&self) -> Vec<String> {
        self.stories_of_parts().into_iter().map(|(_, line)| line).collect()
    }

    /// The same, each with the part in front.
    pub(super) fn stories_of_parts(&self) -> Vec<(String, String)> {
        let mut events = self.stories.lock().unwrap().clone();
        events.sort_by_key(|(number, ..)| *number);
        events.into_iter().map(|(_, part, line, _)| (part, line)).collect()
    }

    /// The events that aren't later than the one before them of the same rule and group, with both times.
    pub(super) fn out_of_order(&self) -> Vec<String> {
        let mut events = self.stories.lock().unwrap().clone();
        events.sort_by_key(|(number, ..)| *number);
        let mut newest = std::collections::HashMap::new();
        let earlier = |(_, part, line, time): (i64, String, String, f64)| {
            let rule_and_group = line.splitn(3, ' ').take(2).collect::<Vec<_>>().join(" ");
            let before = newest.insert((part, rule_and_group), time)?;
            (before >= time).then(|| format!("{line}: {time} after {before}"))
        };
        events.into_iter().filter_map(earlier).collect()
    }

    /// The rule, group, and state of each event, and the version of the rule.
    pub(super) fn versions(&self) -> Vec<String> {
        self.versions.lock().unwrap().clone()
    }

    /// Forgets the events of before.
    pub(super) fn clear(&self) {
        self.stories.lock().unwrap().clear();
    }

    /// The rule, group, and state of each event, in alphabetical order.
    pub(super) fn keys(&self) -> Vec<String> {
        let keys = self.keys.lock().unwrap();
        let mut keys: Vec<_> = keys.iter().map(|(_, key)| key.rsplit_once(' ').unwrap().0.to_string()).collect();
        keys.sort();
        keys
    }

    /// Sorted by time, so that it doesn't matter in which commit an event was found.
    fn by_time(&self) -> Vec<String> {
        let mut lines = self.lines();
        let time = |line: &str| line.split(' ').next().unwrap().parse::<f64>().unwrap();
        lines.sort_by(|a, b| time(a).total_cmp(&time(b)).then(a.cmp(b)));
        lines
    }
}

/// A time in seconds, with what comes after the point if there is something.
fn seconds(micros: i64) -> String {
    let (seconds, rest) = ((micros - START).div_euclid(SECOND), (micros - START).rem_euclid(SECOND));
    if rest == 0 { seconds.to_string() } else { format!("{seconds}.{rest:06}") }
}

fn lines(rows: &RecordBatch) -> impl Iterator<Item = (i64, String, String)> {
    let time = |name: &str, row| seconds(rows[name].as_primitive::<TimestampMicrosecondType>().value(row));
    let number = |name: &str, row| {
        let numbers = rows[name].as_primitive::<timelake::arrow::datatypes::Int64Type>();
        numbers.is_valid(row).then(|| numbers.value(row))
    };
    (0..rows.num_rows()).map(move |row| {
        let text = |name| if rows[name].is_valid(row) { column(rows, name).value(row) } else { "*" };
        let group = format!("{}/{}", text("site"), text("device"));
        let counted = number("rows", row).map_or("-".into(), |rows| rows.to_string());
        let line = format!(
            "{} {} {group} {}-{} {counted} x{} {}",
            time("time", row),
            text("state"),
            time("since", row),
            time("until", row),
            number("periods", row).unwrap(),
            text("reason"),
        );
        let setting = if rows["setting"].is_valid(row) { format!(":{}", text("setting")) } else { String::new() };
        let key = format!("{}{setting} {group} {} {}", text("rule"), text("state"), time("time", row));
        (number("seq", row).unwrap(), line, key)
    })
}

#[async_trait]
impl EventLog for Log {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        if !self.batches.lock().unwrap().insert(id.into()) {
            return Ok(false);
        }
        for rows in rows {
            let version =
                |row| if rows["rule_version"].is_valid(row) { column(rows, "rule_version").value(row) } else { "-" };
            let events = lines(rows)
                .enumerate()
                .map(|(row, (.., key))| format!("{} {}", key.rsplit_once(' ').unwrap().0, version(row)));
            self.versions.lock().unwrap().extend(events);
        }
        let parts = rows.iter().flat_map(|rows| {
            (0..rows.num_rows()).map(|row| ["part", "id"].map(|name| column(rows, name).value(row).to_string()))
        });
        for ((number, line, key), [part, id]) in rows.iter().flat_map(lines).zip(parts) {
            let ((event, time), (_, reason)) = (key.rsplit_once(' ').unwrap(), line.rsplit_once(' ').unwrap());
            let story = (number, part.clone(), format!("{event} {reason}"), time.parse().unwrap());
            self.stories.lock().unwrap().push(story);
            assert!(self.keys.lock().unwrap().insert((part, key)), "one event replaces another: {line}");
            assert!(self.ids.lock().unwrap().insert(id), "two events with one id: {line}");
            self.events.lock().unwrap().push((number, line));
        }
        Ok(true)
    }
}

/// Rows of `devices`, each a few seconds after the one before it. They arrive up to 8 seconds late, in the order of
/// their times.
pub(super) fn rows(rng: &mut StdRng, devices: &[(&'static str, &'static str)]) -> Vec<Row> {
    let (mut time, mut arrives) = (0, 0);
    let count = rng.random_range(10..60);
    let row = |_| {
        time += if rng.random_bool(0.1) { rng.random_range(20..200) } else { rng.random_range(1..9) };
        arrives = arrives.max(time + rng.random_range(0..9));
        let (site, device) = devices[rng.random_range(0..devices.len())];
        let kind = ["cmd", "cmd", "ok", "ok", "stop", "other"][rng.random_range(0..6)];
        Row { time, arrives, site, device, kind, value: if rng.random_bool(0.6) { 90.0 } else { 20.0 } }
    };
    (0..count).map(row).collect()
}

/// Some rows come after later ones, but none more than 8 seconds after its time.
fn out_of_order(rng: &mut StdRng, devices: &[(&'static str, &'static str)]) -> Vec<Row> {
    let mut rows = rows(rng, devices);
    for row in &mut rows {
        row.arrives = row.time + rng.random_range(0..9);
    }
    rows.sort_by_key(|row| row.arrives);
    rows
}

/// One process looks at each row as it arrives, and at the clock before and after that. So nothing depends on cuts.
async fn undisturbed(kind: &Kind, rows: &[Row]) -> Vec<String> {
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    for row in rows {
        kind.look(&journal, &[], row.arrives).await;
        kind.look(&journal, std::slice::from_ref(row), row.arrives).await;
    }
    // Until all waits are over: each can begin another one.
    for hours in 1..20 {
        kind.look(&journal, &[], rows.last().unwrap().arrives + hours * 3_600).await;
    }
    journal.publish(WHOLE).await.unwrap();
    log.by_time()
}

/// Whether no rule has to look at a commit again.
async fn has_caught_up(journal: &Journal) -> bool {
    let known = journal.read(WHOLE).await.unwrap();
    let left = known.state.whole.count_skipped();
    journal.keep(WHOLE, known);
    left == 0
}

/// Lets all rules fail the next `times` times that they look at rows.
fn fail(kind: &Kind, times: u32) {
    kind.rules.in_force().readings.iter().for_each(|rule| rule.failures.store(times, Ordering::SeqCst));
}

/// Cuts `rows` into batches at random. Each is looked at soon after its last row arrived, some more than once and with
/// other cuts, processes end after they stored what they found, and now and then the rules fail for some looks.
async fn disturbed(kind: &Kind, rows: &[Row], rng: &mut StdRng) -> Vec<String> {
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let mut journal = kind.journal(&objects, &log);
    let (mut done, mut now) = (0, 0);
    while done < rows.len() {
        let mut end = (done + rng.random_range(1..8)).min(rows.len());
        // None may wait for longer than the clock does.
        while rows[done..end].iter().any(|row| rows[end - 1].arrives - row.time > SETTLE - 4) {
            end -= 1;
        }
        let from = if rng.random_bool(0.3) { rng.random_range(0..=done) } else { done };
        if rng.random_bool(0.1) && has_caught_up(&journal).await {
            // The first three belong to one look, and the others hold up the rule for that many more.
            fail(kind, rng.random_range(3..8));
        }
        now = now.max(rows[end - 1].arrives + rng.random_range(0..3));
        // Another row may already have arrived that waits for its commit.
        for _ in 0..rng.random_range(0..3) {
            kind.look(&journal, &[], now).await;
        }
        let events = kind.look(&journal, &rows[from..end], now).await;
        if rng.random_bool(0.2) {
            journal = kind.journal(&objects, &log);
        } else if events > 0 {
            journal.publish(WHOLE).await.unwrap();
        }
        done = end;
    }
    fail(kind, 0);
    for hours in 1..20 {
        kind.look(&journal, &[], now + hours * 3_600).await;
    }
    journal.publish(WHOLE).await.unwrap();
    log.by_time()
}

/// Looks at `rows` with a rule that goes on without some of the commits, until it looks at them in the end. Each event
/// `raised` has to be at a time at which there is an incident if nothing fails. Returns how many there were.
pub(super) async fn is_within(kind: &Kind, rows: &[Row], rng: &mut StdRng, about: &str) -> usize {
    let truth = undisturbed(kind, rows).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    let (mut done, mut now) = (0, 0);
    while done < rows.len() {
        let end = (done + rng.random_range(1..5)).min(rows.len());
        now = now.max(rows[end - 1].arrives);
        let fails = rng.random_bool(0.2);
        fail(kind, if fails { u32::MAX } else { 0 });
        kind.look(&journal, &rows[done..end], now).await;
        for _ in 0..if fails { rng.random_range(0..7) } else { 0 } {
            kind.look(&journal, &[], now).await;
        }
        done = end;
    }
    fail(kind, 0);
    let mut look = Look { rows: &[], batches: &[], now: 0, from: i64::MIN, retry: None };
    for hours in 1..20 {
        look.now = START + (now + hours * 3_600) * SECOND;
        look.retry = (hours == 3).then_some(Otherwise::Keep);
        kind.rules.look_from(&journal, WHOLE, look).await.unwrap();
    }
    journal.publish(WHOLE).await.unwrap();
    let known = journal.read(WHOLE).await.unwrap();
    assert_eq!(known.state.whole.count_skipped(), 0, "{about}");

    let read = |line: &str| {
        let parts: Vec<&str> = line.split(' ').collect();
        (parts[0].parse::<f64>().unwrap(), parts[1] == "raised", parts[2].to_string())
    };
    let truth: Vec<_> = truth.iter().map(|line| read(line)).collect();
    let events = log.by_time();
    let raised = events.iter().map(|line| read(line)).filter(|(_, raised, _)| *raised);
    let mut count = 0;
    for (time, _, group) in raised {
        let of_group = || truth.iter().filter(|(_, _, other)| *other == group);
        let is_open = of_group().any(|(from, raised, _)| {
            let end =
                of_group().find(|(time, raised, _)| !raised && time >= from).map_or(f64::INFINITY, |(end, ..)| *end);
            *raised && *from <= time && time <= end
        });
        assert!(is_open, "{about}: {time} {group}\n{events:#?}\n{truth:#?}\n{rows:#?}");
        count += 1;
    }
    count
}

/// The events that the rows give.
type Model = fn(&[Row]) -> Vec<String>;

const NO_MODEL: Option<Model> = None;
const A: &[(&str, &str)] = &[("x", "a")];
const PUMPS: &[(&str, &str)] = &[("x", "a"), ("x", "b"), ("x", "c"), ("y", "a")];

/// The events of `rule` for random rows of `devices` are those of `model`, whatever happens to their batches. Returns how
/// many there were for each hundred seeds.
async fn is_like<Make, Expected>(
    seeds: Range<u64>,
    rule: &str,
    devices: &[(&'static str, &'static str)],
    make: Make,
    model: Option<Expected>,
) -> usize
where
    Make: Fn(&mut StdRng, &[(&'static str, &'static str)]) -> Vec<Row>,
    Expected: Fn(&[Row]) -> Vec<String>,
{
    let kind = Kind::new(rule).await;
    let mut events = 0;
    let count = seeds.end - seeds.start;
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let rows = make(&mut rng, devices);
        let expected = undisturbed(&kind, &rows).await;
        if let Some(model) = &model {
            assert_eq!(expected, model(&rows), "{seed}: {rows:#?}");
        }
        for _ in 0..3 {
            assert_eq!(disturbed(&kind, &rows, &mut rng).await, expected, "{seed}: {rows:#?}");
        }
        events += expected.len();
    }
    events * 100 / usize::try_from(count).unwrap()
}

/// At least two rows within ten seconds: each pair of them holds from its second row until ten seconds after its first.
fn too_often(rows: &[Row]) -> Vec<String> {
    let times: Vec<i64> = rows.iter().filter(|row| row.kind == "cmd").map(|row| row.time).collect();
    let mut incidents: Vec<(i64, i64, i64)> = vec![];
    for run in times.windows(3) {
        let (first, last, until) = (run[0], run[2], run[0] + 10);
        match incidents.last_mut() {
            _ if last > until => {}
            Some(incident) if last <= incident.2 => incident.2 = until,
            _ => incidents.push((first, last, until)),
        }
    }
    let line = |(since, raised, until): (i64, i64, i64)| {
        let rows = times.iter().filter(|time| (since..=until).contains(*time)).count();
        let cleared = if raised == until { format!("{until}.000001") } else { until.to_string() };
        [
            format!("{raised} raised x/a {since}-{raised}.000001 3 x1 rows"),
            format!("{cleared} cleared x/a {since}-{until} {rows} x1 overdue"),
        ]
    };
    incidents.into_iter().flat_map(line).collect()
}

/// The answer to each command is due after 15 seconds.
fn expected(rows: &[Row]) -> Vec<String> {
    let mut events = vec![];
    let mut rest = rows;
    while let Some(first) = rest.iter().position(|row| row.kind == "cmd") {
        let since = rest[first].time;
        rest = &rest[first + 1..];
        let due = since + 15;
        let next = rest.iter().position(|row| row.time <= due && ["cmd", "ok", "stop"].contains(&row.kind));
        let (time, until, reason) = match next.map(|next| rest[next]) {
            Some(Row { kind: "stop", time, .. }) => (time, format!("{time}.000001"), "aborted"),
            Some(_) => continue,
            None => (due, due.to_string(), "overdue"),
        };
        events.push(format!("{time} raised x/a {since}-{until} - x1 {reason}"));
        let Some(end) = rest.iter().position(|row| row.kind == "ok") else { break };
        let end_time = rest[end].time;
        events.push(format!("{end_time} cleared x/a {since}-{end_time}.000001 - x1 rows"));
        rest = &rest[end + 1..];
    }
    events
}

const ANSWER: &str =
    "settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', abort: kind = 'stop', within: 15s}";

/// Three bad readings of any device of the site in a row, for at least four seconds.
fn bad_readings(rows: &[Row]) -> Vec<String> {
    let mut events = vec![];
    for site in ["x", "y"] {
        let of_site: Vec<&Row> = rows.iter().filter(|row| row.site == site).collect();
        let (mut run, mut raised) = (0, None::<usize>);
        for (i, row) in of_site.iter().enumerate() {
            let time = row.time;
            run = if row.value > 80.0 { run + 1 } else { 0 };
            if let Some(first) = raised.filter(|_| run == 0) {
                raised = None;
                let (since, rows) = (of_site[first].time, i - first + 1);
                events.push((time, format!("{time} cleared {site}/* {since}-{time}.000001 {rows} x1 rows")));
            } else if raised.is_none() && run >= 3 && time - of_site[i + 1 - run].time >= 4 {
                let first = i + 1 - run;
                raised = Some(first);
                let since = of_site[first].time;
                events.push((time, format!("{time} raised {site}/* {since}-{time}.000001 {run} x1 rows")));
            }
        }
    }
    events.sort();
    events.into_iter().map(|(_, line)| line).collect()
}

/// Two bad readings of any device of the site in a row, in the order in which they arrive. Each event is later than the
/// one before it, and its span has the times of the rows, whichever came first. A row that isn't later than those of its
/// device doesn't count.
fn two_as_they_come(rows: &[Row]) -> Vec<String> {
    let mut events = vec![];
    for site in ["x", "y"] {
        // Since when, how many rows, and whether it is raised.
        let (mut run, mut newest) = (None::<(i64, i64, bool)>, i64::MIN);
        let mut of_device = HashMap::new();
        for row in rows.iter().filter(|row| row.site == site) {
            let last = of_device.entry(row.device).or_insert(i64::MIN);
            if row.time <= *last {
                continue;
            }
            *last = row.time;
            let (is_bad, before) = (row.value > 80.0, run);
            let (since, count, raised) = before.unwrap_or((row.time, 0, false));
            let (span, count) = (if raised { since } else { since.min(row.time) }, count + 1);
            run = (is_bad || raised).then_some((span, count, raised || count == 2));
            if raised == is_bad || !raised && count != 2 {
                continue;
            }
            run = run.filter(|_| is_bad);
            newest = (START + row.time * SECOND).max(newest.saturating_add(1));
            let (time, state) = (seconds(newest), if is_bad { "raised" } else { "cleared" });
            let until = since.max(row.time);
            events.push(format!("{time} {state} {site}/* {span}-{until}.000001 {count} x1 rows"));
        }
    }
    let time = |line: &str| line.split(' ').next().unwrap().parse::<f64>().unwrap();
    events.sort_by(|a, b| time(a).total_cmp(&time(b)).then(a.cmp(b)));
    events
}

async fn all_are_like_their_models(seeds: Range<u64>) {
    let rule = "{name: r, settle: 20s, too_often: {when: kind = 'cmd', count: 3, within: 10s}}";
    let events = is_like(seeds.clone(), rule, A, rows, Some(too_often)).await;
    assert!(events > 150, "{events}");
    let events = is_like(seeds.clone(), &format!("{{name: r, {ANSWER}}}"), A, rows, Some(expected)).await;
    assert!(events > 300, "{events}");
    let rule = "{name: r, per: [site], range: {column: value, max: 80, count: 3, for: 4s}}";
    let events = is_like(seeds.clone(), rule, PUMPS, rows, Some(bad_readings)).await;
    assert!(events > 300, "{events}");
    let rule = "{name: r, per: [site], range: {column: value, max: 80, count: 2}}";
    let events = is_like(seeds, rule, PUMPS, out_of_order, Some(two_as_they_come)).await;
    assert!(events > 300, "{events}");
}

#[tokio::test]
async fn every_kind_is_like_its_model() {
    all_are_like_their_models(0..20).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn every_kind_is_like_its_model_with_many_seeds() {
    all_are_like_their_models(0..400).await;
}

/// Rows of a group come in another order than that of their times, and so do occurrences. There, the order counts, too.
/// What doesn't matter is how it is cut.
async fn all_cuts_give_the_same_events(seeds: Range<u64>) {
    for (rule, least) in [
        ("{name: r, per: [site], settle: 20s, too_often: {when: kind = 'cmd', count: 3, within: 20s}}".into(), 60),
        ("{name: r, late_rows: count, settle: 20s, too_often: {count: 3, within: 20s}}".into(), 60),
        ("{name: r, per: [], late_rows: count, settle: 20s, too_often: {count: 4, within: 9s}}".into(), 60),
        (format!("{{name: r, per: [site], {ANSWER}}}"), 60),
        (format!("{{name: r, per: [site], late_rows: count, {ANSWER}}}"), 60),
        ("{name: r, per: [site], rate_of_change: {column: value, max: 20, per: 1s}}".into(), 20),
        ("{name: r, per: [site], flatline: {column: value, for: 10s}}".into(), 20),
        ("{name: r, per: [site], sql: {when: value > 80, count: 2, column: value}}".into(), 60),
        ("{name: r, min_interval: 60s, settle: 20s, range: {column: value, max: 80}}".into(), 60),
        ("{name: r, per: [site], min_interval: 60s, settle: 20s, range: {column: value, max: 80}}".into(), 60),
        (format!("{{name: r, per: [site], min_interval: 50s, {ANSWER}}}"), 60),
        ("{name: r, min_interval: 45s, settle: 20s, too_often: {count: 2, within: 6s}}".into(), 60),
    ] {
        let events = is_like(seeds.clone(), &rule, PUMPS, out_of_order, NO_MODEL).await;
        assert!(events > least, "{rule}: {events}");
    }
}

#[tokio::test]
async fn rows_out_of_order_give_the_same_events_in_all_cuts() {
    all_cuts_give_the_same_events(0..10).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn rows_out_of_order_give_the_same_events_with_many_seeds() {
    all_cuts_give_the_same_events(0..80).await;
}

/// Each row counts once, whenever it arrives.
#[tokio::test]
async fn every_occurrence_counts_once() {
    // Far apart, so that the first and the last one of an incident are those of all rows.
    let kind = Kind::new("{name: r, late_rows: count, too_often: {count: 2, within: 1h}}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    let row = |time, value| Row { time, arrives: 0, site: "x", device: "a", kind: "", value };
    kind.look(&journal, &[row(100, 1.0)], 100).await;
    // The same one again, and one that differs only in its value.
    kind.look(&journal, &[row(100, 1.0), row(100, 1.0)], 100).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines(), [""; 0]);
    kind.look(&journal, &[row(50, 1.0), row(100, 2.0), row(50, 1.0)], 100).await;
    kind.look(&journal, &[row(70, 3.0), row(100, 1.0), row(100, 2.0)], 100).await;
    kind.look(&journal, &[], 100_000).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines(), ["100 raised x/a 50-100.000001 2 x1 rows", "3700 cleared x/a 50-3700 4 x1 overdue"]);
}

/// The clock has the last word only if no row has one.
#[tokio::test]
async fn a_wait_is_over_once_its_time_and_that_for_late_rows_are() {
    let kind = Kind::new(&format!("{{name: r, {ANSWER}}}")).await;
    let row = |time, kind| Row { time, arrives: 0, site: "x", device: "a", kind, value: 0.0 };
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    let events = async |rows: &[Row], second| {
        kind.look(&journal, rows, second).await;
        journal.publish(WHOLE).await.unwrap();
        log.lines().len()
    };
    assert_eq!(events(&[row(0, "cmd")], 1).await, 0);
    assert_eq!(events(&[], 34).await, 0);
    // It came in time, although it is late.
    assert_eq!(events(&[row(15, "ok")], 34).await, 0);
    assert_eq!(events(&[row(100, "cmd")], 101).await, 0);
    assert_eq!(events(&[], 134).await, 0);
    assert_eq!(events(&[], 135).await, 1);
    assert_eq!(events(&[], 1_000).await, 1);
    assert_eq!(events(&[row(112, "ok")], 1_000).await, 2);
    // A row that was sent long after its time gets the time for others that come with it.
    assert_eq!(events(&[row(200, "cmd")], 5_000).await, 2);
    assert_eq!(events(&[], 5_019).await, 2);
    assert_eq!(events(&[row(201, "ok")], 5_019).await, 2);
    // The event for the late answer has a time after that of the event before.
    let lines = ["115 raised x/a 100-115 - x1 overdue", "115.000001 cleared x/a 100-112.000001 - x1 rows"];
    assert_eq!(log.lines(), lines);
}

/// What a process does: it looks at rows, or at the clock.
#[derive(Clone, Debug)]
struct Job {
    rows: Vec<Row>,
    now: i64,
}

/// Two processes with the same jobs to do, whose every step a test decides.
struct Two<'k> {
    kind: &'k Kind,
    jobs: Mutex<Vec<Job>>,
    objects: Arc<InMemory>,
    log: Arc<Log>,
    seen: Arc<Mutex<Seen>>,
    faults: Arc<Faults>,
    clock: AtomicI64,
}

impl<'k> Two<'k> {
    fn new(kind: &'k Kind, jobs: Vec<Job>, faults: Arc<Faults>) -> Self {
        let clock = AtomicI64::new(0);
        let (objects, log) = (Arc::new(InMemory::new()), Arc::default());
        Self { kind, jobs: Mutex::new(jobs), objects, log, seen: Arc::default(), faults, clock }
    }

    /// Starts a process that does the jobs in `queue`.
    fn process<'w>(&'w self, queue: &'w Queue) -> Process<'w> {
        let (gate, taken) = (Arc::<Gate>::default(), Arc::<Mutex<Option<usize>>>::default());
        let doing = Arc::<AtomicUsize>::default();
        let objects = GatedStore {
            table: TABLE.into(),
            gate: gate.clone(),
            faults: self.faults.clone(),
            objects: self.objects.clone(),
            seen: self.seen.clone(),
            doing: doing.clone(),
        };
        let (faults, seen, log) = (self.faults.clone(), self.seen.clone(), self.log.clone());
        let log = GatedLog { gate: gate.clone(), faults, log, seen };
        let journal = Journal::new(Arc::new(objects), Path::from("rules"), TABLE.into(), Arc::new(log), Arc::default());
        let work = {
            let (gate, taken) = (gate.clone(), taken.clone());
            async move {
                published(&journal).await;
                loop {
                    let Some(job) = queue.lock().unwrap().pop_front() else { return };
                    *taken.lock().unwrap() = Some(job);
                    let Job { rows, now } = self.jobs.lock().unwrap()[job].clone();
                    let rows = self.kind.batch(&rows);
                    let events = loop {
                        // The clock goes on, also while a process is held up.
                        let now = self.clock.fetch_max(now, Ordering::SeqCst).max(now);
                        let look = {
                            let mut jobs = self.jobs.lock().unwrap();
                            let rows = jobs[job].rows.clone();
                            jobs.push(Job { rows, now });
                            jobs.len() - 1
                        };
                        doing.store(look, Ordering::SeqCst);
                        match self.kind.rules.look(&journal, WHOLE, &rows, &[], START + now * SECOND).await {
                            Ok(Looked::Stored { events }) => break events,
                            Ok(Looked::Refused) | Err(AppendError::Retry(_)) => {}
                            Err(e) => panic!("{e:?}"),
                        }
                    };
                    if events > 0 {
                        published(&journal).await;
                    }
                    let _step = gate.pass().await;
                    *taken.lock().unwrap() = None;
                }
            }
        };
        Process { gate, work: Box::pin(work), taken, ended: false }
    }

    /// One process that takes the looks one after the other that stored a state, finds the same.
    async fn check(&self, what: &str) -> usize {
        let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
        let journal = self.kind.journal(&objects, &log);
        let looks = self.seen.lock().unwrap().looks.clone();
        for look in looks {
            let Job { rows, now } = self.jobs.lock().unwrap()[look].clone();
            self.kind.look(&journal, &rows, now).await;
        }
        journal.publish(WHOLE).await.unwrap();
        let lines = self.log.lines();
        assert_eq!(lines, log.lines(), "{what}");
        // Nothing is open once every wait is over, and nothing ended that nobody heard of.
        let mut open = BTreeSet::new();
        for line in &lines {
            let [_, state, group, since, ..] = line.split(' ').collect::<Vec<_>>()[..] else { panic!("{line}") };
            let since = since.split('-').next().unwrap();
            match state {
                "raised" => assert!(open.insert((group, since)), "{what}: {lines:#?}"),
                _ => assert!(open.remove(&(group, since)), "{what}: {lines:#?}"),
            }
        }
        assert_eq!(open, BTreeSet::new(), "{what}: {lines:#?}");
        lines.len()
    }
}

/// The kinds that wait for something, each with rows after which it does.
const WAITING: [(&str, &[(i64, &str)]); 3] = [
    ("{name: r, settle: 20s, too_often: {count: 2, within: 10s}}", &[(1, "cmd"), (3, "cmd")]),
    (ANSWER_RULE, &[(1, "cmd"), (2, "other")]),
    // The second incident is held until the interval is over.
    (
        "{name: r, min_interval: 30s, settle: 20s, sql: {when: kind = 'cmd'}}",
        &[(1, "cmd"), (2, "ok"), (3, "cmd"), (4, "ok")],
    ),
];
const ANSWER_RULE: &str = "{name: r, settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";

/// Both processes find out that a time is over. One ends or is held up after each of its steps, while the other one has
/// got to each of its own.
#[tokio::test]
async fn a_deadline_counts_once_wherever_two_processes_meet() {
    for (rule, rows) in WAITING {
        let kind = Kind::new(rule).await;
        let row = |(time, kind): &(i64, &'static str)| Row {
            time: *time,
            arrives: *time,
            site: "x",
            device: "a",
            kind,
            value: 0.0,
        };
        let rows: Vec<Row> = rows.iter().map(row).collect();
        let last = Row { time: 2_000, arrives: 2_000, kind: "ok", ..rows[0] };
        let (mut cases, mut who_was_first, mut events) = (0, [false; 2], BTreeSet::new());
        for ends in [true, false] {
            for steps in 0.. {
                let mut reached = true;
                for others in 0.. {
                    let clock = |now| Job { rows: vec![], now };
                    let jobs = vec![
                        Job { rows: rows.clone(), now: 5 },
                        clock(1_000),
                        clock(1_001),
                        Job { rows: vec![last], now: 2_000 },
                        clock(9_000),
                    ];
                    let two = Two::new(&kind, jobs, Faults::new(0, 0.0));
                    let first = Queue::new([0].into());
                    two.process(&first).finish().await;
                    let (queue, of_other) = (Queue::new([1].into()), Queue::new([2].into()));
                    let (mut one, mut other) = (two.process(&queue), two.process(&of_other));
                    for _ in 0..steps {
                        reached &= !one.ended;
                        one.step().await;
                    }
                    let mut met = true;
                    for _ in 0..others {
                        met &= !other.ended;
                        other.step().await;
                    }
                    if ends {
                        // Nobody tells the next one that there was something to do. It is time for it, too.
                        one.crash();
                    } else {
                        one.finish().await;
                    }
                    other.finish().await;
                    let rest = Queue::new([3, 4].into());
                    two.process(&rest).finish().await;
                    let what =
                        format!("{rule}: {steps} and {others} steps, {}", if ends { "ended" } else { "held up" });
                    events.insert(two.check(&what).await);
                    // The state that was there before, that of either process, and the last ones.
                    let who = two
                        .seen
                        .lock()
                        .unwrap()
                        .looks
                        .iter()
                        .map(|look| two.jobs.lock().unwrap()[*look].now)
                        .collect::<Vec<_>>();
                    who_was_first[0] |= who.contains(&1_000);
                    who_was_first[1] |= who.contains(&1_001);
                    cases += 1;
                    if !met {
                        break;
                    }
                }
                if !reached {
                    break;
                }
            }
        }
        // Either process was the first one in some of the cases, and the events are always as many.
        assert_eq!((who_was_first, events.len()), ([true; 2], 1), "{rule}: {events:?}");
        assert!(cases >= 100, "{rule}: {cases}");
    }
}

/// Two processes share rows that come in any order, look at the clock in between, are held up, end, and don't always
/// get an answer.
async fn two_processes_are_like_one(seeds: Range<u64>) {
    let kinds = [
        "{name: r, per: [site], settle: 20s, too_often: {when: kind = 'cmd', count: 3, within: 10s}}",
        "{name: r, late_rows: count, settle: 20s, too_often: {count: 3, within: 10s}}",
        "{name: r, per: [site], late_rows: count, settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}",
        "{name: r, per: [site], min_interval: 60s, settle: 20s, range: {column: value, max: 80, count: 2}}",
    ];
    for rule in kinds {
        let kind = Kind::new(rule).await;
        let (mut events, mut looks) = (0, 0);
        for seed in seeds.clone() {
            let mut rng = StdRng::seed_from_u64(seed);
            let rows = out_of_order(&mut rng, PUMPS);
            let mut jobs = vec![];
            let mut rest = &rows[..];
            while !rest.is_empty() {
                let (batch, after) = rest.split_at(rng.random_range(1..=rest.len().min(6)));
                rest = after;
                let now = batch.last().unwrap().arrives;
                jobs.push(Job { rows: batch.to_vec(), now });
                if rng.random_bool(0.4) {
                    jobs.push(Job { rows: vec![], now: now + rng.random_range(0..60) });
                }
            }
            // The end of everything that can be open.
            let end = rows.last().unwrap().arrives + 1_000;
            let last = |device: &(&'static str, &'static str)| {
                let (site, device) = *device;
                Row { time: end, arrives: end, site, device, kind: "ok", value: 20.0 }
            };
            let count = jobs.len();
            jobs.push(Job { rows: PUMPS.iter().map(last).collect(), now: end });
            jobs.extend((1..5).map(|hours| Job { rows: vec![], now: end + hours * 3_600 }));
            let ending: VecDeque<usize> = (count..jobs.len()).collect();
            let two = Two::new(&kind, jobs, Faults::new(seed, [0.0, 0.1][usize::try_from(seed % 2).unwrap()]));
            let queue = Queue::new((0..count).collect());
            let mut processes = [two.process(&queue), two.process(&queue)];
            let (mut held, mut steps) = (0, 0);
            while !processes.iter().all(|process| process.ended) {
                let who = if steps > 0 { 1 - held } else { rng.random_range(0..2) };
                steps -= usize::from(steps > 0);
                if steps == 0 && rng.random_bool(0.05) {
                    (held, steps) = (rng.random_range(0..2), rng.random_range(5..80));
                }
                if rng.random_bool(0.03) {
                    let new = two.process(&queue);
                    let again = std::mem::replace(&mut processes[who], new).crash();
                    queue.lock().unwrap().extend(again);
                } else {
                    processes[who].step().await;
                }
            }
            drop(processes);
            let queue = Queue::new(ending);
            two.process(&queue).finish().await;
            events += two.check(&format!("{rule}, history {seed}")).await;
            looks += two.seen.lock().unwrap().looks.len();
        }
        let count = seeds.clone().count();
        assert!(events * 5 > count && looks > 5 * count, "{rule}: {events} events, {looks} looks");
    }
}

#[tokio::test]
async fn two_processes_find_what_one_would_have_found() {
    two_processes_are_like_one(0..25).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn two_processes_find_what_one_would_have_found_with_many_seeds() {
    two_processes_are_like_one(0..500).await;
}
