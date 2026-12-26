//! Random histories of several rules side by side, about series and groups whose rows go back in time, with few places,
//! with rules that fail, and with series that leave the table. What is true of the events of any rule is checked, and
//! that each rule finds what it finds alone.

use std::collections::BTreeMap;
use std::ops::Range;

use timelake::arrow::array::Array;
use timelake::arrow::datatypes::Int64Type;
use timelake::datafusion::common::DFSchema;

use super::super::condition::Condition;
use super::super::missing::{Awaited, Missing, MissingData};
use super::super::select::Index;
use super::super::state::State;
use super::super::variant::{Variant, Variants};
use super::kinds::{Kind, Row};
use super::*;

/// An event. Times are in µs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Line {
    rule: String,
    group: String,
    raised: bool,
    time: i64,
    since: i64,
    until: i64,
    rows: Option<i64>,
    incident: String,
}

/// An events table that keeps the number of each event with it.
#[derive(Debug, Default)]
struct Lines {
    batches: Mutex<HashMap<String, Vec<i64>>>,
    events: Mutex<BTreeMap<i64, Line>>,
}

impl Lines {
    /// In the order of their numbers.
    fn all(&self) -> Vec<Line> {
        self.events.lock().unwrap().values().cloned().collect()
    }
}

#[async_trait]
impl EventLog for Lines {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        let mut events: BTreeMap<i64, Line> = rows.iter().flat_map(lines).collect();
        let numbers: Vec<i64> = events.keys().copied().collect();
        let known = self.batches.lock().unwrap().insert(id.into(), numbers.clone());
        assert!(known.as_ref().is_none_or(|known| *known == numbers), "taken for a repeat: {events:?}");
        self.events.lock().unwrap().append(&mut events);
        Ok(known.is_none())
    }
}

fn lines(rows: &RecordBatch) -> impl Iterator<Item = (i64, Line)> {
    let time = |name: &str, row| rows[name].as_primitive::<TimestampMicrosecondType>().value(row) - START;
    let number = |name: &str, row| {
        let all = rows[name].as_primitive::<Int64Type>();
        all.is_valid(row).then(|| all.value(row))
    };
    let text = |name: &str, row| if rows[name].is_valid(row) { column(rows, name).value(row) } else { "*" }.to_string();
    (0..rows.num_rows()).map(move |row| {
        let line = Line {
            rule: text("rule", row),
            group: format!("{}/{}", text("site", row), text("device", row)),
            raised: text("state", row) == "raised",
            time: time("time", row),
            since: time("since", row),
            until: time("until", row),
            rows: number("rows", row),
            incident: text("incident", row),
        };
        (number("seq", row).unwrap(), line)
    })
}

/// What is true of the events of any rule, in the order in which they were found. If the newest row of a series can be
/// gone, or be another one that is older, what comes then can have the time of something before.
fn check(events: &[Line], goes_back: bool, about: &str) {
    let mut last: HashMap<(&str, &str), &Line> = HashMap::new();
    let mut ids = HashSet::new();
    for event in events {
        let is_new = ids.insert((&event.incident, event.raised));
        assert!(goes_back || is_new, "{about}: the id of an earlier one: {event:?}");
        assert!(event.since <= event.until, "{about}: it ends before it begins: {event:?}");
        let before = last.insert((&event.rule, &event.group), event);
        assert_eq!(before.is_some_and(|before| before.raised), !event.raised, "{about}: {before:?}, then {event:?}");
        let Some(before) = before else { continue };
        assert!(goes_back || before.time < event.time, "{about}: not later: {before:?}, then {event:?}");
        let same = (&before.incident, before.since) == (&event.incident, event.since);
        assert!(event.raised || same, "{about}: another incident: {before:?}, then {event:?}");
    }
}

const SITES: [&str; 2] = ["x", "y"];
const DEVICES: [&str; 4] = ["a", "b", "c", "d"];

const RULES: [&str; 10] = [
    "{name: own, min_interval: 30s, settle: 5s, range: {column: value, max: 80}}",
    "{name: two, per: [site], range: {column: value, max: 80, count: 2}}",
    "{name: held, per: [site], min_interval: 30s, settle: 5s, sql: {when: value > 80}}",
    "{name: all, per: [], range: {column: value, max: 80}}",
    "{name: often, per: [device], settle: 5s, too_often: {count: 2, within: 20s}}",
    "{name: answer, per: [site], settle: 5s, \
      expected: {start: kind = 'cmd', expect: kind = 'ok', abort: kind = 'stop', within: 15s}}",
    "{name: late, late_rows: count, settle: 5s, too_often: {when: kind = 'cmd', count: 2, within: 20s}}",
    "{name: rate, per: [device], rate_of_change: {column: value, max: 5, per: 1s}}",
    "{name: flat, per: [site], flatline: {column: value, for: 10s}}",
    "{name: long, per: [device], sql: {when: value > 80, count: 3, for: 10s}}",
];

fn pick(rng: &mut StdRng, most: usize) -> Vec<&'static str> {
    let mut all = RULES.to_vec();
    (0..rng.random_range(1..=most)).map(|_| all.swap_remove(rng.random_range(0..all.len()))).collect()
}

/// Times on a grid of five seconds, so that rows often have the time of a deadline. Some come late.
fn grid(rng: &mut StdRng, count: usize) -> Vec<Row> {
    let mut clock = 100;
    let mut row = |_| {
        clock += [0, 0, 5, 5, 10, 30][rng.random_range(0..6)];
        let late = if rng.random_bool(0.4) { 5 * rng.random_range(0..9) } else { 0 };
        Row {
            time: clock - late,
            arrives: clock,
            site: SITES[rng.random_range(0..SITES.len())],
            device: DEVICES[rng.random_range(0..DEVICES.len())],
            kind: ["cmd", "cmd", "ok", "stop"][rng.random_range(0..4)],
            value: if rng.random_bool(0.6) { 90.0 } else { 20.0 },
        }
    };
    (0..count).map(&mut row).collect()
}

fn journal(kind: &Kind, objects: &Arc<InMemory>, log: &Arc<Lines>) -> Journal {
    let id = kind.table.metadata().uuid().to_string();
    Journal::new(objects.clone(), Path::from("rules"), id, log.clone(), Arc::default())
}

/// The clock, long after the last row, until nothing is held any more.
async fn end(kind: &Kind, journal: &Journal, last: &Row) {
    for hours in 1..8 {
        kind.look(journal, &[], last.arrives + hours * 3_600).await;
        journal.publish(WHOLE).await.unwrap();
    }
}

fn fail(kind: &Kind, mut times: impl FnMut() -> u32) {
    kind.rules.in_force().readings.iter().for_each(|rule| rule.failures.store(times(), Ordering::SeqCst));
}

/// What is forgotten comes back, and rules look again at commits that they failed on.
async fn few_places(seeds: Range<u64>, fails: bool) {
    let (mut kind, mut rules, mut places) = (Kind::new(RULES[0]).await, vec![], 0);
    let mut forgotten = 0;
    for (n, seed) in seeds.enumerate() {
        let mut rng = StdRng::seed_from_u64(seed);
        if n % 20 == 0 {
            (rules, places) = (pick(&mut rng, 4), rng.random_range(2..6));
            kind = Kind::with_limits(&rules.join(", "), &format!("{{max_rule_series: {places}}}")).await;
        }
        let size = rng.random_range(20..80);
        let rows = grid(&mut rng, size);
        let (objects, log) = (Arc::new(InMemory::new()), Arc::<Lines>::default());
        let mut own = journal(&kind, &objects, &log);
        let mut left = &rows[..];
        while !left.is_empty() {
            let (now, later) = left.split_at(rng.random_range(1..5).min(left.len()));
            let clock = now[now.len() - 1].arrives;
            if fails {
                fail(&kind, || if rng.random_bool(0.15) { rng.random_range(3..12) } else { 0 });
            }
            if rng.random_bool(0.3) {
                kind.look(&own, &[], clock).await;
            }
            kind.look(&own, now, clock).await;
            own.publish(WHOLE).await.unwrap();
            if rng.random_bool(0.2) {
                own = journal(&kind, &objects, &log);
            }
            left = later;
        }
        fail(&kind, || 0);
        end(&kind, &own, &rows[rows.len() - 1]).await;
        check(&log.all(), false, &format!("seed {seed}, {places} places, {rules:?}"));
        forgotten = kind.rules.counters.snapshot().rule_series_forgotten.max(forgotten);
    }
    assert!(forgotten > 0);
}

/// Several rules find what each of them finds alone.
async fn side_by_side(seeds: Range<u64>) {
    let (mut all, mut alone, mut rules) = (Kind::new(RULES[0]).await, vec![], vec![]);
    for (n, seed) in seeds.enumerate() {
        let mut rng = StdRng::seed_from_u64(seed);
        if n % 20 == 0 {
            rules = pick(&mut rng, 5);
            all = Kind::new(&rules.join(", ")).await;
            alone.clear();
            for rule in &rules {
                alone.push(Kind::new(rule).await);
            }
        }
        let size = rng.random_range(20..60);
        let rows = grid(&mut rng, size);
        let cuts = rng.random_range(1..6);
        let run = async |kind: &Kind| {
            let (objects, log) = (Arc::new(InMemory::new()), Arc::<Lines>::default());
            let own = journal(kind, &objects, &log);
            for rows in rows.chunks(cuts) {
                kind.look(&own, rows, rows[rows.len() - 1].arrives).await;
                own.publish(WHOLE).await.unwrap();
            }
            end(kind, &own, &rows[rows.len() - 1]).await;
            log.all()
        };
        let mut found = run(&all).await;
        check(&found, false, &format!("seed {seed}, {rules:?}"));
        let mut each = vec![];
        for kind in &alone {
            each.extend(run(kind).await);
        }
        found.sort();
        each.sort();
        assert_eq!(found, each, "seed {seed}, {rules:?}");
    }
}

/// `count` without `for` in a group, by its definition: so many rows over the limit in the order in which they come,
/// whatever their times are. `until` isn't compared, since a rule doesn't know the newest row of them (spec 36).
async fn counted(seeds: Range<u64>) {
    for count in 1..=4 {
        let rule = format!("{{name: r, per: [site], range: {{column: value, max: 80, count: {count}}}}}");
        let kind = Kind::new(&rule).await;
        for seed in seeds.clone() {
            let mut rng = StdRng::seed_from_u64(seed);
            let size = rng.random_range(10..60);
            let rows = grid(&mut rng, size);
            let (objects, log) = (Arc::new(InMemory::new()), Arc::<Lines>::default());
            let own = journal(&kind, &objects, &log);
            for rows in rows.chunks(rng.random_range(1..6)) {
                kind.look(&own, rows, rows[rows.len() - 1].arrives).await;
            }
            own.publish(WHOLE).await.unwrap();
            let found = log.all();
            check(&found, false, &format!("seed {seed}, count {count}"));
            for site in SITES {
                let of_site = found.iter().filter(|line| line.group == format!("{site}/*"));
                let of_site: Vec<_> = of_site.map(|line| (line.raised, line.time, line.since, line.rows)).collect();
                assert_eq!(of_site, by_definition(&rows, site, count), "seed {seed}, count {count}, {site}");
            }
        }
    }
}

fn by_definition(rows: &[Row], site: &str, count: usize) -> Vec<(bool, i64, i64, Option<i64>)> {
    let (mut events, mut last_event, mut last) = (vec![], i64::MIN, HashMap::new());
    let (mut run, mut is_open) = (Vec::<i64>::new(), false);
    for row in rows.iter().filter(|row| row.site == site) {
        if last.get(row.device).is_some_and(|last| row.time <= *last) {
            continue;
        }
        last.insert(row.device, row.time);
        let is_over = row.value > 80.0;
        if is_over || is_open {
            run.push(row.time * SECOND);
        }
        if is_over == is_open || is_over && run.len() < count {
            if !is_over {
                run.clear();
            }
            continue;
        }
        is_open = is_over;
        last_event = (row.time * SECOND).max(last_event.saturating_add(1));
        // An incident begins with the oldest of the rows that raised it, and later ones don't change that.
        let since = *run[..count].iter().min().unwrap();
        events.push((is_open, last_event, since, i64::try_from(run.len()).ok()));
        if !is_open {
            run.clear();
        }
    }
    events
}

const HOUR: i64 = 3_600_000_000;

/// A rule about missing data, as `where`, the columns of `per`, `min_interval`, `after`, and `settle`, in hours.
type Silent = (Option<&'static str>, Option<Vec<usize>>, i64, i64, i64);

/// What the table has at a look: the newest row of each series, by hours.
type Newest = BTreeMap<(&'static str, &'static str), i64>;

fn silent_rule(rng: &mut StdRng) -> Silent {
    let filter = [None, Some("device = 'a'"), Some("device <> 'b'")][rng.random_range(0..3)];
    let per = [None, Some(vec![1]), Some(vec![])][rng.random_range(0..3)].clone();
    let interval = if rng.random_bool(0.5) { rng.random_range(3..15) } else { 0 };
    (filter, per, interval, rng.random_range(1..6), rng.random_range(0..3))
}

/// The times of looks, and what the table has then. With `corrected`, series leave it, and rows from the future are
/// corrected.
fn looks(rng: &mut StdRng, corrected: bool) -> Vec<(i64, Newest)> {
    let (mut newest, mut now, mut looks) = (Newest::new(), 100, vec![]);
    for _ in 0..rng.random_range(10..50) {
        now += rng.random_range(0..4);
        for _ in 0..rng.random_range(0..3) {
            let of = (SITES[rng.random_range(0..2)], DEVICES[rng.random_range(0..3)]);
            let time = if corrected && rng.random_bool(0.05) { now + 9_000 } else { now - rng.random_range(0..4) };
            let known = newest.entry(of).or_insert(time);
            *known = if *known > now + 1 && rng.random_bool(0.5) { time } else { time.max(*known) };
        }
        if corrected && rng.random_bool(0.1) {
            newest.pop_first();
        }
        // The clock of the process can be ahead.
        let ahead = if rng.random_bool(0.1) { rng.random_range(1..60) } else { 0 };
        let mut seen = newest.clone();
        if corrected && rng.random_bool(0.1) {
            // For a while, nobody knows when a site was heard of.
            let site = SITES[rng.random_range(0..2)];
            seen.iter_mut().filter(|((of, _), _)| *of == site).for_each(|(_, time)| *time = 9_999);
        }
        looks.push((now + ahead, seen));
    }
    looks
}

fn look_for_silent(rules: &[&Silent], looks: &[(i64, Newest)]) -> Vec<Line> {
    let schema = timelake::parse_schema("time:timestamptz, site:string, device:string").unwrap();
    let columns = DFSchema::try_from(schema.clone()).unwrap();
    let rule = |(place, (filter, per, interval, after, settle)): (usize, &&Silent)| {
        let yaml = format!("{{name: '{place}', min_interval: {interval}h, missing_data: {{after: {after}h}}}}");
        let own = Variant::new(&yaml_serde::from_str(&yaml).unwrap(), None, place, settle * HOUR).unwrap();
        MissingData {
            name: place.to_string().into(),
            filter: filter.map(|filter| Condition::alone(&columns, filter).unwrap()),
            per: per.clone(),
            only_while: None,
            variants: Variants::new(Some(Arc::new(own)), vec![], Index::default()),
        }
    };
    let missing = Missing {
        rules: rules.iter().enumerate().map(rule).collect(),
        schema: schema.clone(),
        keys: vec![1, 2],
        time: 0,
        awaited: Awaited::default(),
        most: 1_000,
        unclear: AtomicUsize::new(0),
        unwatched: AtomicUsize::new(0),
    };
    let (mut state, mut found) = (State::default(), vec![]);
    for (now, newest) in looks {
        let times = TimestampMicrosecondArray::from_iter_values(newest.values().map(|hour| hour * HOUR));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(times.with_timezone("+00:00")),
            Arc::new(StringArray::from_iter_values(newest.keys().map(|(site, _)| site))),
            Arc::new(StringArray::from_iter_values(newest.keys().map(|(_, device)| device))),
        ];
        let rows = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let silent = missing.look_at(&[rows], &mut state, 0, now * HOUR).unwrap();
        assert!(silent.failed.is_empty(), "{silent:?}");
        found.extend(silent.events.into_iter().map(|event| {
            let (told, change) = (event.told, event.told.change);
            Line {
                rule: event.which.rule.to_string(),
                group: event.name.to_string(),
                raised: change.raised,
                time: change.time,
                since: change.since,
                until: change.until,
                rows: change.rows,
                incident: format!("{} {} {}", event.which.rule, event.name, told.raised_at),
            }
        }));
    }
    found
}

/// The same for `missing_data`.
fn silent(seeds: Range<u64>, corrected: bool) {
    for seed in seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let rules: Vec<_> = (0..rng.random_range(1..4)).map(|_| silent_rule(&mut rng)).collect();
        let looks = looks(&mut rng, corrected);
        let mut found = look_for_silent(&rules.iter().collect::<Vec<_>>(), &looks);
        let about = format!("seed {seed}, {rules:?}");
        check(&found, corrected, &about);
        let mut each = vec![];
        for (index, rule) in rules.iter().enumerate() {
            each.extend(look_for_silent(&[rule], &looks).into_iter().map(|line| {
                let incident = format!("{index}{}", &line.incident[1..]);
                Line { rule: index.to_string(), incident, ..line }
            }));
        }
        found.sort();
        each.sort();
        assert_eq!(found, each, "{about}");
    }
}

#[tokio::test]
async fn whatever_is_forgotten_has_events_of_its_own_when_it_comes_back() {
    few_places(0..60, false).await;
    few_places(60..160, true).await;
}

#[tokio::test]
async fn rules_side_by_side_find_what_each_finds_alone() {
    side_by_side(0..60).await;
}

#[tokio::test]
async fn rows_out_of_order_are_counted_as_they_come() {
    counted(0..40).await;
}

#[test]
fn rules_about_missing_data_side_by_side_find_what_each_finds_alone() {
    silent(0..300, false);
    silent(300..600, true);
}

/// Parts that run side by side: `cargo test --release -p timelake-ingest --lib -- --ignored more_histories`
macro_rules! more_histories {
    ($($name:ident: $run:expr,)*) => {
        mod more_histories {
            use super::*;
            $(
                #[tokio::test]
                #[ignore = "takes minutes"]
                async fn $name() {
                    $run
                }
            )*
        }
    };
}

more_histories! {
    few_places_1: few_places(1_000..11_000, false).await,
    few_places_2: few_places(11_000..21_000, false).await,
    few_places_3: few_places(21_000..31_000, true).await,
    few_places_4: few_places(31_000..41_000, true).await,
    side_by_side_1: side_by_side(1_000..4_000).await,
    counted_1: counted(1_000..4_000).await,
    silent_1: silent(1_000..31_000, false),
    silent_2: silent(31_000..61_000, true),
}
