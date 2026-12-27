//! What happens when a rule fails, when there are more series than may be remembered, and when a rule is gone.

use super::kinds::{Kind, Log, Row};
use super::*;
use object_store::ObjectStoreExt;

pub(super) fn row(time: i64, device: &'static str, value: f64) -> Row {
    Row { time, arrives: time, site: "x", device, kind: "cmd", value }
}

/// The numbers of the states that `objects` has.
async fn states(objects: &InMemory) -> usize {
    objects.list(None).count().await
}

pub(super) const HIGH: &str = "{name: high, range: {column: value, max: 80}}";

/// The number of the newest state.
async fn newest(objects: &InMemory) -> u64 {
    objects.list(None).map(|file| number(&file.unwrap().location)).collect::<Vec<_>>().await.into_iter().max().unwrap()
}

/// The rules, to change them behind the back of all others.
pub(super) fn in_force(kind: &mut Kind) -> &mut InForce {
    Arc::get_mut(kind.rules.in_force.get_mut().unwrap()).unwrap()
}

/// Lets one of the rules fail the next `times` times that it looks at rows.
pub(super) fn fail(kind: &Kind, rule: usize, times: u32) {
    kind.rules.in_force().readings[rule].failures.store(times, Ordering::SeqCst);
}

/// A process with rules, their files, and their events.
pub(super) async fn alone(rules: &str, limits: &str) -> (Kind, Arc<InMemory>, Arc<Log>) {
    let mut kind = Kind::with_limits(rules, limits).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    kind.rules.journal = kind.journal(&objects, &log);
    (kind, objects, log)
}

pub(super) fn skipped(kind: &Kind) -> usize {
    kind.rules.counters.snapshot().rule_skipped_commits
}

#[tokio::test]
async fn a_rule_that_fails_is_left_out_alone_and_looks_again() {
    let often = "{name: often, late_rows: count, too_often: {count: 2, within: 1h}}";
    let (kind, objects, log) = alone(&format!("{HIGH}, {often}"), "{}").await;
    // It is tried three times.
    fail(&kind, 0, 2);
    kind.commit("one", &[row(1, "a", 90.0)]).await;
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 0));

    fail(&kind, 0, 3);
    fail(&kind, 1, 3);
    kind.commit("two", &[row(2, "b", 95.0), row(3, "b", 96.0)]).await;
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 2), "both failed");

    // Only one of them has got over it. The other one has to look at the earlier commit first.
    fail(&kind, 0, 1);
    kind.commit("three", &[row(4, "c", 97.0)]).await;
    assert_eq!((log.lines().len(), skipped(&kind)), (2, 2));
    fail(&kind, 0, 1);
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (2, 2));
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (4, 0));
    let mut raised: Vec<_> = log.keys();
    raised.sort();
    assert_eq!(raised, ["high x/a raised", "high x/b raised", "high x/c raised", "often x/b raised"]);

    // Nothing is left to do, nothing is found twice, and the files with the rows are gone.
    let before = states(&objects).await;
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((log.lines().len(), states(&objects).await), (4, before));
    assert!(objects.list(None).all(async |file| !file.unwrap().location.as_ref().contains("rows")).await);
}

/// One commit that it can never look at doesn't silence a rule for long.
#[tokio::test]
async fn a_rule_goes_on_without_a_commit_that_it_fails_on_again_and_again() {
    let (kind, _, log) = alone(HIGH, "{}").await;
    let time = |n: i64| [row(n, "a", if n % 2 == 1 { 90.0 } else { 20.0 }), row(n, "b", 90.0)];
    // Three times at once, and with each of the next five looks.
    fail(&kind, 0, 8);
    for n in 1..=5 {
        kind.commit(&n.to_string(), &time(n)).await;
        assert_eq!((log.lines().len(), skipped(&kind)), (0, usize::try_from(n).unwrap()));
    }
    kind.commit("6", &time(6)).await;
    // All but the first.
    let events = ["2 raised x/b", "3 raised x/a", "4 cleared x/a", "5 raised x/a", "6 cleared x/a"];
    let lines: Vec<_> = log.lines().iter().map(|l| l.split(' ').take(3).collect::<Vec<_>>().join(" ")).collect();
    assert_eq!((&lines[..], skipped(&kind)), (&events.map(String::from)[..], 1));
    // Now a failure isn't one that passes, and the next commit doesn't have to wait.
    fail(&kind, 0, 3);
    kind.commit("7", &[row(7, "c", 90.0)]).await;
    kind.commit("8", &[row(8, "b", 20.0)]).await;
    assert_eq!((log.lines().len(), skipped(&kind)), (6, 2));
    // What it has seen later rows of is late, and the rest isn't.
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (7, 0));
    assert!(log.lines()[6].starts_with("7 raised x/c "), "{:?}", log.lines());
}

/// A commit that not even the rows of can be read stops all rules, and then none.
#[tokio::test]
async fn rows_that_no_rule_can_look_at_are_acknowledged() {
    let (kind, _, log) = alone(HIGH, "{}").await;
    // The time isn't one.
    let time: ArrayRef = Arc::new(StringArray::from(vec!["yesterday"]));
    let odd = [RecordBatch::try_from_iter([("time", time)]).unwrap()];
    // A part that doesn't know the series.
    let part = "shard-1";
    kind.rules.watch(part, &odd, &["odd".into()]).await.unwrap();
    for n in 1..=5 {
        kind.rules.watch(part, &kind.batch(&[row(n, "a", 90.0)]), &["b".into()]).await.unwrap();
        let expected = if n < 5 { usize::try_from(n + 1).unwrap() } else { 1 };
        assert_eq!((log.lines().len(), skipped(&kind)), (0, expected));
    }
    kind.rules.publish(part).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 1));
    assert!(log.lines()[0].starts_with("1 raised x/a "), "{:?}", log.lines());
    kind.rules.retry(part, Otherwise::Forget).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 0));
}

#[tokio::test]
async fn a_commit_whose_rows_are_gone_stays_until_somebody_says_so() {
    let (kind, objects, log) = alone(HIGH, "{}").await;
    fail(&kind, 0, 3);
    kind.commit("one", &[row(1, "a", 90.0)]).await;
    let files: Vec<_> = objects.list(None).map(|file| file.unwrap().location).collect().await;
    let rows: Vec<_> = files.iter().filter(|file| file.as_ref().contains("rows")).collect();
    assert_eq!(rows.len(), 1, "{files:?}");
    objects.delete(rows[0]).await.unwrap();
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!(skipped(&kind), 1);
    // It holds up nothing.
    kind.commit("two", &[row(2, "b", 90.0)]).await;
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 1));
    kind.rules.retry(WHOLE, Otherwise::Forget).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 0));
}

/// One rule remembers each row, and there are too many of them. The other one has nothing to forget.
#[tokio::test]
async fn too_many_occurrences_are_forgotten_beside_a_rule_that_remembers_none() {
    let rules = "{name: all, late_rows: count, too_often: {count: 9, within: 1h}}, \
                 {name: signals, too_often: {count: 3, within: 1h}}";
    let (kind, _, log) = alone(rules, "{max_rule_series: 2, max_occurrences: 20}").await;
    kind.commit("one", &[row(1, "a", 0.0), row(2, "a", 0.0)]).await;
    let many: Vec<Row> = (3..30).map(|time| row(time, if time % 2 == 0 { "a" } else { "b" }, 0.0)).collect();
    kind.commit("two", &many).await;
    assert_eq!(skipped(&kind), 0);
    let known = kind.rules.journal.read(WHOLE).await.unwrap();
    let all = known.state.series.values().filter_map(|series| series.rules[&Which::new("all", None)].waits.as_ref());
    let remembered: usize = all.map(|waits| waits.hashes.len()).sum();
    assert!((1..=20).contains(&remembered), "{remembered}");
    assert_eq!(log.keys().len(), 4);
}

#[tokio::test]
async fn a_rule_for_missing_data_that_fails_keeps_no_other_from_looking() {
    let rules = "{name: fails, missing_data: {after: 1h}}, {name: silent, missing_data: {after: 1h}}";
    let (mut kind, _, log) = alone(rules, "{}").await;
    // There is no such column, so it panics.
    in_force(&mut kind).missing.as_mut().unwrap().rules[0].per = Some(vec![99]);
    let options = AppendOptions { batch_id: Some("one".into()), ..AppendOptions::default() };
    kind.table.append(&kind.batch(&[row(1, "a", 0.0)]), options).await.unwrap();
    for _ in 0..2 {
        let Err(AppendError::Retry(error)) = kind.rules.sweep(i64::MIN).await else { panic!("no error") };
        assert!(error.to_string().contains("\"fails\""), "{error}");
        assert_eq!(log.keys(), ["silent x/a raised"]);
    }
}

/// So many groups have a place, as well as so many series. An older row of another group can't be told from one that was
/// forgotten.
#[tokio::test]
async fn groups_are_forgotten_like_series() {
    let rule = "{name: r, per: [site], late_rows: count, settle: 1h, too_often: {count: 2, within: 1h}}";
    let (kind, _, log) = alone(rule, "{max_rule_series: 2}").await;
    let at = |site, time| Row { site, ..row(time, "a", 0.0) };
    kind.commit("one", &[at("p", 10), at("p", 11), at("q", 12), at("r", 13), at("s", 14)]).await;
    let known = kind.rules.journal.read(WHOLE).await.unwrap();
    assert!((1..=2).contains(&known.state.groups.len()), "{:?}", known.state.groups.keys());
    let border = known.state.whole.border.unwrap();
    assert!(border >= START + 12 * SECOND, "{border}");
    kind.rules.journal.keep(WHOLE, known);
    let before = kind.rules.counters.snapshot().rule_skips;
    let mut events = log.keys();
    kind.commit("two", &[at("p", 10), at("p", 11), at("t", 10), at("t", 11)]).await;
    events.sort();
    let mut after = log.keys();
    after.sort();
    assert_eq!(after, events);
    assert_eq!(
        kind.rules.counters.snapshot().rule_skips,
        before + 2,
        "those of p have a place, since it has an incident"
    );
}

/// Nobody can tell whether a row that is older than all that are remembered has counted.
#[tokio::test]
async fn rows_that_are_no_longer_remembered_are_counted() {
    let rule = "{name: r, late_rows: count, too_often: {count: 2, within: 1s}}";
    let (kind, _, _) = alone(rule, "{max_occurrences: 2}").await;
    let counted = || {
        let stats = kind.rules.counters.snapshot();
        (stats.rule_rows_forgotten, stats.rule_skips)
    };
    kind.commit("one", &[row(1, "a", 0.0), row(11, "a", 0.0)]).await;
    assert_eq!(counted(), (0, 0));
    kind.commit("two", &[row(21, "a", 0.0), row(31, "a", 0.0)]).await;
    assert_eq!(counted(), (2, 0));
    kind.commit("three", &[row(5, "a", 0.0)]).await;
    assert_eq!(counted(), (2, 1));

    // All series together have a limit, too.
    let (kind, _, _) = alone(rule, "{max_rule_series: 1, max_occurrences: 100}").await;
    kind.commit("one", &(1..=11).map(|n| row(n * 10, "a", 0.0)).collect::<Vec<_>>()).await;
    let known = kind.rules.journal.read(WHOLE).await.unwrap();
    let left: usize =
        known.state.series.values().map(|s| s.rules[&Which::new("r", None)].waits.as_ref().unwrap().hashes.len()).sum();
    assert!(left <= 10);
    let forgotten = usize::try_from(kind.rules.counters.snapshot().rule_rows_forgotten).unwrap();
    assert_eq!(forgotten, 11 - left);
}

/// The clock of the device is wrong, and its rows would hide all later ones.
#[tokio::test]
async fn an_occurrence_from_the_future_does_not_count() {
    let kind = Kind::new("{name: r, late_rows: count, too_often: {count: 2, within: 1h}}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(4_000, "a", 1.0), row(4_001, "a", 1.0)], 1).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!((log.lines(), kind.rules.counters.snapshot().rule_skips), (vec![], 2));
}

/// A run of late rows from before the end of an incident isn't another one.
#[tokio::test]
async fn late_rows_begin_no_incident_before_the_end_of_the_last_one() {
    let kind = Kind::new("{name: r, settle: 20s, late_rows: count, too_often: {count: 2, within: 10s}}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(1, "a", 1.0), row(2, "a", 1.0)], 2).await;
    kind.look(&journal, &[], 100).await;
    kind.look(&journal, &[row(3, "a", 1.0)], 101).await;
    kind.look(&journal, &[], 1_000).await;
    journal.publish(WHOLE).await.unwrap();
    let states: Vec<String> = log.keys();
    assert_eq!(states, ["r x/a cleared", "r x/a raised"]);
}

/// What `min_interval` holds waits for rows that are on their way, from when it came.
#[tokio::test]
async fn an_event_that_is_held_waits_since_it_came() {
    let kind = Kind::new("{name: r, min_interval: 60s, settle: 20s, range: {column: value, max: 80}}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    // Sent long after their time.
    kind.look(&journal, &[row(1, "a", 90.0), row(2, "a", 20.0), row(3, "a", 90.0)], 1_000).await;
    kind.look(&journal, &[], 1_019).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines().len(), 2);
    kind.look(&journal, &[], 1_020).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines()[2..], ["61 raised x/a 3-3.000001 1 x1 delay"]);
}

/// The incident of a series that is forgotten would never end, and be raised again with its next row.
#[tokio::test]
async fn an_incident_of_a_forgotten_series_is_cleared_and_not_raised_again() {
    let kind = Kind::with_limits(HIGH, "{max_rule_series: 2}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    for (time, device) in [(1, "a"), (2, "b"), (3, "c")] {
        kind.look(&journal, &[row(time, device, 90.0)], time).await;
        journal.publish(WHOLE).await.unwrap();
    }
    let cleared =
        |lines: &[String]| lines.iter().filter(|line| line.contains(" cleared ")).cloned().collect::<Vec<_>>();
    let lines = log.lines();
    assert_eq!(lines.len(), 4, "{lines:#?}");
    let [forgotten] = &cleared(&lines)[..] else { panic!("{lines:#?}") };
    assert!(forgotten.contains("x/a") && forgotten.ends_with("forgotten"), "{forgotten}");
    // Its old row says nothing new. A later one does.
    kind.look(&journal, &[row(1, "a", 90.0)], 4).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines().len(), 4);
    kind.look(&journal, &[row(5, "a", 90.0)], 5).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines().iter().filter(|line| line.contains("raised x/a")).count(), 2);
}

/// An event that `min_interval` held goes out when its series is forgotten, with the time at which it would have gone out
/// anyway, which is later than all rows of the series. A row with that very time is another incident.
#[tokio::test]
async fn a_series_that_comes_back_has_no_event_at_the_time_of_an_earlier_one() {
    let rule = "{name: r, min_interval: 60s, range: {column: value, max: 80}}";
    let kind = Kind::with_limits(rule, "{max_rule_series: 2}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(1, "a", 90.0), row(2, "a", 20.0), row(3, "a", 90.0)], 3).await;
    kind.look(&journal, &[row(4, "b", 90.0), row(5, "c", 90.0)], 5).await;
    // Another process goes on from what is stored.
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(61, "a", 90.0)], 61).await;
    journal.publish(WHOLE).await.unwrap();
    let of_a: Vec<_> = log.lines().into_iter().filter(|line| line.contains("x/a")).collect();
    let expected = [
        "1 raised x/a 1-1.000001 1 x1 rows",
        "2 cleared x/a 1-2.000001 2 x1 rows",
        "61 raised x/a 3-3.000001 1 x1 delay",
        "61.000001 cleared x/a 3-3.000001 1 x1 forgotten",
        "61.000002 raised x/a 61-61.000001 1 x1 rows",
    ];
    assert_eq!(of_a, expected);
}

/// A group is forgotten, and a series of it isn't. A row of that one can have the time of the group's last event.
#[tokio::test]
async fn a_group_that_comes_back_has_no_event_at_the_time_of_an_earlier_one() {
    let rules = [("site", "site"), ("device", "device"), ("all", "")]
        .map(|(name, per)| format!("{{name: {name}, per: [{per}], range: {{column: value, max: 80}}}}"));
    let kind = Kind::with_limits(&rules.join(", "), "{max_rule_series: 4}").await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    let at_y = |row| Row { site: "y", ..row };
    kind.look(&journal, &[row(1, "b", 20.0), row(5, "a", 90.0), at_y(row(6, "a", 90.0))], 6).await;
    kind.look(&journal, &[at_y(row(7, "c", 90.0))], 7).await;
    let site_x = |log: &Log| log.lines().into_iter().filter(|line| line.contains(" x/* ")).collect::<Vec<_>>();
    journal.publish(WHOLE).await.unwrap();
    let mut expected = vec!["5 raised x/* 5-5.000001 1 x1 rows", "5.000001 cleared x/* 5-5.000001 1 x1 forgotten"];
    assert_eq!(site_x(&log), expected);
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(5, "b", 90.0)], 7).await;
    journal.publish(WHOLE).await.unwrap();
    expected.push("5.000002 raised x/* 5-5.000001 1 x1 rows");
    assert_eq!(site_x(&log)[..3], expected);
}

/// Otherwise each look would store the state again, or keep what no rule needs for ever.
#[tokio::test]
async fn what_a_rule_remembers_goes_with_the_rule() {
    let kind = Kind::new(HIGH).await;
    kind.set(r#"{"rules": [{"name": "low", "range": {"column": "value", "min": 10}}]}"#).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[row(1, "a", 5.0)], 1).await;
    journal.publish(WHOLE).await.unwrap();
    let before = newest(&objects).await;
    kind.set("{}").await;
    kind.look(&journal, &[], 2).await;
    assert_eq!(newest(&objects).await, before + 1);
    // Another process, which finds nothing to do.
    let journal = kind.journal(&objects, &log);
    kind.look(&journal, &[], 3).await;
    kind.look(&journal, &[row(1, "a", 5.0)], 3).await;
    assert_eq!(newest(&objects).await, before + 1);
    let state = journal.read(WHOLE).await.unwrap().state;
    assert!(state.series.values().all(|series| series.rules.is_empty()), "{state:?}");
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines()[1], "2 cleared x/a 1-1.000001 1 x1 change");
}

/// The time has come while no process looked at the part, and another process finds out.
#[tokio::test]
async fn a_deadline_that_a_process_left_is_found_by_looking_around() {
    let rule = "{name: r, settle: 1s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";
    let mut kind = Kind::new(rule).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let gone = kind.journal(&objects, &log);
    // Rows of the time of the test, whose clock is long after them.
    let looked = kind.rules.look(&gone, "shard-1", &kind.batch(&[row(1, "a", 0.0)]), &[], START + SECOND).await;
    assert!(matches!(looked, Ok(Looked::Stored { events: 0 })));
    kind.rules.journal = kind.journal(&objects, &log);
    kind.rules.looked_at = Mutex::default();
    // It could belong to a process that is there. If nobody has written it until the next time, it doesn't.
    kind.rules.look_around(true).await.unwrap();
    assert_eq!(log.lines(), [""; 0]);
    kind.rules.look_around(true).await.unwrap();
    assert_eq!(log.lines(), ["16 raised x/a 1-16 - x1 overdue"]);
    kind.rules.look_around(true).await.unwrap();
    kind.rules.on_time(now()).await.unwrap();
    assert_eq!(log.lines().len(), 1);
}

/// Nothing else would tell this process when it is time.
#[tokio::test]
async fn a_process_looks_at_the_clock_when_it_starts() {
    let (kind, _, log) = alone(ANSWERED, "{}").await;
    kind.look(&kind.rules.journal, &[row(1, "a", 0.0)], 1).await;
    lock(&kind.rules.due).clear();
    kind.rules.publish_left().await.unwrap();
    assert_eq!(log.lines(), ["16 raised x/a 1-16 - x1 overdue"]);
}

/// A row without its answer. Nobody waits for late rows.
const ANSWERED: &str = "{name: r, settle: 0s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";

/// The states of other processes would take the memory of all parts, and a request for each of them every minute.
#[tokio::test]
async fn a_part_of_another_process_is_looked_at_once_and_not_kept() {
    let (mut kind, objects, log) = alone(ANSWERED, "{}").await;
    let part = "shard-1";
    let theirs = kind.journal(&objects, &log);
    kind.rules.look(&theirs, part, &kind.batch(&[row(1, "a", 0.0)]), &[], START + SECOND).await.unwrap();
    // As in a process that hasn't looked at anything yet.
    (kind.rules.looked_at, kind.rules.due) = Default::default();
    for _ in 0..2 {
        kind.rules.look_around(true).await.unwrap();
    }
    // Its own look has made another state.
    kind.rules.look_around(true).await.unwrap();
    kind.rules.look_around(true).await.unwrap();
    assert_eq!(log.lines().len(), 1);
    assert_eq!(kind.rules.journal.number(part), 0, "the state is kept");
    lock(&kind.rules.due).insert(part.into(), 7);
    kind.rules.look_around(true).await.unwrap();
    assert_eq!(lock(&kind.rules.due).get(part), Some(&7), "it is looked at again");
}

/// Doesn't take the next so many events.
#[derive(Debug)]
struct Busy(AtomicUsize, Arc<Log>);

#[async_trait]
impl EventLog for Busy {
    async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        if self.0.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
            return Err(timelake::Error::Invalid("busy".into()).into());
        }
        self.1.append(id, rows).await
    }
}

/// No sender waits for an event that the clock has found, so nothing else would try it again.
#[tokio::test]
async fn an_event_of_the_clock_that_can_not_be_written_is_tried_again() {
    let mut kind = Kind::new(ANSWERED).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let busy = Arc::new(Busy(AtomicUsize::new(1), log.clone()));
    let id = kind.table.metadata().uuid().to_string();
    kind.rules.journal = Journal::new(objects, Path::from("rules"), id, busy, Arc::default());
    kind.look(&kind.rules.journal, &[row(1, "a", 0.0)], 1).await;
    assert!(kind.rules.on_time(START + 16 * SECOND).await.is_err());
    assert_eq!(log.lines(), [""; 0]);
    kind.rules.on_time(START + 16 * SECOND).await.unwrap();
    assert_eq!(log.lines(), ["16 raised x/a 1-16 - x1 overdue"]);
}
