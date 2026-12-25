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

/// Lets one of the rules fail the next `times` times that it looks at rows.
pub(super) fn fail(kind: &Kind, rule: usize, times: u32) {
    kind.rules.readings[rule].failures.store(times, Ordering::SeqCst);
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
    let all = known.state.series.values().filter_map(|series| series.rules["all"].waits.as_ref());
    let remembered: usize = all.map(|waits| waits.hashes.len()).sum();
    assert!((1..=20).contains(&remembered), "{remembered}");
    assert_eq!(log.keys().len(), 4);
}

#[tokio::test]
async fn a_rule_for_missing_data_that_fails_keeps_no_other_from_looking() {
    let rules = "{name: fails, missing_data: {after: 1h}}, {name: silent, missing_data: {after: 1h}}";
    let (mut kind, _, log) = alone(rules, "{}").await;
    // There is no such column, so it panics.
    kind.rules.missing.as_mut().unwrap().rules[0].per = Some(vec![99]);
    let options = AppendOptions { batch_id: Some("one".into()), ..AppendOptions::default() };
    kind.table.append(&kind.batch(&[row(1, "a", 0.0)]), options).await.unwrap();
    for _ in 0..2 {
        let Err(AppendError::Retry(error)) = kind.rules.sweep(i64::MIN).await else { panic!("no error") };
        assert!(error.to_string().contains("\"fails\""), "{error}");
        assert_eq!(log.keys(), ["silent x/a raised"]);
    }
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

/// Otherwise each look would store the state again, or keep what no rule needs for ever.
#[tokio::test]
async fn what_a_rule_remembers_goes_with_the_rule() {
    let with = Kind::new(&format!("{HIGH}, {{name: low, range: {{column: value, min: 10}}}}")).await;
    let without = Kind::new(HIGH).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    let journal = with.journal(&objects, &log);
    with.look(&journal, &[row(1, "a", 5.0)], 1).await;
    journal.publish(WHOLE).await.unwrap();
    let before = states(&objects).await;
    // Another process, with the new configuration.
    let journal = with.journal(&objects, &log);
    without.look(&journal, &[], 2).await;
    without.look(&journal, &[row(1, "a", 5.0)], 2).await;
    assert_eq!(states(&objects).await, before, "nothing new was found");
    without.look(&journal, &[row(3, "a", 5.0)], 3).await;
    let state = journal.read(WHOLE).await.unwrap().state;
    assert!(state.series.values().all(|series| series.rules.is_empty()), "{state:?}");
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
