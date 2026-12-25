//! What happens when a rule fails, when there are more series than may be remembered, and when a rule is gone.

use super::kinds::{Kind, Log, Row};
use super::*;

fn row(time: i64, device: &'static str, value: f64) -> Row {
    Row { time, arrives: time, site: "x", device, kind: "cmd", value }
}

/// The numbers of the states that `objects` has.
async fn states(objects: &InMemory) -> usize {
    objects.list(None).count().await
}

const HIGH: &str = "{name: high, range: {column: value, max: 80}}";

#[tokio::test]
async fn a_rule_that_fails_is_left_out_alone_and_looks_again() {
    let often = "{name: often, late_rows: count, too_often: {count: 2, within: 1h}}";
    let mut kind = Kind::new(&format!("{HIGH}, {often}")).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    kind.rules.journal = kind.journal(&objects, &log);
    let fail = |kind: &Kind, rule: usize, times| kind.rules.readings[rule].failures.store(times, Ordering::SeqCst);

    // It is tried three times.
    fail(&kind, 0, 2);
    kind.commit("one", &[row(1, "a", 90.0)]).await;
    assert_eq!(log.lines().len(), 1);
    assert_eq!(kind.rules.counters.snapshot().rule_skipped_commits, 0);

    fail(&kind, 0, 3);
    fail(&kind, 1, 3);
    kind.commit("two", &[row(2, "b", 95.0), row(3, "b", 96.0)]).await;
    assert_eq!(log.lines().len(), 1, "both failed");
    assert_eq!(kind.rules.counters.snapshot().rule_skipped_commits, 2);

    // Later rows count, whatever became of those before.
    kind.commit("three", &[row(4, "c", 97.0)]).await;
    assert_eq!(log.lines().len(), 2);

    // It fails again, and is still remembered.
    fail(&kind, 0, 1);
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!(kind.rules.counters.snapshot().rule_skipped_commits, 1);
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!(kind.rules.counters.snapshot().rule_skipped_commits, 0);
    let mut raised: Vec<_> = log.keys();
    raised.sort();
    assert_eq!(raised, ["high x/a raised", "high x/b raised", "high x/c raised", "often x/b raised"]);

    // Nothing is left to do, and nothing is found twice.
    let before = states(&objects).await;
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((log.lines().len(), states(&objects).await), (4, before));
}

#[tokio::test]
async fn a_commit_that_is_gone_from_the_history_stays_until_somebody_says_so() {
    let mut kind = Kind::new(HIGH).await;
    let (objects, log) = (Arc::new(InMemory::new()), Arc::<Log>::default());
    kind.rules.journal = kind.journal(&objects, &log);
    kind.rules.readings[0].failures.store(3, Ordering::SeqCst);
    // Never appended under this id.
    kind.rules.watch(WHOLE, &kind.batch(&[row(1, "a", 90.0)]), &["gone".into()]).await.unwrap();
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!(kind.rules.counters.snapshot().rule_skipped_commits, 1);
    kind.rules.retry(WHOLE, Otherwise::Forget).await.unwrap();
    assert_eq!(kind.rules.counters.snapshot().rule_skipped_commits, 0);
    assert_eq!(log.lines(), [""; 0]);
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
