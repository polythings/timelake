//! Commits that a rule failed on: what it catches up with, what it goes on without, and what it can't tell then.

use object_store::ObjectStoreExt;

use super::kinds::{Kind, Row, is_within, rows};
use super::limits::{HIGH, alone, fail, in_force, row, skipped};
use super::*;

/// Lets rule 0 fail until it goes on without the commit with `rows`, and nothing else is there to look at.
async fn give_up(kind: &Kind, id: &str, rows: &[Row]) {
    fail(kind, 0, u32::MAX);
    kind.commit(id, rows).await;
    for _ in 0..5 {
        kind.rules.look_at_clock(WHOLE, i64::MIN).await.unwrap();
    }
    fail(kind, 0, 0);
}

#[tokio::test]
async fn a_pipeline_looks_again_by_itself_once() {
    let (kind, _, log) = alone(HIGH, "{}").await;
    give_up(&kind, "one", &[row(1, "a", 90.0)]).await;
    kind.rules.on_time(START).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 0));
    // Another one isn't a failure that passes with a new process.
    give_up(&kind, "two", &[row(2, "b", 90.0)]).await;
    kind.rules.on_time(START).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 1));
}

#[tokio::test]
async fn at_most_a_hundred_commits_are_kept_and_the_others_counted() {
    let (kind, objects, _) = alone(HIGH, "{}").await;
    fail(&kind, 0, u32::MAX);
    for n in 0..103 {
        kind.rules.watch(WHOLE, &kind.batch(&[row(n, "a", 90.0)]), &["b".into()]).await.unwrap();
    }
    let files = async || objects.list(None).filter(|f| futures::future::ready(is_of_rows(f))).count().await;
    assert_eq!((skipped(&kind), files().await), (103, 100));
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((skipped(&kind), files().await), (103, 100));
    fail(&kind, 0, 0);
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((skipped(&kind), files().await), (3, 0), "nobody knows which three these are");
    kind.rules.retry(WHOLE, Otherwise::Forget).await.unwrap();
    assert_eq!(skipped(&kind), 0);
}

/// The limit has made the state forget the series, whose newest row was later than the one that the rule failed on.
#[tokio::test]
async fn a_retry_judges_no_old_row_of_a_forgotten_series() {
    let (kind, _, log) = alone(HIGH, "{max_rule_series: 2}").await;
    give_up(&kind, "one", &[row(1, "a", 90.0)]).await;
    for (time, device) in [(2, "a"), (3, "b"), (4, "c"), (5, "d")] {
        kind.commit(device, &[row(time, device, 20.0)]).await;
    }
    let state = kind.rules.journal.read(WHOLE).await.unwrap().state;
    assert!(state.series.len() < 4 && state.whole.border >= Some(2), "no series was forgotten");
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((log.lines(), skipped(&kind)), (vec![], 0));
}

/// A wait counts from when the row came, not from when the rule could look at it.
#[tokio::test]
async fn a_rule_that_catches_up_waits_no_longer_than_without_the_failure() {
    let rule = "{name: r, settle: 10m, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}}";
    let (kind, _, log) = alone(rule, "{}").await;
    fail(&kind, 0, 3);
    let an_hour_ago = Utc::now().timestamp_micros() - 3600 * SECOND;
    let rows = kind.batch(&[row(1, "a", 0.0)]);
    kind.rules.look(&kind.rules.journal, WHOLE, &rows, &["one".into()], an_hour_ago).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (0, 1));
    kind.rules.look_at_clock(WHOLE, i64::MIN).await.unwrap();
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 0));
}

fn is_of_rows(file: &object_store::Result<object_store::ObjectMeta>) -> bool {
    file.as_ref().unwrap().location.as_ref().contains("/rows/")
}

#[tokio::test]
async fn what_a_rule_failed_on_goes_with_the_rule() {
    let (kind, objects, log) = alone(HIGH, "{}").await;
    give_up(&kind, "one", &[row(1, "a", 90.0)]).await;
    let mut other = Kind::new("{name: other, range: {column: value, max: 80}}").await;
    other.rules.journal = kind.journal(&objects, &log);
    other.rules.watch(WHOLE, &kind.batch(&[row(2, "a", 90.0)]), &["two".into()]).await.unwrap();
    assert_eq!(skipped(&other), 0);
    assert!(!objects.list(None).any(async |file| is_of_rows(&file)).await, "the file with the rows is left");
}

/// Another process has looked again. The running one learns that when it looks around, also without new rows.
#[tokio::test]
async fn a_retry_elsewhere_ends_the_count_of_a_running_process() {
    let (kind, objects, log) = alone(HIGH, "{}").await;
    give_up(&kind, "one", &[row(1, "a", 90.0)]).await;
    let mut other = Kind::new(HIGH).await;
    other.rules.journal = kind.journal(&objects, &log);
    assert_eq!(other.rules.retry_all(Otherwise::Keep).await.unwrap(), 0);
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 1));
    for _ in 0..2 {
        kind.rules.look_around(true).await.unwrap();
    }
    assert_eq!(skipped(&kind), 0);
}

/// It isn't the storage that fails, or the state couldn't be stored either.
#[tokio::test]
async fn a_file_with_rows_that_nobody_can_read_holds_up_no_commit() {
    let (kind, objects, log) = alone(HIGH, "{}").await;
    fail(&kind, 0, 3);
    kind.commit("one", &[row(1, "a", 90.0)]).await;
    let files: Vec<_> = objects.list(None).filter(|f| futures::future::ready(is_of_rows(f))).collect().await;
    objects.put(&files[0].as_ref().unwrap().location, "nonsense".into()).await.unwrap();
    for n in 2..7 {
        kind.commit(&n.to_string(), &[row(n, "b", 90.0)]).await;
    }
    assert_eq!((log.lines().len(), skipped(&kind)), (1, 1));
    assert!(log.lines()[0].starts_with("2 raised x/b "), "{:?}", log.lines());
    let known = kind.rules.journal.read(WHOLE).await.unwrap();
    let reason = &known.state.whole.skipped[0].reason;
    assert!(reason.contains("can't be read"), "{reason}");
}

/// The rule has found something, and its event can't be made: an error outside of any rule.
#[tokio::test]
async fn events_that_can_not_be_made_hold_up_no_commit() {
    let (mut kind, _, log) = alone(HIGH, "{}").await;
    let nothing = Arc::new(timelake::arrow::datatypes::Schema::empty());
    let schema = std::mem::replace(&mut kind.rules.events.schema, nothing.clone());
    for n in 1..8 {
        kind.commit(&n.to_string(), &[row(n, "a", 90.0)]).await;
        assert_eq!((log.lines().len(), skipped(&kind)), (0, usize::try_from(n).unwrap()));
    }
    let known = kind.rules.journal.read(WHOLE).await.unwrap();
    assert!(!known.state.whole.waits(None), "it tries them again forever");
    kind.rules.journal.keep(WHOLE, known);
    kind.rules.events.schema = schema;
    assert_eq!(kind.rules.retry_all(Otherwise::Keep).await.unwrap(), 0);
    assert_eq!(log.lines(), ["1 raised x/a 1-1.000001 1 x1 rows"]);
    // And if it stays as it is, they can be given up.
    kind.rules.events.schema = nothing;
    kind.commit("cleared", &[row(9, "a", 20.0)]).await;
    assert_eq!(skipped(&kind), 1);
    assert_eq!(kind.rules.retry_all(Otherwise::Forget).await.unwrap(), 0);
}

/// The clock's work fails for one rule. The other one's is done, and the first one's later.
#[tokio::test]
async fn a_clock_that_fails_for_a_rule_is_looked_at_again() {
    let of =
        |name| format!("{{name: {name}, settle: 1s, expected: {{start: value > 1, expect: value < 1, within: 5s}}}}");
    let (kind, _, log) = alone(&[of("one"), of("two")].join(", "), "{}").await;
    kind.rules.in_force().readings[0].clock_failures.store(1, Ordering::SeqCst);
    let journal = &kind.rules.journal;
    kind.look(journal, &[row(1, "a", 5.0)], 1).await;
    kind.look(journal, &[], 100).await;
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.keys(), ["two x/a raised"]);
    let due = lock(&kind.rules.due)[WHOLE];
    assert_eq!(due, START + 110 * SECOND);
    kind.rules.look(journal, WHOLE, &[], &[], due).await.unwrap();
    journal.publish(WHOLE).await.unwrap();
    assert_eq!(log.keys(), ["one x/a raised", "two x/a raised"]);
}

/// The answer is in the commit that the rule went on without. Whether there was one, only that commit can tell.
#[tokio::test]
async fn the_clock_does_not_tell_what_a_missed_commit_could_deny() {
    for late_rows in ["ignore", "count"] {
        let rule = "settle: 1s, expected: {start: value = 1, expect: value = 2, within: 15s}";
        let (kind, _, log) = alone(&format!("{{name: r, late_rows: {late_rows}, {rule}}}"), "{}").await;
        let journal = &kind.rules.journal;
        kind.look(journal, &[row(1, "a", 1.0)], 1).await;
        fail(&kind, 0, u32::MAX);
        kind.look(journal, &[row(5, "a", 2.0)], 5).await;
        for _ in 0..5 {
            kind.look(journal, &[], 5).await;
        }
        fail(&kind, 0, 0);
        kind.look(journal, &[], 1_000).await;
        journal.publish(WHOLE).await.unwrap();
        assert_eq!((log.lines(), skipped(&kind)), (vec![], 1), "{late_rows}");
        // The next wait has nothing to do with it.
        kind.look(journal, &[row(100, "a", 1.0)], 1_000).await;
        kind.look(journal, &[], 1_001).await;
        journal.publish(WHOLE).await.unwrap();
        let expected = ["115 raised x/a 100-115 - x1 overdue"];
        assert_eq!((&log.lines()[..], skipped(&kind)), (&expected.map(String::from)[..], 1), "{late_rows}");
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        assert_eq!((log.lines().len(), skipped(&kind)), (1, 0), "{late_rows}");
    }
}

/// The same once there is no record of the commit any more: the rule comes too late to its rows, or never looks at them.
#[tokio::test]
async fn the_clock_does_not_tell_what_a_commit_could_deny_that_is_gone() {
    let answer = "settle: 1s, expected: {start: value = 1, expect: value = 2, within: 15s}";
    for (per, otherwise) in
        [("per: [site], ", Otherwise::Keep), ("per: [site], ", Otherwise::Forget), ("", Otherwise::Forget)]
    {
        let (kind, _, log) = alone(&format!("{{name: r, {per}{answer}}}"), "{}").await;
        kind.commit("one", &[row(1, "a", 1.0)]).await;
        fail(&kind, 0, u32::MAX);
        kind.commit("two", &[row(5, "a", 2.0)]).await;
        for _ in 0..5 {
            kind.rules.look_at_clock(WHOLE, i64::MIN).await.unwrap();
        }
        if otherwise == Otherwise::Keep {
            fail(&kind, 0, 0);
            // Another group: the rule has gone on, so the rows that it missed are late.
            let other = Row { site: "y", ..row(6, "a", 3.0) };
            kind.commit("three", &[other]).await;
        }
        kind.rules.retry(WHOLE, otherwise).await.unwrap();
        fail(&kind, 0, 0);
        // `settle` is over.
        let later = || Utc::now().timestamp_micros() + 60 * SECOND;
        kind.rules.look(&kind.rules.journal, WHOLE, &[], &[], later()).await.unwrap();
        kind.rules.publish(WHOLE).await.unwrap();
        assert_eq!((log.lines(), skipped(&kind)), (vec![], 0), "{per}{otherwise:?}");
        // The next wait is one again.
        kind.commit("four", &[row(100, "a", 1.0)]).await;
        kind.rules.look(&kind.rules.journal, WHOLE, &[], &[], later()).await.unwrap();
        kind.rules.publish(WHOLE).await.unwrap();
        assert_eq!(log.lines().len(), 1, "{per}{otherwise:?}");
    }
}

/// A run of bad rows isn't one if the rule has missed what came between them.
#[tokio::test]
async fn a_missed_commit_ends_a_run_that_was_no_incident() {
    let range = "range: {column: value, max: 80, count: 2}";
    for (rule, retries) in
        [(format!("{{name: r, {range}}}"), false), (format!("{{name: r, per: [site], {range}}}"), true)]
    {
        let (kind, _, log) = alone(&rule, "{}").await;
        kind.commit("one", &[row(1, "a", 90.0)]).await;
        give_up(&kind, "two", &[row(2, "a", 20.0)]).await;
        kind.commit("three", &[row(3, "a", 90.0)]).await;
        assert_eq!(log.lines(), [""; 0], "{rule}");
        kind.commit("four", &[row(4, "a", 90.0)]).await;
        assert_eq!(
            log.lines(),
            ["4 raised x/a 3-4.000001 2 x1 rows".replace("x/a", if retries { "x/*" } else { "x/a" })]
        );
        // The missing row is late now, and says so.
        let before = kind.rules.counters.snapshot().rule_skips;
        kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
        assert_eq!((log.lines().len(), skipped(&kind)), (1, 0), "{rule}");
        assert_eq!(kind.rules.counters.snapshot().rule_skips, before + 1, "{rule}");
    }
}

/// The same if nobody ever looks at the commit.
#[tokio::test]
async fn a_commit_that_is_given_up_ends_a_run_too() {
    for per in ["", "per: [site], "] {
        let rule = format!("{{name: r, {per}range: {{column: value, max: 80, count: 2}}}}");
        let (kind, _, log) = alone(&rule, "{}").await;
        kind.commit("one", &[row(1, "a", 90.0)]).await;
        give_up(&kind, "two", &[row(2, "a", 20.0)]).await;
        fail(&kind, 0, 1);
        kind.rules.retry(WHOLE, Otherwise::Forget).await.unwrap();
        assert_eq!(skipped(&kind), 0);
        kind.commit("three", &[row(3, "a", 90.0)]).await;
        assert_eq!(log.lines(), [""; 0], "{rule}");
        kind.commit("four", &[row(4, "a", 90.0)]).await;
        assert_eq!(log.lines().len(), 1, "{rule}");
    }
}

/// The table has lost a column of the only rule. Returns the rule as it was.
fn set_aside(kind: &mut Kind) -> ReadingRule {
    let in_force = in_force(kind);
    let reading = in_force.readings.pop().unwrap();
    let variant = reading.variants.all().next().cloned();
    in_force.set_aside.insert(reading.name.clone(), SetAside { variant, misses_rows: true });
    reading
}

/// The table has lost a column of the rule for a while. What came meanwhile can end a run or a wait, also in a group.
#[tokio::test]
async fn what_came_while_a_rule_had_no_columns_ends_a_run_and_a_wait() {
    let range = "range: {column: value, max: 80, count: 2}";
    let answer = "settle: 1s, expected: {start: value = 90, expect: value = 20, within: 15s}";
    for (rule, name) in [range, answer]
        .iter()
        .flat_map(|rule| [(format!("{{name: r, {rule}}}"), "a"), (format!("{{name: r, per: [site], {rule}}}"), "*")])
    {
        for misses in [false, true] {
            let (mut kind, _, log) = alone(&rule, "{}").await;
            let journal = kind.journal(&Arc::default(), &log);
            kind.look(&journal, &[row(1, "a", 90.0)], 1).await;
            let reading = set_aside(&mut kind);
            assert!(kind.rules.look_at_rows());
            if misses {
                kind.look(&journal, &[row(2, "a", 20.0)], 2).await;
            }
            in_force(&mut kind).set_aside.clear();
            in_force(&mut kind).readings.push(reading);
            kind.look(&journal, &[], 1_000).await;
            if rule.contains("range") {
                kind.look(&journal, &[row(3, "a", 90.0)], 1_000).await;
            }
            journal.publish(WHOLE).await.unwrap();
            let raised = if misses { vec![] } else { vec![format!("r x/{name} raised")] };
            assert_eq!(log.keys(), raised, "{rule}");
            // It is a rule like any other again.
            kind.look(&journal, &[row(2_000, "a", 90.0), row(2_001, "a", 90.0)], 2_001).await;
            kind.look(&journal, &[], 9_000).await;
            journal.publish(WHOLE).await.unwrap();
            assert!(!log.keys().is_empty(), "{rule}");
        }
    }
}

/// An incident of a rule without its columns ends as any other when its series is forgotten.
#[tokio::test]
async fn an_incident_of_a_rule_without_its_columns_is_cleared_when_its_series_is_forgotten() {
    let (mut kind, _, log) = alone(HIGH, "{max_rule_series: 2}").await;
    kind.commit("one", &[row(1, "a", 90.0)]).await;
    set_aside(&mut kind);
    // Those with an incident are the last to go, so there is no place for any.
    kind.rules.source.most_series = 0;
    let journal = &kind.rules.journal;
    kind.look(journal, &[row(2, "b", 20.0)], 2).await;
    journal.publish(WHOLE).await.unwrap();
    let lines = log.lines();
    assert_eq!(lines.len(), 2, "{lines:#?}");
    assert!(lines[1].contains(" cleared x/a ") && lines[1].ends_with(" forgotten"), "{lines:#?}");
}

/// A process ended between storing the rows and the state that refers to them. Files that a state refers to stay,
/// and so do new ones: somebody may be about to store that state.
#[tokio::test]
async fn rows_that_no_state_refers_to_are_deleted_after_a_day() {
    let (kind, objects, _) = alone(HIGH, "{}").await;
    give_up(&kind, "one", &[row(1, "a", 90.0)]).await;
    let journal = &kind.rules.journal;
    journal.put_rows(WHOLE, "left", &kind.batch(&[row(2, "a", 90.0)])).await.unwrap();
    // Nobody has a state of this part.
    journal.put_rows("other", "left", &kind.batch(&[row(2, "a", 90.0)])).await.unwrap();
    let files = async || objects.list(None).filter(|f| futures::future::ready(is_of_rows(f))).count().await;
    let in_hours = |hours: i64| Utc::now() + chrono::TimeDelta::hours(hours);
    kind.rules.look_around_at(true, in_hours(23)).await.unwrap();
    assert_eq!(files().await, 3);
    kind.rules.look_around_at(true, in_hours(25)).await.unwrap();
    assert_eq!(files().await, 1);
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert_eq!((skipped(&kind), files().await), (0, 0), "the file with the rows was gone");
}

/// Rows that a rule never looks at are counted, whether somebody gives them up or there is no place for them.
#[tokio::test]
async fn rows_that_are_given_up_are_counted() {
    let (kind, _, _) = alone(HIGH, "{}").await;
    let counted = || kind.rules.counters.snapshot().rule_skips;
    give_up(&kind, "one", &[row(1, "a", 90.0), row(2, "a", 90.0)]).await;
    assert_eq!(counted(), 0);
    fail(&kind, 0, 1);
    kind.rules.retry(WHOLE, Otherwise::Forget).await.unwrap();
    assert_eq!((counted(), skipped(&kind)), (2, 0));
    fail(&kind, 0, u32::MAX);
    for n in 0..102 {
        kind.rules.watch(WHOLE, &kind.batch(&[row(n + 3, "a", 90.0)]), &["b".into()]).await.unwrap();
    }
    assert_eq!((counted(), skipped(&kind)), (4, 102));
}

/// Until it has looked at the commit, the rule is one of those that fail.
#[tokio::test]
async fn a_rule_that_goes_on_without_a_commit_is_a_failing_one() {
    let (kind, _, _) = alone(HIGH, "{}").await;
    let failing = || kind.rules.counters.snapshot().failing_rules;
    fail(&kind, 0, 3);
    kind.commit("one", &[row(1, "a", 90.0)]).await;
    assert!(failing().is_empty(), "the failure can still pass");
    give_up(&kind, "two", &[row(2, "a", 90.0)]).await;
    assert!(failing()["high"].starts_with("it goes on without 2 commits that it failed on: "), "{:?}", failing());
    kind.rules.retry(WHOLE, Otherwise::Keep).await.unwrap();
    assert!(failing().is_empty());
}

/// A rule of any kind goes on without some commits, and looks at them in the end. Whatever it can't tell, it raises no
/// event at a time at which it would have found no incident with all rows.
async fn nothing_wrong_is_raised(seeds: std::ops::Range<u64>) {
    let answer = "settle: 20s, expected: {start: kind = 'cmd', expect: kind = 'ok', within: 15s}";
    let mut raised = 0;
    for (rule, devices) in [
        ("{name: r, settle: 20s, too_often: {when: kind = 'cmd', count: 3, within: 10s}}".to_string(), 1),
        ("{name: r, late_rows: count, settle: 20s, too_often: {count: 3, within: 10s}}".into(), 2),
        (format!("{{name: r, {answer}}}"), 1),
        (format!("{{name: r, per: [site], {answer}}}"), 4),
        ("{name: r, per: [site], range: {column: value, max: 80, count: 3, for: 4s}}".into(), 4),
        ("{name: r, range: {column: value, max: 80, for: 9s}}".into(), 2),
        ("{name: r, rate_of_change: {column: value, max: 20, per: 1s}}".into(), 2),
        ("{name: r, per: [site], flatline: {column: value, for: 10s}}".into(), 4),
        ("{name: r, sql: {when: value > 80, count: 2, column: value}}".into(), 2),
    ] {
        let kind = Kind::new(&rule).await;
        for seed in seeds.clone() {
            let mut rng = StdRng::seed_from_u64(seed);
            let all = [("x", "a"), ("x", "b"), ("x", "c"), ("y", "a")];
            let rows = rows(&mut rng, &all[..devices]);
            raised += is_within(&kind, &rows, &mut rng, &format!("{rule} {seed}")).await;
        }
    }
    assert!(raised > 100, "{raised}");
}

#[tokio::test]
async fn nothing_is_raised_that_a_missed_commit_would_deny() {
    nothing_wrong_is_raised(0..12).await;
}

#[tokio::test]
#[ignore = "takes minutes"]
async fn nothing_is_raised_that_a_missed_commit_would_deny_with_many_seeds() {
    nothing_wrong_is_raised(0..400).await;
}

/// What another process left can wait for a row that this one gets first, or with one of the next commits.
#[tokio::test]
async fn the_first_commit_after_a_start_ends_no_wait_of_before() {
    let rule = "{name: r, expected: {start: value > 1, expect: value < 1, within: 5s}}";
    let (kind, _, log) = alone(rule, "{}").await;
    kind.look(&kind.rules.journal, &[row(1, "a", 5.0)], 1).await;
    assert_eq!(kind.rules.from(), i64::MIN, "nobody has looked with this clock");
    kind.commit("first", &[row(2, "b", 1.0)]).await;
    assert_eq!(log.lines(), [""; 0]);
    kind.commit("second", &[row(3, "a", 0.0)]).await;
    kind.look(&kind.rules.journal, &[], 1_000_000_000).await;
    kind.rules.publish(WHOLE).await.unwrap();
    assert_eq!(log.lines(), [""; 0]);
}

/// The state stays small, however many commits are lost, and what is far from them isn't hidden.
#[test]
fn the_times_of_lost_commits_are_kept_apart_up_to_a_limit() {
    let rule: Arc<str> = "r".into();
    let mut whole = state::Whole::default();
    let mut lose = |first: i64, last: i64| {
        whole.lose(&state::Skipped {
            rule: Some(rule.clone()),
            file: String::new(),
            at: 0,
            tries: 0,
            went_on: false,
            batches: vec![],
            times: Some((first, last)),
            rows: 1,
            reason: String::new(),
            key: None,
        });
        let hides = |time: i64| whole.has_lost_for(&rule, (time, time));
        (0..25_000).step_by(5).filter(|time| hides(*time)).collect::<Vec<_>>()
    };
    let mut expected = vec![];
    for n in (0..20).rev() {
        expected.splice(0..0, [n * 1_000, n * 1_000 + 5, n * 1_000 + 10]);
        assert_eq!(lose(n * 1_000, n * 1_000 + 10), expected);
    }
    // One that touches another adds no span.
    let place = expected.iter().position(|time| *time == 7_010).unwrap() + 1;
    expected.splice(place..place, [7_015, 7_020]);
    assert_eq!(lose(7_005, 7_020), expected);
    // One span too many: the two that are the nearest to each other become one, with what is between them.
    let place = expected.iter().position(|time| *time == 5_010).unwrap() + 1;
    expected.splice(place..place, (5_015..=5_050).step_by(5));
    assert_eq!(lose(5_040, 5_050), expected);
}

/// A row with the time of the newest one that was lost can have come before it. If nobody knows the times of the rows,
/// they can be as far ahead of the commit as a row may be that rules look at.
#[test]
fn a_lost_commit_counts_up_to_its_newest_row() {
    let rule: Arc<str> = "r".into();
    for times in [Some((10, 20)), None] {
        let mut whole = state::Whole::default();
        whole.lose(&state::Skipped {
            rule: Some(rule.clone()),
            file: String::new(),
            at: if times.is_some() { 0 } else { 20 - 3_600_000_000 },
            tries: 0,
            went_on: false,
            batches: vec![],
            times,
            rows: 1,
            reason: String::new(),
            key: None,
        });
        assert_eq!([19, 20, 21].map(|last| whole.has_lost_after(&rule, last)), [true, true, false]);
        assert_eq!([19, 20, 21].map(|began| whole.has_lost_for(&rule, (began, 90))), [true, true, false]);
    }
}
