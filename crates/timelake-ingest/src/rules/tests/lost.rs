//! What a rule can't tell since nobody ever looks at some commits: there was no place for them, or somebody has given
//! them up. And what it can tell all the same.

use super::kinds::{Kind, Log, Row};
use super::limits::{HIGH, alone, fail, row, skipped};
use super::*;

/// A row with 1 has to be followed by one with 2 within 15 seconds.
fn answer(more: &str) -> String {
    format!("{{name: r, settle: 1s, {more}expected: {{start: value = 1, expect: value = 2, within: 15s}}}}")
}

const LATE: [&str; 2] = ["", "late_rows: count, "];

async fn retry(kind: &Kind, otherwise: Otherwise, second: i64) {
    let look = Look { rows: &[], batches: &[], now: START + second * SECOND, from: i64::MIN, retry: Some(otherwise) };
    kind.rules.look_from(&kind.rules.journal, WHOLE, look).await.unwrap();
}

/// What the clock ends long after everything else.
async fn in_the_end(kind: &Kind, log: &Log) -> Vec<String> {
    kind.look(&kind.rules.journal, &[], 9_000).await;
    kind.rules.journal.publish(WHOLE).await.unwrap();
    log.keys().into_iter().filter(|key| key.starts_with("r ")).collect()
}

/// Lets the rules in `failing` fail on a commit with `rows` until they go on without it.
async fn give_up(kind: &Kind, failing: &[usize], rows: &[Row], second: i64) {
    for rule in failing {
        fail(kind, *rule, u32::MAX);
    }
    kind.look(&kind.rules.journal, rows, second).await;
    for _ in 0..5 {
        kind.look(&kind.rules.journal, &[], second).await;
    }
}

/// Lets rule 0 fail on as many old commits of another device as there is place for, and then on each of `lost`.
async fn lose(kind: &Kind, lost: &[Row]) {
    fail(kind, 0, u32::MAX);
    for n in 0..100 {
        kind.look(&kind.rules.journal, &[row(n - 1_000, "z", 0.0)], 2).await;
    }
    for lost in lost {
        kind.look(&kind.rules.journal, std::slice::from_ref(lost), lost.arrives.max(2)).await;
    }
    fail(kind, 0, 0);
}

/// The rule goes on without a commit that it can still look at. What it waits for goes on, too.
#[tokio::test]
async fn a_wait_goes_on_beside_a_commit_that_is_kept() {
    for late in LATE {
        let (kind, _, log) = alone(&answer(late), "{}").await;
        kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 1).await;
        give_up(&kind, &[0], &[row(3, "a", 3.0)], 4).await;
        fail(&kind, 0, 0);
        kind.look(&kind.rules.journal, &[], 5).await;
        retry(&kind, Otherwise::Keep, 6).await;
        assert_eq!(skipped(&kind), 0);
        assert_eq!(in_the_end(&kind, &log).await, ["r x/a raised"], "{late}");
    }
}

/// The answer is in a commit that somebody gives up.
#[tokio::test]
async fn giving_up_a_commit_ends_the_waits_that_it_could_end() {
    for late in LATE {
        let (kind, _, log) = alone(&answer(late), "{}").await;
        kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 1).await;
        give_up(&kind, &[0], &[row(5, "a", 2.0)], 5).await;
        retry(&kind, Otherwise::Forget, 6).await;
        assert_eq!(skipped(&kind), 0);
        assert_eq!(in_the_end(&kind, &log).await, [""; 0], "{late}");
    }
}

/// The same if the look fails in which the commit is given up: another rule's event can't be made.
#[tokio::test]
async fn giving_up_a_commit_in_a_look_that_fails_ends_the_waits_that_it_could_end() {
    for late in LATE {
        let (mut kind, _, log) = alone(&format!("{}, {HIGH}", answer(late)), "{}").await;
        kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 1).await;
        give_up(&kind, &[0, 1], &[row(5, "a", 2.0), row(5, "b", 90.0)], 5).await;
        assert_eq!(skipped(&kind), 2);
        fail(&kind, 1, 0);
        let nothing = Arc::new(timelake::arrow::datatypes::Schema::empty());
        let schema = std::mem::replace(&mut kind.rules.events.schema, nothing);
        retry(&kind, Otherwise::Forget, 6).await;
        kind.rules.events.schema = schema;
        assert_eq!(skipped(&kind), 0);
        assert_eq!(in_the_end(&kind, &log).await, [""; 0], "{late}");
        assert_eq!(log.keys(), [""; 0], "the event could be made");
    }
}

/// The commit that somebody gives up is about another time.
#[tokio::test]
async fn giving_up_a_commit_ends_no_other_wait() {
    for late in LATE {
        let (kind, _, log) = alone(&answer(late), "{}").await;
        give_up(&kind, &[0], &[row(-300, "b", 2.0)], 1).await;
        fail(&kind, 0, 0);
        kind.look(&kind.rules.journal, &[row(10, "a", 1.0)], 10).await;
        fail(&kind, 0, u32::MAX);
        retry(&kind, Otherwise::Forget, 11).await;
        assert_eq!(skipped(&kind), 0);
        assert_eq!(in_the_end(&kind, &log).await, ["r x/a raised"], "{late}");
    }
}

/// Of two commits that there was no place for, the second one has the answer.
#[tokio::test]
async fn each_commit_that_there_is_no_place_for_can_have_the_answer() {
    for late in LATE {
        for lost in [&[row(-50, "b", 0.0), row(5, "a", 2.0)], &[row(5, "a", 2.0), row(-50, "b", 0.0)]] {
            let (kind, _, log) = alone(&answer(late), "{}").await;
            kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 1).await;
            lose(&kind, lost).await;
            retry(&kind, Otherwise::Keep, 6).await;
            assert_eq!(skipped(&kind), 2);
            assert_eq!(in_the_end(&kind, &log).await, [""; 0], "{late}{lost:?}");
        }
    }
}

/// An answer after the deadline would be none, whether or not somebody could still look at it.
#[tokio::test]
async fn a_commit_that_there_is_no_place_for_hides_nothing_before_it() {
    for late in LATE {
        // The clock acts so late that the commit is lost before.
        let rule = answer(late).replace("settle: 1s", "settle: 2000s");
        let (kind, _, log) = alone(&rule, "{}").await;
        kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 1).await;
        lose(&kind, &[row(500, "b", 2.0)]).await;
        retry(&kind, Otherwise::Keep, 501).await;
        assert_eq!(skipped(&kind), 1);
        assert_eq!(in_the_end(&kind, &log).await, ["r x/a raised"], "{late}");
    }
}

/// All rules have failed at once, and the answer is in a commit that there was no place for.
#[tokio::test]
async fn a_commit_that_all_rules_failed_on_can_have_the_answer() {
    for (late, answered) in LATE.into_iter().flat_map(|late| [(late, false), (late, true)]) {
        let (mut kind, _, log) = alone(&format!("{}, {HIGH}", answer(late)), "{}").await;
        if answered {
            kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 1).await;
        }
        let nothing = Arc::new(timelake::arrow::datatypes::Schema::empty());
        let schema = std::mem::replace(&mut kind.rules.events.schema, nothing);
        for n in 0..100 {
            kind.look(&kind.rules.journal, &[row(n - 1_000, "z", 90.0)], 2).await;
        }
        kind.look(&kind.rules.journal, &[row(5, "a", 2.0), row(5, "b", 90.0)], 5).await;
        kind.rules.events.schema = schema;
        retry(&kind, Otherwise::Keep, 6).await;
        assert_eq!(skipped(&kind), 1);
        if !answered {
            // This wait begins after the commit.
            kind.look(&kind.rules.journal, &[row(7, "a", 1.0)], 7).await;
        }
        let expected = if answered { vec![] } else { vec!["r x/a raised"] };
        assert_eq!(in_the_end(&kind, &log).await, expected, "{late}");
    }
}

/// The row between two bad ones is in a commit that there was no place for, and the rule fails on the second of them,
/// too, though only once.
#[tokio::test]
async fn a_run_begins_anew_after_a_commit_that_there_is_no_place_for() {
    for per in ["", "per: [site], "] {
        let rule = format!("{{name: r, {per}range: {{column: value, max: 80, count: 2}}}}");
        let (kind, _, log) = alone(&rule, "{}").await;
        kind.look(&kind.rules.journal, &[row(1, "a", 90.0)], 1).await;
        lose(&kind, &[row(2, "a", 20.0)]).await;
        retry(&kind, Otherwise::Keep, 3).await;
        fail(&kind, 0, 3);
        kind.look(&kind.rules.journal, &[row(3, "a", 90.0)], 3).await;
        kind.look(&kind.rules.journal, &[], 4).await;
        kind.rules.journal.publish(WHOLE).await.unwrap();
        assert_eq!((log.keys(), skipped(&kind)), (vec![], 1), "{per}");
        // The second one counts.
        kind.look(&kind.rules.journal, &[row(5, "a", 90.0)], 5).await;
        assert_eq!(in_the_end(&kind, &log).await.len(), 1, "{per}");
    }
}

/// A rule that is removed and added again begins anew.
#[tokio::test]
async fn what_was_lost_goes_with_the_rule() {
    let (kind, objects, log) = alone(&answer("late_rows: count, "), "{}").await;
    lose(&kind, &[row(5, "b", 2.0)]).await;
    let mut other = Kind::new(HIGH).await;
    other.rules.journal = kind.journal(&objects, &log);
    other.look(&other.rules.journal, &[row(6, "b", 0.0)], 6).await;
    kind.look(&kind.rules.journal, &[row(1, "a", 1.0)], 7).await;
    assert_eq!(skipped(&kind), 0);
    assert_eq!(in_the_end(&kind, &log).await, ["r x/a raised"]);
}

/// All rules have failed at once on the good row between two bad ones, whose device's clock is ahead.
#[tokio::test]
async fn a_run_begins_anew_after_a_commit_that_all_rules_failed_on() {
    for ahead in [0, 60] {
        let rule = "{name: r, range: {column: value, max: 80, count: 2}}";
        let (mut kind, _, log) = alone(&format!("{rule}, {HIGH}"), "{}").await;
        let at = |time: i64, value| Row { arrives: time, ..row(time + ahead, "a", value) };
        kind.look(&kind.rules.journal, &[at(10, 90.0)], 10).await;
        let nothing = Arc::new(timelake::arrow::datatypes::Schema::empty());
        let schema = std::mem::replace(&mut kind.rules.events.schema, nothing);
        for n in 0..100 {
            kind.look(&kind.rules.journal, &[row(n - 1_000, "z", 90.0)], 11).await;
        }
        kind.look(&kind.rules.journal, &[at(20, 20.0), row(20, "q", 90.0)], 20).await;
        kind.rules.events.schema = schema;
        retry(&kind, Otherwise::Keep, 21).await;
        assert_eq!(skipped(&kind), 1);
        // The first look at this one fails, so it isn't what shows that the rule goes on.
        fail(&kind, 0, 3);
        kind.look(&kind.rules.journal, &[at(30, 90.0)], 30).await;
        let of_a = |keys: Vec<String>| keys.into_iter().filter(|key| key.starts_with("r x/a")).count();
        assert_eq!(of_a(in_the_end(&kind, &log).await), 0, "{ahead}");
    }
}

/// There is no place for a commit that a group's rule waits with, and then there is place for the next one, since another
/// rule has caught up. The rule still knows then that it has missed rows.
#[tokio::test]
async fn a_rule_that_waits_knows_that_it_has_missed_an_earlier_commit() {
    let rule = |name, max| format!("{{name: {name}, per: [site], range: {{column: value, max: {max}, count: 2}}}}");
    let (kind, _, log) = alone(&format!("{}, {}", rule("r", 80), rule("other", 1_000)), "{}").await;
    // The newest row of the group is newer than the ones that are lost.
    kind.look(&kind.rules.journal, &[row(1, "a", 90.0), row(50, "b", f64::NAN)], 1).await;
    fail(&kind, 1, u32::MAX);
    for n in 0..100 {
        // The first rule only fails with the last one.
        fail(&kind, 0, if n < 99 { 0 } else { u32::MAX });
        let another_group = Row { site: "y", ..row(n - 1_000, "z", 20.0) };
        kind.look(&kind.rules.journal, &[another_group], 2).await;
    }
    kind.look(&kind.rules.journal, &[row(2, "a", 20.0)], 2).await;
    assert_eq!(skipped(&kind), 103, "100 wait, and three are lost");
    fail(&kind, 1, 0);
    retry(&kind, Otherwise::Keep, 3).await;
    kind.look(&kind.rules.journal, &[row(3, "a", 90.0)], 3).await;
    assert_eq!(skipped(&kind), 5, "only two of the first rule wait now");
    fail(&kind, 0, 0);
    assert_eq!(in_the_end(&kind, &log).await, [""; 0]);
    assert_eq!(skipped(&kind), 3);
}

/// A process ends before it acknowledges a batch that a rule failed on, and another one gets the batch again.
#[tokio::test]
async fn a_commit_that_is_sent_again_is_missed_once() {
    // The last one that there is place for, and the first one that there is none for.
    for before in [99, 100] {
        let (kind, _, _) = alone(&answer("late_rows: count, "), "{}").await;
        fail(&kind, 0, u32::MAX);
        let look = async |batch: &str, rows: &[Row]| {
            let (rows, ids) = (kind.batch(rows), [batch.into()]);
            let now = START + 20 * SECOND;
            assert!(matches!(
                kind.rules.look(&kind.rules.journal, WHOLE, &rows, &ids, now).await,
                Ok(Looked::Stored { .. })
            ));
        };
        for n in 0..before {
            look(&format!("{n}"), &[row(1, "b", 1.0)]).await;
        }
        for _ in 0..3 {
            look("again", &[row(5, "a", 1.0)]).await;
            assert_eq!(skipped(&kind), before + 1);
        }
        look("another", &[row(5, "a", 1.0)]).await;
        assert_eq!(skipped(&kind), before + 2);
    }
}
