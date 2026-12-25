//! Tests of rollups that another program wrote to last (#292), as Spark's `rewrite_data_files` does. Its commit says
//! neither which rows of the raw table the rollup has, nor which columns they are from. And of rollups whose raw table
//! is another one now (#427).

use std::sync::Arc;

use serde_json::json;

use super::columns::CREATE_AGAIN;
use super::tests::{
    DAY, WIDTHS, before_retention, check_answers, create_rollup, days, days_ago, maintain, maintain_with, stored,
    without_record,
};
use super::*;
use crate::testing::{FaultyStore, answer, away_from_midnight, change_metadata, no_maintenance, opts, reopen, schema};
use crate::{MaintainOptions, Session, TableOptions};

/// Another program commits to rollup `iot.<name>`, and leaves its rows as they are.
async fn rewrite(store: &Arc<FaultyStore>, name: &str) {
    rewrite_with(store, name, &[]).await;
    let t = reopen(store).table(&format!("iot.{name}")).await.unwrap();
    assert_eq!(Reflects::of(&t), Some(Reflects::Unknown));
}

/// The same by one that carries over the entries `kept` of the snapshot summary.
pub(super) async fn rewrite_with(store: &Arc<FaultyStore>, name: &str, kept: &[&str]) {
    let t = reopen(store).table(&format!("iot.{name}")).await.unwrap();
    change_metadata(&t, |metadata| {
        let before = metadata["current-snapshot-id"].clone();
        let sequence = json!(metadata["last-sequence-number"].as_i64().unwrap() + 1);
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        let mut new = snapshots.iter().find(|s| s["snapshot-id"] == before).unwrap().clone();
        let id = json!(sequence.as_i64().unwrap() + 1000);
        new["snapshot-id"] = id.clone();
        new["parent-snapshot-id"] = before;
        new["sequence-number"] = sequence.clone();
        let summary = new["summary"].as_object_mut().unwrap();
        summary.retain(|key, _| !key.starts_with("timelake.") || kept.contains(&key.as_str()));
        summary.insert("operation".into(), json!("replace"));
        let log = json!({"snapshot-id": id, "timestamp-ms": new["timestamp-ms"]});
        snapshots.push(new);
        metadata["snapshot-log"].as_array_mut().unwrap().push(log);
        metadata["refs"]["main"]["snapshot-id"] = id.clone();
        metadata["current-snapshot-id"] = id;
        metadata["last-sequence-number"] = sequence;
    })
    .await;
}

/// `iot.r` after its retention of 8 days dropped the days 12 to 10. The hours and days of [`WIDTHS`] have them, and
/// all other rows. Also what they have.
async fn dropped() -> (Arc<FaultyStore>, Vec<String>) {
    let store = before_retention(&WIDTHS[..2], "8d", &[12, 11, 1, 0], &[12, 10, 0]).await;
    assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
    let has = vec![stored(&store, "r_hour").await, stored(&store, "r_day").await];
    (store, has)
}

async fn has(store: &Arc<FaultyStore>) -> Vec<String> {
    vec![stored(store, "r_hour").await, stored(store, "r_day").await]
}

/// Adds rows of `device` for the days `ages` to `iot.r`.
async fn append(store: &Arc<FaultyStore>, ages: &[i64], device: i32) {
    let t = reopen(store).table("iot.r").await.unwrap();
    t.append(&[days(ages, 5, &[device])], no_maintenance()).await.unwrap();
    crate::flush().await;
}

/// Such a rollup answers no query. The next refresh starts it over: rows that a rollback took out of the raw table
/// meanwhile go. Buckets of dropped partitions stay, also where a late reading has arrived.
#[tokio::test]
async fn a_rollup_that_another_program_rewrote_starts_over() {
    let (store, want) = dropped().await;
    let snapshot = reopen(&store).table("iot.r").await.unwrap().metadata().current_snapshot_id().unwrap();
    append(&store, &[1, 0], 3).await;
    maintain_with(&store, MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
    assert_ne!(has(&store).await, want);
    reopen(&store).table("iot.r").await.unwrap().rollback(snapshot).await.unwrap();
    crate::flush().await;
    append(&store, &[11], 1).await;
    for (name, _) in &WIDTHS[..2] {
        rewrite(&store, name).await;
        let info = reopen(&store).table(&format!("iot.{name}")).await.unwrap().info().await.unwrap();
        assert!(info.rollup.unwrap().problem.is_some_and(|why| why.contains("Its next refresh computes it again")));
    }
    check_answers(&store, "rewritten").await;

    let report = maintain(&store).await.unwrap();
    assert_eq!((report.partitions_dropped, report.rollups_refreshed), (1, 2));
    assert_eq!(has(&store).await, want);
    check_answers(&store, "refreshed").await;
}

/// Makes all commits to `iot.r` so far ones of an earlier release, which don't say how they go by columns. Neither did
/// such a release say so when it dropped partitions.
async fn by_an_earlier_release(store: &Arc<FaultyStore>) {
    let t = reopen(store).table("iot.r").await.unwrap();
    change_metadata(&t, |metadata| {
        for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
            snapshot["summary"].as_object_mut().unwrap().remove(summary::BY_FIELD_ID_AFTER);
        }
    })
    .await;
}

async fn change_properties(store: &Arc<FaultyStore>, name: &str, set: &[(String, String)], unset: &[&str]) {
    let t = reopen(store).table(name).await.unwrap();
    let unset: Vec<_> = unset.iter().map(ToString::to_string).collect();
    update_properties(&t, |_| Ok((set.to_vec(), unset.clone()))).await.unwrap();
    crate::flush().await;
}

/// The refresh of these rollups fails, and says that another program rewrote them. So do `REFRESH` and `info`.
async fn check_out_of_use(store: &Arc<FaultyStore>, names: &[(&str, &str)], case: &str) {
    let error = maintain(store).await.unwrap_err().to_string();
    for (name, _) in names {
        let sql = format!("REFRESH MATERIALIZED ROLLUP iot.{name}");
        let refresh = answer(&Session::new(reopen(store)), &sql).await.unwrap_err().to_string();
        let info = reopen(store).table(&format!("iot.{name}")).await.unwrap().info().await.unwrap();
        for why in [&error, &refresh, &info.rollup.unwrap().problem.unwrap()] {
            assert!(why.contains("another program wrote to it last") && why.contains(CREATE_AGAIN), "{case}: {why}");
        }
    }
}

/// Partitions can have been dropped without a record since the rollup was created. Then it loses no bucket, and is out
/// of use. Whatever else is there makes no difference: a record of some, a retention, or late readings that began
/// dropped partitions again.
#[tokio::test]
async fn a_rewritten_rollup_is_out_of_use_if_drops_can_be_missing_in_the_record() {
    // The record is as it was, or is missing, or is from before the last drops.
    for (record, retention) in [("whole", true), ("none", true), ("none", false), ("old", false)] {
        for late in [&[][..], &[10], &[12, 11, 10]] {
            for created_earlier in [false, true] {
                let case = format!(
                    "record: {record}, retention: {retention}, late readings: {late:?}, rollup of an earlier release: \
                     {created_earlier}"
                );
                let (store, want) = dropped().await;
                if created_earlier {
                    for (name, _) in &WIDTHS[..2] {
                        change_properties(&store, &format!("iot.{name}"), &[], &[property::ROLLUP_CREATED_AFTER]).await;
                    }
                } else {
                    by_an_earlier_release(&store).await;
                }
                let old = (property::DROPPED_BEFORE.to_string(), (days_ago(11) / 1000).to_string());
                match record {
                    "none" => without_record(&store).await,
                    "old" => change_properties(&store, "iot.r", &[old], &[]).await,
                    _ => {}
                }
                if !late.is_empty() {
                    append(&store, late, 1).await;
                }
                if !retention {
                    change_properties(&store, "iot.r", &[], &[property::RETENTION]).await;
                }
                for (name, _) in &WIDTHS[..2] {
                    rewrite(&store, name).await;
                }
                check_out_of_use(&store, &WIDTHS[..2], &case).await;
                assert_eq!(has(&store).await, want, "{case}");
                check_answers(&store, &case).await;
            }
        }
    }
}

/// An earlier release can have dropped partitions, but only before the rollups were created. So the record has all that
/// were dropped since.
#[tokio::test]
async fn a_rewritten_rollup_that_was_created_after_an_earlier_release_starts_over() {
    let store = before_retention(&[], "12d", &[14, 11, 10, 0], &[1, 0]).await;
    assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 1);
    without_record(&store).await;
    by_an_earlier_release(&store).await;
    let session = Session::new(reopen(&store));
    for (name, width) in &WIDTHS[..2] {
        answer(&session, &create_rollup(name, width)).await.unwrap();
    }
    crate::flush().await;
    let t = reopen(&store).table("iot.r").await.unwrap();
    assert!(t.by_field_id_after() > 0);
    t.set_properties(&[("retention", Some("8d"))]).await.unwrap();
    crate::flush().await;
    assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
    let want = has(&store).await;
    append(&store, &[11, 10], 1).await;
    for (name, _) in &WIDTHS[..2] {
        rewrite(&store, name).await;
    }
    assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 2);
    assert_eq!(has(&store).await, want);
    check_answers(&store, "created later").await;

    // Once more, by a version that keeps no record.
    by_an_earlier_release(&store).await;
    for (name, _) in &WIDTHS[..2] {
        rewrite(&store, name).await;
    }
    check_out_of_use(&store, &WIDTHS[..2], "an earlier release after that").await;
    assert_eq!(has(&store).await, want);
}

/// `iot.r` of an earlier release with the days 12 to 10, 1, and 0, and its rollup of days. There is no record.
async fn from_an_earlier_release() -> Arc<FaultyStore> {
    let store = before_retention(&WIDTHS[1..2], "3650d", &[12, 11, 10, 1, 0], &[0]).await;
    without_record(&store).await;
    by_an_earlier_release(&store).await;
    change_properties(&store, "iot.r_day", &[], &[property::ROLLUP_CREATED_AFTER]).await;
    store
}

/// `iot.r` drops the days 12 to 10, and refreshes no rollup.
async fn drop_three_days(store: &Arc<FaultyStore>) {
    change_properties(store, "iot.r", &[(property::RETENTION.into(), "8d".into())], &[]).await;
    let options = MaintainOptions { rollups: RollupRefresh::Never, ..MaintainOptions::default() };
    assert_eq!(maintain_with(store, options).await.unwrap().partitions_dropped, 3);
}

/// The rollup of the earlier release is out of use, so that nothing tells whether that release dropped partitions, and
/// the record can't begin. A rollup that is created then can miss drops in the record. So it loses no bucket, and once
/// another program has rewritten it, it's out of use, too. `after_the_drop` changes what the drop leaves.
async fn check_created_without_a_record(after_the_drop: impl AsyncFnOnce(&Arc<FaultyStore>)) {
    let store = from_an_earlier_release().await;
    rewrite(&store, "r_day").await;
    answer(&Session::new(reopen(&store)), &create_rollup("r_hour", "1 hour")).await.unwrap();
    crate::flush().await;
    assert_eq!(reopen(&store).table("iot.r").await.unwrap().contract().dropped_before, None);
    let want = has(&store).await;
    drop_three_days(&store).await;
    after_the_drop(&store).await;
    rewrite(&store, "r_hour").await;
    let _ = answer(&Session::new(reopen(&store)), "REFRESH MATERIALIZED ROLLUP iot.r_hour").await;
    crate::flush().await;
    assert_eq!(has(&store).await, want);
    check_out_of_use(&store, &WIDTHS[..2], "created without a record").await;
    assert_eq!(has(&store).await, want);
    check_answers(&store, "created without a record").await;
}

/// The TypeScript writer leaves the first record to the engine, so a drop by it has none.
#[tokio::test]
async fn a_rewritten_rollup_keeps_what_a_drop_without_a_record_took() {
    check_created_without_a_record(without_record).await;
}

/// After such a drop, a record begins that has only an earlier one.
#[tokio::test]
async fn a_rewritten_rollup_keeps_what_was_dropped_before_the_record_began() {
    away_from_midnight().await;
    let begins = (property::DROPPED_BEFORE.to_string(), (days_ago(12) / 1000).to_string());
    check_created_without_a_record(async |store| change_properties(store, "iot.r", &[begins], &[]).await).await;
}

/// The engine writes a record with each drop, also with the first one.
#[tokio::test]
async fn a_rewritten_rollup_keeps_what_the_engine_dropped_without_an_earlier_record() {
    check_created_without_a_record(async |store| {
        let raw = reopen(store).table("iot.r").await.unwrap();
        assert_eq!(raw.contract().dropped_before, Some(days_ago(9)));
    })
    .await;
}

/// If the rollup of the earlier release can be used, it tells what was dropped. So the record begins with the next
/// rollup, also if nobody has maintained the table yet, and that one starts over once another program has rewritten it.
#[tokio::test]
async fn a_second_rollup_begins_the_record() {
    let store = from_an_earlier_release().await;
    answer(&Session::new(reopen(&store)), &create_rollup("r_hour", "1 hour")).await.unwrap();
    crate::flush().await;
    assert!(reopen(&store).table("iot.r").await.unwrap().contract().dropped_before.is_some());
    maintain(&store).await.unwrap();
    let want = has(&store).await;
    drop_three_days(&store).await;
    append(&store, &[11], 1).await;
    rewrite(&store, "r_hour").await;
    // The other one has nothing to write: the late reading is from a dropped day.
    assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 1);
    assert_eq!(has(&store).await, want);
    check_answers(&store, "a second rollup").await;
}

/// A rollup that is out of use doesn't tell what was dropped, and the others don't ask it. They take a late reading for
/// a day past the retention that is still there.
#[tokio::test]
async fn a_rewritten_rollup_costs_the_others_no_late_reading() {
    let store = before_retention(&WIDTHS[..2], "8d", &[12, 11, 10, 1, 0], &[0]).await;
    without_record(&store).await;
    by_an_earlier_release(&store).await;
    for (name, _) in &WIDTHS[..2] {
        change_properties(&store, &format!("iot.{name}"), &[], &[property::ROLLUP_CREATED_AFTER]).await;
    }
    rewrite(&store, "r_day").await;
    append(&store, &[11], 3).await;
    check_out_of_use(&store, &WIDTHS[1..2], "the other one").await;
    let session = Session::new(reopen(&store));
    session.sql("SET timelake.rollup_routing = false").await.unwrap();
    let computed = "SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, device, sum(value) AS total, count(*) AS n
         FROM iot.r GROUP BY 1, 2 ORDER BY 1, 2";
    assert_eq!(stored(&store, "r_hour").await, answer(&session, computed).await.unwrap());
}

/// With a rollup that is out of use, there is no record, so each maintenance with a late reading looks for dropped
/// days. If the first day has all its rows, it only reads the counts of that one: one file, while the rollup has some
/// of each month.
#[tokio::test]
async fn without_a_record_a_look_reads_the_counts_of_one_day() {
    let ages: Vec<_> = (0..=40).rev().collect();
    let store = before_retention(&WIDTHS[..2], "3650d", &ages, &[0]).await;
    maintain(&store).await.unwrap();
    without_record(&store).await;
    by_an_earlier_release(&store).await;
    change_properties(&store, "iot.r_day", &[], &[property::ROLLUP_CREATED_AFTER]).await;
    rewrite(&store, "r_day").await;
    for (age, device) in [(1, 3), (2, 4)] {
        append(&store, &[age], device).await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        let read = store.read().len();
        let begun = begin_record(&raw).await.unwrap();
        assert!(begun.is_none_or(|begun| begun.table.contract().dropped_before.is_none()));
        let read = store.read().split_off(read);
        let counts: HashSet<_> = read.iter().filter(|path| path.contains("iot/r_hour/data")).collect();
        assert_eq!(counts.len(), 1, "{read:?}");
        assert!(!read.iter().any(|path| path.contains("iot/r/data")), "{read:?}");
        check_out_of_use(&store, &WIDTHS[1..2], "the other one").await;
        let hours = reopen(&store).table("iot.r_hour").await.unwrap();
        assert!(hours.files().await.unwrap().len() > 1);
        check_answers(&store, "a late reading").await;
    }
}

async fn current(store: &Arc<FaultyStore>) -> i64 {
    reopen(store).table("iot.r").await.unwrap().metadata().current_snapshot_id().unwrap()
}

async fn set_to(store: &Arc<FaultyStore>, snapshot: i64) {
    reopen(store).table("iot.r").await.unwrap().rollback(snapshot).await.unwrap();
    crate::flush().await;
}

/// The first four buckets of the hourly and of the daily rollup: two days of two devices.
async fn first_days(store: &Arc<FaultyStore>) -> Vec<String> {
    let session = Session::new(reopen(store));
    let mut first = vec![];
    for (name, _) in &WIDTHS[..2] {
        let sql = format!("SELECT bucket, device, n FROM iot.{name} ORDER BY 1, 2 LIMIT 4");
        first.push(answer(&session, &sql).await.unwrap());
    }
    first
}

async fn refresh_both(store: &Arc<FaultyStore>) {
    for (name, _) in &WIDTHS[..2] {
        answer(&Session::new(reopen(store)), &format!("REFRESH MATERIALIZED ROLLUP iot.{name}")).await.unwrap();
    }
    crate::flush().await;
}

/// An earlier release dropped days 14 and 13. Then a rollback brought them back, and the rollups were created. Now the
/// table is set to the snapshot after the drop, which isn't behind the current one. A rewritten rollup keeps the days.
#[tokio::test]
async fn a_rewritten_rollup_keeps_days_that_were_dropped_on_another_branch() {
    let (store, with_them) = dropped_by_an_earlier_release().await;
    let dropped = current(&store).await;
    set_to(&store, with_them).await;
    append(&store, &[1], 3).await;
    create_both(&store).await;
    let want = first_days(&store).await;
    set_to(&store, dropped).await;
    check_kept(&store, &want).await;
}

/// The rollups were created after that drop. A refresh took the days into them while the table was set to a snapshot
/// from before it. Then the table is set forward again, and a rewritten rollup keeps them.
#[tokio::test]
async fn a_rewritten_rollup_keeps_days_from_before_it_was_created() {
    let (store, with_them) = dropped_by_an_earlier_release().await;
    append(&store, &[1], 3).await;
    create_both(&store).await;
    let created_from = current(&store).await;
    set_to(&store, with_them).await;
    refresh_both(&store).await;
    let want = first_days(&store).await;
    set_to(&store, created_from).await;
    refresh_both(&store).await;
    check_kept(&store, &want).await;
}

/// `iot.r` without rollups, after an earlier release dropped days 14 and 13 of it, and a snapshot with these days.
async fn dropped_by_an_earlier_release() -> (Arc<FaultyStore>, i64) {
    let store = before_retention(&[], "12d", &[14, 13, 1, 0], &[0]).await;
    let with_them = current(&store).await;
    let options = MaintainOptions { expire: false, ..MaintainOptions::default() };
    assert_eq!(maintain_with(&store, options).await.unwrap().partitions_dropped, 2);
    change_properties(&store, "iot.r", &[], &[property::RETENTION]).await;
    without_record(&store).await;
    by_an_earlier_release(&store).await;
    (store, with_them)
}

async fn create_both(store: &Arc<FaultyStore>) {
    for (name, width) in &WIDTHS[..2] {
        answer(&Session::new(reopen(store)), &create_rollup(name, width)).await.unwrap();
    }
    crate::flush().await;
}

/// The rollups have the days 14 and 13, as in `want`. After another program rewrote them, they are out of use, and
/// still have them.
async fn check_kept(store: &Arc<FaultyStore>, want: &[String]) {
    let day = chrono::DateTime::from_timestamp_micros(days_ago(14)).unwrap().format("%Y-%m-%d").to_string();
    assert!(want.iter().all(|rows| rows.contains(&day)), "{want:?}");
    assert_eq!(first_days(store).await, want);
    for (name, _) in &WIDTHS[..2] {
        rewrite(store, name).await;
    }
    check_out_of_use(store, &WIDTHS[..2], "days that the raw table hasn't").await;
    assert_eq!(first_days(store).await, want);
}

/// Instead of creating such a rollup again, it can be rolled back to its version from before the other program. That
/// has the record, and loses nothing.
#[tokio::test]
async fn a_rewritten_rollup_can_be_rolled_back() {
    let (store, want) = dropped().await;
    by_an_earlier_release(&store).await;
    append(&store, &[11, 10], 1).await;
    let mut before = vec![];
    for (name, _) in &WIDTHS[..2] {
        let t = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
        before.push(t.metadata().current_snapshot_id().unwrap());
        rewrite(&store, name).await;
    }
    check_out_of_use(&store, &WIDTHS[..2], "before the rollback").await;
    for ((name, _), snapshot) in WIDTHS[..2].iter().zip(before) {
        reopen(&store).table(&format!("iot.{name}")).await.unwrap().rollback(snapshot).await.unwrap();
    }
    crate::flush().await;
    maintain(&store).await.unwrap();
    assert_eq!(has(&store).await, want);
    check_answers(&store, "rolled back").await;
}

/// Retention has dropped the first two days of a week, and the others are there. The bucket stays as it is if there is
/// a record of that. If there can't be, the rollup is out of use.
#[tokio::test]
async fn a_rewritten_rollup_keeps_a_week_that_retention_has_cut() {
    away_from_midnight().await;
    // The day that a week begins with.
    let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
    for recorded in [true, false] {
        let days = [week, week - 1, week - 2, week - 3];
        let store = before_retention(&WIDTHS[2..], &format!("{}d", week - 2), &days, &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
        let want = stored(&store, "r_week").await;
        if !recorded {
            by_an_earlier_release(&store).await;
        }
        rewrite(&store, "r_week").await;
        if recorded {
            assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 1);
        } else {
            check_out_of_use(&store, &WIDTHS[2..], "a week cut in two").await;
        }
        assert_eq!(stored(&store, "r_week").await, want);
        check_answers(&store, "a week cut in two").await;
    }
}

/// A table that began in the middle of a week, and got readings of an earlier day later. The record says that nothing
/// was dropped, so a rewritten rollup starts over. Without a record, it doesn't.
#[tokio::test]
async fn a_rewritten_rollup_of_a_table_that_dropped_nothing_starts_over() {
    let store = before_retention(&WIDTHS, "3650d", &[3, 2, 1, 0], &[0]).await;
    maintain(&store).await.unwrap();
    for age in [5, 9] {
        append(&store, &[age], 1).await;
        maintain(&store).await.unwrap();
        for (name, _) in WIDTHS {
            rewrite(&store, name).await;
        }
        append(&store, &[age], 2).await;
        if age == 5 {
            assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 3, "{age}");
        } else {
            without_record(&store).await;
            check_out_of_use(&store, &WIDTHS, "no record").await;
        }
        check_answers(&store, &format!("a reading from {age} days ago")).await;
    }
}

/// `iot.r` is dropped, and another table gets its name. The rollups of the first one keep its rows, and are out of use
/// until they are created again: also after another program wrote to them, and those from an earlier release, once this
/// one has refreshed them.
#[tokio::test]
async fn a_rollup_takes_no_rows_of_another_table_with_the_name_of_its_own() {
    // Of an earlier release, and refreshed once by this one, or not yet.
    let (upgraded, old) = ("upgraded", "of an earlier release");
    for case in ["left alone", "rewritten", upgraded, old] {
        let store = before_retention(&WIDTHS[..2], "30d", &[1, 0], &[3]).await;
        let forget = async |release: &str| {
            for (name, _) in WIDTHS[..2].iter().filter(|_| case == release) {
                let unset = [property::ROLLUP_SOURCE_UUID, property::ROLLUP_CREATED_AFTER];
                change_properties(&store, &format!("iot.{name}"), &[], &unset).await;
            }
        };
        forget(upgraded).await;
        maintain(&store).await.unwrap();
        forget(old).await;
        let want = has(&store).await;
        reopen(&store).drop_table("iot.r").await.unwrap();
        crate::flush().await;
        let options = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
        reopen(&store).create_table("iot.r", &schema(), options).await.unwrap();
        crate::flush().await;
        append(&store, &[2], 3).await;

        for (name, _) in &WIDTHS[..2] {
            if case == "rewritten" {
                rewrite(&store, name).await;
            }
            let sql = format!("REFRESH MATERIALIZED ROLLUP iot.{name}");
            let refresh = answer(&Session::new(reopen(&store)), &sql).await.unwrap_err().to_string();
            let info = reopen(&store).table(&format!("iot.{name}")).await.unwrap().info().await.unwrap();
            for why in [refresh, info.rollup.unwrap().problem.unwrap()] {
                assert!(why.contains("rows of another table") && why.contains(CREATE_AGAIN), "{case}: {why}");
            }
        }
        maintain(&store).await.unwrap();
        assert_eq!(has(&store).await, want, "{case}");
        check_answers(&store, case).await;

        for (name, width) in &WIDTHS[..2] {
            let session = Session::new(reopen(&store));
            answer(&session, &format!("DROP MATERIALIZED ROLLUP iot.{name}")).await.unwrap();
            answer(&session, &create_rollup(name, width)).await.unwrap();
        }
        crate::flush().await;
        assert!(has(&store).await.iter().zip(&want).all(|(now, before)| now != before), "{case}");
        check_answers(&store, case).await;
    }
}
