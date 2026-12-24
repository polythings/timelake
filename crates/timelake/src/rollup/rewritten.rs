//! Tests of rollups that another program wrote to last (#292), as Spark's `rewrite_data_files` does. Its commit says
//! neither which rows of the raw table the rollup has, nor which columns they are from.

use std::sync::Arc;

use serde_json::json;

use super::columns::CREATE_AGAIN;
use super::tests::{
    DAY, WIDTHS, before_retention, check_answers, create_rollup, days, days_ago, maintain, maintain_with, stored,
    without_record,
};
use super::*;
use crate::testing::{FaultyStore, answer, change_metadata, no_maintenance, reopen};
use crate::{MaintainOptions, Session};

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

/// Makes all commits to `iot.r` ones of an earlier release, which don't say how they go by columns.
async fn by_an_earlier_release(store: &Arc<FaultyStore>) {
    let t = reopen(store).table("iot.r").await.unwrap();
    change_metadata(&t, |metadata| {
        for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
            snapshot["summary"].as_object_mut().unwrap().remove(summary::BY_FIELD_ID_AFTER);
        }
    })
    .await;
    let t = reopen(store).table("iot.r").await.unwrap();
    assert!(!drops_are_recorded(&t));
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

/// An earlier release dropped the partitions, and no record says so. Then the retention tells which buckets have to
/// stay. If it was made longer since, or removed, nothing tells: the rollup loses none, and is out of use. Late
/// readings can have begun some of the partitions again.
#[tokio::test]
async fn a_rewritten_rollup_loses_no_bucket_that_an_earlier_release_dropped_the_rows_of() {
    for (retention, known) in [(Some("8d"), true), (Some("10d"), false), (Some("100d"), false), (None, false)] {
        for late in [&[][..], &[11], &[10], &[12, 11, 10]] {
            let case = format!("retention {retention:?}, late readings: {late:?}");
            let (store, want) = dropped().await;
            without_record(&store).await;
            by_an_earlier_release(&store).await;
            reopen(&store).table("iot.r").await.unwrap().set_properties(&[("retention", retention)]).await.unwrap();
            crate::flush().await;
            if !late.is_empty() {
                append(&store, late, 1).await;
            }
            for (name, _) in &WIDTHS[..2] {
                rewrite(&store, name).await;
            }
            if known {
                assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 2, "{case}");
            } else {
                check_out_of_use(&store, &WIDTHS[..2], &case).await;
            }
            assert_eq!(has(&store).await, want, "{case}");
            check_answers(&store, &case).await;
        }
    }
}

/// Partitions were dropped after the record, by an earlier release beside this one: the rollup has buckets of a time
/// that the raw table has nothing of, or only late readings.
#[tokio::test]
async fn a_rewritten_rollup_keeps_what_was_dropped_after_the_record() {
    for (dropped_since, late) in [(2, &[][..]), (1, &[10]), (2, &[11, 10])] {
        let case = format!("{dropped_since} days dropped after the record, late readings: {late:?}");
        let (store, want) = dropped().await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let record = t.contract().dropped_before.unwrap() - dropped_since * DAY;
        let set = (property::DROPPED_BEFORE.to_string(), (record / 1000).to_string());
        let t = update_properties(&t, |_| Ok((vec![set.clone()], vec![property::RETENTION.into()]))).await.unwrap();
        assert_eq!(t.contract().dropped_before, Some(record));
        crate::flush().await;
        by_an_earlier_release(&store).await;
        if !late.is_empty() {
            append(&store, late, 1).await;
        }
        for (name, _) in &WIDTHS[..2] {
            rewrite(&store, name).await;
        }
        check_out_of_use(&store, &WIDTHS[..2], &case).await;
        assert_eq!(has(&store).await, want, "{case}");
        check_answers(&store, &case).await;
    }
}

/// Retention has dropped the first two days of a week, and the others are there. The bucket stays as it is, whoever
/// dropped them, or the rollup is out of use. No other bucket hints at a drop.
#[tokio::test]
async fn a_rewritten_rollup_keeps_a_week_that_retention_has_cut() {
    enum Record {
        Kept,
        /// By a release that keeps none.
        Missing,
        /// From before the drop.
        Older,
    }
    // The day that a week begins with.
    let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
    for (record, retention, known) in [
        (Record::Kept, true, true),
        (Record::Missing, true, true),
        (Record::Missing, false, false),
        (Record::Older, false, false),
    ] {
        let days = [week, week - 1, week - 2, week - 3];
        let store = before_retention(&WIDTHS[2..], &format!("{}d", week - 2), &days, &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
        let want = stored(&store, "r_week").await;
        match record {
            Record::Kept => {}
            Record::Missing => without_record(&store).await,
            Record::Older => {
                let t = reopen(&store).table("iot.r").await.unwrap();
                update_properties(&t, |_| Ok((vec![nothing_dropped()], vec![]))).await.unwrap();
                crate::flush().await;
            }
        }
        if !matches!(record, Record::Kept) {
            by_an_earlier_release(&store).await;
        }
        if !retention {
            reopen(&store).table("iot.r").await.unwrap().set_properties(&[("retention", None)]).await.unwrap();
            crate::flush().await;
        }
        rewrite(&store, "r_week").await;
        if known {
            assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 1);
        } else {
            check_out_of_use(&store, &WIDTHS[2..], "a week cut in two").await;
        }
        assert_eq!(stored(&store, "r_week").await, want);
        check_answers(&store, "a week cut in two").await;
    }
}

/// A table that began in the middle of a week, and got readings of an earlier day later. This version made all commits,
/// so nothing was dropped, whether a record says so or not: a rewritten rollup starts over.
#[tokio::test]
async fn a_rewritten_rollup_of_a_table_that_dropped_nothing_starts_over() {
    let store = before_retention(&WIDTHS, "3650d", &[3, 2, 1, 0], &[0]).await;
    maintain(&store).await.unwrap();
    for (age, recorded) in [(5, true), (9, false)] {
        append(&store, &[age], 1).await;
        maintain(&store).await.unwrap();
        for (name, _) in WIDTHS {
            rewrite(&store, name).await;
        }
        append(&store, &[age], 2).await;
        if !recorded {
            without_record(&store).await;
        }
        assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 3, "{age}");
        check_answers(&store, &format!("a reading from {age} days ago")).await;
    }
}

/// Older days were loaded after newer ones, and an earlier release has compacted the raw table. Their files look like
/// those of dropped days that late readings began again, so a rewritten rollup is out of use although nothing was
/// dropped. It keeps its buckets, and creating it again gives all of them.
#[tokio::test]
async fn a_rewritten_rollup_of_older_data_that_was_loaded_later_can_be_created_again() {
    let store = before_retention(&WIDTHS[..2], "3650d", &[1, 0], &[0]).await;
    append(&store, &[30, 29], 1).await;
    maintain(&store).await.unwrap();
    let t = reopen(&store).table("iot.r").await.unwrap();
    update_properties(&t, |_| Ok((vec![nothing_dropped()], vec![]))).await.unwrap();
    crate::flush().await;
    by_an_earlier_release(&store).await;
    let want = has(&store).await;
    for (name, _) in &WIDTHS[..2] {
        rewrite(&store, name).await;
    }
    check_out_of_use(&store, &WIDTHS[..2], "older data loaded later").await;
    assert_eq!(has(&store).await, want);
    check_answers(&store, "older data loaded later").await;

    let session = Session::new(reopen(&store));
    for (name, width) in &WIDTHS[..2] {
        answer(&session, &format!("DROP MATERIALIZED ROLLUP iot.{name}")).await.unwrap();
        answer(&session, &create_rollup(name, width)).await.unwrap();
    }
    crate::flush().await;
    maintain(&store).await.unwrap();
    assert_eq!(has(&store).await, want);
    check_answers(&store, "created again").await;
}
