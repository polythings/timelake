//! Tests of rollups that another program wrote to last (#292), as Spark's `rewrite_data_files` does. Its commit says
//! neither which rows of the raw table the rollup has, nor which columns they are from.

use std::sync::Arc;

use serde_json::json;

use super::columns::CREATE_AGAIN;
use super::tests::{WIDTHS, before_retention, check_answers, days, maintain, maintain_with, stored, without_record};
use super::*;
use crate::testing::{FaultyStore, answer, change_metadata, no_maintenance, reopen};
use crate::{MaintainOptions, Session};

/// Another program commits to rollup `iot.<name>`, and leaves its rows as they are.
async fn rewrite(store: &Arc<FaultyStore>, name: &str) {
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
        summary.retain(|key, _| !key.starts_with("timelake."));
        summary.insert("operation".into(), json!("replace"));
        let log = json!({"snapshot-id": id, "timestamp-ms": new["timestamp-ms"]});
        snapshots.push(new);
        metadata["snapshot-log"].as_array_mut().unwrap().push(log);
        metadata["refs"]["main"]["snapshot-id"] = id.clone();
        metadata["current-snapshot-id"] = id;
        metadata["last-sequence-number"] = sequence;
    })
    .await;
    let t = reopen(store).table(&format!("iot.{name}")).await.unwrap();
    assert_eq!(Reflects::of(&t), Some(Reflects::Unknown));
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
        assert_eq!(info.rollup.unwrap().problem, None);
    }
    check_answers(&store, "rewritten").await;

    let report = maintain(&store).await.unwrap();
    assert_eq!((report.partitions_dropped, report.rollups_refreshed), (1, 2));
    assert_eq!(has(&store).await, want);
    check_answers(&store, "refreshed").await;
}

/// An earlier release dropped the partitions, and no record says so. Then the retention tells which buckets have to
/// stay. If it was made longer since, or removed, nothing tells: the rollup loses none, and is out of use.
#[tokio::test]
async fn a_rewritten_rollup_loses_no_bucket_that_an_earlier_release_dropped_the_rows_of() {
    for (retention, known) in [(Some("8d"), true), (Some("11d"), false), (Some("100d"), false), (None, false)] {
        for late in [false, true] {
            let case = format!("retention {retention:?}, late reading: {late}");
            let (store, want) = dropped().await;
            without_record(&store).await;
            reopen(&store).table("iot.r").await.unwrap().set_properties(&[("retention", retention)]).await.unwrap();
            crate::flush().await;
            if late {
                append(&store, &[11], 1).await;
            }
            for (name, _) in &WIDTHS[..2] {
                rewrite(&store, name).await;
            }
            let maintained = maintain(&store).await;
            assert_eq!(has(&store).await, want, "{case}");
            check_answers(&store, &case).await;
            if known {
                assert_eq!(maintained.unwrap().rollups_refreshed, 2, "{case}");
                continue;
            }
            let error = maintained.unwrap_err().to_string();
            let refresh = answer(&Session::new(reopen(&store)), "REFRESH MATERIALIZED ROLLUP iot.r_day").await;
            let info = reopen(&store).table("iot.r_day").await.unwrap().info().await.unwrap();
            for why in [error, refresh.unwrap_err().to_string(), info.rollup.unwrap().problem.unwrap()] {
                assert!(
                    why.contains("another program wrote to it last") && why.contains(CREATE_AGAIN),
                    "{case}: {why}"
                );
            }
            assert_eq!(has(&store).await, want, "{case}");
        }
    }
}

/// A partition was dropped after the record, by an earlier release beside this one: the rollup has a bucket of a time
/// that the raw table has nothing of.
#[tokio::test]
async fn a_rewritten_rollup_keeps_what_was_dropped_after_the_record() {
    let (store, want) = dropped().await;
    let t = reopen(&store).table("iot.r").await.unwrap();
    let record = t.contract().dropped_before.unwrap();
    let t = update_properties(&t, |_| {
        Ok((vec![(property::DROPPED_BEFORE.into(), ((record - 2 * tests::DAY) / 1000).to_string())], vec![]))
    });
    assert_eq!(t.await.unwrap().contract().dropped_before, Some(record - 2 * tests::DAY));
    crate::flush().await;
    rewrite(&store, "r_hour").await;
    let error = maintain(&store).await.unwrap_err().to_string();
    assert!(error.contains("no record says why"), "{error}");
    assert_eq!(has(&store).await, want);
    check_answers(&store, "dropped after the record").await;
}
