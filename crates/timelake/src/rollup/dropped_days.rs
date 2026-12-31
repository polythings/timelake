//! Tests with a retention of Timelake 0.7.0 beside this version, on a table whose record says that nothing was dropped
//! yet. 0.7.0 records nothing. The buckets of the days it drops can't be computed again, so a refresh has to leave
//! them.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::new_null_array;
use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use serde_json::json;

use super::RollupRefresh;
use super::deleted_rows::{Parent, change_rows, check_buckets, expired_by_others, expired_by_timelake, refresh_only};
use super::meanwhile::without_field_ids;
use super::taken::tests::{append, expire_to, refresh, refreshed_rollups, replace_as};
use super::tests::{
    DAY, WIDTHS, check_answers, create_rollup, day_number, days, days_ago, in_time, maintain, maintain_with, stored,
    without_record,
};
use crate::testing::{
    FaultyStore, answer, append_to_no_partition, append_unsorted, append_without_bounds, append_without_index, batch,
    change_metadata, reopen,
};
use crate::{Chunk, MaintainOptions, Session, Table};

/// Who expires the snapshots of the retention before the next refresh.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expired {
    Not,
    ByOldRelease,
    ByPyIceberg,
    ByTimelake,
}

/// 0.7.0 drops the days `ages`, and keeps the last-value index if there is one. Late readings of device 1 begin the
/// oldest again if it is `late`. Its snapshots expire as `expired` says.
async fn drop_days(store: &Arc<FaultyStore>, ages: &[i64], late: bool, expired: Expired) {
    let has_index = reopen(store).table("iot.r").await.unwrap().last_value_index().is_some();
    replace_as(store, ages, ("delete", has_index), |_| true, &[]).await;
    if late {
        append(store, days(&ages[..1], 1, &[1])).await;
    }
    append(store, days(&[0], 2, &[1])).await;
    match expired {
        Expired::Not => {}
        Expired::ByOldRelease => expire_to(store, 1).await,
        Expired::ByPyIceberg => expired_by_others(store, Parent::Unnamed).await,
        Expired::ByTimelake => expired_by_timelake(store).await,
    }
}

/// Those of [`ROLLUPS`] up to 9 days ago.
async fn all_buckets(store: &Arc<FaultyStore>) -> Vec<Vec<String>> {
    let mut all = vec![];
    for (name, _) in ROLLUPS {
        all.push(buckets(store, name, 9).await);
    }
    all
}

/// The rows of rollup `name` for the days up to `newest` days ago.
async fn buckets(store: &Arc<FaultyStore>, name: &str, newest: i64) -> Vec<String> {
    let after = Chunk::Day.label(day_number(newest - 1));
    let stored = stored(store, name).await;
    let rows = stored.lines().filter(|line| line.starts_with("| 2") && line[2..] < *after);
    rows.map(String::from).collect()
}

const ROLLUPS: [(&str, &str); 3] = [("r_hour", "1 hour"), ("r_day", "1 day"), ("r_week", "7 days")];

/// Also those of a day that late readings have begun again, and whether or not the table has a retention by now. The
/// report names the days once. After that, `info` still says up to where the buckets stay.
#[tokio::test]
async fn buckets_of_dropped_days_stay() {
    for expired in [Expired::Not, Expired::ByOldRelease, Expired::ByPyIceberg, Expired::ByTimelake] {
        for case in 0..8 {
            let [late, retention, indexed] = [1, 2, 4].map(|bit| case & bit != 0);
            let case = format!("{expired:?}, late: {late}, retention: {retention}, index: {indexed}");
            let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 10, 9, 1, 0], 0, &[1, 2])]).await;
            if !indexed {
                let t = reopen(&store).table("iot.r").await.unwrap();
                append_without_index(&t, &[days(&[0], 5, &[1])]).await;
                crate::flush().await;
                refresh_only(&store).await;
            }
            let before = all_buckets(&store).await;
            assert_eq!(before[1].len(), 8);
            if retention {
                let t = reopen(&store).table("iot.r").await.unwrap();
                t.set_properties(&[("retention", Some("8d"))]).await.unwrap();
                crate::flush().await;
            }
            drop_days(&store, &[12, 11, 10, 9], late, expired).await;
            if expired != Expired::Not {
                check_answers(&store, &case).await;
            }
            let report = maintain(&store).await.unwrap();
            assert_eq!(all_buckets(&store).await, before, "{case}");
            check_answers(&store, &case).await;
            let label = |age| Chunk::Day.label(day_number(age));
            // The maintenance that expired the snapshots has dropped the late readings by the retention.
            let dropped_late = retention && expired == Expired::ByTimelake;
            let taken = if late && !dropped_late { vec![label(12), label(9)] } else { vec![label(9)] };
            assert_eq!(report.partitions_taken_for_dropped, taken, "{case}");
            let again = maintain(&store).await.unwrap();
            assert_eq!((again.partitions_taken_for_dropped.len(), again.rollups_refreshed), (0, 0), "{case}");
            let info = reopen(&store).table("iot.r_day").await.unwrap().info().await.unwrap().rollup.unwrap();
            assert_eq!((info.kept_before_ms, info.problem), (Some(days_ago(8) / 1000), None), "{case}");
        }
    }
}

/// 0.7.0 drops a day that no refresh has seen, so the rollups never had it. As long as the commit that dropped it is
/// there, it shows that the day had other readings. So a late one makes no bucket, and is counted: its value alone
/// would be wrong for the day. Without that commit, nothing tells, and the bucket has what the table has.
#[tokio::test]
async fn a_late_reading_makes_no_bucket_of_a_day_that_was_dropped_before_a_refresh() {
    for case in 0..8 {
        let [recorded, indexed, shown] = [1, 2, 4].map(|bit| case & bit != 0);
        let case = format!("a record before: {recorded}, index: {indexed}, the commit is there: {shown}");
        let store = refreshed_rollups(&ROLLUPS, &[days(&[11, 1, 0], 0, &[1, 2])]).await;
        if !indexed {
            let t = reopen(&store).table("iot.r").await.unwrap();
            append_without_index(&t, &[days(&[0], 5, &[1])]).await;
            crate::flush().await;
        }
        if !recorded {
            without_record(&store).await;
        }
        append(&store, days(&[12], 0, &[1, 2])).await;
        drop_days(&store, &[12], false, if shown { Expired::Not } else { Expired::ByPyIceberg }).await;
        refresh(&store).await;
        for (name, _) in ROLLUPS {
            without_field_ids(&reopen(&store).table(&format!("iot.{name}")).await.unwrap()).await;
        }
        let before = all_buckets(&store).await;
        maintain(&store).await.unwrap();
        append(&store, days(&[12], 1, &[1])).await;
        let report = maintain(&store).await.unwrap();
        check_answers(&store, &case).await;
        assert_eq!(report.rollup_rows_skipped, if shown { ROLLUPS.len() as u64 } else { 0 }, "{case}");
        if shown {
            assert_eq!(all_buckets(&store).await, before, "{case}");
        } else {
            check_buckets(&store, &case).await;
        }
    }
}

/// The rows of a dropped day come back, all of them. Its bucket still stays as it was. A rollup that is created again
/// has the bucket that the rows give.
#[tokio::test]
async fn a_dropped_day_that_is_there_again_needs_a_new_rollup() {
    let store = refreshed_rollups(&[("r_day", "1 day")], &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
    drop_days(&store, &[12, 11], false, Expired::ByOldRelease).await;
    maintain(&store).await.unwrap();
    let before = buckets(&store, "r_day", 11).await;
    append(&store, days(&[12, 11], 0, &[1, 2, 3])).await;
    let report = maintain(&store).await.unwrap();
    assert_eq!((report.rollup_rows_skipped, report.partitions_taken_for_dropped.len()), (6, 0));
    assert_eq!(buckets(&store, "r_day", 11).await, before);
    check_answers(&store, "the rows are there again").await;
    let s = Session::new(reopen(&store));
    answer(&s, "DROP MATERIALIZED ROLLUP iot.r_day").await.unwrap();
    answer(&s, &create_rollup("r_day", "1 day")).await.unwrap();
    crate::flush().await;
    assert_eq!(buckets(&store, "r_day", 11).await.len(), 6);
    append(&store, days(&[12], 2, &[1])).await;
    maintain(&store).await.unwrap();
    check_answers(&store, "created again").await;
}

/// Why the table has fewer rows or files on its oldest day than when the rollups were refreshed, though nothing was
/// dropped.
#[derive(Clone, Copy, Debug)]
enum Reason {
    /// Compaction removed the copies of readings.
    Copies,
    /// Readings were written again with other values, and compaction removed the old ones.
    Replaced,
    /// The same, and the new ones have no value.
    WithoutValue,
    /// Another program deleted those of a device, and Timelake recorded that when it expired the snapshot.
    RecordedDelete,
}

/// All buckets are what the rows give then, although another program expires the snapshots after that, so that nothing
/// tells what happened last.
#[tokio::test]
async fn rows_that_are_gone_for_another_reason_are_not_taken_for_dropped() {
    use Reason::{Copies, RecordedDelete, Replaced, WithoutValue};
    for reason in [Copies, Replaced, WithoutValue, RecordedDelete] {
        let rows = [days(&[12, 11, 1, 0], 0, &[1]), days(&[12, 11, 1, 0], 0, &[2])];
        let store = refreshed_rollups(&WIDTHS, &rows).await;
        let oldest = days_ago(12);
        let compacted = async || {
            let o = MaintainOptions { rollups: RollupRefresh::Never, expire: false, ..MaintainOptions::default() };
            assert!(maintain_with(&store, o).await.unwrap().duplicates_removed > 0, "{reason:?}");
        };
        match reason {
            Copies => {
                append(&store, days(&[12], 0, &[1, 2])).await;
                compacted().await;
            }
            Replaced => {
                append(&store, batch(&[1, 2].map(|device| (oldest, device, 7.0)))).await;
                compacted().await;
            }
            WithoutValue => {
                let rows = batch(&[1, 2].map(|device| (oldest, device, 7.0)));
                let value = rows.schema().index_of("value").unwrap();
                let mut columns = rows.columns().to_vec();
                columns[value] = new_null_array(columns[value].data_type(), 2);
                append(&store, RecordBatch::try_new(rows.schema(), columns).unwrap()).await;
                compacted().await;
            }
            RecordedDelete => {
                change_rows(&store, |t, d| t == oldest && d == 1, &[]).await;
                append(&store, days(&[0], 2, &[1])).await;
                expired_by_timelake(&store).await;
            }
        }
        append(&store, days(&[0], 3, &[1])).await;
        append(&store, days(&[0], 4, &[1])).await;
        expired_by_others(&store, Parent::Unnamed).await;
        let report = maintain(&store).await.unwrap();
        assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new(), "{reason:?}");
        check_buckets(&store, &format!("{reason:?}")).await;
        check_answers(&store, &format!("{reason:?}")).await;
    }
}

/// Another program deletes a device's readings of a day, and 0.7.0 drops that day before a refresh, or that and the
/// next one. It's known which time was changed. But the readings of the other device were never deleted.
#[tokio::test]
async fn a_day_with_deleted_rows_that_was_dropped_then_stays() {
    for expired in [Expired::Not, Expired::ByOldRelease, Expired::ByPyIceberg, Expired::ByTimelake] {
        for (recorded, dropped) in [(false, &[12, 11][..]), (false, &[12]), (true, &[12, 11]), (true, &[12])] {
            let case = format!("{expired:?}, recorded: {recorded}, days {dropped:?}");
            let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
            let before = all_buckets(&store).await;
            assert_eq!(before[1].len(), 4);
            replace_as(&store, &[12], ("overwrite", false), |_| true, &[days(&[12], 0, &[2])]).await;
            if recorded {
                append(&store, days(&[0], 1, &[1])).await;
                expired_by_timelake(&store).await;
            }
            drop_days(&store, dropped, false, expired).await;
            let report = maintain(&store).await.unwrap();
            // Unless its snapshot expired without a record, the deletion names its day, too.
            let deletion_is_known = recorded || matches!(expired, Expired::Not | Expired::ByTimelake);
            let named = if deletion_is_known { dropped } else { &dropped[dropped.len() - 1..] };
            let named: Vec<_> = named.iter().map(|age| Chunk::Day.label(day_number(*age))).collect();
            assert_eq!(report.partitions_taken_for_dropped, named, "{case}");
            assert_eq!(all_buckets(&store).await, before, "{case}");
            check_answers(&store, &case).await;
        }
    }
}

/// Another program deletes readings of the oldest day. If all commits since the last refresh are known, or a record
/// says that some of the day were deleted, their buckets go. Otherwise the day can have been dropped, so they stay.
#[tokio::test]
async fn buckets_of_the_oldest_day_go_only_if_it_cannot_have_been_dropped() {
    for case in 0..8 {
        let [gap, recorded, all] = [1, 2, 4].map(|bit| case & bit != 0);
        let case = format!("gap: {gap}, recorded: {recorded}, all of the day: {all}");
        let rows = [days(&[12, 11, 1, 0], 0, &[1]), days(&[12, 11, 1, 0], 0, &[2])];
        let store = refreshed_rollups(&ROLLUPS, &rows).await;
        let before = all_buckets(&store).await;
        change_rows(&store, |t, device| t == days_ago(12) && (all || device == 1), &[]).await;
        append(&store, days(&[0], 1, &[1])).await;
        if recorded {
            expired_by_timelake(&store).await;
        }
        append(&store, days(&[0], 2, &[1])).await;
        append(&store, days(&[0], 3, &[1])).await;
        if gap {
            expired_by_others(&store, Parent::Unnamed).await;
        }
        let report = maintain(&store).await.unwrap();
        check_answers(&store, &case).await;
        if gap && (all || !recorded) {
            assert_eq!(report.partitions_taken_for_dropped, [Chunk::Day.label(day_number(12))], "{case}");
            assert_eq!(all_buckets(&store).await, before, "{case}");
        } else {
            assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new(), "{case}");
            check_buckets(&store, &case).await;
        }
    }
}

/// Another program deletes a day, and nothing tells that any more. Retention drops the oldest first, so an older file
/// shows that it didn't drop the day. But only one that a retention would have taken: all its rows are in its
/// partition, by the bounds of their times.
#[tokio::test]
async fn an_older_file_shows_that_a_day_was_not_dropped_if_its_bounds_do() {
    for bounds in [true, false] {
        let store = refreshed_rollups(&ROLLUPS, &[]).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let (oldest, day) = (days(&[12], 0, &[1, 2]), Some(day_number(12)));
        if bounds {
            append_unsorted(&t, day, oldest).await;
        } else {
            append_without_bounds(&t, day, oldest).await;
        }
        crate::flush().await;
        append(&store, days(&[11, 10, 1, 0], 0, &[1, 2])).await;
        refresh_only(&store).await;
        let before = all_buckets(&store).await;
        assert_eq!(before[1].len(), 6);
        replace_as(&store, &[11], ("delete", false), |_| true, &[]).await;
        append(&store, days(&[0], 1, &[1])).await;
        append(&store, days(&[0], 2, &[1])).await;
        expired_by_others(&store, Parent::Unnamed).await;
        let report = refresh_only(&store).await;
        check_answers(&store, &format!("bounds: {bounds}")).await;
        if bounds {
            assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new());
            check_buckets(&store, "bounds").await;
        } else {
            // The older one is there, so the report names it, too.
            assert_eq!(report.partitions_taken_for_dropped, [12, 11].map(|age| Chunk::Day.label(day_number(age))));
            assert_eq!(all_buckets(&store).await, before);
        }
    }
}

/// 0.7.0 drops the oldest day, and refreshes the rollups after a late reading for it, without looking for rows that are
/// gone. All later files are newer. So the file with the late reading is the oldest one, and older than the last
/// refresh, but doesn't show that the day was kept.
#[tokio::test]
async fn a_refresh_by_0_7_0_does_not_show_that_a_day_was_kept() {
    let store = refreshed_rollups(&ROLLUPS, &[days(&[12], 0, &[1, 2])]).await;
    replace_as(&store, &[12], ("delete", true), |_| true, &[]).await;
    append(&store, days(&[12], 1, &[1])).await;
    refresh(&store).await;
    for (name, _) in ROLLUPS {
        without_field_ids(&reopen(&store).table(&format!("iot.{name}")).await.unwrap()).await;
    }
    let before = all_buckets(&store).await;
    append(&store, days(&[1, 0], 0, &[1, 2])).await;
    append(&store, days(&[0], 1, &[1])).await;
    expired_by_others(&store, Parent::Unnamed).await;
    let report = maintain(&store).await.unwrap();
    assert_eq!(report.partitions_taken_for_dropped, [Chunk::Day.label(day_number(12))]);
    assert_eq!(all_buckets(&store).await, before);
    check_answers(&store, "after a refresh by 0.7.0").await;
}

/// A reading of the oldest day was written again, without its value. So the day has fewer values than its bucket
/// counts, but as many rows. That isn't a drop, also if nothing tells what happened, and if a compaction has left no
/// file that shows that the day was kept.
#[tokio::test]
async fn a_reading_without_its_value_tells_of_no_drop() {
    for compacted in [false, true] {
        let store = refreshed_rollups(&[], &[days(&[12, 11, 0], 0, &[1, 2])]).await;
        let create = async |name| {
            let sql = format!(
                "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT time_bucket(INTERVAL '1 day', time) AS bucket, \
                 device, max(value) AS total, count(value) AS n FROM iot.r GROUP BY 1, device"
            );
            answer(&Session::new(reopen(&store)), &sql).await.unwrap();
            crate::flush().await;
        };
        create("r_day").await;
        let rows = days(&[12], 0, &[1]);
        let null = new_null_array(rows.column(2).data_type(), 1);
        let columns = vec![rows.column(0).clone(), rows.column(1).clone(), null];
        let again = RecordBatch::try_new(rows.schema(), columns).unwrap();
        append(&store, again.clone()).await;
        if compacted {
            let rest = concat_batches(&rows.schema(), &[again, days(&[12], 0, &[2])]).unwrap();
            replace_as(&store, &[12], ("replace", true), |_| true, &[rest]).await;
        }
        append(&store, days(&[0], 1, &[1])).await;
        append(&store, days(&[0], 2, &[1])).await;
        expired_by_others(&store, Parent::Unnamed).await;
        let before = stored(&store, "r_day").await;
        let report = refresh_only(&store).await;
        assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new(), "compacted: {compacted}");
        create("r_new").await;
        let after = stored(&store, "r_day").await;
        assert_ne!(before, after);
        assert_eq!(after, stored(&store, "r_new").await, "compacted: {compacted}");
    }
}

/// 0.7.0 dropped the first days of a week. The rollup doesn't count its rows, so only the days that are gone tell of
/// it. The next week begins with days off. They were never dropped, since a day before them came in time, and they
/// don't hide the drop.
#[tokio::test]
async fn days_off_after_a_drop_do_not_hide_it() {
    // The day that a week begins with.
    let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 21;
    let next: Vec<i64> = (week - 13..=week - 9).rev().chain([0]).collect();
    let rows = [
        days(&next, 0, &[1]),
        batch(&[(days_ago(week), 1, 100.0)]),
        days(&[week - 1, week - 2, week - 3, week - 4, week - 5], 0, &[1]),
        in_time(&days(&[week - 6], 0, &[1])),
    ];
    let store = refreshed_rollups(&[], &rows).await;
    let sql = "CREATE MATERIALIZED ROLLUP iot.r_week AS SELECT time_bucket(INTERVAL '7 days', time) AS bucket, device, \
               max(value) AS total, min(value) AS n FROM iot.r GROUP BY 1, device";
    answer(&Session::new(reopen(&store)), sql).await.unwrap();
    crate::flush().await;
    replace_as(&store, &[week, week - 1, week - 2, week - 3], ("delete", true), |_| true, &[]).await;
    append(&store, days(&[week - 5], 7, &[1])).await;
    append(&store, days(&[0], 1, &[1])).await;
    expired_by_others(&store, Parent::Unnamed).await;
    let t = reopen(&store).table("iot.r").await.unwrap();
    t.set_properties(&[("retention", Some(&format!("{}d", week - 9)))]).await.unwrap();
    crate::flush().await;
    let before = stored(&store, "r_week").await;
    let report = refresh_only(&store).await;
    assert_eq!(report.partitions_taken_for_dropped, [Chunk::Day.label(day_number(week - 3))]);
    assert_eq!(stored(&store, "r_week").await, before);
}

/// A file that is in no partition shows nothing of a drop, and doesn't hide one. One can be in none since another
/// program left its partition out, or since it had partitioned the table by device for a while. Then a partition's
/// value is no time any more.
#[tokio::test]
async fn buckets_of_dropped_days_stay_beside_a_file_in_no_partition() {
    for by_device in [false, true] {
        let case = format!("a file in no partition, by device: {by_device}");
        let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
        if by_device {
            append_unsorted(&once_by_device(&store).await, Some(1), days(&[0], 1, &[1])).await;
        } else {
            let t = reopen(&store).table("iot.r").await.unwrap();
            append_to_no_partition(&t, Some(day_number(0)), days(&[0], 1, &[1])).await;
        }
        crate::flush().await;
        refresh_only(&store).await;
        let before = all_buckets(&store).await;
        drop_days(&store, &[12, 11], false, Expired::ByPyIceberg).await;

        let raw = reopen(&store).table("iot.r").await.unwrap();
        let files = raw.files().await.unwrap();
        assert_eq!(files.iter().filter(|f| raw.partition_of(f).is_none()).count(), 1, "{case}");
        let report = refresh_only(&store).await;
        assert_eq!(report.partitions_taken_for_dropped, [Chunk::Day.label(day_number(11))], "{case}");
        assert_eq!(all_buckets(&store).await, before, "{case}");
        check_answers(&store, &case).await;
    }
}

/// `iot.r`, after another program had partitioned it by device and set that back.
async fn once_by_device(store: &Arc<FaultyStore>) -> Table {
    let t = reopen(store).table("iot.r").await.unwrap();
    change_metadata(&t, |metadata| {
        let field = json!({"name": "device", "transform": "identity", "source-id": 2, "field-id": 1001});
        metadata["partition-specs"].as_array_mut().unwrap().push(json!({"spec-id": 1, "fields": [field]}));
    })
    .await;
    reopen(store).table("iot.r").await.unwrap()
}

/// Another program has moved the oldest day to a file whose partition is no time, although its value could be another
/// day's. The first record must not say that the day was dropped, or its bucket would never get a late reading.
#[tokio::test]
async fn a_day_that_moved_to_a_file_in_no_partition_was_not_dropped() {
    let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
    without_record(&store).await;
    append_unsorted(&once_by_device(&store).await, Some(day_number(5)), days(&[12], 0, &[1, 2])).await;
    crate::flush().await;
    replace_as(&store, &[12], ("replace", false), |_| true, &[]).await;
    for late in [None, Some(days(&[12], 1, &[1]))] {
        if let Some(late) = late {
            append(&store, late).await;
        }
        let report = maintain(&store).await.unwrap();
        assert_eq!((report.partitions_taken_for_dropped, report.rollup_rows_skipped), (vec![], 0));
        check_buckets(&store, "a file in no partition").await;
        check_answers(&store, "a file in no partition").await;
    }
}

/// Days with readings that another program corrected or deleted, in commits that don't say who made them.
async fn corrected_then_deleted(corrected: &[i64], deleted: &[i64]) -> Arc<FaultyStore> {
    let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
    // With the index of the snapshot before, a delete that loses it shows that it is another program's.
    let t = reopen(&store).table("iot.r").await.unwrap();
    append_without_index(&t, &[days(&[0], 5, &[1])]).await;
    crate::flush().await;
    for age in corrected {
        let rows = batch(&[1, 2].map(|device| (days_ago(*age), device, 1000.0)));
        replace_as(&store, &[*age], ("overwrite", false), |_| true, &[rows]).await;
    }
    replace_as(&store, deleted, ("delete", false), |_| true, &[]).await;
    store
}

/// Marks the current snapshot as one of another program, as Iceberg's libraries do.
async fn mark(store: &Arc<FaultyStore>) {
    let t = reopen(store).table("iot.r").await.unwrap();
    change_metadata(&t, |metadata| {
        let id = metadata["current-snapshot-id"].clone();
        let mut snapshots = metadata["snapshots"].as_array_mut().unwrap().iter_mut();
        snapshots.find(|s| s["snapshot-id"] == id).unwrap()["summary"]["changed-partition-count"] = json!("1");
    })
    .await;
    crate::flush().await;
}

/// The retention of 0.7.0 would have taken the corrected day as well, as it was when the retention began, and failed.
#[tokio::test]
async fn a_delete_after_a_correction_is_not_taken_for_a_retention() {
    for (marked, index, by) in [(true, false, "auto"), (false, false, "auto"), (false, true, "auto")]
        .into_iter()
        .chain(["series", "time"].map(|by| (false, false, by)))
    {
        let case = format!("marked: {marked}, an index afterwards: {index}, by {by}");
        let store = corrected_then_deleted(&[12], &[11]).await;
        for (name, _) in ROLLUPS {
            let rollup = reopen(&store).table(&format!("iot.{name}")).await.unwrap();
            rollup.set_properties(&[("rollup-refresh-by", Some(by))]).await.unwrap();
        }
        crate::flush().await;
        if marked {
            mark(&store).await;
        }
        if index {
            append(&store, days(&[0], 1, &[1])).await;
        }
        let report = refresh_only(&store).await;
        assert_eq!(report.partitions_taken_for_dropped, Vec::<String>::new(), "{case}");
        check_buckets(&store, &case).await;
        check_answers(&store, &case).await;
        assert_eq!(buckets(&store, "r_day", 9).await.len(), 2, "{case}");
    }
}

/// The deletion of the oldest days as a whole looks like a retention, also after a correction of one of them.
#[tokio::test]
async fn a_delete_of_all_that_a_retention_takes_is_taken_for_one() {
    // The report names the days that were corrected, and the last one.
    for (corrected, named) in [(&[][..], &[11][..]), (&[12], &[12, 11]), (&[12, 11], &[12, 11])] {
        let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
        let before = all_buckets(&store).await;
        let store = corrected_then_deleted(corrected, &[12, 11]).await;
        let report = refresh_only(&store).await;
        let named: Vec<_> = named.iter().map(|age| Chunk::Day.label(day_number(*age))).collect();
        assert_eq!(report.partitions_taken_for_dropped, named, "{corrected:?}");
        assert_eq!(all_buckets(&store).await, before, "{corrected:?}");
        check_answers(&store, &format!("{corrected:?}")).await;
    }
}

/// 0.7.0 begins a retention, and other commits come before its own: late readings of the days that it drops, also in
/// several commits, and of today. It leaves those.
#[tokio::test]
async fn a_retention_that_leaves_late_readings_is_one() {
    for late in [&[&[12][..]][..], &[&[11]], &[&[12, 11, 0], &[0], &[12]]] {
        let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
        let before = all_buckets(&store).await;
        for (hour, ages) in (1..).zip(late) {
            let t = reopen(&store).table("iot.r").await.unwrap();
            append_without_index(&t, &[days(ages, hour, &[3])]).await;
            crate::flush().await;
        }
        // The files that it began with are the first of each day.
        delete_first_files(&store).await;
        let report = refresh_only(&store).await;
        assert!(!report.partitions_taken_for_dropped.is_empty(), "{late:?}");
        assert_eq!(all_buckets(&store).await, before, "{late:?}");
        check_answers(&store, &format!("{late:?}")).await;
    }
}

/// A delete of the first commit's files of the days 12 and 11.
async fn delete_first_files(store: &Arc<FaultyStore>) {
    replace_as(store, &[12, 11], ("delete", false), |i| i < 2, &[]).await;
}

/// Without the snapshots from before the correction, nothing tells that a retention can't have begun there. So the
/// buckets stay, and the report names the days.
#[tokio::test]
async fn a_delete_whose_earlier_snapshots_have_expired_is_taken_for_a_retention() {
    let store = refreshed_rollups(&ROLLUPS, &[days(&[12, 11, 1, 0], 0, &[1, 2])]).await;
    let before = all_buckets(&store).await;
    let store = corrected_then_deleted(&[12], &[11]).await;
    expire_all_but(&store, 2).await;
    let report = refresh_only(&store).await;
    assert_eq!(report.partitions_taken_for_dropped, [12, 11].map(|age| Chunk::Day.label(day_number(age))));
    assert_eq!(all_buckets(&store).await, before);
    check_answers(&store, "expired").await;
}

/// Another program expires all snapshots but the `newest` ones.
async fn expire_all_but(store: &Arc<FaultyStore>, newest: usize) {
    let t = reopen(store).table("iot.r").await.unwrap();
    change_metadata(&t, |metadata| {
        let snapshots = metadata["snapshots"].as_array_mut().unwrap();
        snapshots.sort_by_key(|s| s["sequence-number"].as_i64());
        snapshots.drain(..snapshots.len() - newest);
        let left: Vec<_> = snapshots.iter().map(|s| s["snapshot-id"].clone()).collect();
        metadata["snapshot-log"].as_array_mut().unwrap().retain(|entry| left.contains(&entry["snapshot-id"]));
    })
    .await;
    crate::flush().await;
}

/// A refresh reads earlier versions only for a delete that doesn't say who made it, and that left files of its time:
/// those from the newest deleted file on, up to where the first file came that it left.
#[tokio::test]
async fn only_a_delete_without_a_mark_reads_earlier_versions() {
    let requests = async |corrected: &[i64], deleted: &[i64], marked: bool| {
        let store = corrected_then_deleted(corrected, deleted).await;
        if marked {
            mark(&store).await;
        }
        store.cut(None);
        let before = store.gets();
        refresh_only(&store).await;
        // Two readers at once can both fetch a file.
        let read: BTreeSet<_> = store.read()[before..].iter().cloned().collect();
        let of = |name: &str| read.iter().filter(|path| path.contains("/r/metadata/") && path.contains(name)).count();
        (of("/snap-"), of(".avro"))
    };
    // The day before was corrected. Only the version before that can tell: its list, and a manifest.
    let (marked, unmarked) = (requests(&[12], &[11], true).await, requests(&[12], &[11], false).await);
    assert_eq!(unmarked, (marked.0 + 1, marked.1 + 2));
    // An older file was left, or nothing.
    assert_eq!(requests(&[], &[11], false).await, requests(&[], &[11], true).await);
    assert_eq!(requests(&[], &[12, 11], false).await, requests(&[], &[12, 11], true).await);
}
