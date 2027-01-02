//! What a refresh that looks for the changed series can miss, each in a test of its own.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{AsArray, Float64Array, RecordBatch};
use arrow::compute::{cast, filter_record_batch};
use arrow::datatypes::{DataType, Float64Type, Schema, TimeUnit};

use super::deleted_rows::{
    Parent, append_one, by_another_program, change_rows, check_buckets, compacted_with_deletes, created_now,
    expired_by_others, expired_by_timelake, of_day, refresh_only, refreshed,
};
use super::taken::tests::{append, refreshed_rollups, replace_as};
use super::tests::{create_rollup, day_number, days, days_ago, stored, without_record};
use crate::commit::{Change, commit};
use crate::storage::Uploads;
use crate::table::LiveEntry;
use crate::testing::{FaultyStore, batch, faulty_lake, no_maintenance, opts, reopen};
use crate::write::file_partition;
use crate::{Session, TableOptions};

/// Another program deleted readings, and the snapshots that tell are gone. Only the counts say that buckets have rows
/// too many, and no file says of which series.
#[tokio::test]
async fn buckets_that_only_counts_tell_of_are_computed() {
    let store = refreshed(&[20, 12, 11, 10, 0]).await;
    without_record(&store).await;
    change_rows(&store, |t, d| d == 1 && of_day(t, 11), &[]).await;
    append_one(&store).await;
    expired_by_others(&store, Parent::Named).await;
    refresh_only(&store).await;
    check_buckets(&store, "only the counts tell").await;
}

/// An earlier release dropped a day by its retention, without a record of it. The commit takes files out, but its rows
/// aren't deleted ones: the rollups keep their buckets.
#[tokio::test]
async fn buckets_of_a_dropped_partition_stay() {
    let store = refreshed(&[12, 11, 0]).await;
    without_record(&store).await;
    let before = stored(&store, "r_hour").await;
    replace_as(&store, &[12], ("delete", true), |_| true, &[]).await;
    append(&store, days(&[11], 1, &[1])).await;
    refresh_only(&store).await;
    let after = stored(&store, "r_hour").await;
    let of_the_day = |rows: &str| rows.lines().skip(3).take(2 * 24).map(String::from).collect::<Vec<_>>();
    assert_eq!(of_the_day(&after), of_the_day(&before));
    assert_ne!(after, before, "the late reading of the next day");
}

/// Readings can come with times of any unit, with or without a zone. The table stores microseconds, and computed buckets
/// are in nanoseconds. A series that changed is found in all of them, after a late reading and after a delete.
#[tokio::test]
async fn changed_series_are_found_with_times_of_any_type() {
    let units = [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond];
    for (unit, zone) in units.into_iter().flat_map(|unit| [None, Some("UTC"), Some("Europe/Kyiv")].map(|z| (unit, z))) {
        let time = DataType::Timestamp(unit, zone.map(Into::into));
        let store = refreshed_with(&time, opts()).await;

        append(&store, with_times(&days(&[12], 1, &[1]), &time)).await;
        assert_eq!(refresh_only(&store).await.rollup_rows, 2, "{time}: one device's day and its week");
        check(&store, &time).await;

        change_rows(&store, |t, d| d == 2 && of_day(t, 12), &[]).await;
        refresh_only(&store).await;
        check(&store, &time).await;
    }
}

/// Both rollups have what they would have if they were created now.
async fn check(store: &Arc<FaultyStore>, time: &DataType) {
    for name in ["r_day", "r_week"] {
        assert_eq!(stored(store, name).await, created_now(store, name).await, "{name}, {time}");
    }
}

/// `iot.r` with readings of eight devices whose times are of type `time`, and two rollups that are up to date. The first
/// day and the last one are in different weeks.
async fn refreshed_with(time: &DataType, options: TableOptions) -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let rows = with_times(&days(&[12, 0], 0, &[1, 2, 3, 4, 5, 6, 7, 8]), time);
    let t = lake.create_table("iot.r", &rows.schema(), options).await.unwrap();
    let session = Session::new(lake);
    for (name, width) in [("r_day", "1 day"), ("r_week", "7 days")] {
        session.sql(&create_rollup(name, width)).await.unwrap().collect().await.unwrap();
    }
    t.refresh().await.unwrap().append(&[rows], no_maintenance()).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    store
}

/// `rows` with their times as `time`.
fn with_times(rows: &RecordBatch, time: &DataType) -> RecordBatch {
    let (mut fields, mut columns) = (rows.schema().fields().to_vec(), rows.columns().to_vec());
    fields[0] = Arc::new(fields[0].as_ref().clone().with_data_type(time.clone()));
    columns[0] = cast(&columns[0], time).unwrap();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// A rollup's keys can be floats. Whether two of them are the same series has to be answered as `GROUP BY` does it.
#[tokio::test]
async fn changed_series_are_found_with_floats_as_keys() {
    // So many that one of them isn't enough for whole buckets.
    let others = (1..12).map(f64::from);
    let devices: Vec<f64> = [0.0, -0.0, f64::NAN, -f64::NAN].into_iter().chain(others).collect();
    let rows = |day, minute, devices: &[f64]| {
        let numbers: Vec<i32> = (0..).take(devices.len()).collect();
        with_devices(&days(&[day], minute, &numbers), devices)
    };
    let (lake, store) = faulty_lake();
    let t = lake.create_table("iot.r", &rows(12, 0, &devices).schema(), opts()).await.unwrap();
    let session = Session::new(lake);
    for (name, width) in [("r_day", "1 day"), ("r_week", "7 days")] {
        session.sql(&create_rollup(name, width)).await.unwrap().collect().await.unwrap();
    }
    let t = t.refresh().await.unwrap();
    let first: Vec<_> = (0..4).map(|minute| rows(12, minute, &devices)).chain([rows(0, 0, &devices)]).collect();
    t.append(&first, no_maintenance()).await.unwrap();
    crate::flush().await;
    refresh_only(&store).await;
    check_in_any_order(&store, "the first refresh").await;
    for (minute, &device) in (10..).zip(&devices[..5]) {
        append(&store, rows(12, minute, &[device])).await;
        assert_ne!(refresh_only(&store).await.rollup_rows_by_series, 0);
        check_in_any_order(&store, &format!("a late reading of {device:?}")).await;
    }
    for &device in &devices[..5] {
        without_device(&store, device).await;
        refresh_only(&store).await;
        check_in_any_order(&store, &format!("without {device:?}")).await;
    }
}

/// `rows` with these devices instead of theirs.
fn with_devices(rows: &RecordBatch, devices: &[f64]) -> RecordBatch {
    let (mut fields, mut columns) = (rows.schema().fields().to_vec(), rows.columns().to_vec());
    fields[1] = Arc::new(fields[1].as_ref().clone().with_data_type(DataType::Float64));
    columns[1] = Arc::new(Float64Array::from(devices.to_vec()));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Another program deletes the readings of the oldest day of a device whose key has these bits.
async fn without_device(store: &Arc<FaultyStore>, device: f64) {
    let t = reopen(store).table("iot.r").await.unwrap();
    let (uploads, mut added) = (Uploads::default(), vec![]);
    let is_old = |f: &&LiveEntry| file_partition(&f.data_file) == Some(day_number(12));
    let removed: Vec<_> = t.files().await.unwrap().iter().filter(is_old).cloned().collect();
    for f in &removed {
        let of = t.clone().without_check().with_files(Arc::new(vec![f.clone()]));
        for rows in crate::query::all_rows(&of).await.unwrap() {
            let devices = rows.column_by_name("device").unwrap().as_primitive::<Float64Type>();
            let stays = devices.values().iter().map(|d| Some(d.to_bits() != device.to_bits())).collect();
            let rows = filter_record_batch(&rows, &stays).unwrap();
            if rows.num_rows() > 0 {
                added.extend(t.write_files(&[rows], &uploads).await.unwrap().0);
            }
        }
    }
    let change = if added.is_empty() {
        Change::Delete { removed, lvi_cutoff: None, dropped_before: None }
    } else {
        Change::Overwrite { removed, added, latest: None }
    };
    let (t, _) = commit(&t, change, HashMap::new(), uploads).await.unwrap();
    by_another_program(&t, |_| ()).await;
}

/// Both rollups have what they would have if they were created now. Keys that print the same can be in any order.
async fn check_in_any_order(store: &Arc<FaultyStore>, case: &str) {
    let lines = |rows: String| {
        let mut lines: Vec<_> = rows.lines().map(String::from).collect();
        lines.sort();
        lines
    };
    for name in ["r_day", "r_week"] {
        assert_eq!(lines(stored(store, name).await), lines(created_now(store, name).await), "{name}, {case}");
    }
}

/// Without an insertion time, the later commit's copy of a reading wins. A program that writes both copies again in one
/// commit makes them equal, and the other one can win. All rows are still there, so their contents don't show it.
#[tokio::test]
async fn copies_that_were_written_again_together_are_computed() {
    let time = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let store = refreshed_with(&time, TableOptions { ingest_time: Some(false), ..opts() }).await;
    append(&store, batch(&[(days_ago(12), 1, 5.0)])).await;
    refresh_only(&store).await;
    check(&store, &time).await;
    let before = stored(&store, "r_day").await;

    // Which copy wins can depend on the names of the files, which are random.
    let mut times = 0;
    while created_now(&store, "r_day").await == before {
        times += 1;
        assert!(times < 64, "the same copy won each time");
        write_again(&store, times % 2 == 0).await;
    }
    refresh_only(&store).await;
    check(&store, &time).await;
    assert_ne!(stored(&store, "r_day").await, before);
}

/// Another program writes the files of the oldest day again, in one commit.
async fn write_again(store: &Arc<FaultyStore>, reversed: bool) {
    let t = reopen(store).table("iot.r").await.unwrap();
    let (uploads, mut added) = (Uploads::default(), vec![]);
    let is_old = |f: &&LiveEntry| file_partition(&f.data_file) == Some(day_number(12));
    let mut removed: Vec<_> = t.files().await.unwrap().iter().filter(is_old).cloned().collect();
    if reversed {
        removed.reverse();
    }
    for f in &removed {
        let of = t.clone().without_check().with_files(Arc::new(vec![f.clone()]));
        let rows = crate::query::all_rows(&of).await.unwrap();
        added.extend(t.write_files(&rows, &uploads).await.unwrap().0);
    }
    let change = Change::Overwrite { removed, added, latest: None };
    let (t, _) = commit(&t, change, HashMap::new(), uploads).await.unwrap();
    by_another_program(&t, |_| ()).await;
}

/// A refresh takes out the file with the buckets of a delete whose snapshot has expired, and writes its other buckets
/// again. A late reading changed one of those: the refresh writes that one as it computed it, and not the old copy too.
#[tokio::test]
async fn a_bucket_is_written_once_when_its_file_is_replaced() {
    let devices = [1, 2, 3, 4, 5, 6, 7, 8];
    let widths = [("r_day", "1 day"), ("r_week", "7 days")];
    let store = refreshed_rollups(&widths, &[days(&[12, 11, 0], 0, &devices)]).await;
    // Of two copies in one commit, a random one wins: so more than once.
    for (minute, deleted) in (1..).zip(2..8) {
        change_rows(&store, |t, d| d == deleted && of_day(t, 12), &[]).await;
        append(&store, days(&[11], minute, &[1])).await;
        expired_by_timelake(&store).await;
        refresh_only(&store).await;
        for (name, _) in widths {
            assert_eq!(stored(&store, name).await, created_now(&store, name).await, "{name}, {deleted}");
        }
    }
}

/// A file with deletes has no readings, so it can't say which series changed.
#[tokio::test]
async fn files_with_deletes_are_not_read_as_readings() {
    for partitioned in [true, false] {
        let store = refreshed(&[12, 11, 10, 0]).await;
        compacted_with_deletes(&store, partitioned).await;
        refresh_only(&store).await;
        check_buckets(&store, &format!("partitioned: {partitioned}")).await;
    }
}
