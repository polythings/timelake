//! Tests of which append does the maintenance that several find due (spec 20, #443).

use std::sync::Arc;

use timelake_format::value::Choice as _;
use timelake_format::{AutoMaintainBy, Chunk};

use super::*;
use crate::testing::commits::tag;
use crate::testing::{FaultyStore, answer, batch, faulty_lake, no_maintenance, opts, reopen, schema};
use crate::{Lake, Session, property};

const DAY: i64 = 86_400_000_000;
const HOUR: i64 = DAY / 24;
/// How many processes append at the same time.
const WRITERS: i64 = 8;

/// Something that the first of the appends makes due.
#[derive(Clone, Copy, Debug, PartialEq)]
enum What {
    Merge,
    Cold,
    /// Rows that are past the retention when they are written.
    Backfill,
    Expiry,
    Rollup,
}

const ALL: [What; 5] = [What::Merge, What::Cold, What::Backfill, What::Expiry, What::Rollup];

impl What {
    /// Table `iot.r`, for which this is due after one more append at `now` µs.
    async fn before(self, by: AutoMaintainBy, now: i64) -> (Arc<FaultyStore>, Table) {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        let set: &[(&str, &str)] = match self {
            Self::Backfill => &[(property::RETENTION, "100h")],
            Self::Expiry => &[(property::MIN_SNAPSHOTS, "1"), (property::MAX_SNAPSHOTS, "2")],
            Self::Merge | Self::Cold | Self::Rollup => &[],
        };
        o.chunk = Some(Chunk::Hour);
        o.properties.extend(set.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())));
        o.properties.insert(property::AUTO_MAINTAIN_BY.into(), by.name().into());
        let mut t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        if self == Self::Rollup {
            let sql = "CREATE MATERIALIZED ROLLUP iot.hourly AS SELECT time_bucket(INTERVAL '1 hour', time) AS bucket,
                       device, count(*) AS n FROM iot.r GROUP BY 1, device WITH (refresh_interval = '0s')";
            answer(&Session::new(lake), sql).await.unwrap();
        }
        let (n, first, step) = match self {
            Self::Merge => (7, now, 1),
            Self::Cold => (4, now - 3 * HOUR, 1),
            Self::Backfill => (2, now - 120 * HOUR, 1),
            // One in each partition, so that there is nothing to merge.
            Self::Expiry => (21, now - 80 * HOUR, HOUR),
            Self::Rollup => (1, now, 1),
        };
        for i in 0..n {
            t = append(&t, first + i * step).await;
        }
        crate::flush().await;
        (store, t)
    }

    fn done(self, report: &MaintainReport) -> bool {
        let done = [
            (Self::Merge, report.files_rewritten >= 8),
            (Self::Cold, report.files_rewritten == 4),
            (Self::Backfill, report.files_dropped == 2),
            (Self::Expiry, report.snapshots_expired > 0),
            (Self::Rollup, report.rollups_refreshed == 1),
        ];
        let done: Vec<_> = done.into_iter().filter(|(_, done)| *done).map(|(what, _)| what).collect();
        assert!(done.is_empty() || done == [self], "{self:?}: {report:?}");
        assert!(!done.is_empty() || report.is_noop(), "{self:?}: {report:?}");
        !done.is_empty()
    }
}

/// One row, without maintenance and without a word about it.
async fn append(t: &Table, time: i64) -> Table {
    let (t, result) = t.append(&[batch(&[(time, 1, 1.0)])], no_maintenance()).await.unwrap();
    assert!(result.appended.is_empty());
    t
}

/// The `n`th append after [`What::before`], counted from 1, which leaves its maintenance for later. The first row is of
/// now, and each other one is alone in its partition, so that it makes nothing else due.
async fn append_nth(t: &Table, n: i64, now: i64) -> (Table, Appended) {
    let time = if n == 1 { now } else { now - (4 + n) * HOUR };
    let later = AppendOptions { maintain_later: true, ..AppendOptions::default() };
    let (t, result) = t.append(&[batch(&[(time, 2, 1.0)])], later).await.unwrap();
    assert!(result.maintenance.is_none() && !result.appended.is_empty());
    (t, result.appended)
}

/// Appends of [`WRITERS`] processes that began at the same time.
async fn at_once(store: &Arc<FaultyStore>, now: i64) -> Vec<(Table, Appended)> {
    let begin = |_| async { reopen(store).table("iot.r").await.unwrap() };
    let tables = futures::future::join_all((0..WRITERS).map(begin)).await;
    let mut done = vec![];
    for (t, i) in tables.iter().zip(1..) {
        done.push(append_nth(t, i, now).await);
    }
    crate::flush().await;
    done
}

/// An hour that has not ended yet, in the middle: rows of now, for the retention.
fn now() -> i64 {
    chrono::Utc::now().timestamp_micros().div_euclid(HOUR) * HOUR + HOUR / 2
}

async fn count(lake: &Lake) -> String {
    answer(&Session::new(lake.clone()), "SELECT count(*) AS n FROM iot.r").await.unwrap()
}

/// Eight processes append at the same time, and the first of them makes something due. It does it, whenever its turn
/// comes. The others leave it, and read only which versions are the newest: of the table (whether their own version is
/// still there, whether there is a later one, and the head), and of its rollup (the head), since another process may have
/// refreshed that. With `every-append`, the second does it as well.
#[tokio::test]
async fn one_of_the_appends_does_what_all_find_due() {
    for what in ALL {
        let now = now();
        let (store, _) = what.before(AutoMaintainBy::OneAppend, now).await;
        let mut appends = at_once(&store, now).await;
        let first = appends.remove(0);
        let read = store.gets();
        for (t, appended) in &appends {
            let (after, report) = t.maintain_after(appended).await.unwrap();
            assert!(!what.done(&report), "{what:?}: {report:?}");
            assert_eq!(after.version(), appends.last().unwrap().0.version());
        }
        let heads = if what == What::Rollup { 2 } else { 1 };
        let read = &store.read()[read..];
        let versions = |path: &String| path.ends_with(".metadata.json") || path.ends_with("/timelake-head");
        assert!(read.iter().all(versions), "{what:?}: {read:?}");
        assert!(read.len() <= (2 + heads) * appends.len(), "{what:?}: {read:?}");
        let report = first.0.maintain_after(&first.1).await.unwrap().1;
        assert!(what.done(&report), "{what:?}: {report:?}");

        let (_, t) = what.before(AutoMaintainBy::EveryAppend, now).await;
        let t = append_nth(&t, 1, now).await.0;
        let (t, second) = append_nth(&t, 1, now).await;
        let report = t.maintain_after(&second).await.unwrap().1;
        assert!(what.done(&report), "{what:?}: {report:?}");
    }
}

/// The process of the append that made something due ends right after the commit. The 17th one does it, and if that
/// process ends too, the 33rd.
#[tokio::test]
async fn another_append_does_what_was_left() {
    for (what, dies) in ALL.into_iter().flat_map(|what| [(what, 1), (what, 2)]) {
        let now = now();
        let (store, _) = what.before(AutoMaintainBy::OneAppend, now).await;
        let mut t = at_once(&store, now).await.pop().unwrap().0;
        let mut done = vec![];
        for n in WRITERS + 1..=16 * dies + 1 {
            let (next, appended) = append_nth(&t, n, now).await;
            t = next;
            // The one that takes over ends too, if two do.
            if dies == 2 && n == 17 {
                continue;
            }
            let (next, report) = t.maintain_after(&appended).await.unwrap();
            t = next;
            if what.done(&report) {
                done.push(n);
            }
        }
        assert_eq!(done, [16 * dies + 1], "{what:?}, {dies} die");
    }
}

/// The append that makes a partition cold ends before its maintenance. The others go on with the partition of now, whose
/// files are merged again and again. The 17th append still takes over.
#[tokio::test]
async fn a_cold_partition_is_merged_while_others_append_to_the_newest() {
    for (by, expected) in [(AutoMaintainBy::EveryAppend, 2), (AutoMaintainBy::OneAppend, 17)] {
        let now = now();
        let (store, t) = What::Cold.before(by, now).await;
        let last = t.current_snapshot().unwrap().sequence_number();
        let (mut t, _) = append_nth(&reopen(&store).table("iot.r").await.unwrap(), 1, now).await;
        let (mut n, mut merges) = (1, 0);
        while t.files().await.unwrap().iter().filter(|e| e.sequence_number <= last).count() > 1 {
            n += 1;
            assert!(n <= 17, "{by:?}");
            let (next, result) = t.append(&[batch(&[(now + n, 2, 1.0)])], AppendOptions::default()).await.unwrap();
            merges += usize::from(result.maintenance.is_some_and(|report| report.unwrap().files_rewritten > 0));
            t = next;
        }
        assert_eq!(n, expected, "{by:?}");
        assert!(by == AutoMaintainBy::EveryAppend || merges > 1, "{merges}");
    }
}

/// A device with a wrong clock sent a row from 100 years ahead. The partition of now still gets rows, so it isn't cold:
/// its files are merged in size tiers, as without that row.
#[tokio::test]
async fn a_row_from_the_future_makes_no_partition_cold() {
    for by in [AutoMaintainBy::EveryAppend, AutoMaintainBy::OneAppend] {
        let mut rewritten = vec![];
        for first in [-2 * HOUR, 36_500 * DAY] {
            let now = now();
            let (store, _) = What::Merge.before(by, now).await;
            let mut t = reopen(&store).table("iot.r").await.unwrap();
            let mut files = vec![];
            for time in std::iter::once(first).chain(10..40) {
                let (next, result) =
                    t.append(&[batch(&[(now + time, 2, 1.0)])], AppendOptions::default()).await.unwrap();
                files.push(result.maintenance.map_or(0, |report| report.unwrap().files_rewritten));
                t = next;
            }
            rewritten.push(files);
        }
        assert!(rewritten[0].contains(&8), "{by:?}: {rewritten:?}");
        assert_eq!(rewritten[1], rewritten[0], "{by:?}");
    }
}

/// With the default settings, a partition becomes cold after the snapshot of its last append has expired. One append
/// merges it all the same, since enough of those before it are listed.
#[tokio::test]
async fn one_append_merges_a_cold_partition_whose_last_append_has_expired() {
    let now = now();
    let (store, mut t) = What::Cold.before(AutoMaintainBy::OneAppend, now).await;
    let last = t.current_snapshot().unwrap().sequence_number();
    t = t.set_properties(&[(property::MIN_SNAPSHOTS, Some("1")), (property::MAX_SNAPSHOTS, Some("20"))]).await.unwrap();
    // Each in a partition of its own, before the one that becomes cold.
    for n in 100.. {
        if t.metadata().snapshots().all(|s| s.sequence_number() > last) {
            break;
        }
        t = t.append(&[batch(&[(now - n * HOUR, 2, 1.0)])], AppendOptions::default()).await.unwrap().0;
    }
    crate::flush().await;
    let mut appends = at_once(&store, now).await;
    let first = appends.remove(0);
    for (t, appended) in &appends {
        assert!(t.maintain_after(appended).await.unwrap().1.is_noop());
    }
    assert!(What::Cold.done(&first.0.maintain_after(&first.1).await.unwrap().1));
}

/// The same in a table that keeps few snapshots, where a commit is soon no longer listed. The first one that says that
/// data moved on is another one after each expiry. Once the last append to the cold partition has expired, the next one
/// to the table merges it.
#[tokio::test]
async fn a_cold_partition_is_merged_in_a_table_with_few_snapshots() {
    for (max_snapshots, min_files) in [(5, 2), (5, 4), (2, 2), (20, 3)] {
        let now = now();
        let (store, t) = What::Cold.before(AutoMaintainBy::OneAppend, now).await;
        let last = t.current_snapshot().unwrap().sequence_number();
        let (max, min) = (max_snapshots.to_string(), min_files.to_string());
        let settings = [
            (property::MIN_SNAPSHOTS, Some("1")),
            (property::MAX_SNAPSHOTS, Some(max.as_str())),
            (property::COMPACT_MIN_FILES, Some(min.as_str())),
        ];
        t.set_properties(&settings).await.unwrap();
        let (mut t, _) = append_nth(&reopen(&store).table("iot.r").await.unwrap(), 1, now).await;
        let (mut n, mut listed) = (1, true);
        while t.files().await.unwrap().iter().filter(|e| e.sequence_number <= last).count() > 1 {
            let case = format!("{max_snapshots} snapshots, merged from {min_files} files on: {n}");
            assert!(n <= 17 && listed, "{case}");
            listed = t.metadata().snapshots().any(|s| s.sequence_number() <= last);
            n += 1;
            t = t.append(&[batch(&[(now + n, 2, 1.0)])], AppendOptions::default()).await.unwrap().0;
        }
    }
}

/// A tag on an old snapshot, in a table that keeps few of them: the commit that made something due has expired, and the
/// tagged one, which is older, is still listed. The append that made it due ended before its maintenance, and only every
/// second one after it does any. It is done all the same.
#[tokio::test]
async fn a_tag_does_not_keep_maintenance_from_being_done() {
    for what in [What::Merge, What::Cold, What::Backfill, What::Rollup] {
        let now = now();
        let (store, t) = what.before(AutoMaintainBy::OneAppend, now).await;
        let t = tag(&t, "backup").await;
        let tagged = t.current_snapshot().unwrap().sequence_number();
        let settings = [(property::MIN_SNAPSHOTS, Some("1")), (property::MAX_SNAPSHOTS, Some("5"))];
        t.set_properties(&settings).await.unwrap();
        let (mut t, _) = append_nth(&reopen(&store).table("iot.r").await.unwrap(), 1, now).await;
        let (mut n, mut refreshed) = (1, false);
        loop {
            let old = t.files().await.unwrap().iter().filter(|e| e.sequence_number <= tagged).count();
            let done = match what {
                What::Backfill => old == 0,
                What::Rollup => refreshed,
                _ => old <= 1,
            };
            if done {
                break;
            }
            assert!(n <= 80, "{what:?}");
            t = append(&t, now + n).await;
            let rows = [batch(&[(now + n + 1, 2, 1.0)])];
            let (next, result) = t.append(&rows, AppendOptions::default()).await.unwrap();
            refreshed = result.maintenance.is_some_and(|report| report.unwrap().rollups_refreshed > 0);
            (t, n) = (next, n + 2);
        }
        let listed: Vec<_> = t.metadata().snapshots().map(|s| s.sequence_number()).collect();
        assert!(listed.contains(&tagged) && !listed.contains(&(tagged + 1)), "{what:?}: {listed:?}, {tagged}");
    }
}

/// One run for several appends does what each of them would have done. For none, it does nothing.
#[tokio::test]
async fn one_run_does_the_maintenance_after_several_appends() {
    for what in ALL {
        let now = now();
        let (store, _) = what.before(AutoMaintainBy::OneAppend, now).await;
        let mut appended = Appended::default();
        let mut last = None;
        for (t, append) in at_once(&store, now).await {
            appended.join(append);
            last = Some(t);
        }
        let t = last.unwrap();
        let requests = store.requests();
        let (same, report) = t.maintain_after(&Appended::default()).await.unwrap();
        assert!(same.version() == t.version() && report.is_noop() && store.requests() == requests);

        let before = count(&reopen(&store)).await;
        let (after, report) = t.maintain_after(&appended).await.unwrap();
        assert!(what.done(&report), "{what:?}: {report:?}");
        let again = after.maintain_after(&appended).await.unwrap().1;
        assert!(again.is_noop(), "{what:?}: {again:?}");
        crate::flush().await;
        let dropped = what == What::Backfill;
        assert_eq!(count(&reopen(&store)).await == before, !dropped, "{what:?}");
    }
}
