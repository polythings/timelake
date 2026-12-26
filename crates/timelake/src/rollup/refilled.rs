//! Partitions that an earlier release dropped without a record, and that late readings have begun again. Such a
//! partition is there, so its rollups' buckets look like ones to compute again. What gives it away is that a rollup
//! counts more rows there than the table has. The files don't: compaction, and other programs, change which are older.
//!
//! Rows that another program deleted look the same. If the snapshots show that ([`Taken`]), the partition isn't taken
//! for a dropped one. If they don't, it can be: queries on the raw table read its rows then, and the bucket stays as it
//! was.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use super::columns::field_ids;
use super::taken::{Column, Taken};
use super::{Aggregate, Definition, RollupFunction, goes_with, partition_times};
use crate::Chunk;
use crate::error::Result;
use crate::ranges::{Ranges, ceil, floor, subtract};
use crate::table::{LiveEntry, Table};

/// From here on, retention has dropped nothing of `raw`, whose live files are `files`: the first partition that has a
/// row from before its end, or the one that is open now. Retention only drops partitions that have ended, all their
/// rows at once, and the oldest first. So a row that came in time shows that no drop has reached it, if a drop
/// [takes](goes_with) its file. That goes by the insertion times. `None` if the table has no partitions.
pub(super) fn kept_since(raw: &Table, files: &[LiveEntry]) -> Option<i64> {
    let chunk = raw.contract().chunk?;
    let open = chunk.start_micros(chunk.value(chrono::Utc::now().timestamp_micros()).ok()?).ok()?;
    let Some(inserted) = raw.ingest_time_field_id() else { return Some(open) };
    let in_time = |f: &LiveEntry| {
        let times = partition_times(raw, raw.partition_of(f)?).filter(|times| goes_with(raw, f, times))?;
        let Range { start, end } = times;
        // A device's clock can be ahead. But a time long before isn't one that Timelake has written.
        f.time_bounds(inserted).0.filter(|first| (start - (end - start)..=end).contains(first)).map(|_| start)
    };
    Some(files.iter().filter_map(in_time).fold(open, i64::min))
}

/// The names of the partitions that `files` of `raw` are in and that begin before `end`, and of those that `times`
/// reach into.
pub(super) fn labels(raw: &Table, files: &[LiveEntry], end: i64, times: &[Range<i64>]) -> Vec<String> {
    let Some(chunk) = raw.contract().chunk else { return vec![] };
    let there = files.iter().filter_map(|f| raw.partition_of(f));
    let before = there.filter(|value| chunk.start_micros(*value).is_ok_and(|start| start < end));
    let of = |time: &Range<i64>| Some(chunk.value(time.start).ok()?..=chunk.value(time.end - 1).ok()?);
    let values: BTreeSet<_> = before.chain(times.iter().filter_map(of).flatten()).collect();
    values.into_iter().map(|value| chunk.label(value)).collect()
}

/// What a rollup counts of some time: the rows, and for each of its [`Values`] how many there were.
type Counts = Vec<u64>;

/// A column of the raw table that can be null, whose values a rollup counts. A few rows with a value there can be as
/// many as it counts, so rows don't compare with that.
struct Values {
    /// The place of the count among those of the rollup.
    count: usize,
    column: String,
    id: i32,
}

impl Values {
    /// Those that `rollup` counts. A column that isn't what it was tells nothing.
    fn of(raw: &Table, (rollup, def): (&Table, &Definition)) -> Vec<Self> {
        let Ok(ids) = field_ids(def, raw, rollup) else { return vec![] };
        let schema = raw.schema();
        let nullable = |name: &str| {
            schema.field_with_name(name).is_ok_and(arrow::datatypes::Field::is_nullable)
                && raw.contract().time_column.as_deref() != Some(name)
        };
        let counts = def.aggregates.iter().zip(&ids.source.aggregates).filter(|(a, _)| is_count(a)).enumerate();
        let values = counts.filter_map(|(count, (a, id))| {
            let column = a.column.clone().filter(|name| nullable(name))?;
            Some(Self { count, column, id: (*id)? })
        });
        values.collect()
    }

    fn column(&self) -> Column<'_> {
        (self.id, &self.column)
    }
}

fn is_count(aggregate: &Aggregate) -> bool {
    aggregate.function == RollupFunction::Count
}

/// The rows that a table has, to compare with those that its rollups count.
pub(super) struct Rows<'a> {
    raw: &'a Table,
    files: &'a [LiveEntry],
    /// The time of the partition that each of `files` is in.
    times: Ranges,
    chunk: Chunk,
    /// [`kept_since`].
    kept: i64,
    /// Times for which it is known why rows are missing. `None` for a table without a record.
    explained: Option<Ranges>,
    taken: Taken<'a>,
}

impl<'a> Rows<'a> {
    /// Those of `raw`, whose live files are `files`. `None` if nothing can be compared: a file is in no partition.
    pub(super) fn of(raw: &'a Table, files: &'a [LiveEntry]) -> Option<Self> {
        let (chunk, kept) = (raw.contract().chunk?, kept_since(raw, files)?);
        let times = files.iter().map(|f| partition_times(raw, raw.partition_of(f)?));
        Some(Self {
            raw,
            files,
            times: times.collect::<Option<Ranges>>()?,
            chunk,
            kept,
            explained: None,
            taken: Taken::of(raw, files, kept),
        })
    }

    /// [`kept_since`].
    pub(super) fn kept(&self) -> i64 {
        self.kept
    }

    /// The same rows, for a table with a record that has a gap. It is `explained` why rows of these times are missing.
    ///
    /// Only the rows are compared then, not the values of columns: a reading that was written again without a value
    /// takes one away.
    pub(super) fn with_reasons(self, explained: Ranges) -> Self {
        Self { explained: Some(explained), ..self }
    }

    /// Whether missing rows of `time` tell of a drop: there is no other reason for any of it.
    fn tells(&self, time: &Range<i64>) -> bool {
        let explained = self.explained.as_deref().unwrap_or_default();
        subtract(std::slice::from_ref(time), explained) == std::slice::from_ref(time)
    }

    /// The newest time that `rollup`, up to date with commit `after`, counts more rows of than there are: up to where
    /// a drop ended. That is a partition, or a bucket if those are longer, or if it reaches into the next partition: up
    /// to there.
    ///
    /// Retention drops the oldest partitions first. So if no missing partition shows that some were dropped (up to
    /// `shown`), the first time that the rollup has rows of decides: if they are all there, none was. Then rows that
    /// are missing later were deleted by another program.
    pub(super) async fn dropped(
        &self,
        (rollup, def): (&Table, &Definition),
        after: i64,
        shown: Option<i64>,
    ) -> Result<Option<Range<i64>>> {
        let values = if self.explained.is_some() { vec![] } else { Values::of(self.raw, (rollup, def)) };
        // The buckets that are counted together: one, or all that a partition has as a whole. Then the first can begin
        // after its start, and the last can end before its end.
        let of_buckets = |time: &Range<i64>| {
            let start = ceil(time.start, def.width);
            start..floor(time.end, def.width).max(start.saturating_add(def.width))
        };
        let mut found = None;
        if shown.is_none() {
            // Most often, that's the answer, and nothing else is read. A table that gets no record for another reason
            // comes here again and again.
            let mut first = self.counted((rollup, def), &values, self.end_of_first(rollup, def).await?).await?;
            first.retain(|(time, _)| self.tells(time));
            if first.is_empty() {
                first = self.counted((rollup, def), &values, self.kept).await?;
                first.retain(|(time, _)| self.tells(time));
            }
            let Some((first, counts)) = first.into_iter().next() else { return Ok(None) };
            if !self.lacks(&of_buckets(&first), (&counts, &values), after).await? {
                return Ok(None);
            }
            found = Some(first);
        }
        let mut counted = self.counted((rollup, def), &values, self.kept).await?;
        let after_that = shown.or_else(|| found.as_ref().map(|first| first.end));
        counted.retain(|(time, _)| after_that.is_none_or(|end| end <= time.start) && self.tells(time));
        for (time, counts) in counted.into_iter().rev() {
            if self.lacks(&of_buckets(&time), (&counts, &values), after).await? {
                found = Some(time);
                break;
            }
        }
        Ok(found.map(|time| time.start..time.end.min(self.kept)))
    }

    /// Where the first partition ends that `rollup` has rows of, or the first bucket if those are longer. That is
    /// `kept` if the time bounds of its files don't tell.
    async fn end_of_first(&self, rollup: &Table, def: &Definition) -> Result<i64> {
        let Some(id) = rollup.time_field_id() else { return Ok(self.kept) };
        let first = rollup.files().await?.iter().map(|f| f.time_bounds(id).0).min().flatten();
        let end = first.and_then(|first| {
            let partition = partition_times(self.raw, self.chunk.value(first).ok()?)?;
            let is_longer = def.width > partition.end - partition.start;
            Some(if is_longer { first.saturating_add(def.width) } else { partition.end })
        });
        Ok(end.map_or(self.kept, |end| end.min(self.kept)))
    }

    /// What `rollup` counts in each partition that begins before `until` and can have been dropped, or in each bucket
    /// that begins there if buckets are longer. If they aren't, one that reaches into the next partition counts on its
    /// own, for the partition that it begins in.
    async fn counted(
        &self,
        (rollup, def): (&Table, &Definition),
        values: &[Values],
        until: i64,
    ) -> Result<Vec<(Range<i64>, Counts)>> {
        let counts: Vec<_> = def.aggregates.iter().filter(|a| is_count(a)).map(|a| a.name.as_str()).collect();
        let buckets = crate::query::counted(rollup, &counts, until).await?;
        let mut counted = BTreeMap::<_, Counts>::new();
        for (start, counts) in buckets {
            let end = start.saturating_add(def.width);
            let Some(partition) = self.chunk.value(start).ok().and_then(|value| partition_times(self.raw, value))
            else {
                continue;
            };
            let is_longer = def.width > partition.end - partition.start;
            let time = (
                if end <= partition.end { partition.start } else { start },
                if is_longer { end } else { partition.end },
            );
            let sums = counted.entry(time).or_insert_with(|| vec![0; values.len() + 1]);
            // The first are the rows.
            for (sum, i) in sums.iter_mut().zip(std::iter::once(0).chain(values.iter().map(|v| v.count + 1))) {
                *sum += counts[i];
            }
        }
        Ok(counted.into_iter().map(|((start, end), counts)| (start..end, counts)).collect())
    }

    /// Whether the table has fewer readings in `time` than `counts`, those that a rollup up to date with commit `after`
    /// had, or fewer with one of `values`, and no snapshot shows that another program took some out.
    async fn lacks(&self, time: &Range<i64>, (counts, values): (&Counts, &[Values]), after: i64) -> Result<bool> {
        let reaches = |times: &Range<i64>| times.start < time.end && time.start < times.end;
        let files = self.files.iter().zip(&self.times).filter(|(_, times)| reaches(times));
        let files: Vec<_> = files.map(|(f, _)| f.clone()).collect();
        for (&counted, values) in counts.iter().zip(std::iter::once(None).chain(values.iter().map(Some))) {
            let column = values.map(Values::column);
            if !self.taken.have(files.clone(), time, counted, column).await?
                && !self.taken.had(time, counted, column, after).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::super::begin_record;
    use super::super::taken::tests::{OLD, append, expire_to, is_taken, refresh, refreshed_rollups, replace_as};
    use super::super::tests::{DAY, day_number, days, days_ago, without_record};
    use crate::commit::{Change, commit};
    use crate::storage::Uploads;
    use crate::table::LiveEntry;
    use crate::testing::{FaultyStore, Op, builder_of, new_files, reopen};
    use crate::{Chunk, UpgradeOptions, UpgradeReport, UpgradeStep};

    const AFTERNOON: i64 = 13 * 60;

    /// The age of an old day that a bucket of `hours` begins with.
    fn begins_a_bucket(hours: i64) -> i64 {
        (10..20).find(|age| (days_ago(*age) / (DAY / 24)).rem_euclid(hours) == 0).unwrap()
    }

    /// 0.7.0 dropped the oldest day, and a bucket ends inside the day after it, or begins there. That day's other
    /// readings aren't in the bucket. However many they are, they don't make up for those that the bucket lacks.
    #[tokio::test]
    async fn only_readings_inside_a_bucket_count_for_it() {
        let day = begins_a_bucket(36);
        let few = days(&[day - 1], AFTERNOON, &[1, 2, 3]);
        let many = days(&[day - 1], AFTERNOON, &[1, 2, 3, 4, 5, 6, 7, 8]);
        let first = days(&[day], 0, &[1, 2, 3]);
        let half = begins_a_bucket(16);
        let late = |age, minute, devices: &[i32]| days(&[age], minute + 1, devices);
        for (case, width, rows, dropped, late) in [
            ("many after its end", "36 hours", vec![first, many], vec![day], vec![late(day, 0, &[1])]),
            (
                "many before its start",
                "36 hours",
                vec![few],
                vec![day - 1],
                vec![late(day - 1, 0, &[1, 2, 3, 4, 5]), late(day - 1, AFTERNOON, &[1])],
            ),
            (
                "many behind a bucket that reaches into the next day",
                "16 hours",
                vec![days(&[half], 17 * 60, &[1, 2, 3]), days(&[half - 1], AFTERNOON, &[1, 2, 3, 4, 5, 6, 7, 8])],
                vec![half],
                vec![late(half, 17 * 60, &[1])],
            ),
            (
                "many in the bucket that reaches into the next day",
                "16 hours",
                vec![days(&[half], 0, &[1, 2, 3])],
                vec![half],
                vec![late(half, 0, &[1]), late(half, 17 * 60, &[1, 2, 3, 4, 5])],
            ),
        ] {
            let rows: Vec<_> = rows.into_iter().chain([days(&[0], 0, &[1])]).collect();
            let store = refreshed_rollups(&[("r_wide", width)], &rows).await;
            replace_as(&store, &dropped, ("delete", true), |_| true, &[]).await;
            without_record(&store).await;
            for rows in late {
                append(&store, rows).await;
            }
            assert!(is_taken(&store, &["r_wide"]).await, "{case}");
        }
    }

    /// Nothing was dropped of a table whose buckets don't begin and end with its days. So a late reading makes a bucket
    /// new.
    #[tokio::test]
    async fn buckets_that_end_inside_a_day_have_all_their_readings() {
        for (width, hours) in [("36 hours", 36), ("16 hours", 16), ("5 hours", 5)] {
            let first = begins_a_bucket(hours);
            for oldest in [first, first + 1] {
                let ages: Vec<_> = (oldest - 4..=oldest).chain([0]).collect();
                let rows = [0, 7, 13, 22].map(|hour| days(&ages, hour * 60, &[1, 2]));
                let store = refreshed_rollups(&[("r_wide", width)], &rows).await;
                without_record(&store).await;
                append(&store, days(&[oldest], 1, &[3])).await;
                assert!(!is_taken(&store, &["r_wide"]).await, "{width}, {oldest} days ago");
            }
        }
    }

    /// A retention leaves a file that can have later rows than its partition. So one that came in time doesn't show
    /// that its day is still there.
    #[tokio::test]
    async fn a_file_with_later_rows_does_not_show_that_its_day_was_kept() {
        let store = refreshed_rollups(&[("r_day", "1 day")], &[days(&[OLD, 0], 0, &[1, 2, 3])]).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let of_oldest = |f: &&LiveEntry| t.partition_of(f) == Some(day_number(OLD));
        let oldest = t.files().await.unwrap().iter().find(of_oldest).unwrap().data_file.partition().clone();
        let uploads = Uploads::default();
        let next_day = new_files(&t, &[days(&[OLD - 1], 0, &[1])], days_ago(OLD - 1), &uploads).await;
        let file = builder_of(&next_day[0])
            .partition_spec_id(t.metadata().default_partition_spec().spec_id())
            .partition(oldest)
            .build()
            .unwrap();
        let change = Change::Append { files: vec![file], latest: None, batch_ids: vec![] };
        commit(&t, change, HashMap::new(), uploads).await.unwrap();
        crate::flush().await;
        refresh(&store).await;
        replace_as(&store, &[OLD], ("delete", true), |file| file == 0, &[]).await;
        without_record(&store).await;
        append(&store, days(&[OLD], 1, &[1])).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(super::kept_since(&t, &t.files().await.unwrap()), Some(days_ago(0)));
        assert!(is_taken(&store, &["r_day"]).await);
    }

    /// The same if the drop's snapshot has expired, and another program deleted readings of the next day later: also
    /// what the table had before that counts only if it is in the bucket.
    #[tokio::test]
    async fn only_deleted_readings_inside_a_bucket_explain_what_it_lacks() {
        let day = begins_a_bucket(36);
        let rows =
            [days(&[day], 0, &[1, 2, 3]), days(&[day - 1], AFTERNOON, &[1, 2, 3, 4, 5, 6, 7, 8]), days(&[0], 0, &[1])];
        let store = refreshed_rollups(&[("r_wide", "36 hours")], &rows).await;
        replace_as(&store, &[day], ("delete", true), |_| true, &[]).await;
        expire_to(&store, 1).await;
        let rest = days(&[day - 1], AFTERNOON, &[1]);
        replace_as(&store, &[day - 1], ("overwrite", false), |_| true, &[rest]).await;
        refresh(&store).await;
        without_record(&store).await;
        append(&store, days(&[day], 1, &[1])).await;
        assert!(is_taken(&store, &["r_wide"]).await);
    }

    /// Table `iot.r`, whose oldest three days 0.7.0 dropped, and a late reading for the first of them.
    async fn refilled() -> Arc<FaultyStore> {
        let ages = [OLD, OLD - 1, OLD - 2];
        let store = refreshed_rollups(&[("r_wide", "1 day")], &[days(&ages, 0, &[1, 2, 3]), days(&[0], 0, &[1])]).await;
        replace_as(&store, &ages, ("delete", true), |_| true, &[]).await;
        without_record(&store).await;
        append(&store, days(&[OLD], 1, &[1])).await;
        store
    }

    fn label(age: i64) -> String {
        Chunk::Day.label(day_number(age))
    }

    /// Two runs look at once, and both see the same. The report of the one whose record it is names the partitions, and
    /// the other's doesn't.
    #[tokio::test]
    async fn the_run_that_writes_the_record_names_the_partitions() {
        let store = refilled().await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        let mut gate = store.hold(Op::Put, "iot/r/metadata/v");
        let late = raw.clone();
        let late = tokio::spawn(async move { begin_record(&late).await });
        gate.arrived().await;
        let first = begin_record(&raw).await.unwrap().unwrap();
        gate.release();
        let late = late.await.unwrap().unwrap().unwrap();
        assert_eq!((first.refilled, late.refilled), (vec![label(OLD)], vec![]));
        assert_eq!((late.table.version(), first.table.version()), (raw.version() + 1, raw.version() + 1));
    }

    /// Readings can arrive for another dropped partition while the record is written. It counts as dropped, too.
    #[tokio::test]
    async fn partitions_that_begin_again_while_the_record_is_written_are_named() {
        let store = refilled().await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        let mut gate = store.hold(Op::Put, "iot/r/metadata/v");
        let first = tokio::spawn(async move { begin_record(&raw).await });
        gate.arrived().await;
        append(&store, days(&[OLD - 1], 1, &[1])).await;
        gate.release();
        let first = first.await.unwrap().unwrap().unwrap();
        assert_eq!(first.refilled, [label(OLD), label(OLD - 1)]);
    }

    /// The report of an upgrade says what the record holds, not what the plan said: readings can arrive for another
    /// dropped partition in between, or another run can write the record first.
    #[tokio::test]
    async fn an_upgrade_reports_the_record_that_it_wrote() {
        for recorded in [false, true] {
            let store = refilled().await;
            let t = reopen(&store).table("iot.r").await.unwrap();
            let options = UpgradeOptions { dry_run: true, ..UpgradeOptions::default() };
            let step = |refilled| UpgradeStep::RecordDropped { before: Some(days_ago(OLD - 3)), refilled };
            let has = |report: &UpgradeReport, refilled| report.steps.contains(&step(refilled));
            let (_, plan) = t.upgrade(&options).await.unwrap();
            assert!(has(&plan, vec![label(OLD)]), "{:?}", plan.steps);

            let mut gate = store.hold(Op::Put, "iot/r/metadata/v");
            let upgraded = tokio::spawn(async move { t.upgrade(&UpgradeOptions::default()).await });
            gate.arrived().await;
            append(&store, days(&[OLD - 1], 1, &[1])).await;
            let mut want = vec![label(OLD), label(OLD - 1)];
            if recorded {
                let raw = reopen(&store).table("iot.r").await.unwrap();
                assert_eq!(begin_record(&raw).await.unwrap().unwrap().refilled, std::mem::take(&mut want));
            }
            gate.release();
            let (_, report) = upgraded.await.unwrap().unwrap();
            assert!(has(&report, want), "{:?}", report.steps);
        }
    }
}
