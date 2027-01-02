//! Materialized rollups (spec 27): tables of aggregates per time bucket that Timelake keeps up
//! to date from a raw table, and that the Timelake reader answers matching queries from.
//!
//! A rollup is an ordinary Timelake table (time column `bucket`, series key the grouping columns,
//! dedup on) whose properties hold its definition. Each of its snapshots records the raw table's
//! snapshot it reflects. A refresh recomputes the buckets covered by raw data files committed since
//! then and adds them; dedup on read keeps the newest copy of each bucket. Files with buckets that lost rows, since
//! another program deleted them or the raw table was rolled back, leave in the same commit ([`mod@write`]).

#[cfg(test)]
mod batches;
#[cfg(test)]
mod by_series;
mod changed;
mod columns;
mod compare;
mod create;
#[cfg(test)]
mod deleted_rows;
#[cfg(test)]
mod distributions;
#[cfg(test)]
mod dropped_days;
#[cfg(test)]
mod histories;
#[cfg(test)]
mod in_parts;
#[cfg(test)]
mod levels;
mod limit;
#[cfg(test)]
pub(crate) mod meanwhile;
mod plan;
#[cfg(test)]
mod reads;
mod refilled;
#[cfg(test)]
mod refresh_costs;
#[cfg(test)]
mod rewritten;
mod series;
#[cfg(test)]
mod series_histories;
mod steps;
#[cfg(test)]
mod stopped;
mod taken;
mod write;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use futures::FutureExt;
use iceberg::spec::SnapshotRef;
use timelake_format::commit::MAX_ATTEMPTS;
use timelake_format::history::{Commit, RolledBack};
use timelake_format::maintain::{Appended, MaintainOptions, Turns};
use timelake_format::progress::{Goal, Progress};
use timelake_format::rollup::RollupFieldIds;
use timelake_format::{Chunk, Contract, RefreshBy, duration_micros};

use crate::TableName;
use crate::alter::{update_properties, with_properties};
use crate::changes::{Changes, Finder, Rewrite, Search};
use crate::commit::{back_off, gave_up, publish_retrying, rebase};
use crate::error::{Error, Result};
use crate::info::RollupInfo;
use crate::lake::Lake;
use crate::maintain::is_not_found;
use crate::query::Session;
use crate::ranges::{FAR, Ranges, both, ceil, complement, contains, floor, merge, one, subtract};
use crate::storage::REFRESH_MEMORY_BYTES_OPTION;
use crate::table::{LiveEntry, Table};
use crate::widen::widens;
use crate::write::file_partition;
use crate::{format_duration, parse_duration, property, summary};

use changed::since;
use changed::{WhatChanged, deleted_since, first_changes, outdated};
pub(crate) use changed::{record_of_changes, since_refresh};
use columns::CREATE_AGAIN;
pub(crate) use columns::field_ids;
use create::is_being_created;
pub(crate) use create::{New, create, go_on, no_bucket_yet, refresh_listed, unfinished, waits_for};
use limit::Costs;
pub(crate) use limit::Share;
pub(crate) use plan::Part;
use refilled::{Rows, kept_since, labels};
use series::Queries;
use steps::{Due, Size, Steps, Todo};

/// How many rows a query of a refresh gives, about, and how many are sorted and written at once. With twice as many, a
/// refresh of 144 million buckets took 4% less time and 21% more memory, and with half as many 16% more time.
const ROWS_AT_ONCE: usize = 1 << 20;
/// The same for a rollup with distributions, of which one takes up to 3 KB in memory. A million 10-minute buckets take 2.1
/// GB instead of 3.5, and a fifth longer.
const DISTRIBUTIONS_AT_ONCE: usize = 1 << 17;
/// About how many rows the first step of a refresh with a deadline reads, before it can tell how fast it is.
const FIRST_ROWS: u64 = 5_000_000;
/// A step that has less than a file reads up to this many times as much as it should, if it has all of the file then.
/// Otherwise, each step that has some of it reads nearly all.
const LONGER_STEP: u64 = 4;
/// After a query needed too much memory, the next ones are shorter. After this many that fitted, they get longer again.
const LONGER_AFTER: u32 = 8;
/// If an append can't refresh all rollups, the one that has waited longest gets one part of this many of the limit.
const PARTS_OF_LIMIT: u64 = 2;
/// The buckets of one query of a refresh take one part of this many of the memory limit at most, about: it keeps them more
/// than once, and what it reads.
const PARTS_OF_MEMORY: u64 = 4;
/// About how many bytes one value of a bucket takes while it is computed.
const BYTES_OF_VALUE: u64 = 32;

pub(crate) use timelake_format::rollup::{Aggregate, RollupFunction};

/// What a rollup computes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Definition {
    /// The raw table.
    pub source: TableName,
    /// Bucket width in microseconds (whole seconds).
    pub width: i64,
    /// The rollup's bucket column.
    pub bucket: String,
    /// The grouping columns: series-key columns of the raw table, with the same names.
    pub keys: Vec<String>,
    pub aggregates: Vec<Aggregate>,
}

impl Definition {
    fn has_distributions(&self) -> bool {
        self.aggregates.iter().any(|a| matches!(a.function, RollupFunction::Distribution(_)))
    }

    /// How many rows a refresh sorts and writes at once, if that is `most` for any rollup.
    fn rows_at_once(&self, most: usize) -> usize {
        if self.has_distributions() { most.min(DISTRIBUTIONS_AT_ONCE) } else { most }
    }

    /// The raw table of `rollup`.
    fn source(rollup: &Table) -> Result<TableName> {
        Ok(Self::property(rollup, property::ROLLUP_SOURCE)?.parse()?)
    }

    /// The width of the buckets of `rollup`, in microseconds.
    fn width(rollup: &Table) -> Result<i64> {
        Ok(duration_micros(parse_duration(Self::property(rollup, property::ROLLUP_BUCKET)?)?))
    }

    fn property<'a>(rollup: &'a Table, key: &str) -> Result<&'a str> {
        let value = rollup.metadata().properties().get(key);
        value.map(String::as_str).ok_or_else(|| Error::invalid(format!("{} is not a rollup", rollup.name())))
    }

    /// The definition of `rollup`, from its properties.
    pub(crate) fn of(rollup: &Table) -> Result<Self> {
        let (source, width) = (Self::source(rollup)?, Self::width(rollup)?);
        let aggregates =
            timelake_format::rollup::parse_aggregates(Self::property(rollup, property::ROLLUP_AGGREGATES)?)?;
        let contract = rollup.contract();
        let bucket = contract.time_column.clone().ok_or_else(|| Error::invalid("a rollup needs a bucket column"))?;
        Ok(Self { source, width, bucket, keys: contract.series_key.clone(), aggregates })
    }

    /// The properties that hold the definition (managed by Timelake).
    pub(crate) fn properties(&self) -> Result<HashMap<String, String>> {
        let width = Duration::from_micros(u64::try_from(self.width).unwrap_or_default());
        Ok(HashMap::from([
            (property::ROLLUP_SOURCE.into(), self.source.to_string()),
            (property::ROLLUP_BUCKET.into(), format_duration(width)),
            (property::ROLLUP_AGGREGATES.into(), timelake_format::rollup::aggregates_json(&self.aggregates)?),
        ]))
    }
}

/// A time of a rollup, with what its buckets reflect.
pub(crate) struct Segment {
    pub times: Ranges,
    pub reflects: Reflects,
    /// Why queries don't use them.
    pub problem: Option<String>,
}

/// The times of `rollup`: those that a refresh on its way is through with, and all others.
pub(crate) fn segments(raw: &Table, rollup: &Table) -> Vec<Segment> {
    let (raw_name, name) = (raw.name(), rollup.name());
    let changed = |reflects| {
        since(raw, rollup, reflects).changed().then(|| {
            format!(
                "rows of {raw_name} were deleted or overwritten after {name} was refreshed. Its next refresh computes \
                 their buckets again"
            )
        })
    };
    let reflects = Reflects::of(rollup).unwrap_or(Reflects::Nothing);
    let problem = if reflects == Reflects::Unknown {
        Some(format!(
            "another program wrote to {name} last, so nothing tells which rows of {raw_name} it has. Its next refresh \
             computes it again, or says why it can't"
        ))
    } else if !in_history(raw, rollup) {
        Some(format!(
            "{name} was refreshed after the version that {raw_name} was rolled back to. Its next refresh computes it \
             again"
        ))
    } else {
        changed(reflects)
    };
    let Some(goal) = goal_of(raw, rollup) else {
        return vec![Segment { times: one(-FAR..FAR), reflects, problem }];
    };
    let of_goal = Reflects::Snapshot { id: goal.id, sequence: goal.sequence };
    let done = Segment { times: one(goal.from..goal.until), reflects: of_goal, problem: changed(of_goal) };
    vec![done, Segment { times: complement(&one(goal.from..goal.until), -FAR, FAR), reflects, problem }]
}

/// Why queries on `raw` don't use any bucket of `rollup`, whatever they ask for.
pub(crate) fn problem(raw: &Table, (rollup, def): (&Table, &Definition)) -> Option<String> {
    if let Err(e) = field_ids(def, raw, rollup) {
        return Some(e.to_string());
    }
    let problems: Option<Vec<_>> = segments(raw, rollup).into_iter().map(|segment| segment.problem).collect();
    problems?.pop()
}

/// What `table` is a rollup of; `None` if it isn't one.
pub(crate) async fn info(table: &Table) -> Result<Option<RollupInfo>> {
    let Ok(def) = Definition::of(table) else { return Ok(None) };
    let (kept_before, problem) = match table.lake().load(&def.source).await {
        Ok(raw) => {
            let problem = match refreshable(&def, &raw, table) {
                Ok(_) => problem(&raw, (table, &def)).or_else(|| create::unlisted(&raw, table)),
                Err(e) => Some(e.to_string()),
            };
            (kept_before(&raw, def.width), problem)
        }
        Err(e) => (None, Some(e.to_string())),
    };
    let width = Duration::from_micros(u64::try_from(def.width).unwrap_or_default());
    Ok(Some(RollupInfo {
        source: def.source.to_string(),
        bucket: format_duration(width),
        kept_before_ms: kept_before.map(|time| time.div_euclid(1000)),
        problem,
    }))
}

/// Buckets of `width` that begin before this stay as they were computed: `raw` has dropped rows of them, or can have.
fn kept_before(raw: &Table, width: i64) -> Option<i64> {
    raw.contract().dropped_before.filter(|end| *end > -FAR).map(|end| ceil(end, width))
}

/// What of its raw table a refreshed rollup reflects, as its snapshot summary records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reflects {
    /// Nothing: the raw table went back past what the rollup held (a rollback), so it is
    /// computed again from every raw file.
    Nothing,
    /// The raw table's snapshot with this id and sequence number.
    Snapshot { id: i64, sequence: i64 },
    /// Nothing tells: another program wrote to the rollup last, and didn't carry the record over.
    Unknown,
}

impl Reflects {
    /// How the summary records [`Reflects::Nothing`]: what every Timelake version reads as a
    /// snapshot older than any raw file.
    const NOTHING: (&str, &str) = ("none", "-1");

    /// What `rollup` reflects; `None` if it was never refreshed.
    pub(crate) fn of(rollup: &Table) -> Option<Self> {
        rollup.current_snapshot()?;
        let sequence = rollup.summary_value(summary::ROLLUP_SOURCE_SEQUENCE).and_then(|s| s.parse().ok());
        let id = rollup.summary_value(summary::ROLLUP_SOURCE_SNAPSHOT).and_then(|s| s.parse().ok());
        Some(match (id, sequence) {
            (_, None) => Self::Unknown,
            (Some(id), Some(sequence)) if sequence >= 0 => Self::Snapshot { id, sequence },
            _ => Self::Nothing,
        })
    }

    /// The raw table's data files committed after this sequence number are new to the rollup;
    /// `None` when all are.
    pub(crate) fn sequence(self) -> Option<i64> {
        match self {
            Self::Nothing | Self::Unknown => None,
            Self::Snapshot { sequence, .. } => Some(sequence),
        }
    }

    /// Whether two versions of a rollup have the same record of what they reflect: no refresh has finished between
    /// them, and no program has committed that loses the field ids, since it may have gone by the names.
    pub(crate) fn same(before: &Table, now: &Table) -> bool {
        let of = |rollup| Self::of(rollup).unwrap_or(Self::Nothing);
        let ids = |rollup: &'_ Table| rollup.summary_value(summary::ROLLUP_FIELD_IDS).map(ToString::to_string);
        of(before) == of(now) && ids(before) == ids(now)
    }

    /// Whether they also say the same about how far refreshes have come since ([`Progress`]).
    pub(crate) fn same_progress(before: &Table, now: &Table) -> bool {
        let note = |rollup: &'_ Table| rollup.summary_value(summary::ROLLUP_PROGRESS).map(ToString::to_string);
        Self::same(before, now) && note(before) == note(now)
    }

    /// The snapshot summary properties that record this.
    fn record(self) -> HashMap<String, String> {
        let (id, sequence) = match self {
            Self::Nothing | Self::Unknown => (Self::NOTHING.0.to_string(), Self::NOTHING.1.to_string()),
            Self::Snapshot { id, sequence } => (id.to_string(), sequence.to_string()),
        };
        HashMap::from([
            (summary::ROLLUP_SOURCE_SNAPSHOT.to_string(), id),
            (summary::ROLLUP_SOURCE_SEQUENCE.to_string(), sequence),
        ])
    }
}

/// How far refreshes of `rollup` have come on their way to a later version of `raw`.
fn progress(raw: &Table, rollup: &Table) -> Progress {
    let in_parts = rollup.metadata().properties().contains_key(property::ROLLUP_IN_PARTS);
    let note = rollup.summary_value(summary::ROLLUP_PROGRESS);
    Progress::of(note, in_parts, reflected_sequence(rollup), raw.metadata().last_sequence_number())
}

/// Where a refresh of `rollup` is on its way to, and what it is through with, unless `raw` went back since.
fn goal_of(raw: &Table, rollup: &Table) -> Option<Goal> {
    let progress = progress(raw, rollup);
    progress.goal?;
    progress.goal_in(&out_of_history(raw, &[], raw.metadata().current_snapshot_id()))
}

/// The sequence number of the raw table's version that `rollup` reflects, or one before all.
fn reflected_sequence(rollup: &Table) -> i64 {
    Reflects::of(rollup).and_then(Reflects::sequence).unwrap_or(-1)
}

/// Whether the raw table snapshot `rollup` reflects is in the history of `raw`'s current snapshot, and so are later ones
/// that it has buckets from.
/// `false` after a rollback past one: the rollup may hold rows the raw table no longer has. So it may
/// if nothing tells what it reflects. When expiry has removed the snapshots in between, the table's
/// record of rollbacks tells.
pub(crate) fn in_history(raw: &Table, rollup: &Table) -> bool {
    let (id, sequence) = match Reflects::of(rollup) {
        Some(Reflects::Snapshot { id, sequence }) => (id, sequence),
        Some(Reflects::Unknown) => return false,
        Some(Reflects::Nothing) | None => return true,
    };
    let (metadata, progress) = (raw.metadata(), progress(raw, rollup));
    if progress.newest.is_some()
        && progress.is_rolled_back(sequence, &out_of_history(raw, &[], metadata.current_snapshot_id()))
    {
        return false;
    }
    let mut snapshot = metadata.current_snapshot();
    while let Some(s) = snapshot {
        if s.snapshot_id() == id {
            return true;
        }
        if s.sequence_number() <= sequence {
            return false;
        }
        snapshot = s.parent_snapshot_id().and_then(|parent| metadata.snapshot_by_id(parent));
    }
    !out_of_history(raw, &[], metadata.current_snapshot_id()).contains(sequence)
}

/// The property that records what rollbacks took out of the history of `table`, if that changes when `current` is the
/// current snapshot. Written whether or not the table lists rollups: one that is being created reflects a snapshot
/// already, and isn't listed yet.
pub(crate) fn rolled_back(table: &Table, current: Option<i64>) -> HashMap<String, String> {
    rolled_back_with(table, &[], current)
}

/// The same if `new` snapshots come with the next version, of which `current` can be one.
pub(crate) fn rolled_back_with(table: &Table, new: &[&SnapshotRef], current: Option<i64>) -> HashMap<String, String> {
    let new = out_of_history(table, new, current);
    if new == table.contract().rolled_back {
        return HashMap::new();
    }
    HashMap::from([(property::ROLLED_BACK.into(), new.to_string())])
}

/// What rollbacks took out of the history of `table`, by its record and by what its metadata shows, if `new` snapshots
/// come with the next version, and `current` is the current one.
fn out_of_history(table: &Table, new: &[&SnapshotRef], current: Option<i64>) -> RolledBack {
    let metadata = table.metadata();
    let commits: Vec<_> = metadata
        .snapshots()
        .chain(new.iter().copied())
        .map(|s| Commit { id: s.snapshot_id(), parent: s.parent_snapshot_id(), sequence: s.sequence_number() })
        .collect();
    let log = metadata.history().iter().map(|entry| entry.snapshot_id);
    let once_current: HashSet<i64> = log.chain(metadata.current_snapshot_id()).collect();
    let known = &table.contract().rolled_back;
    let last = commits.iter().map(|c| c.sequence).fold(metadata.last_sequence_number(), i64::max);
    known.updated(&commits, current, &once_current, last)
}

/// The buckets holding rows of the raw table's data files committed after sequence number
/// `after` (all files for `None`), as merged bucket-aligned ranges. `None` if such a file has no
/// time bounds, so any bucket may have changed.
pub(crate) fn changed(raw: &Table, files: &[LiveEntry], after: Option<i64>, width: i64) -> Option<Ranges> {
    let id = raw.time_field_id()?;
    let mut ranges = vec![];
    for f in files.iter().filter(|f| after.is_none_or(|s| f.sequence_number > s)) {
        let (Some(lo), Some(hi)) = f.time_bounds(id) else { return None };
        ranges.push(floor(lo, width)..floor(hi, width).saturating_add(width));
    }
    Some(merge(ranges))
}

/// The time that the partitions `files` of `table` are in cover. `None` if one of them is in none: retention drops
/// nothing then.
pub(crate) fn partitions(table: &Table, files: &[LiveEntry]) -> Option<Ranges> {
    table.contract().chunk?;
    let partitions: Option<HashSet<i32>> = files.iter().map(|f| table.partition_of(f)).collect();
    partitions?.into_iter().map(|p| partition_times(table, p)).collect::<Option<_>>().map(merge)
}

/// The time that a partition of `table` covers.
fn partition_times(table: &Table, partition: i32) -> Option<Range<i64>> {
    let chunk = table.contract().chunk?;
    Some(chunk.start_micros(partition).ok()?..chunk.end_micros(partition).ok()?)
}

/// Whether a retention that drops the partition of `table` with `times` takes `file` of it for sure: all rows of the file
/// are in that time. It leaves one that can have later rows.
fn goes_with(table: &Table, file: &LiveEntry, times: &Range<i64>) -> bool {
    file.is_within(table.time_field_id(), times) == Some(true)
}

/// When the files of a partition were committed, by sequence numbers. `i64::MAX` stands for none.
struct FilesOfPartition {
    times: Range<i64>,
    oldest: i64,
    /// The oldest that a retention [takes](goes_with).
    oldest_taken: i64,
    /// The oldest of all later partitions.
    later: i64,
}

/// The partitions of `raw` that its live `files` are in, by time. `None` if a file is in no partition.
fn files_by_partition(raw: &Table, files: &[LiveEntry]) -> Option<Vec<FilesOfPartition>> {
    let mut partitions = BTreeMap::new();
    for f in files {
        let times = raw.partition_of(f).and_then(|p| partition_times(raw, p))?;
        let taken = if goes_with(raw, f, &times) { f.sequence_number } else { i64::MAX };
        let new = FilesOfPartition { times, oldest: i64::MAX, oldest_taken: i64::MAX, later: i64::MAX };
        let of = partitions.entry(new.times.start).or_insert(new);
        (of.oldest, of.oldest_taken) = (of.oldest.min(f.sequence_number), of.oldest_taken.min(taken));
    }
    let mut partitions: Vec<_> = partitions.into_values().collect();
    let mut later = i64::MAX;
    for of in partitions.iter_mut().rev() {
        (of.later, later) = (later, later.min(of.oldest));
    }
    Some(partitions)
}

/// The times that `raw` may have dropped, by its live `files`: those without a partition, each up to the partition
/// after it. Retention drops the oldest, so it dropped none after a file that is still there although a retention
/// [takes it](goes_with), and that is older than all files of later times. Empty if a file is in no partition.
fn dropped_spans(raw: &Table, files: &[LiveEntry]) -> Ranges {
    let (mut end, mut earlier) = (-FAR, i64::MAX);
    let mut spans = vec![];
    for of in files_by_partition(raw, files).unwrap_or_default() {
        if end < of.times.start && earlier > of.oldest.min(of.later) {
            spans.push(end..of.times.start);
        }
        (end, earlier) = (of.times.end, earlier.min(of.oldest_taken));
    }
    spans
}

/// From here on, no retention has dropped partitions of `raw`, whose live files are `files`, since commit `after`: the
/// first partition that has a file from before that, which a retention [takes](goes_with). It takes all files of a
/// partition, and the oldest partitions first. A file shows nothing if a later partition has an older one: it can have
/// come while Timelake 0.7.0 was dropping its partition, which leaves such a file.
fn kept_since_commit(raw: &Table, files: &[LiveEntry], after: i64) -> Option<i64> {
    let shows = |of: &FilesOfPartition| of.oldest_taken <= after.min(of.later);
    files_by_partition(raw, files)?.into_iter().find(shows).map(|of| of.times.start)
}

/// The buckets wider than a partition that `raw`, whose live files are `files`, may have dropped the first partitions
/// of. A bucket that begins with partitions no row was ever in, on days off, isn't among them.
pub(crate) fn cut_buckets(raw: &Table, files: &[LiveEntry], width: i64) -> Ranges {
    let bucket = |span: &Range<i64>| Some(floor(span.end, width)).filter(|start| span.contains(start));
    let cut = dropped_spans(raw, files).into_iter().filter_map(|span| bucket(&span));
    cut.map(|start| start..start.saturating_add(width)).collect()
}

/// The buckets of `width` that are in one of `spans` as a whole.
fn whole_buckets(spans: &[Range<i64>], width: i64) -> Ranges {
    spans.iter().map(|s| ceil(s.start, width)..floor(s.end, width)).filter(|r| !r.is_empty()).collect()
}

/// The parts of `ranges` from `start` on.
fn starting_at(ranges: Ranges, start: i64) -> Ranges {
    ranges.into_iter().map(|r| r.start.max(start)..r.end).filter(|r| r.start < r.end).collect()
}

/// Errors if a rollup's raw table drops rows before the rollup can have them: the first rows of a bucket before its
/// last ones arrived and a refresh ran. `interval` is the rollup's refresh interval (`None`: only refreshed on
/// request), `contract` the raw table's.
fn check_retention(
    rollup: &TableName,
    width: i64,
    interval: Option<Duration>,
    raw: &TableName,
    contract: &Contract,
) -> Result<()> {
    let Some(retention) = contract.retention else { return Ok(()) };
    let bucket = Duration::from_micros(width.unsigned_abs());
    // A bucket's first rows go with the partition they are in, so they are kept until that has ended, and for the
    // retention from then on. Partitions of a month start at days.
    let partition = match contract.chunk {
        Some(Chunk::Hour) => Duration::from_hours(1),
        Some(Chunk::Day | Chunk::Month) => Duration::from_hours(24),
        None => Duration::ZERO,
    };
    let divides = |a: Duration, b: Duration| !a.is_zero() && b.as_micros().is_multiple_of(a.as_micros());
    let aligned = divides(bucket, partition) || divides(partition, bucket);
    let after_partition = if aligned { bucket.saturating_sub(partition) } else { bucket };
    let needed = after_partition + interval.unwrap_or_default();
    if retention >= needed {
        return Ok(());
    }
    let refreshed = interval.map_or_else(String::new, |i| format!(" refreshed every {}", format_duration(i)));
    Err(Error::invalid(format!(
        "{raw} would drop rows before its rollup {rollup} has them: a retention of {} is too short for buckets of \
         {}{refreshed}, which need at least {}",
        format_duration(retention),
        format_duration(bucket),
        format_duration(needed),
    )))
}

/// Checks a table's new `contract` against its rollups, or, for a rollup, against its raw table
/// ([`check_retention`]). A rollup or raw table that no longer exists, or is another table now, is no obstacle.
pub(crate) async fn check_contract(table: &Table, contract: &Contract) -> Result<()> {
    let old = table.contract();
    if contract.retention != old.retention {
        for name in names(table) {
            let rollup = match table.lake().load(&name).await {
                Ok(rollup) => rollup,
                Err(Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            let Some(def) = Definition::of(&rollup).ok().filter(|def| def.source == *table.name()) else { continue };
            let interval = rollup.contract().rollup_refresh_interval;
            check_retention(&name, def.width, interval, table.name(), contract)?;
        }
    }
    if contract.rollup_refresh_interval != old.rollup_refresh_interval
        && let Ok(def) = Definition::of(table)
    {
        match table.lake().load(&def.source).await {
            Ok(raw) => {
                let interval = contract.rollup_refresh_interval;
                check_retention(table.name(), def.width, interval, raw.name(), raw.contract())?;
            }
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub use timelake_format::maintain::RollupRefresh;

/// What refreshing a table's rollups did.
#[derive(Debug, Default)]
pub(crate) struct Refreshed {
    /// Rollups that took new rows.
    pub rollups: usize,
    /// Rows appended to them.
    pub rows: u64,
    /// Those that were computed only for the series that changed.
    pub by_series: u64,
    /// Rows of the raw table that rollups will never have ([`Refresh::skipped`]).
    pub skipped: u64,
    /// Rows computed in vain ([`Refresh::lost`]).
    pub lost: u64,
    /// The limit was reached before the rollups had all rows.
    pub more: bool,
    /// The rollups that couldn't be refreshed, and why.
    pub failed: Vec<(TableName, Error)>,
    /// The raw table with the record of what an earlier release dropped, if the refreshes had to begin it.
    pub recorded: Option<FirstRecord>,
}

/// What refreshing one rollup did.
#[derive(Clone, Debug, Default)]
pub(crate) struct Refresh {
    /// Rows computed for it.
    pub rows: u64,
    /// Those that were computed only for the series that changed.
    pub by_series: u64,
    /// Rows of the raw table left out: they came after the table may have dropped the rest of their bucket.
    pub skipped: u64,
    /// Rows computed for a commit that another refresh came before.
    pub lost: u64,
    /// About how many values of the raw table it read, also for that.
    pub values: u64,
    /// It stopped at its limit, and the rollup still lacks rows.
    pub more: bool,
    /// Whether buckets were taken out of it, or replaced.
    pub replaced: bool,
    /// The raw table, if the refresh had to record that partitions of it were dropped: it has no rows before them any
    /// more, and nothing tells why. Their buckets stay.
    pub recorded: Option<FirstRecord>,
    /// The rollup after the last step, and what its own maintenance has to know of all steps.
    pub committed: Option<(Table, Appended)>,
}

impl Refresh {
    /// Adds what a step wrote and committed.
    fn wrote(&mut self, step: write::Written) {
        self.rows += step.rows;
        self.by_series += step.by_series;
        self.replaced |= step.replaced;
        self.committed(step.committed);
    }

    fn committed(&mut self, next: Option<(Table, Appended)>) {
        let Some((table, mut appended)) = next else { return };
        if let Some((_, earlier)) = self.committed.take() {
            appended.join(earlier);
        }
        self.committed = Some((table, appended));
    }

    /// Adds what the same refresh did next.
    fn add(&mut self, next: Self) {
        self.rows += next.rows;
        self.by_series += next.by_series;
        self.skipped += next.skipped;
        self.lost += next.lost;
        self.values = self.values.saturating_add(next.values);
        self.more |= next.more;
        self.committed(next.committed);
        self.replaced |= next.replaced;
        if let Some(newer) = next.recorded {
            self.recorded = Some(newer.after(self.recorded.take()));
        }
    }

    /// Both of them, and [`Refresh::more`] of the later one.
    fn then(mut self, next: Self) -> Self {
        self.more = false;
        self.add(next);
        self
    }
}

/// The rollup that a listed name of `raw` stands for, as `loaded`. `None` if there is no such table any more, or if it
/// is another one by now: not a rollup, or one of another table.
fn rollup_of(raw: &Table, loaded: Result<Table>) -> Result<Option<Table>> {
    let rollup = match loaded {
        Ok(rollup) => rollup,
        Err(Error::NotFound(_)) => return Ok(None),
        Err(e) => return Err(e),
    };
    if !rollup.metadata().properties().contains_key(property::ROLLUP_SOURCE) {
        return Ok(None);
    }
    Ok((Definition::source(&rollup)? == *raw.name()).then_some(rollup))
}

/// [`rollup_of`], with its definition.
fn listed(raw: &Table, loaded: Result<Table>) -> Result<Option<(Table, Definition)>> {
    let Some(rollup) = rollup_of(raw, loaded)? else { return Ok(None) };
    let def = Definition::of(&rollup)?;
    Ok(Some((rollup, def)))
}

/// Whether `raw` lists rollup `name`.
fn is_listed(raw: &Table, name: &TableName) -> bool {
    names(raw).any(|listed| listed == *name)
}

/// The names of the rollups of `raw`.
fn names(raw: &Table) -> impl Iterator<Item = TableName> {
    raw.contract().rollups.iter().filter_map(|n| n.parse().ok())
}

/// The rows of `files` committed after sequence number `after`: all of them for `None`.
fn rows_after(files: &[LiveEntry], after: Option<i64>) -> u64 {
    let new = files.iter().filter(|f| after.is_none_or(|s| f.sequence_number > s));
    new.map(|f| f.data_file.record_count()).sum()
}

/// The rows of `dropped`, files that retention just dropped from `raw`, that its rollups don't have, counted for each.
/// A rollup that can't be read isn't counted.
pub(crate) async fn rows_rollups_lack(raw: &Table, dropped: &[LiveEntry]) -> u64 {
    let lacking = names(raw).map(|name| async move {
        let (rollup, _) = listed(raw, raw.lake().table(&name).await).ok()??;
        Some(rows_after(dropped, Reflects::of(&rollup).and_then(Reflects::sequence)))
    });
    futures::future::join_all(lacking).await.into_iter().flatten().sum()
}

/// The start of the first bucket that `rollup` can still take rows of `files`, a part of the files of `raw`, for.
/// `None` if it has all of them, or has them left out for good, since `raw` has dropped other rows of their buckets.
fn lacks_from(raw: &Table, (rollup, def): (&Table, &Definition), files: &[LiveEntry]) -> Option<i64> {
    if files.is_empty() {
        return None;
    }
    if field_ids(def, raw, rollup).is_err() {
        // The rollup that is created in its place needs all rows.
        return Some(i64::MIN);
    }
    let width = def.width;
    // After a rollback, or once rows it was computed from are gone, it needs those that are left.
    let since = since_refresh(raw, rollup);
    let computed_again = !in_history(raw, rollup) || since.changed() || since.unrecorded;
    let reflected = Reflects::of(rollup);
    let after = reflected.and_then(Reflects::sequence).filter(|_| !computed_again);
    let taken_from = reflected.and(raw.contract().dropped_before).map_or(i64::MIN, |t| ceil(t, width));
    let new: Vec<_> = files.iter().filter(|f| after.is_none_or(|s| f.sequence_number > s)).cloned().collect();
    if new.is_empty() {
        return None;
    }
    let Some(times) = partitions(raw, &new) else { return Some(i64::MIN) };
    times.into_iter().find(|t| t.end > taken_from).map(|t| floor(t.start, width).max(taken_from))
}

/// A rollup that lacks rows of its raw table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Lacking {
    /// The raw table has to keep its rows from this time on, for the rollup to be computed from them.
    pub from: i64,
    /// The rollup.
    pub rollup: TableName,
}

/// The rollup that needs the oldest rows of `expired`, files of `raw` past its retention, of those that maintenance
/// refreshes in `mode`. `None` if they have all they can still take.
pub(crate) async fn lacking(raw: &Table, mode: RollupRefresh, expired: &[LiveEntry]) -> Option<Lacking> {
    if mode == RollupRefresh::Never {
        return None;
    }
    let lacking = names(raw).map(|rollup| async move {
        let from = match listed(raw, raw.lake().table(&rollup).await) {
            Ok(Some((t, _))) if mode == RollupRefresh::Due && t.contract().rollup_refresh_interval.is_none() => None,
            Ok(Some((t, def))) => lacks_from(raw, (&t, &def), expired),
            Ok(None) => None,
            Err(_) => Some(i64::MIN),
        };
        Some(Lacking { from: from?, rollup })
    });
    futures::future::join_all(lacking).await.into_iter().flatten().min()
}

/// Refreshes the rollups of `raw` (`opts` picks which), all that can be. A listed name that is no rollup of `raw` any
/// more is skipped. With [`RollupRefresh::Due`], a rollup that lacks rows of `expired`, the files that retention is
/// about to drop, is due as well, unless it is only refreshed on request.
///
/// `opts.max_values` and `opts.max_refresh_time` are limits for all of them together. Only a single bucket that has more is computed
/// nevertheless, once its rollup has waited longest, and what [`to_write`] can't leave for later.
pub(crate) async fn refresh_all(raw: &Table, opts: &MaintainOptions, expired: &[LiveEntry]) -> Refreshed {
    let mut done = Refreshed::default();
    if opts.rollups == RollupRefresh::Never {
        return done;
    }
    let mut rollups = to_refresh(raw, opts, expired).await;
    if rollups.is_empty() {
        return done;
    }
    // Once for all, before a refresh can replace the buckets that show what an earlier release dropped.
    let looked = if rollups.iter().any(|r| r.unsure) { begin_record(raw).await } else { Ok(None) };
    let failed = looked.is_err();
    done.recorded = looked.unwrap_or_default();
    let mut raw = done.recorded.as_ref().map_or(raw, |r| &r.table).clone();
    let search = search_for(&raw, rollups.iter().filter_map(|r| r.def.as_ref()));
    let mut left = opts.max_values;
    // A wider rollup is computed from a narrower one, so the narrowest comes first. But one that takes the whole limit
    // each time would keep the others from ever getting any. So the one that has waited longest begins, with its part.
    let begun = Instant::now();
    let has_limit = left.is_some() || opts.max_refresh_time.is_some();
    let waited = (0..rollups.len()).filter(|_| has_limit).min_by_key(|i| rollups[*i].last).unwrap_or(0);
    rollups[..=waited].rotate_right(1);
    let (mut stop, mut spent) = (false, false);
    let until = opts.max_refresh_time.and_then(|time| begun.checked_add(time));
    for (i, Outdated { name, mode, unsure, .. }) in rollups.into_iter().enumerate() {
        let is_over = |until: Option<Instant>| until.is_some_and(|until| Instant::now() >= until);
        // Without a step yet, the time went into finding that there is nothing to do.
        if i > 0 && (stop || left == Some(0) || spent && is_over(until)) {
            done.more = true;
            break;
        }
        let out_of_turn = i == 0 && waited > 0;
        // It is also the turn of one that comes after others with nothing to do. Otherwise, a bucket above the limit would
        // never be computed.
        let share = left
            .map(|left| Share { values: if out_of_turn { left / PARTS_OF_LIMIT } else { left }, one_at_least: !spent });
        // One that needs to know looks again if that failed: its error says why it can't be refreshed.
        let part = opts.max_refresh_time.map(|time| time / u32::try_from(PARTS_OF_LIMIT).unwrap_or(1));
        let until = if out_of_turn { part.and_then(|part| begun.checked_add(part)) } else { until };
        let limits = Limits { share, until, memory: None };
        let mut of_it = Refresh::default();
        let given = (!(failed && unsure)).then_some(&raw);
        let of = RefreshOf {
            lake: raw.lake(),
            name: &name,
            mode,
            search: Some(&search),
            limits,
            rows_at_once: ROWS_AT_ONCE,
            creation: Creation::Others,
        };
        let ended = of.run(given, &mut of_it).await;
        // Also the steps before one that failed.
        let Refresh { rows, by_series, skipped, lost, values, more, replaced, recorded, committed: _ } = of_it;
        done.rollups += usize::from(rows > 0 || replaced);
        done.rows += rows;
        done.by_series += by_series;
        done.skipped += skipped;
        done.lost += lost;
        done.more |= more;
        left = left.map(|left| left.saturating_sub(values));
        spent |= values > 0;
        if let Some(newer) = recorded {
            raw = newer.table.clone();
            done.recorded = Some(newer.after(done.recorded.take()));
        }
        match ended {
            // What is computed from this one would read the raw table where this one lacks rows.
            Ok(()) => stop = more && !out_of_turn,
            // Dropped meanwhile.
            Err(Error::NotFound(_)) if matches!(listed(&raw, raw.lake().load(&name).await), Ok(None)) => {}
            Err(e) => done.failed.push((name, e)),
        }
    }
    done
}

/// A rollup for [`refresh_all`] to refresh.
struct Outdated {
    /// `None` if it can't be read.
    def: Option<Definition>,
    /// When this process last saw a commit to it (ms since the epoch).
    last: i64,
    name: TableName,
    mode: RollupRefresh,
    /// Its refresh has to know what the raw table dropped, which isn't recorded.
    unsure: bool,
}

/// The rollups of `raw` that [`refresh_all`] refreshes, narrowest buckets first: a wider rollup is then computed from
/// an up-to-date narrower one.
async fn to_refresh(raw: &Table, opts: &MaintainOptions, expired: &[LiveEntry]) -> Vec<Outdated> {
    let rollups = names(raw).map(|name| async move {
        let (def, last_chance, unsure) = match listed(raw, raw.lake().table(&name).await) {
            Ok(rollup) => {
                let (t, def) = rollup?;
                let last_chance =
                    t.contract().rollup_refresh_interval.is_some() && lacks_from(raw, (&t, &def), expired).is_some();
                let unsure = unsure(raw, &t, def.width).await.unwrap_or(true);
                (Some(def), last_chance, unsure)
            }
            // The refresh finds out what is wrong with it.
            Err(_) => (None, !expired.is_empty(), false),
        };
        let mode = if last_chance { RollupRefresh::Always } else { opts.rollups };
        let now = mode != RollupRefresh::Due || due(raw, &name, opts.turns.as_ref());
        let last = raw.lake().known(&name).and_then(|(_, rollup)| Some(rollup.current_snapshot()?.timestamp_ms()));
        now.then_some(Outdated { def, last: last.unwrap_or(0), name, mode, unsure })
    });
    let mut rollups: Vec<_> = futures::future::join_all(rollups).await.into_iter().flatten().collect();
    let width = |r: &Outdated| r.def.as_ref().map_or(i64::MAX, |def| def.width);
    rollups.sort_by(|a, b| (width(a), &a.name).cmp(&(width(b), &b.name)));
    rollups
}

/// Whether a rollup may need a refresh, and it is the turn of this run's appends (`turns`), judged from the version this
/// process last saw (no requests); `true` when it saw none.
fn due(raw: &Table, name: &TableName, turns: Option<&Turns>) -> bool {
    let Some((_, rollup)) = raw.lake().known(name) else { return true };
    let current = raw.current_snapshot().map(|s| s.sequence_number());
    let reflects = Reflects::of(&rollup).and_then(Reflects::sequence);
    if reflects.is_some_and(|r| current.is_some_and(|c| r >= c)) || !is_due(&rollup) || is_being_created(&rollup) {
        return false;
    }
    let since = due_at_ms(&rollup).unwrap_or(i64::MAX);
    turns.is_none_or(|turns| turns.refresh(since, reflects))
}

/// Whether `rollup`'s last commit is older than its refresh interval.
fn is_due(rollup: &Table) -> bool {
    due_at_ms(rollup).is_some_and(|due| chrono::Utc::now().timestamp_millis() >= due)
}

/// When `rollup` is due for a refresh (ms since the epoch), if maintenance after appends refreshes it. At once if the
/// last one was stopped.
fn due_at_ms(rollup: &Table) -> Option<i64> {
    let interval = i64::try_from(rollup.contract().rollup_refresh_interval?.as_millis()).unwrap_or(i64::MAX);
    let interval = if is_unfinished(rollup) { 0 } else { interval };
    let last = rollup.current_snapshot().map_or(0, |s| s.timestamp_ms());
    Some(last.saturating_add(interval))
}

/// Brings rollup `name` up to date with its raw table (`raw`, if the caller has it, and has looked for what an earlier
/// release dropped): recomputes the buckets that the raw table's data files committed since the last refresh cover, and
/// writes them in steps, a commit for each ([`mod@steps`]). It stops at the caller's `limits`, and the next one goes on
/// there. With a `search`, what changed is only looked for if another refresh didn't.
pub(crate) async fn refresh(
    lake: &Lake,
    name: &TableName,
    raw: Option<&Table>,
    mode: RollupRefresh,
    search: Option<&Search>,
    limits: Limits,
) -> Result<Refresh> {
    let mut done = Refresh::default();
    let creation = Creation::TakenOver;
    RefreshOf { lake, name, mode, search, limits, rows_at_once: ROWS_AT_ONCE, creation }.run(raw, &mut done).await?;
    Ok(done)
}

/// What a refresh does about the statement that creates the rollup, while that computes it ([`property::ROLLUP_CREATING`]).
#[derive(Clone, Copy, Debug)]
enum Creation<'a> {
    /// It is that statement, with this name of its run. It ends if another run has gone on with the rollup.
    Own(&'a str),
    /// It leaves the rollup to it.
    Others,
    /// It goes on in its place.
    TakenOver,
}

impl Creation<'_> {
    /// Whether the refresh leaves `rollup` to a statement that is creating it now.
    fn leaves(self, rollup: &Table) -> bool {
        let to_others = match self {
            Self::Own(run) => create::run_of(rollup).is_some_and(|other| other != run),
            Self::Others => true,
            Self::TakenOver => false,
        };
        to_others && is_being_created(rollup)
    }

    /// The same. If this refresh is a statement that creates it, `done` says then that the rollup lacks buckets.
    fn ends_at(self, rollup: &Table, done: &mut Refresh) -> bool {
        let leaves = self.leaves(rollup);
        done.more |= leaves && matches!(self, Self::Own(_));
        leaves
    }
}

/// A refresh of rollup `name`.
#[derive(Clone, Copy)]
struct RefreshOf<'a> {
    lake: &'a Lake,
    name: &'a TableName,
    mode: RollupRefresh,
    /// For what changed in the raw table, if other rollups of it are refreshed as well.
    search: Option<&'a Search>,
    limits: Limits,
    /// How many rows are sorted and written at once, about.
    rows_at_once: usize,
    creation: Creation<'a>,
}

impl RefreshOf<'_> {
    /// Refreshes it, and then does the maintenance that is due for the rollup itself: once, since the steps of a day would
    /// have its files merged again and again. Adds to `done` what it did, also if it fails after some steps.
    fn run<'b>(
        self,
        raw: Option<&'b Table>,
        done: &'b mut Refresh,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'b>>
    where
        Self: 'b,
    {
        // Boxed: a refresh commits to the rollup, whose inline maintenance refreshes rollups.
        Box::pin(async move {
            self.refresh(raw, done).await?;
            if let Some((table, appended)) = done.committed.take().filter(|(table, _)| table.contract().auto_maintain) {
                // If it fails, a later refresh does it.
                let _ = table.maintain_what_is_due(appended).await;
            }
            Ok(())
        })
    }

    async fn refresh(self, raw: Option<&Table>, all: &mut Refresh) -> Result<()> {
        // What another process made useless counts, too. So one bucket above the limit is only computed once.
        let left = |values: u64| {
            self.limits.share.map(|share| Share {
                values: share.values.saturating_sub(values),
                one_at_least: share.one_at_least && values == 0,
            })
        };
        let (mut lost_in_a_row, mut after, mut raw) = (0, None, raw.cloned());
        let mut has_steps = false;
        loop {
            // The raw table is loaded again if another refresh came first: it can have gone back to an earlier version.
            let given = raw.take();
            let mut done = Refresh::default();
            let end = Box::pin(self.attempt(given.as_ref(), left(all.values), (after, has_steps), &mut done)).await;
            all.add(done);
            let end = end?;
            if end == End::Done {
                return Ok(());
            }
            if left(all.values).is_some_and(|left| left.values == 0) {
                all.more = true;
                return Ok(());
            }
            if let End::Lost { steps } = end {
                lost_in_a_row = if steps > 0 { 1 } else { lost_in_a_row + 1 };
                if lost_in_a_row >= MAX_ATTEMPTS {
                    return Err(gave_up(self.name));
                }
                back_off(lost_in_a_row + 1).await;
            }
            has_steps |= !matches!(end, End::Lost { steps: 0 });
            after = Some(end);
        }
    }

    /// Takes the steps to one commit of the raw table, `after` an attempt that ended in this way. `has_steps` is whether
    /// this refresh has committed any before. Adds to `done` what it did, also if it fails after some of them.
    async fn attempt(
        self,
        raw: Option<&Table>,
        share: Option<Share>,
        (after, has_steps): (Option<End>, bool),
        done: &mut Refresh,
    ) -> Result<End> {
        let Self { lake, name, mode, search, limits, rows_at_once, creation } = self;
        let mut rollup = lake.load(name).await?;
        if creation.ends_at(&rollup, done) {
            return Ok(End::Done);
        }
        if mode == RollupRefresh::Due {
            if matches!(after, Some(End::Lost { .. })) && is_unfinished(&rollup) {
                // Another process is at it. Two of them would compute each step twice.
                done.more = true;
                return Ok(End::Done);
            }
            // What came after the goal is part of what was due.
            if after != Some(End::AtGoal) && !is_due(&rollup) {
                return Ok(End::Done);
            }
        }
        let def = Definition::of(&rollup)?;
        let raw = source_of(&rollup, &def, raw).await?;
        let ids = refreshable(&def, &raw, &rollup)?.to_string();
        let Some(snapshot) = raw.current_snapshot() else { return Ok(End::Done) };
        let (id, sequence) = (snapshot.snapshot_id(), snapshot.sequence_number());

        let own;
        let search = if let Some(search) = search.filter(|search| is_for(search, &raw, &def)) {
            search
        } else {
            own = search_for(&raw, [&def]);
            &own
        };
        let Some(Planned { todo, skipped, in_steps }) = to_do(&raw, (&rollup, &def), search, &ids, done).await? else {
            return Ok(End::Done);
        };
        let of_snapshot = |r: &FirstRecord| r.table.metadata().current_snapshot_id() == Some(id);
        if !done.recorded.as_ref().is_none_or(of_snapshot) {
            // Another writer committed to `raw` before the record of a drop did. The buckets would have its rows, and
            // the rollup wouldn't say so. The drop is recorded now, so this happens once.
            return Ok(End::Lost { steps: 0 });
        }
        let raw = done.recorded.as_ref().map_or(raw, |r| r.table.clone());
        let memory = limits.memory.or(lake.storage().refresh_memory());
        let session = crate::query::refresh_session(&raw, name, memory).await?;
        let share = share.filter(|_| in_steps);
        let most = lake.storage().refresh_rows().filter(|_| in_steps);
        let (goal, newest) = (todo.goal.sequence, todo.newest);
        let mut steps = Steps::of(todo);
        let has_limit = share.is_some() || limits.until.is_some();
        let fits = |most| groups_of_query(memory, def.keys.len() + def.aggregates.len(), most);
        let groups = fits(u64::try_from(def.rows_at_once(rows_at_once)).unwrap_or(u64::MAX));
        let (costs, queries) = costs_of(&session, (&raw, &def), &steps, (groups, most, share)).await?;
        let values = most.map(|rows| rows.saturating_mul(costs.columns()));
        // In the worst case, each of its rows has a bucket of its own.
        let first = fits(FIRST_ROWS).saturating_mul(costs.columns());
        let work = Work::new(&raw, &def, session, rows_at_once, memory);
        let (mut n, mut pace) = (0, Pace::new(limits.until.filter(|_| in_steps)));
        loop {
            let is_over = limits.until.is_some_and(|until| Instant::now() >= until);
            if is_over && (n > 0 || has_steps) {
                done.more = true;
                return Ok(End::Done);
            }
            let share = share.map(|share| Share {
                values: share.values.saturating_sub(done.values),
                one_at_least: share.one_at_least && n == 0,
            });
            let values = values.into_iter().chain(pace.left(first)).min();
            let longer = values.filter(|_| !has_limit).map_or(0, |values| values.saturating_mul(LONGER_STEP));
            let Some(step) = steps.next(&costs, Size { values, longer, share }, &queries)? else {
                done.more = true;
                return Ok(End::Done);
            };
            let mut record = step.buckets.reflects.record();
            record.insert(summary::ROLLUP_FIELD_IDS.into(), ids.clone());
            let in_parts = step.buckets.progress != Progress::default();
            let marked = with_source(&rollup, &raw, (sequence, in_parts), (creation, step.buckets.reflects)).await?;
            if !Reflects::same_progress(&rollup, &marked) {
                return Ok(End::Lost { steps: n });
            }
            let written = write::write(&work, &marked, &step.buckets, &record).await?;
            done.values = done.values.saturating_add(step.values);
            pace.values = pace.values.saturating_add(step.values);
            if written.lost {
                done.lost += written.rows;
                return Ok(End::Lost { steps: n });
            }
            done.wrote(written);
            n += 1;
            if step.is_last {
                // What it leaves out counts once, with the commit that says so.
                done.skipped = skipped;
                return Ok(if goal < newest { End::AtGoal } else { End::Done });
            }
            rollup = lake.load(name).await?;
            if Reflects::of(&rollup) != Some(step.buckets.reflects) || noted(&rollup) != Some(step.buckets.progress) {
                return Ok(End::Lost { steps: n });
            }
            if creation.ends_at(&rollup, done) {
                return Ok(End::Done);
            }
        }
    }
}

/// What the `steps` of a refresh of `def` read, and how they are cut into queries of `groups` buckets each. A step reads
/// `most` rows, and all of them the caller's `share`.
async fn costs_of(
    session: &Session,
    (raw, def): (&Table, &Definition),
    steps: &Steps,
    (groups, most, share): (u64, Option<u64>, Option<Share>),
) -> Result<(Costs, Queries)> {
    let least = most.map_or(groups, |most| most.min(groups));
    let mut costs = Costs::of(raw, &raw.files().await?, least);
    let of_one = share.map_or(u64::MAX, |share| share.values).min(least.saturating_mul(costs.columns()));
    let Some((times, _)) = steps.left(&costs).filter(|(_, values)| *values > of_one) else {
        return Ok((costs, Queries::without_series(groups)));
    };
    if let Some((source, times)) = crate::query::read_instead(session, raw, def, &times)? {
        // It has far fewer rows.
        costs.instead(&source, &source.files().await?, times);
    }
    Ok((costs, Queries::new(raw, def, groups).await?))
}

/// The raw table of `rollup` to refresh it from: `raw`, unless that is older than what the rollup has rows of. The
/// rollup isn't outdated then.
async fn source_of(rollup: &Table, def: &Definition, raw: Option<&Table>) -> Result<Table> {
    let newest = rows_until(rollup);
    let usable = |t: &&Table| {
        *t.name() == def.source && newest.is_none_or(|newest| newest <= t.metadata().last_sequence_number())
    };
    if let Some(raw) = raw.filter(usable) {
        return Ok(raw.clone());
    }
    let raw = rollup.lake().load(&def.source).await?;
    let recorded = if unsure(&raw, rollup, def.width).await? { begin_record(&raw).await? } else { None };
    Ok(recorded.map_or(raw, |r| r.table))
}

/// How [`RefreshOf::attempt`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The rollup has all rows of the raw table's version, or the refresh has to stop.
    Done,
    /// The rollup has those up to the goal of an earlier refresh.
    AtGoal,
    /// Another refresh wrote first, after this one's `steps`, or the raw table got new rows while a drop was recorded.
    Lost { steps: usize },
}

/// What bounds a refresh.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Limits {
    /// How much it may read, by the caller. The next refresh goes on.
    pub share: Option<Share>,
    /// When it takes no further step.
    pub until: Option<Instant>,
    /// How many bytes of memory its queries may take. `None` for what the process has as its limit.
    pub memory: Option<u64>,
}

/// How many buckets with this many `columns` one query of a refresh gives, about: `most`, or fewer if they could take
/// more than a part of `memory`.
fn groups_of_query(memory: Option<u64>, columns: usize, most: u64) -> u64 {
    let columns = u64::try_from(columns).unwrap_or(u64::MAX).max(1);
    let fits = memory.map(|bytes| (bytes / PARTS_OF_MEMORY / columns.saturating_mul(BYTES_OF_VALUE)).max(1));
    fits.map_or(most, |fits| fits.min(most))
}

/// How many values a refresh reads until a deadline, by how long its steps took.
struct Pace {
    until: Option<Instant>,
    begun: Instant,
    values: u64,
}

impl Pace {
    fn new(until: Option<Instant>) -> Self {
        Self { until, begun: Instant::now(), values: 0 }
    }

    /// About how many values it still can read. Before the first step nothing tells how fast it is, so that one has a
    /// single query, of `query` values. `None` for any number.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        clippy::cast_sign_loss,
        reason = "an estimate, and none is negative"
    )]
    fn left(&self, query: u64) -> Option<u64> {
        let until = self.until?;
        if self.values == 0 {
            return Some(query);
        }
        let now = Instant::now();
        let (took, left) = (now.duration_since(self.begun), until.saturating_duration_since(now));
        Some((self.values as f64 * left.as_secs_f64() / took.as_secs_f64().max(1e-6)) as u64)
    }
}

/// `rollup` before a refresh from the snapshot `sequence` of `raw`, with the properties that say which rows it can have.
/// If `raw` went back to before the rollup was created, it can get rows that were dropped in between. A rollup from
/// Timelake 0.7.0 or older doesn't say yet which table its rows are from.
///
/// If it will have rows of a later version than the one it reflects (`later`), it has to say so for good: a program that commits without
/// the note about them loses that. If it goes on with the first computation in place of the statement that began it, it
/// says that, too: others needn't wait for that one any more. So it does if the rollup will reflect nothing (`next`) after a
/// rollback, or a statement that ended long ago would seem to be at it.
async fn with_source(
    rollup: &Table,
    raw: &Table,
    (sequence, later): (i64, bool),
    (creation, next): (Creation<'_>, Reflects),
) -> Result<Table> {
    let ended = |rollup: &Table| {
        let other = create::run_of(rollup).filter(|run| !matches!(creation, Creation::Own(own) if own == *run));
        let ended = other.filter(|_| create::has_first_to_end(rollup) || next == Reflects::Nothing);
        ended.map(|_| property::ROLLUP_CREATING.to_string()).into_iter().collect::<Vec<_>>()
    };
    let changes = |rollup: &Table| {
        let lowered = created_after(rollup).filter(|created| sequence < *created);
        let lowered = lowered.map(|_| (property::ROLLUP_CREATED_AFTER.to_string(), sequence.to_string()));
        let says = rollup.metadata().properties().contains_key(property::ROLLUP_IN_PARTS);
        let in_parts = (later && !says).then(|| (property::ROLLUP_IN_PARTS.to_string(), "true".to_string()));
        let of_table = source_uuid(rollup).is_none().then(|| of_table(raw));
        lowered.into_iter().chain(of_table).chain(in_parts).collect::<Vec<_>>()
    };
    if changes(rollup).is_empty() && ended(rollup).is_empty() {
        return Ok(rollup.clone());
    }
    update_properties(rollup, |rollup| Ok((changes(rollup), ended(rollup)))).await
}

/// The property of a rollup that has rows of `raw`, which can be dropped and created again under its name.
fn of_table(raw: &Table) -> (String, String) {
    (property::ROLLUP_SOURCE_UUID.into(), raw.metadata().uuid().to_string())
}

/// The UUID of the table that `rollup` has rows of. `None` if only Timelake 0.7.0 or older has refreshed it.
fn source_uuid(rollup: &Table) -> Option<&str> {
    rollup.metadata().properties().get(property::ROLLUP_SOURCE_UUID).map(String::as_str)
}

/// The highest version of the raw table that `rollup` has buckets from, if it says.
pub(crate) fn rows_until(rollup: &Table) -> Option<i64> {
    Reflects::of(rollup).and_then(Reflects::sequence).max(noted(rollup).and_then(|progress| progress.newest))
}

/// What the snapshot of `rollup` says about a refresh that is on its way.
fn noted(rollup: &Table) -> Option<Progress> {
    rollup.summary_value(summary::ROLLUP_PROGRESS)?.parse().ok()
}

/// Whether a refresh of `rollup` was stopped, or goes on now.
fn is_unfinished(rollup: &Table) -> bool {
    noted(rollup).is_some_and(|progress| progress != Progress::default())
}

/// What [`to_do`] found.
struct Planned {
    todo: Todo,
    /// How many rows the refresh leaves out, once it is through.
    skipped: u64,
    /// Whether it can be done in steps.
    in_steps: bool,
}

/// What a refresh of `rollup`, whose columns have the `ids`, has to do. In `done` the version of `raw` with a record of a
/// drop if it needs one. `None` if there is nothing to write or to record.
async fn to_do(
    raw: &Table,
    (rollup, def): (&Table, &Definition),
    search: &Search,
    ids: &str,
    done: &mut Refresh,
) -> Result<Option<Planned>> {
    let reflected = Reflects::of(rollup);
    // The raw table went back (a rollback): the rollup has rows that it hasn't.
    let rolled_back = !in_history(raw, rollup);
    // After that, or a first refresh by an earlier release that stopped halfway, any bucket can have rows that the raw
    // table hasn't.
    let any = rolled_back || reflected.is_none_or(|r| r == Reflects::Nothing);
    // Raw files committed after this sequence number are new to the rollup (all for `None`).
    let after = reflected.and_then(Reflects::sequence).filter(|_| !any);
    // Timelake 0.7.0 or older, or another program, wrote to one of the tables, and mixed up no columns.
    let unsaid = rollup.summary_value(summary::ROLLUP_FIELD_IDS).is_none() || after < Some(raw.by_field_id_after());
    let newest = raw.current_snapshot().map(|s| s.sequence_number());
    if !unsaid && after.is_some_and(|after| Some(after) >= newest) {
        return Ok(None);
    }
    let files = raw.files().await?;
    let mut found = Found::new(raw, (rollup, def), search, after)?;
    let WhatChanged { buckets: outdated, by_series, deleted, mut dropped } = if !any {
        outdated(raw, &files, (rollup, def), &mut found).await?
    } else if let Some(goal) = goal_of(raw, rollup) {
        // The buckets that it is through with can have rows that were deleted since, which isn't a drop.
        WhatChanged { deleted: deleted_since(raw, rollup, &goal).await?, ..WhatChanged::default() }
    } else {
        WhatChanged::default()
    };
    if outdated.is_none() && reflected.is_some() {
        // A bucket whose rows are gone is only taken out if a record says that they were deleted.
        dropped = dropped.max(can_be_dropped(raw, &files, (rollup, def), &deleted).await?);
    }
    done.recorded = take_for_dropped(raw, &files, dropped, &deleted).await?;
    // A bucket that the raw table has dropped rows of stays as an earlier refresh computed it: computed again, from a
    // reading that arrived late, it would lose the rest. The first refresh takes what there is.
    let raw = done.recorded.as_ref().map_or(raw, |r| &r.table);
    let kept = kept_before(raw, def.width);
    let Some(snapshot) = raw.current_snapshot() else { return Ok(None) };
    let (id, newest) = (snapshot.snapshot_id(), snapshot.sequence_number());
    // An earlier release didn't look for rows that were gone, and its record says so until all is computed.
    let recorded = rollup.summary_value(summary::ROLLUP_FIELD_IDS);
    let in_steps = after.is_none() || recorded == Some(ids);
    let goal = goal_of(raw, rollup).filter(|goal| in_steps && steps::goes_on(goal));
    // The first refresh takes the rows that are left there. Each step is a part of it, also after a rollback, when nothing
    // counts as done. But if more was dropped since it began, it can have buckets of that from all their rows.
    let note = noted(rollup);
    let dropped_before = raw.contract().dropped_before.map_or(-FAR, |end| end.max(-FAR));
    let first = if reflected.is_none() { Some(dropped_before) } else { note.and_then(|note| note.goal?.first) };
    let from = kept.filter(|_| first != Some(dropped_before));
    let changed = unsaid || any || by_series || outdated.as_ref().is_none_or(|o| !o.is_empty()) || dropped.is_some();
    let rest = |goal: &Goal| one(steps::rest(goal));
    let new_goal = Goal { first, ..steps::start(id, newest) };
    let mut goal = goal.unwrap_or(new_goal);
    let (outdated, due) = match (outdated, after) {
        (Some(outdated), Some(after)) if found.by_series => {
            let outdated = starting_at(outdated, kept.unwrap_or(-FAR));
            let (changes, series, always) = found.computed(&files, after, &outdated, from.unwrap_or(-FAR)).await?;
            (outdated, Due::Series(changes.within(&rest(&goal))?, series, always))
        }
        (outdated, _) => {
            let outdated = starting_at(outdated.unwrap_or_else(|| one(-FAR..FAR)), from.unwrap_or(-FAR));
            let due = to_compute(raw, &files, after, def.width, &outdated);
            if let Some(due) = due {
                (outdated, Due::Times(both(&starting_at(due, from.unwrap_or(-FAR)), &rest(&goal))))
            } else {
                // Without time bounds on each file, everything is computed again, in one query.
                goal = new_goal;
                (outdated, Due::Any(from.map(|from| from..i64::MAX)))
            }
        }
    };
    let mut skipped = 0;
    // A first refresh that is one no more can have left out any row, and so can one whose note is lost.
    let all =
        first.is_some() || note.is_none() && rollup.metadata().properties().contains_key(property::ROLLUP_IN_PARTS);
    let reflects = match reflected {
        Some(Reflects::Nothing) if all => Some(-1),
        _ => reflected.and_then(Reflects::sequence),
    };
    if let (Some(from), Some(after)) = (from, reflects) {
        let new: Vec<_> = files.iter().filter(|f| f.sequence_number <= goal.sequence).cloned().collect();
        skipped = rows_before(raw, &new, after, from).await?;
    }
    let to_record = skipped > 0 || reflected.is_some() && changed || is_unfinished(rollup);
    if due.is_empty() && !to_record {
        return Ok(None);
    }
    // After a rollback, none of what isn't done is right.
    let before = reflected.filter(|_| !any).unwrap_or(Reflects::Nothing);
    let todo = Todo { outdated, due, gone: by_series, width: def.width, before, goal, newest };
    Ok(Some(Planned { todo, skipped, in_steps }))
}

/// What a refresh finds of the series that changed, and when.
struct Found<'a> {
    rollup: &'a Table,
    finder: Finder<'a>,
    changes: Changes,
    /// Whether it looks for them. Otherwise it goes by the times of files.
    by_series: bool,
    /// The snapshots whose changes were found in their files.
    compared: BTreeSet<i64>,
}

impl<'a> Found<'a> {
    /// Nothing yet, for a refresh of `rollup` that `search`es `raw`. A refresh from nothing (no `after`) computes
    /// everything.
    fn new(
        raw: &'a Table,
        (rollup, def): (&'a Table, &Definition),
        search: &'a Search,
        after: Option<i64>,
    ) -> Result<Self> {
        let schema = raw.schema();
        let keys = def.keys.iter().map(|key| Ok(schema.field_with_name(key)?.clone())).collect::<Result<_>>()?;
        let by_series = after.is_some() && rollup.contract().rollup_refresh_by != RefreshBy::Time;
        let (finder, changes) = (Finder { raw, search }, Changes::new(keys, def.width)?);
        Ok(Self { rollup, finder, changes, by_series, compared: BTreeSet::new() })
    }

    /// Adds the rows that the commit `id` changed by `rewrite`. Returns `false` if its files don't tell, or if finding out
    /// takes longer than computing its whole time. If it also wrote into partitions that count as dropped, `is_whole` is
    /// false, and those files count as new.
    async fn add_rewrite(&mut self, id: i64, rewrite: &Rewrite, is_whole: bool) -> Result<bool> {
        if self.can_be_whole() && self.finder.deletes_from_much(rewrite, self.changes.width()) {
            return Ok(false);
        }
        let Some(changes) = self.finder.rewritten(id, rewrite).await? else { return Ok(false) };
        self.changes.add_all(&changes)?;
        self.compared.extend(is_whole.then_some(id));
        Ok(true)
    }

    /// Whether whole buckets are computed where that is less work.
    fn can_be_whole(&self) -> bool {
        self.rollup.contract().rollup_refresh_by != RefreshBy::Series
    }

    /// What to compute for the rows that came after sequence number `after`, by the live `files`, those found so far,
    /// and the buckets that are `outdated` for all series. Buckets before `from` stay. Also about how many series there
    /// are, and whether only those that changed are computed, however many did.
    async fn computed(
        &mut self,
        files: &[LiveEntry],
        after: i64,
        outdated: &[Range<i64>],
        from: i64,
    ) -> Result<(Changes, usize, bool)> {
        self.changes.add_everywhere(outdated);
        let can_be_whole = self.can_be_whole();
        let buckets = (self.changes.width(), can_be_whole);
        let (new, whole) = self.finder.new_rows(files, after, &self.compared, buckets).await?;
        self.changes.add_all(&new)?;
        self.changes.add_everywhere(&whole);
        let from = ceil(from, self.changes.width());
        let none = self.changes.none()?;
        let changes = std::mem::replace(&mut self.changes, none).starting_at(from);
        if changes.is_empty() {
            return Ok((changes, 0, false));
        }
        let series = match self.rollup.last_value_index() {
            // Another program can have deleted it. Then nothing tells how many there are.
            Some(index) => match crate::lvi::read(self.rollup, &index).await {
                Err(e) if is_not_found(&e) => 0,
                index => index?.num_rows(),
            },
            None => 0,
        };
        Ok((changes, series, !can_be_whole))
    }
}

/// A search for what changed in `raw`, for its rollups `defs`.
fn search_for<'a>(raw: &Table, defs: impl IntoIterator<Item = &'a Definition> + Clone) -> Search {
    let keys = defs.clone().into_iter().flat_map(|def| &def.keys);
    let values = defs.clone().into_iter().flat_map(|def| def.aggregates.iter().filter_map(|a| a.column.as_ref()));
    let width = defs.into_iter().map(|def| def.width).reduce(greatest_common).unwrap_or(1);
    Search::new(raw, keys, values, width)
}

fn greatest_common(mut a: i64, mut b: i64) -> i64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

/// Whether `search` finds what changed for rollup `def` of `raw`.
fn is_for(search: &Search, raw: &Table, def: &Definition) -> bool {
    let values: Vec<_> = def.aggregates.iter().filter_map(|a| a.column.clone()).collect();
    search.is_for(raw, &def.keys, &values, def.width)
}

/// The buckets of `width` that files of `raw` committed after sequence number `after` have rows in (all files for
/// `None`), and those of `outdated` that any file has. `None` if it can't be told.
fn to_compute(
    raw: &Table,
    files: &[LiveEntry],
    after: Option<i64>,
    width: i64,
    outdated: &[Range<i64>],
) -> Option<Ranges> {
    let mut ranges = changed(raw, files, after, width)?;
    if !outdated.is_empty() {
        let there = changed(raw, files, None, width)?;
        ranges.extend(subtract(&there, &subtract(&there, outdated)));
    }
    Some(merge(ranges))
}

/// Up to where `raw`, whose live files are `files`, can have dropped rows that `rollup` has, if nothing tells which rows
/// are gone, or why: another program can have expired the snapshots of a retention that kept no record. `None` if
/// nothing shows that rows are gone which a retention would have taken. A record says that rows of the times `deleted`
/// were deleted. That explains why a partition has fewer of them, but not why it is gone: it can have been dropped
/// later, with the rest.
async fn can_be_dropped(
    raw: &Table,
    files: &[LiveEntry],
    (rollup, def): (&Table, &Definition),
    deleted: &[Range<i64>],
) -> Result<Option<i64>> {
    // No retention takes a file that is in no partition, so it shows nothing.
    let files: Vec<_> = files.iter().filter(|f| raw.partition_of(f).is_some()).cloned().collect();
    let Some(rows) = Rows::of(raw, &files) else { return Ok(None) };
    // Timelake 0.7.0 and older don't look for rows that are gone, so there can be some from before a refresh by them.
    let checked = rollup.summary_value(summary::ROLLUP_FIELD_IDS).is_some() && in_history(raw, rollup);
    let after = Reflects::of(rollup).and_then(Reflects::sequence).filter(|_| checked);
    let since = after.and_then(|after| kept_since_commit(raw, &files, after)).unwrap_or(FAR);
    let explained = [-FAR..raw.contract().dropped_before.unwrap_or(-FAR), since.min(rows.kept())..FAR];
    // The buckets that refreshes on their way are through with have the rows of a later version.
    let goal = goal_of(raw, rollup);
    let times: Ranges = goal.iter().map(|goal| goal.from..goal.until).collect();
    let rest = complement(&times, -FAR, FAR);
    let later = goal.map(|g| (Some(Reflects::Snapshot { id: g.id, sequence: g.sequence }), rest.clone()));
    let mut dropped = vec![];
    for (reflected, others) in std::iter::once((Reflects::of(rollup), times)).chain(later) {
        let explained = merge([&explained, others.as_slice()].concat());
        let spans = subtract(&dropped_spans(raw, &files), &explained);
        let shown = shown_by(raw, &files, (&spans, &explained), (rollup, def.width), reflected).await?;
        let mut of_these = shown.dropped;
        if let Some((after, rows)) = shown.after.zip(Rows::of(raw, &files)) {
            let rows = rows.with_reasons(merge([&explained, deleted].concat()));
            of_these.extend(rows.dropped((rollup, def), after, drop_ended(&of_these)).await?);
        }
        dropped.extend(drop_ended(&of_these).map(|end| end - 1..end));
    }
    Ok(drop_ended(&dropped))
}

/// Records that retention dropped the partitions of `raw`, whose live files are `files`, before `end`, if there is no
/// record of that yet. Their buckets stay then. Queries on `raw` don't use them, which is right also if another program
/// deleted the rows. The report names the partitions that are there, those that a record says rows of were deleted
/// from (`deleted`), since their buckets keep these, and the last one.
async fn take_for_dropped(
    raw: &Table,
    files: &[LiveEntry],
    end: Option<i64>,
    deleted: &[Range<i64>],
) -> Result<Option<FirstRecord>> {
    let is_recorded = |raw: &Table, end| raw.contract().dropped_before.is_some_and(|before| end <= before);
    let Some(end) = end.filter(|end| !is_recorded(raw, *end)) else { return Ok(None) };
    let (table, is_ours) = record_dropped(raw, end).await?;
    if !is_recorded(&table, end) {
        return Err(Error::Conflict(format!("{}: another writer removed partitions of it just now", raw.name())));
    }
    let (known, last) = (raw.contract().dropped_before.unwrap_or(-FAR), end - 1..end);
    let named = subtract(&merge([deleted, std::slice::from_ref(&last)].concat()), &[-FAR..known, end..FAR]);
    let refilled = if is_ours { labels(raw, files, end, &named) } else { vec![] };
    Ok(Some(FirstRecord { table, refilled }))
}

/// What a refresh computes from.
struct Work<'a> {
    raw: &'a Table,
    def: &'a Definition,
    session: Session,
    /// How many rows are sorted and written at once, about.
    rows_at_once: usize,
    /// The memory limit of its queries.
    memory: Option<u64>,
    /// How much time a query can have, after one needed more memory than there is.
    longest: AtomicI64,
    /// How many queries fitted since that changed.
    fitted: AtomicU32,
}

/// What [`Work::compute`] gives.
enum Computed {
    Rows(Vec<RecordBatch>),
    /// The memory isn't enough for all buckets at once. The part in two.
    TooMany(Part, Part),
}

impl<'a> Work<'a> {
    fn new(raw: &'a Table, def: &'a Definition, session: Session, rows_at_once: usize, memory: Option<u64>) -> Self {
        let (longest, fitted) = (AtomicI64::new(i64::MAX), AtomicU32::new(0));
        let rows_at_once = def.rows_at_once(rows_at_once);
        Self { raw, def, session, rows_at_once, memory, longest, fitted }
    }

    fn set_longest(&self, micros: i64) {
        self.longest.store(micros, Ordering::Relaxed);
        self.fitted.store(0, Ordering::Relaxed);
    }

    /// The buckets of `part`, computed from the raw table.
    async fn compute(&self, part: &Part) -> Result<Computed> {
        if let Some((first, others)) = part.cut(self.longest.load(Ordering::Relaxed))? {
            return Ok(Computed::TooMany(first, others));
        }
        let frame = crate::query::rollup_frame(self.session.context(), self.raw, self.def, part)?;
        let e = match self.session.rows_of(frame).await {
            Ok(rows) => {
                if self.fitted.fetch_add(1, Ordering::Relaxed) + 1 == LONGER_AFTER {
                    self.set_longest(self.longest.load(Ordering::Relaxed).saturating_mul(2));
                }
                return Ok(Computed::Rows(rows.into_iter().filter(|b| b.num_rows() > 0).collect()));
            }
            Err(e) => e,
        };
        let (Error::LimitExceeded(cause), Some(memory)) = (&e, self.memory) else { return Err(e) };
        // Buckets that take more than was estimated, or many threads that each need some.
        let half = part.long().map_or(0, |long| long / self.def.width / 2);
        if half > 0 {
            let half = half.saturating_mul(self.def.width);
            self.set_longest(half);
            if let Some((first, others)) = part.cut(half)? {
                return Ok(Computed::TooMany(first, others));
            }
        }
        Err(Error::LimitExceeded(format!(
            "the smallest query of the refresh, one bucket, needs more memory than the {memory} bytes it may take, or more \
             disk for what doesn't fit. Raise the storage option {REFRESH_MEMORY_BYTES_OPTION}, or timelake.memory_limit \
             for REFRESH ({cause})"
        )))
    }

    /// `rollup` with columns that can take what [`Self::compute`] returns. It can be a newer version of it.
    async fn fitted(&self, rollup: &Table) -> Result<Table> {
        let computed = crate::query::rollup_frame(self.session.context(), self.raw, self.def, &Part::default())?;
        same_states(rollup, computed.schema().as_arrow())?;
        as_wide_as(rollup.clone(), computed.schema().as_arrow()).await
    }
}

/// The field ids of the columns of `rollup`, defined by `def`, if it can be refreshed from `raw`. Otherwise an error
/// that says why not. `raw` has to be the table that the rollup was made from, not another one with its name. If another
/// program wrote to the rollup last, a refresh has to start it over. So there has to be a record then of all partitions
/// that `raw` has dropped since the rollup got its first rows.
fn refreshable(def: &Definition, raw: &Table, rollup: &Table) -> Result<RollupFieldIds> {
    if let Some(why) = another_source(raw, rollup) {
        let name = rollup.name();
        return Err(Error::invalid(format!(
            "rollup {name}: {why}. A refresh would delete them{CREATE_AGAIN}, and copy its rows to another table first \
             if you need the old ones"
        )));
    }
    let ids = field_ids(def, raw, rollup)?;
    if Reflects::of(rollup) != Some(Reflects::Unknown) || drops_are_recorded(raw, rollup) {
        return Ok(ids);
    }
    let (name, raw) = (rollup.name(), raw.name());
    Err(Error::invalid(format!(
        "rollup {name}: another program wrote to it last, so nothing tells which rows of {raw} it has. To compute it \
         again could lose buckets, since partitions of {raw} can have been dropped without a record after it was \
         created{CREATE_AGAIN}, and copy its rows to another table first if you need the old ones"
    )))
}

/// Why the rows of `rollup` aren't from `raw`, if they are from another table that had its name. One that only Timelake
/// 0.7.0 or older has refreshed doesn't say which table it was. But that table lists it, and a new one doesn't.
fn another_source(raw: &Table, rollup: &Table) -> Option<String> {
    let name = raw.name();
    if let Some(uuid) = source_uuid(rollup) {
        let same = uuid == raw.metadata().uuid().to_string();
        return (!same)
            .then(|| format!("{name} was dropped and created again, so the rollup has rows of another table"));
    }
    // Ids of snapshots are random, so a table that has the one it was computed from is that one.
    let has_its_snapshot = || match Reflects::of(rollup) {
        Some(Reflects::Snapshot { id, .. }) => raw.metadata().snapshot_by_id(id).is_some(),
        _ => false,
    };
    let known = rollup.current_snapshot().is_none() || is_listed(raw, rollup.name()) || has_its_snapshot();
    (!known).then(|| format!("{name} doesn't list it as one of its rollups, so it seems to have rows of another table"))
}

/// Whether `raw` has a record of each partition that was dropped since `rollup` was created. If there was one then, this
/// version has added each drop to it. An earlier release or another program can drop some without a word, but not
/// without a commit that [`Table::by_field_id_after`] knows of. If the rollup was created from a snapshot that a
/// rollback took out of the history, it can have rows that were dropped on the way to the current one.
fn drops_are_recorded(raw: &Table, rollup: &Table) -> bool {
    let recorded = |created| raw.by_field_id_after() <= created && !raw.contract().rolled_back.contains(created);
    raw.contract().dropped_before.is_some() && created_after(rollup).is_some_and(recorded)
}

/// The sequence number of the raw table's snapshot that `rollup` was created from, or of the oldest one that a refresh
/// has read since. `None` if an earlier release created it, or if the raw table had no record of drops then.
fn created_after(rollup: &Table) -> Option<i64> {
    rollup.metadata().properties().get(property::ROLLUP_CREATED_AFTER)?.parse().ok()
}

/// Whether the next refresh of `rollup` has to know what an earlier release dropped of `raw`, which has no record of
/// it: one of the buckets it would compute begins with a partition that can have been dropped. After a rollback of
/// `raw`, it computes all of them. Once rows that it had are gone, or may be, it can compute any.
async fn unsure(raw: &Table, rollup: &Table, width: i64) -> Result<bool> {
    if raw.contract().dropped_before.is_some() {
        return Ok(false);
    }
    let Some(reflected) = Reflects::of(rollup) else { return Ok(false) };
    if reflected == Reflects::Unknown {
        // [`refreshable`] goes by the record alone.
        return Ok(false);
    }
    if !in_history(raw, rollup) {
        return Ok(true);
    }
    let files = raw.files().await?;
    let since = since_refresh(raw, rollup);
    let any = since.changed() || since.unrecorded;
    let oldest = if any { Some(i64::MIN) } else { oldest_changed(raw, &files, reflected.sequence(), width) };
    Ok(oldest.is_some_and(|oldest| kept_since(raw, &files).is_some_and(|kept| oldest < kept)))
}

/// The start of the oldest bucket of `width` that `files` of `raw` committed after sequence number `after` have rows
/// in (all files for `None`).
fn oldest_changed(raw: &Table, files: &[LiveEntry], after: Option<i64>, width: i64) -> Option<i64> {
    changed(raw, files, after, width).map_or(Some(i64::MIN), |ranges| ranges.first().map(|r| r.start))
}

/// The newest of `buckets`, of `width`, that `rollup` has and `raw` dropped, up to where the drop may have ended: the
/// end of the bucket, or of the partition that it is in, and of `spans`, times that `raw` has no partition for. After
/// that, there were no rows, or the rollup would have them.
async fn last_dropped(
    raw: &Table,
    rollup: &Table,
    spans: &[Range<i64>],
    buckets: Ranges,
    width: i64,
) -> Result<Option<Range<i64>>> {
    let Some(start) = crate::query::last_time_in(rollup, buckets).await? else { return Ok(None) };
    let Some(span) = spans.iter().find(|span| span.contains(&start)) else { return Ok(None) };
    let bucket = start.saturating_add(width);
    let partition = raw.contract().chunk.and_then(|c| c.end_micros(c.value(start).ok()?).ok());
    let end = partition.map_or(bucket, |end| end.max(bucket)).min(span.end);
    // The bucket that the span's end cuts has rows from after it too, so it tells nothing by itself. But retention can
    // have reached into it if it dropped the one before.
    let cut = floor(span.end, width);
    let bucket = cut..cut.saturating_add(width);
    if (cut..span.end).contains(&end) && crate::query::has_time_in(rollup, vec![bucket]).await? {
        return Ok(Some(cut..span.end));
    }
    Ok(Some(start..end))
}

/// Records that retention dropped the partitions of `raw` before `end` (`-FAR` if it dropped none), unless a record
/// says more by now. Others can have committed since: if a partition of `raw` is gone, `end` doesn't tell all, and
/// nothing is recorded. Returns the newest version, and whether it is the one that this wrote.
async fn record_dropped(raw: &Table, end: i64) -> Result<(Table, bool)> {
    let millis = end.div_euclid(1000).to_string();
    let published = publish_retrying(raw, |base| {
        let (raw, millis) = (raw.clone(), millis.clone());
        Box::pin(async move {
            let new = base.contract().dropped_before.is_none_or(|before| before < end);
            if !new || !has_partitions_of(base, &raw).await? {
                return Ok(None);
            }
            let dropped = (property::DROPPED_BEFORE.into(), millis);
            with_properties(base, std::iter::once(dropped).chain(first_changes(base)).collect(), &[])
        })
    });
    let (newest, written) = published.await?;
    Ok((newest, written.is_some()))
}

/// Whether `newer`, a later version of `raw`, still has a file of each partition from before `raw` was committed. One
/// that has only newer files may have been dropped and begun again. This compares the partitions' values, whatever they
/// mean: by [`Table::partition_of`], all files whose value isn't their time would count as one partition, and one of them
/// that is left would hide that another is gone.
async fn has_partitions_of(newer: &Table, raw: &Table) -> Result<bool> {
    let Some(snapshot) = raw.current_snapshot().filter(|_| newer.version() != raw.version()) else { return Ok(true) };
    let files = newer.files().await?;
    let old = files.iter().filter(|f| f.sequence_number <= snapshot.sequence_number());
    let there: HashSet<_> = old.map(|f| file_partition(&f.data_file)).collect();
    Ok(raw.files().await?.iter().all(|f| there.contains(&file_partition(&f.data_file))))
}

/// The record of a table whose retention has dropped nothing that a rollup has.
fn nothing_dropped() -> (String, String) {
    (property::DROPPED_BEFORE.into(), (-FAR).div_euclid(1000).to_string())
}

/// How often a first record is looked for while others drop partitions, or merge them with new rows.
const MAX_LOOKS: usize = 4;

/// Gives a `raw` table with rollups from an earlier release its first record, if its files show how far that release
/// dropped partitions, or that it dropped none. Then no refresh has to look for it. That goes by the newest version:
/// `raw` doesn't show what was dropped after it. Returns the version with the record, or `None` if there is no new one:
/// also if a rollup can't be read.
pub(crate) async fn begin_record(raw: &Table) -> Result<Option<FirstRecord>> {
    let contract = raw.contract();
    if (contract.dropped_before.is_some() && contract.changed_rows.is_some()) || contract.rollups.is_empty() {
        return Ok(None);
    }
    let (mut raw, mut looks, mut refilled) = (rebase(raw, None).await?, 0, vec![]);
    while raw.contract().dropped_before.is_none() {
        if looks == MAX_LOOKS {
            return Err(Error::Conflict(format!("{}: other writers replaced files of it each time", raw.name())));
        }
        looks += 1;
        let end = match dropped_unrecorded(&raw).boxed().await? {
            Dropped::Until(end) => end,
            Dropped::Nothing => -FAR,
            Dropped::Unclear if raw.contract().changed_rows.is_some() => return Ok(None),
            Dropped::Unclear => break,
        };
        let (newest, is_ours) = record_dropped(&raw, end).await?;
        // Also of partitions that began again since the look: they count as dropped, too.
        refilled = if is_ours { labels(&newest, &newest.files().await?, end, &[]) } else { vec![] };
        raw = newest;
    }
    if raw.contract().changed_rows.is_none() {
        raw = update_properties(&raw, |raw| Ok((first_changes(raw).into_iter().collect(), vec![]))).await?;
    }
    Ok(Some(FirstRecord { table: raw, refilled }))
}

/// A raw table that has just got its first record of what retention dropped.
#[derive(Clone, Debug)]
pub(crate) struct FirstRecord {
    /// Its version with the record.
    pub table: Table,
    /// The partitions that are there and count as dropped all the same, since rows arrived for them later. Empty if
    /// another run was the first to write a record: that one names them.
    pub refilled: Vec<String>,
}

impl FirstRecord {
    /// This one, which was written after `earlier`, with the partitions of both.
    fn after(mut self, earlier: Option<Self>) -> Self {
        self.refilled.splice(..0, earlier.map_or_else(Vec::new, |r| r.refilled));
        self
    }
}

/// What [`begin_record`] would write down for `raw`: up to where partitions were dropped (µs since the epoch, `None` if
/// none were), and the partitions of [`FirstRecord::refilled`]. `None` if it would write nothing.
pub(crate) async fn first_record(raw: &Table) -> Result<Option<(Option<i64>, Vec<String>)>> {
    let contract = raw.contract();
    if contract.dropped_before.is_some() || contract.rollups.is_empty() {
        return Ok(None);
    }
    Ok(match dropped_unrecorded(raw).boxed().await? {
        Dropped::Until(end) => Some((Some(end), labels(raw, &raw.files().await?, end, &[]))),
        Dropped::Nothing => Some((None, vec![])),
        Dropped::Unclear => None,
    })
}

/// What an earlier release has dropped of the rows that a table's rollups have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dropped {
    Nothing,
    /// Those before this time, if not all of them.
    Until(i64),
    Unclear,
}

/// What `raw` has dropped, judged by what is stored: a rollup has a bucket of a time that no file has a partition for,
/// or counts more rows of it than there are ([`Rows::dropped`]). It is unclear if `raw` went back from what the rollup
/// reflects: such a bucket can also have been rolled back, so only the times before today's retention count. So it is
/// if a file is in no partition.
async fn dropped_unrecorded(raw: &Table) -> Result<Dropped> {
    let files = raw.files().await?;
    let spans = dropped_spans(raw, &files);
    let (mut dropped, mut unclear, mut current) = (vec![], false, vec![]);
    for name in names(raw) {
        let Some(rollup) = rollup_of(raw, raw.lake().table(&name).await)? else { continue };
        if Reflects::of(&rollup) == Some(Reflects::Unknown) || is_unfinished(&rollup) {
            // [`refreshable`] decides on it alone. The others take late readings by what they show themselves.
            unclear = true;
            continue;
        }
        let of = (&rollup, Definition::width(&rollup)?);
        let shown = shown_by(raw, &files, (&spans, &[]), of, Reflects::of(&rollup)).await?;
        dropped.extend(shown.dropped);
        match (shown.after, Definition::of(&rollup)) {
            (Some(after), Ok(def)) => current.push((rollup, def, after)),
            _ => unclear = true,
        }
    }
    let shown = drop_ended(&dropped);
    if let Some(rows) = Rows::of(raw, &files) {
        for (rollup, def, after) in &current {
            dropped.extend(rows.dropped((rollup, def), *after, shown).await?);
        }
    } else {
        unclear = true;
    }
    Ok(match drop_ended(&dropped) {
        Some(end) => Dropped::Until(end),
        None if unclear => Dropped::Unclear,
        None => Dropped::Nothing,
    })
}

/// What the buckets of a rollup show of partitions that are gone.
#[derive(Default)]
struct Shown {
    /// The newest buckets, or parts of them, that the raw table must have dropped, or can have.
    dropped: Ranges,
    /// The rollup is up to date with the commit of this sequence number. `None` if the raw table went back from there,
    /// if the rollup reflects nothing, or if a file is in no partition.
    after: Option<i64>,
}

/// What `rollup`, with buckets of `width`, shows of the times `spans` that `raw`, whose live files are `files`, has no
/// partition for. It says nothing of times for which it is `explained` why rows are missing. For the others, it is up to
/// date with what it `reflected`.
async fn shown_by(
    raw: &Table,
    files: &[LiveEntry],
    (spans, explained): (&[Range<i64>], &[Range<i64>]),
    (rollup, width): (&Table, i64),
    reflected: Option<Reflects>,
) -> Result<Shown> {
    let newest = raw.metadata().last_sequence_number();
    // `raw` can be older than what the rollup reflects, and says nothing then.
    let reflected = reflected.filter(|r| r.sequence().is_none_or(|r| r <= newest));
    let gone_back = !in_history(raw, rollup);
    let after = reflected.and_then(Reflects::sequence).filter(|_| !gone_back);
    let kept_from = raw.contract().kept_from(chrono::Utc::now().timestamp_micros());
    // If it starts over, it doesn't tell which partitions were dropped and begun again. So all those past the
    // retention count as dropped.
    let past = kept_from.filter(|_| gone_back).unwrap_or(-FAR);
    let is_past = |f: &LiveEntry| {
        let times = raw.partition_of(f).and_then(|p| partition_times(raw, p));
        times.is_some_and(|times| times.end <= past)
    };
    let is_known = |f: &&LiveEntry| after.is_none_or(|r| f.sequence_number <= r) && !is_past(f);
    let known: Vec<_> = files.iter().filter(is_known).cloned().collect();
    let Some(times) = reflected.and_then(|_| partitions(raw, &known)) else { return Ok(Shown::default()) };
    let mut dropped = vec![];
    if after.is_some() {
        dropped.extend(last_dropped(raw, rollup, spans, whole_buckets(spans, width), width).await?);
    }
    let late = |t: &i64| gone_back || oldest_changed(raw, files, after, width).is_some_and(|oldest| oldest < *t);
    if let Some(kept_from) = kept_from.filter(late) {
        // The partition of a late row this old was dropped too, if the rollup has older rows of it.
        let gaps = subtract(&complement(&times, -FAR, kept_from), explained);
        let mut buckets = whole_buckets(&gaps, width);
        let cut = cut_buckets(raw, &known, width).into_iter();
        buckets.extend(cut.filter(|bucket| bucket.start < kept_from && !contains(explained, bucket.start)));
        dropped.extend(last_dropped(raw, rollup, &gaps, merge(buckets), width).await?);
    }
    Ok(Shown { dropped, after })
}

/// Where a drop ended, by the newest bucket that each rollup shows it took: after the start of each, and not after the
/// end of one whose rollup had all rows. So the narrowest bucket tells most. All of them begin before that, also the
/// bucket of a rollup that lacked rows, so no refresh replaces one.
fn drop_ended(buckets: &[Range<i64>]) -> Option<i64> {
    let last = buckets.iter().map(|bucket| bucket.start).max()?;
    buckets.iter().map(|bucket| bucket.end).filter(|end| *end > last).min()
}

/// The rows of `files` committed after sequence number `after` that are older than `until`.
async fn rows_before(raw: &Table, files: &[LiveEntry], after: i64, until: i64) -> Result<u64> {
    let Some(id) = raw.time_field_id() else { return Ok(0) };
    let old = files.iter().filter(|f| f.time_bounds(id).0.is_none_or(|lo| lo < until)).cloned();
    let (whole, partly): (Vec<_>, Vec<_>) = old.partition(|f| f.time_bounds(id).1.is_some_and(|hi| hi < until));
    let mut rows = rows_after(&whole, Some(after));
    if rows_after(&partly, Some(after)) > 0 {
        let partly = partly.into_iter().filter(|f| f.sequence_number > after).collect();
        rows += crate::query::rows_older_than(&raw.clone().with_files(std::sync::Arc::new(partly)), until).await?;
    }
    Ok(rows)
}

/// Checks that `rollup` stores its states (`m4`, the signal aggregates, distributions) as `computed` gives them: a
/// state's layout can change between versions, and a rollup with an older one can't take new rows.
fn same_states(rollup: &Table, computed: &arrow::datatypes::Schema) -> Result<()> {
    let stored = rollup.schema();
    for field in computed.fields().iter().filter(|f| matches!(f.data_type(), DataType::List(_) | DataType::Struct(_))) {
        if stored.field_with_name(field.name()).is_ok_and(|s| layout(s.data_type()) != layout(field.data_type())) {
            return Err(Error::invalid(format!(
                "rollup {} stores {} in an older layout: drop the rollup and create it again",
                rollup.name(),
                field.name()
            )));
        }
    }
    Ok(())
}

/// `rollup` with the types of `computed` for the columns whose raw column got a wider one since, by this or another
/// program: it couldn't take every value otherwise.
async fn as_wide_as(rollup: Table, computed: &arrow::datatypes::Schema) -> Result<Table> {
    let stored = rollup.schema();
    let wider = computed.fields().iter().filter(|field| {
        stored.field_with_name(field.name()).is_ok_and(|now| widens(now.data_type(), field.data_type()))
    });
    let wider: Vec<_> = wider.map(|field| (field.name().as_str(), field.data_type().clone())).collect();
    if wider.is_empty() { Ok(rollup) } else { rollup.widen_columns(&wider).await }
}

/// The struct field names in a state's type, nested: what tells its layouts apart. (Whole types
/// differ after Iceberg's round trip, which renames list items and changes nullability.)
pub(crate) fn layout(t: &DataType) -> Vec<&str> {
    match t {
        DataType::List(item) | DataType::LargeList(item) => layout(item.data_type()),
        DataType::Struct(fields) => {
            fields.iter().flat_map(|f| [vec![f.name().as_str()], layout(f.data_type())]).flatten().collect()
        }
        _ => vec![],
    }
}

/// Drops rollup `name`: takes it out of its raw table's rollups, then deletes it. Also one that this release can't
/// refresh, since its definition is of a newer one.
pub(crate) async fn drop(lake: &Lake, name: &TableName) -> Result<()> {
    let source = Definition::source(&lake.load(name).await?)?;
    match lake.load(&source).await {
        Ok(raw) if raw.contract().rollups.contains(&name.to_string()) => {
            let name = name.to_string();
            update_properties(&raw, |raw| {
                let names: Vec<&str> =
                    raw.contract().rollups.iter().map(String::as_str).filter(|n| *n != name).collect();
                Ok(if names.is_empty() {
                    (vec![], vec![property::ROLLUPS.to_string()])
                } else {
                    (vec![(property::ROLLUPS.to_string(), names.join(","))], vec![])
                })
            })
            .await?;
        }
        Ok(_) | Err(Error::NotFound(_)) => {}
        Err(e) => return Err(e),
    }
    lake.drop_table(name).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use arrow::array::{Array, AsArray};
    use arrow::compute::cast;
    use arrow::datatypes::{DataType, Float64Type, Int32Type, Int64Type, Schema, TimeUnit};
    use futures::StreamExt;

    use super::*;
    use crate::append::AppendOptions;
    use crate::commit::{Change, commit};
    use crate::storage::Uploads;
    use crate::testing::{
        Cut, FaultyStore, Op, T0, answer, append_by_sort_order, append_unsorted, append_without_index, batch,
        change_metadata, each_way, faulty_lake, made_once, no_maintenance, opts, reopen, schema, today,
    };
    use crate::{MaintainOptions, MaintainReport, Session, TableOptions, UpgradeOptions, UpgradeStep};

    #[test]
    fn a_query_gives_what_a_quarter_of_the_memory_has_room_for() {
        assert_eq!(groups_of_query(None, 4, 1000), 1000);
        assert_eq!(groups_of_query(Some(64 << 30), 4, 1000), 1000);
        assert_eq!(groups_of_query(Some(64 << 20), 4, 1 << 20), (16 << 20) / (4 * BYTES_OF_VALUE));
        assert_eq!(groups_of_query(Some(1), 4, 1000), 1);
    }

    #[test]
    fn a_step_reads_what_the_time_that_is_left_is_enough_for() {
        let now = Instant::now();
        let (ago, later) = (|s| now.checked_sub(Duration::from_secs(s)).unwrap(), |s| now + Duration::from_secs(s));
        let pace = |until, values| Pace { until, begun: ago(100), values };
        assert_eq!(pace(None, 1000).left(7), None);
        assert_eq!(pace(Some(later(50)), 0).left(7), Some(7));
        let left = pace(Some(later(50)), 100_000).left(7).unwrap();
        assert!((40_000..=50_000).contains(&left), "{left}");
        assert_eq!(pace(Some(ago(1)), 100_000).left(7), Some(0));
    }

    #[test]
    fn ranges_merge() {
        assert_eq!(merge(vec![5..7, 0..2, 2..3, 6..9]), vec![0..3, 5..9]);
        assert_eq!(floor(-1, 60), -60);
    }

    pub(super) const DAY: i64 = crate::query::time::DAY_MICROS;

    /// The start of the day `age` days ago.
    pub(super) fn days_ago(age: i64) -> i64 {
        today() - age * DAY
    }

    /// A row of each of `devices` for each of the days `ages`, at a `minute`.
    pub(super) fn days(ages: &[i64], minute: i64, devices: &[i32]) -> RecordBatch {
        let row = |(age, device): (&i64, &i32)| (days_ago(*age) + minute * 60_000_000, *device, f64::from(*device));
        let rows: Vec<_> =
            ages.iter().flat_map(|age| devices.iter().map(move |device| (age, device))).map(row).collect();
        batch(&rows)
    }

    /// `rows` that the table got when they were measured, not now.
    pub(super) fn in_time(rows: &RecordBatch) -> RecordBatch {
        let mut fields = rows.schema().fields().to_vec();
        fields.push(Arc::new(fields[0].as_ref().clone().with_name("_ingest_ts")));
        let columns = rows.columns().iter().chain([rows.column(0)]).cloned().collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    }

    pub(super) const WIDTHS: [(&str, &str); 3] = [("r_hour", "1 hour"), ("r_day", "1 day"), ("r_week", "7 days")];

    /// Table `iot.r` with a `retention`, and `rollups`, which have the rows of the days `reflected` and lack those of
    /// the days `lacking`.
    pub(super) async fn before_retention(
        rollups: &[(&str, &str)],
        retention: &str,
        reflected: &[i64],
        lacking: &[i64],
    ) -> Arc<FaultyStore> {
        let key = format!("before_retention {rollups:?} {retention} {reflected:?} {lacking:?}");
        let (reflected, lacking) = (days(reflected, 0, &[1, 2]), days(lacking, 1, &[1, 2]));
        made_once(key, Box::pin(with_rows(rollups, retention, &reflected, &lacking))).await
    }

    /// Like [`before_retention`], with the rows given.
    async fn with_rows(
        rollups: &[(&str, &str)],
        retention: &str,
        reflected: &RecordBatch,
        lacking: &RecordBatch,
    ) -> Arc<FaultyStore> {
        let (lake, store) = faulty_lake();
        let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let s = Session::new(lake);
        for (name, width) in rollups {
            answer(&s, &create_rollup(name, width)).await.unwrap();
        }
        let t = t.append(std::slice::from_ref(reflected), no_maintenance()).await.unwrap().0;
        t.maintain(MaintainOptions::default()).await.unwrap();
        let t = t.refresh().await.unwrap().append(std::slice::from_ref(lacking), no_maintenance()).await.unwrap().0;
        t.set_properties(&[("retention", Some(retention))]).await.unwrap();
        crate::flush().await;
        store
    }

    pub(super) fn create_rollup(name: &str, width: &str) -> String {
        format!(
            "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT time_bucket(INTERVAL '{width}', time) AS bucket, device,
             sum(value) AS total, count(*) AS n FROM iot.r GROUP BY 1, device"
        )
    }

    /// Maintenance of `iot.r` by another process.
    pub(super) async fn maintain(store: &Arc<FaultyStore>) -> Result<MaintainReport> {
        maintain_with(store, MaintainOptions::default()).await
    }

    pub(super) async fn maintain_with(store: &Arc<FaultyStore>, options: MaintainOptions) -> Result<MaintainReport> {
        let t = reopen(store).table("iot.r").await?;
        let done = t.maintain(options).await;
        crate::flush().await;
        done.map(|(_, report)| report)
    }

    /// Makes `iot.r` a table that only an earlier release has written.
    pub(super) async fn without_record(store: &Arc<FaultyStore>) {
        let t = reopen(store).table("iot.r").await.unwrap();
        let records = [property::DROPPED_BEFORE, property::CHANGED_ROWS].map(String::from);
        let t = update_properties(&t, |_| Ok((vec![], records.to_vec()))).await.unwrap();
        assert_eq!(t.contract().dropped_before, None);
        crate::flush().await;
    }

    /// The rows of rollup `iot.<name>`.
    pub(super) async fn stored(store: &Arc<FaultyStore>, name: &str) -> String {
        let sql = format!("SELECT bucket, device, total, n FROM iot.{name} ORDER BY 1, 2");
        answer(&Session::new(reopen(store)), &sql).await.unwrap()
    }

    /// What rollup `iot.<name>` gets once all its rows are there: `iot.r` without a retention, refreshed.
    async fn complete(store: &Arc<FaultyStore>, name: &str) -> String {
        let store = store.fork();
        let lake = reopen(&store);
        lake.table("iot.r").await.unwrap().set_properties(&[("retention", None)]).await.unwrap();
        answer(&Session::new(lake), &format!("REFRESH MATERIALIZED ROLLUP iot.{name}")).await.unwrap();
        crate::flush().await;
        stored(&store, name).await
    }

    /// The same table after the retention dropped three days, and after a rollback to before rows that the rollups
    /// have. Also what each of [`WIDTHS`] had before those rows.
    pub(super) async fn after_rollback() -> (Arc<FaultyStore>, Vec<String>) {
        let store = before_retention(&WIDTHS, "8d", &[12, 11, 0], &[12, 10, 0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
        let mut want = vec![];
        for (name, _) in WIDTHS {
            want.push(stored(&store, name).await);
        }
        let t = reopen(&store).table("iot.r").await.unwrap();
        let snapshot = t.metadata().current_snapshot_id().unwrap();
        let t = t.append(&[days(&[1, 0], 2, &[1, 2])], no_maintenance()).await.unwrap().0;
        let t = t.maintain(MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap().0;
        assert_ne!(stored(&store, "r_hour").await, want[0]);
        t.rollback(snapshot).await.unwrap();
        crate::flush().await;
        (store, want)
    }

    /// Late readings have begun dropped partitions again, there is no record, and the rollups start over. The retention
    /// says that the partitions are past it, so their buckets stay. By their files, these partitions can look as old as
    /// all others: the table was empty when the late readings came, or came with others, or compaction or another
    /// program has written the others anew.
    #[tokio::test]
    async fn rollups_that_start_over_keep_days_that_late_readings_began_again() {
        for order in ["later", "first", "together", "compacted"] {
            for late in [&[10][..], &[12, 11, 10]] {
                let case = format!("{order}, {late:?}");
                let (store, want) = Box::pin(after_rollback()).await;
                without_record(&store).await;
                let t = reopen(&store).table("iot.r").await.unwrap();
                let (late, today) = (days(late, 7, &[1]), [days(&[0], 0, &[1, 2]), days(&[0], 1, &[1, 2])]);
                let batches = match order {
                    "later" | "compacted" => vec![vec![late]],
                    "first" => vec![vec![late], today.to_vec()],
                    _ => vec![[&today[..], &[late]].concat()],
                };
                let mut t = if order == "first" || order == "together" { without_rows(&t).await } else { t };
                for rows in batches {
                    t = t.append(&rows, no_maintenance()).await.unwrap().0;
                }
                if order == "compacted" {
                    t = t.append(&[days(&[0], 0, &[1, 2])], no_maintenance()).await.unwrap().0;
                    let o = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
                    let o = MaintainOptions { rollups: RollupRefresh::Never, ..o };
                    assert!(t.maintain(o).await.unwrap().1.files_rewritten > 0);
                }
                crate::flush().await;
                maintain(&store).await.unwrap();
                for ((name, _), want) in WIDTHS.iter().zip(want) {
                    assert_eq!(stored(&store, name).await, want, "{name}, {case}");
                }
                check_answers(&store, &case).await;
            }
        }
    }

    /// `table` after a commit that took all of its files out.
    async fn without_rows(table: &Table) -> Table {
        let removed = table.files().await.unwrap().to_vec();
        let change = Change::Delete { removed, lvi_cutoff: None, dropped_before: None };
        commit(table, change, HashMap::new(), Uploads::default()).await.unwrap().0
    }

    /// Another process adds buckets to a rollup while it starts over. Its last-value index has every series that has a
    /// bucket then.
    #[tokio::test]
    async fn buckets_added_while_a_rollup_starts_over_are_in_its_index() {
        let store = before_retention(&WIDTHS[..1], "3650d", &[2, 1], &[0]).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let snapshot = t.metadata().snapshots().map(|s| (s.sequence_number(), s.snapshot_id())).min().unwrap().1;
        maintain_with(&store, MaintainOptions { expire: false, ..MaintainOptions::default() }).await.unwrap();
        reopen(&store).table("iot.r").await.unwrap().rollback(snapshot).await.unwrap();
        crate::flush().await;

        let mut delete = store.hold(Op::Put, "iot/r_hour/metadata/v");
        let run = tokio::spawn({
            let store = Arc::clone(&store);
            async move { maintain(&store).await }
        });
        delete.arrived().await;
        let s = Session::new(reopen(&store));
        let others = "SELECT bucket, arrow_cast(device + 10, 'Int32') AS device, total, n FROM iot.r_hour";
        let others = s.sql(others).await.unwrap().collect().await.unwrap();
        s.lake().table("iot.r_hour").await.unwrap().append(&others, no_maintenance()).await.unwrap();
        crate::flush().await;
        delete.release();
        run.await.unwrap().unwrap();

        let s = Session::new(reopen(&store));
        assert!(s.lake().table("iot.r_hour").await.unwrap().last_value_index().is_some());
        let devices = |rows: Vec<RecordBatch>| -> BTreeSet<i32> {
            let of = |rows: &RecordBatch| {
                rows.column_by_name("device").unwrap().as_primitive::<Int32Type>().values().to_vec()
            };
            rows.iter().flat_map(of).collect()
        };
        let latest = s.latest("iot.r_hour").await.unwrap().collect().await.unwrap();
        let stored = s.sql("SELECT device FROM iot.r_hour").await.unwrap().collect().await.unwrap();
        assert_eq!(devices(latest), devices(stored));
    }

    /// What queries on `iot.r` without its rollups are to give for buckets of `width`: the sum of the values, if there is
    /// one, and the number of rows, for each bucket and device.
    fn buckets_of(rows: &[RecordBatch], width: i64) -> Vec<(i64, i64, Option<f64>, i64)> {
        let mut buckets = BTreeMap::new();
        for rows in rows {
            let [times, devices] = [0, 1].map(|i| integers(rows, i));
            for ((time, device), value) in times.iter().zip(&devices).zip(floats(rows, 2)) {
                let (sum, count) = buckets.entry((floor(*time, width), *device)).or_insert((None, 0));
                *sum = value.map(|value| sum.unwrap_or(0.0) + value).or(*sum);
                *count += 1;
            }
        }
        buckets.into_iter().map(|((bucket, device), (sum, count))| (bucket, device, sum, count)).collect()
    }

    /// Column `i` of `rows`.
    fn floats(rows: &RecordBatch, i: usize) -> Vec<Option<f64>> {
        cast(rows.column(i), &DataType::Float64).unwrap().as_primitive::<Float64Type>().iter().collect()
    }

    /// Column `i` of `rows`, with times in microseconds.
    pub(super) fn integers(rows: &RecordBatch, i: usize) -> Vec<i64> {
        let mut column = Arc::clone(rows.column(i));
        if let DataType::Timestamp(_, zone) = column.data_type() {
            column = cast(&column, &DataType::Timestamp(TimeUnit::Microsecond, zone.clone())).unwrap();
        }
        let column = cast(&column, &DataType::Int64).unwrap();
        assert_eq!(column.null_count(), 0);
        column.as_primitive::<Int64Type>().values().to_vec()
    }

    /// Queries on `iot.r` give what its rows give.
    pub(super) async fn check_answers(store: &Arc<FaultyStore>, case: &str) {
        let (routed, unrouted) = (Session::new(reopen(store)), Session::new(reopen(store)));
        unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
        let rows = unrouted.sql("SELECT time, device, value FROM iot.r").await.unwrap().collect().await.unwrap();
        for (width, micros) in [("1 hour", DAY / 24), ("1 day", DAY), ("2 days", 2 * DAY)] {
            let sql = format!(
                "SELECT time_bucket(INTERVAL '{width}', time) AS b, device, sum(value), count(*) FROM iot.r
                 GROUP BY b, device ORDER BY b, device"
            );
            let mut answer = vec![];
            for rows in routed.sql(&sql).await.unwrap().collect().await.unwrap() {
                let [buckets, devices, counts] = [0, 1, 3].map(|i| integers(&rows, i));
                let sums = floats(&rows, 2);
                answer.extend((0..rows.num_rows()).map(|i| (buckets[i], devices[i], sums[i], counts[i])));
            }
            assert_eq!(answer, buckets_of(&rows, micros), "{width}, {case}");
        }
        // The last-value index has the newest row of each device, no more and no less.
        let latest = "SELECT device, last_value(time ORDER BY time) AS t FROM iot.r GROUP BY device ORDER BY device";
        let latest = routed.sql(latest).await.unwrap().collect().await.unwrap();
        let latest: Vec<_> =
            latest.iter().flat_map(|rows| integers(rows, 0).into_iter().zip(integers(rows, 1))).collect();
        let mut newest = BTreeMap::new();
        for (device, time) in rows.iter().flat_map(|rows| integers(rows, 1).into_iter().zip(integers(rows, 0))) {
            newest.entry(device).and_modify(|t: &mut i64| *t = time.max(*t)).or_insert(time);
        }
        assert_eq!(latest, newest.into_iter().collect::<Vec<_>>(), "latest, {case}");
    }

    /// Maintenance of `store` that goes wrong as `cut` says costs a rollup no row that retention drops: the next run
    /// gives each of [`WIDTHS`] what it is to have, `want`. Queries on the raw table give what its rows give at all
    /// times.
    async fn completes_after(store: Arc<FaultyStore>, cut: Cut, want: Arc<Vec<String>>) {
        let case = format!("{cut:?}");
        store.cut(Some(cut));
        let _ = maintain(&store).await;
        store.cut(None);
        check_answers(&store, &format!("failed at {case}")).await;
        maintain(&store).await.unwrap();
        check_answers(&store, &format!("completed after {case}")).await;
        for ((name, _), want) in WIDTHS.iter().zip(want.iter()) {
            assert_eq!(stored(&store, name).await, *want, "{name}, {case}");
        }
    }

    /// Any of the requests of the next maintenance of `healthy` can fail, in [`each_way`]. Returns the report of
    /// a run in which none does.
    pub(super) async fn completes_after_any(healthy: &Arc<FaultyStore>, want: Vec<String>) -> MaintainReport {
        let (whole, want) = (healthy.fork(), Arc::new(want));
        whole.cut(None);
        let report = maintain(&whole).await.unwrap();
        let runs = futures::stream::iter(1..=whole.requests()).map(|request| {
            let (healthy, want) = (Arc::clone(healthy), Arc::clone(&want));
            tokio::spawn(async move {
                each_way(&healthy, request, |store, cut| completes_after(store, cut, Arc::clone(&want))).await;
            })
        });
        runs.buffer_unordered(8).for_each(|run| async { run.unwrap() }).await;
        report
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_that_fails_on_the_way_costs_rollups_no_rows() {
        let healthy = before_retention(&WIDTHS, "8d", &[12, 11, 0], &[12, 10, 0]).await;
        let mut want = vec![];
        for (name, _) in WIDTHS {
            want.push(complete(&healthy, name).await);
        }
        let report = completes_after_any(&healthy, want).await;
        assert_eq!((report.partitions_dropped, report.rollups_refreshed, report.rollup_rows_skipped), (3, 3, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_after_a_rollback_that_fails_costs_rollups_no_rows() {
        let (healthy, want) = Box::pin(after_rollback()).await;
        let report = completes_after_any(&healthy, want).await;
        assert_eq!((report.partitions_dropped, report.rollups_refreshed, report.rollup_rows_skipped), (0, 3, 0));
    }

    /// The report and the message of maintenance that couldn't refresh a rollup.
    fn not_refreshed(result: Result<MaintainReport>) -> (MaintainReport, String) {
        match result {
            Err(Error::RollupNotRefreshed { report, message, .. }) => (*report, message),
            other => panic!("{other:?}"),
        }
    }

    /// A rollup that can't be refreshed keeps the partitions past the retention from the first bucket on that it lacks
    /// rows of, and no others. The other rollups are refreshed, and once it can be, it has everything.
    #[tokio::test]
    async fn a_rollup_that_fails_keeps_what_it_lacks() {
        for (name, _) in WIDTHS {
            let store = before_retention(&WIDTHS, "8d", &[12, 11, 0], &[10, 0]).await;
            let want = complete(&store, name).await;
            let broken = format!("iot/{name}/metadata/v");
            store.fail(Op::Put, &broken);
            let first = if name == "r_week" { floor(days_ago(10), 7 * DAY) } else { days_ago(10) };
            let dropped = [12, 11].iter().filter(|age| days_ago(**age) + DAY <= first).count();
            for (run, dropped) in [(1, dropped), (2, 0)] {
                let (report, message) = not_refreshed(maintain(&store).await);
                assert_eq!(report.partitions_dropped, dropped, "{name}, run {run}");
                assert_eq!(report.rollups_refreshed, if run == 1 { 2 } else { 0 }, "{name}, run {run}");
                assert!(message.starts_with(&format!("rollup iot.{name} was not refreshed: ")), "{message}");
                assert!(message.contains("past its retention") && message.contains("--no-rollups"), "{message}");
                check_answers(&store, &format!("{name} fails, run {run}")).await;
            }
            store.heal();
            let report = maintain(&store).await.unwrap();
            assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (3 - dropped, 0), "{name}");
            assert_eq!(stored(&store, name).await, want, "{name}");
            check_answers(&store, &format!("{name} works again")).await;
        }
    }

    /// A rollup that can't be refreshed doesn't keep partitions whose rows it has, nor ones whose rows it can't take
    /// any more. The error doesn't say so then.
    #[tokio::test]
    async fn a_rollup_that_fails_does_not_keep_what_it_has() {
        let store = before_retention(&WIDTHS, "8d", &[12, 11, 10, 0], &[0]).await;
        store.fail(Op::Put, "iot/r_day/metadata/v");
        let (report, message) = not_refreshed(maintain(&store).await);
        assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (3, 0));
        assert!(!message.contains("past its retention"), "{message}");
        // Late readings for a time that has been dropped.
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.append(&[days(&[12, 11], 5, &[1])], no_maintenance()).await.unwrap();
        let (report, message) = not_refreshed(maintain(&store).await);
        assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (2, 2 * 3), "{message}");
        check_answers(&store, "late readings").await;
    }

    /// Rows that arrive while the rollups are refreshed stay, with those after them, until the next run has given them
    /// to the rollups. The last-value index has them too.
    #[tokio::test]
    async fn rows_that_arrive_during_a_refresh_are_not_lost() {
        let store = before_retention(&WIDTHS[..2], "8d", &[12, 11, 0], &[12, 10, 0]).await;
        let mut refresh = store.hold(Op::Put, "iot/r_day/metadata/v");
        let run = tokio::spawn({
            let store = Arc::clone(&store);
            async move { maintain(&store).await }
        });
        refresh.arrived().await;
        // The only row of device 3.
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.append(&[days(&[11], 7, &[3])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let mut want = vec![];
        for name in ["r_hour", "r_day"] {
            want.push(complete(&store, name).await);
        }
        refresh.release();
        let report = run.await.unwrap().unwrap();
        assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (1, 0));
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().contract().dropped_before, Some(days_ago(11)));
        check_answers(&store, "after the first run").await;
        let report = maintain(&store).await.unwrap();
        assert_eq!(report.partitions_dropped, 2);
        for (name, want) in ["r_hour", "r_day"].iter().zip(want) {
            assert_eq!(stored(&store, name).await, want, "{name}");
        }
        check_answers(&store, "after the second run").await;
    }

    /// Late readings that compaction merges with the rows that a rollup has, before a refresh sees them, still get
    /// there, also when their partition has passed the retention meanwhile. Whether or not retention has dropped one
    /// before.
    #[tokio::test]
    async fn late_rows_merged_before_a_refresh_are_not_lost() {
        // The last one is a table with rollups from 0.7.0, which gets its record here.
        for (reflected, dropped, recorded) in [(vec![9, 0], 0, true), (vec![12, 9, 0], 1, true), (vec![9, 0], 0, false)]
        {
            let store = before_retention(&WIDTHS[..2], "10d", &reflected, &[0]).await;
            if !recorded {
                without_record(&store).await;
            }
            let report = maintain(&store).await.unwrap();
            assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (dropped, 0));
            let t = reopen(&store).table("iot.r").await.unwrap();
            let (t, _) = t.append(&[days(&[9], 7, &[1, 3])], no_maintenance()).await.unwrap();
            let o = MaintainOptions { rollups: RollupRefresh::Never, ..MaintainOptions::default() };
            let (t, report) = t.maintain(o).await.unwrap();
            assert_eq!((report.files_rewritten, report.files_written), (2, 1));
            t.set_properties(&[("retention", Some("8d"))]).await.unwrap();
            crate::flush().await;
            let mut want = vec![];
            for (name, _) in &WIDTHS[..2] {
                want.push(complete(&store, name).await);
            }
            let report = maintain(&store).await.unwrap();
            assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (1, 0), "{reflected:?}");
            for ((name, _), want) in WIDTHS.iter().zip(want) {
                assert_eq!(stored(&store, name).await, want, "{name}, {reflected:?}");
            }
            check_answers(&store, "after the refresh").await;
        }
    }

    /// The first maintenance of a table from an earlier release writes down up to where that one dropped partitions, or
    /// that it dropped none: later refreshes don't look any more. If only a bucket wider than a partition tells, that
    /// is at the end of this bucket, or at the first partition with rows that came in time.
    #[tokio::test]
    async fn a_first_record_tells_which_partitions_were_dropped() {
        // The day that a week begins with, and the retention that drops its first three days.
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        let long = "3650d".to_string();
        let first = |ages: Vec<i64>| ages.into_iter().chain([0]).collect::<Vec<_>>();
        let whole: Vec<i64> = (week - 6..=week).rev().collect();
        let (none, end, short) = (Some(floor(-FAR, 1000)), Some(days_ago(week - 3)), format!("{}d", week - 3));
        for (rollups, reflected, retention, begins, case) in [
            (&WIDTHS[..], first(whole.clone()), &long, none, "a table that has all"),
            (&WIDTHS[..], first([&whole[..], &[week - 8]].concat()), &long, none, "a week that began with a day off"),
            (&WIDTHS[2..], first(whole[3..].to_vec()), &long, none, "rows from the middle of a week on"),
            (&WIDTHS[..2], first(whole.clone()), &short, end, "days dropped"),
            (&WIDTHS[..], first(whole.clone()), &short, end, "days dropped, and with them the first of a week"),
            (&WIDTHS[2..], first(whole.clone()), &short, Some(days_ago(week - 7)), "the first days of a week dropped"),
            (&WIDTHS[2..], (0..week + 8).rev().collect(), &short, end, "a week dropped, and days of the next"),
            (&WIDTHS[2..], first(whole.clone()), &short, end, "the first days of a week dropped, the others in time"),
        ] {
            let (mut rows, today) = (days(&reflected, 0, &[1, 2]), days(&[0], 1, &[1, 2]));
            if case.ends_with("in time") {
                rows = in_time(&rows);
            }
            let store = with_rows(rollups, retention, &rows, &today).await;
            let report = maintain(&store).await.unwrap();
            let past = reflected.iter().filter(|age| retention == &short && **age > week - 3).count();
            assert_eq!(report.partitions_dropped, past, "{case}");
            without_record(&store).await;
            let t = reopen(&store).table("iot.r").await.unwrap();
            t.set_properties(&[("retention", Some(long.as_str()))]).await.unwrap();
            crate::flush().await;
            let before = stored(&store, rollups[0].0).await;
            maintain(&store).await.unwrap();
            let t = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(t.contract().dropped_before, begins, "{case}");
            assert_eq!(stored(&store, rollups[0].0).await, before, "{case}");
            check_answers(&store, case).await;
        }
    }

    /// An earlier release dropped the first days of a week, and the table has none before that week. A late reading for
    /// another day of it doesn't replace what the rollup has.
    #[tokio::test]
    async fn a_week_that_an_earlier_release_cut_stays() {
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        let whole: Vec<i64> = (week - 6..=week).rev().collect();
        let store = before_retention(&WIDTHS[2..], &format!("{}d", week - 3), &whole, &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.append(&[days(&[week - 5], 7, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let before = stored(&store, "r_week").await;
        let report = maintain(&store).await.unwrap();
        assert_eq!((report.partitions_dropped, report.rollup_rows_skipped), (0, 1));
        assert_eq!(stored(&store, "r_week").await, before);
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.contract().dropped_before, Some(days_ago(week - 3)));
        check_answers(&store, "after a late reading").await;
    }

    /// Late readings for days that an earlier release dropped begin their partitions again before the first
    /// maintenance, and the retention has been made longer or removed by then. The buckets stay, and queries on the raw
    /// table count its rows alone. Also if a refresh of that release has put a reading into the rollups already.
    #[tokio::test]
    async fn late_readings_do_not_hide_which_days_were_dropped() {
        // The day that a week begins with. It, the two before it, and the two after it are dropped.
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        let reflected: Vec<i64> = (0..=week + 2).rev().collect();
        for (late, kept, seen) in [
            (vec![week - 2], None, false),
            (vec![week - 2], Some("3650d"), false),
            (vec![week, week - 2], None, false),
            (vec![week - 1, week - 2], None, false),
            (vec![week - 2], None, true),
        ] {
            for rollups in [&WIDTHS[..1], &WIDTHS[1..2], &WIDTHS[2..], &WIDTHS[..]] {
                let case = format!("{late:?}, {kept:?}, {seen}, {rollups:?}");
                let store = before_retention(rollups, &format!("{}d", week - 3), &reflected, &[0]).await;
                assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 5, "{case}");
                let t = reopen(&store).table("iot.r").await.unwrap();
                let t = t.set_properties(&[("retention", kept)]).await.unwrap();
                t.append(&[days(&late, 7, &[1])], no_maintenance()).await.unwrap();
                crate::flush().await;
                if seen {
                    // As 0.7.0 does, without a thought for what was dropped.
                    let t = reopen(&store).table("iot.r").await.unwrap();
                    update_properties(&t, |_| Ok((vec![nothing_dropped()], vec![]))).await.unwrap();
                    crate::flush().await;
                    for (name, _) in rollups {
                        let sql = format!("REFRESH MATERIALIZED ROLLUP iot.{name}");
                        answer(&Session::new(reopen(&store)), &sql).await.unwrap();
                    }
                    crate::flush().await;
                }
                without_record(&store).await;
                let mut before = vec![];
                for (name, _) in rollups {
                    before.push(stored(&store, name).await);
                }

                let report = maintain(&store).await.unwrap();
                let days: Vec<_> = late.iter().map(|age| crate::Chunk::Day.label(day_number(*age))).collect();
                // The week alone tells only that the drop ended in it: before the first day that is there if the days
                // before that week are gone too, or at the end of the week.
                let label = |age: i64| crate::Chunk::Day.label(day_number(age));
                let (end, days) = match (rollups, &late[..]) {
                    ([("r_week", _)], [first, ..]) if *first == week => {
                        (week - 7, [week, week - 2, week - 3, week - 4, week - 5, week - 6].map(label).to_vec())
                    }
                    ([("r_week", _)], [first, ..]) => (*first, vec![]),
                    _ => (week - 3, days),
                };
                assert_eq!(report.partitions_taken_for_dropped, days, "{case}");
                let t = reopen(&store).table("iot.r").await.unwrap();
                assert_eq!(t.contract().dropped_before, Some(days_ago(end)), "{case}");
                for ((name, _), before) in rollups.iter().zip(before) {
                    assert_eq!(stored(&store, name).await, before, "{name}, {case}");
                }
                check_answers(&store, &case).await;
                assert!(maintain(&store).await.unwrap().partitions_taken_for_dropped.is_empty(), "only once, {case}");
                check_answers(&store, &case).await;
            }
        }
    }

    /// 0.7.0 dropped the first day or two, and readings for all of them came later, so no day is missing. The first day
    /// has fewer rows than rollups count. A table that was loaded from new to old looks the same by its files, and has
    /// all rows. Either way there is a record then, and the next maintenance reads no file of a rollup for it.
    #[tokio::test]
    async fn a_first_day_that_is_short_of_rows_was_dropped() {
        for (dropped, late) in [(1_i64, vec![13]), (2, vec![13, 12]), (2, vec![12, 13]), (0, vec![15, 14])] {
            for rollups in [&WIDTHS[..1], &WIDTHS[1..2], &WIDTHS[..2]] {
                let case = format!("{dropped}, {late:?}, {rollups:?}");
                let retention = format!("{}d", 13 - dropped);
                let store = before_retention(rollups, &retention, &[13, 12, 11, 10, 0], &[0]).await;
                let done = maintain(&store).await.unwrap().partitions_dropped;
                assert_eq!(i64::try_from(done).unwrap(), dropped, "{case}");
                let mut t = reopen(&store).table("iot.r").await.unwrap();
                t = t.set_properties(&[("retention", None)]).await.unwrap();
                for age in &late {
                    t = t.append(&[days(&[*age], 7, &[1])], no_maintenance()).await.unwrap().0;
                }
                crate::flush().await;
                without_record(&store).await;
                let before = stored(&store, rollups[0].0).await;

                let report = maintain(&store).await.unwrap();
                let taken: Vec<_> = (0..dropped).map(|i| crate::Chunk::Day.label(day_number(13 - i))).collect();
                assert_eq!(report.partitions_taken_for_dropped, taken, "{case}");
                let t = reopen(&store).table("iot.r").await.unwrap();
                let end = if dropped == 0 { -FAR } else { days_ago(13 - dropped) };
                assert_eq!(t.contract().dropped_before, Some(end.div_euclid(1000) * 1000), "{case}");
                if dropped > 0 {
                    assert_eq!(stored(&store, rollups[0].0).await, before, "{case}");
                }
                check_answers(&store, &case).await;

                let t = reopen(&store).table("iot.r").await.unwrap();
                t.append(&[days(&[late[0]], 8, &[1])], no_maintenance()).await.unwrap();
                crate::flush().await;
                let raw = reopen(&store).table("iot.r").await.unwrap();
                let read = store.read().len();
                assert!(begin_record(&raw).await.unwrap().is_none(), "{case}");
                assert!(!store.read()[read..].iter().any(|path| path.contains("/data/")), "{case}");
                maintain(&store).await.unwrap();
                check_answers(&store, &case).await;
            }
        }
    }

    /// The number of the partition of the day `age` days ago.
    pub(super) fn day_number(age: i64) -> i32 {
        i32::try_from(days_ago(age) / DAY).unwrap()
    }

    /// Another program takes the rows of the day `age` days ago out of `iot.r`, and puts `rest` there.
    async fn rewrite_day(store: &Arc<FaultyStore>, age: i64, rest: RecordBatch) {
        let t = reopen(store).table("iot.r").await.unwrap();
        let files = t.files().await.unwrap();
        let of_day = |f: &&LiveEntry| file_partition(&f.data_file) == Some(day_number(age));
        let removed: Vec<_> = files.iter().filter(of_day).cloned().collect();
        assert!(!removed.is_empty());
        let change = Change::Delete { removed, lvi_cutoff: None, dropped_before: None };
        let (t, _) = commit(&t, change, HashMap::new(), Uploads::default()).await.unwrap();
        let t = append_without_index(&t, &[rest]).await;
        change_metadata(&t, |metadata| {
            let snapshots = metadata["snapshots"].as_array_mut().unwrap();
            snapshots.sort_by_key(|s| s["sequence-number"].as_i64());
            for snapshot in snapshots.iter_mut().rev().take(2) {
                snapshot["summary"].as_object_mut().unwrap().retain(|key, _| !key.starts_with("timelake."));
            }
        })
        .await;
        crate::flush().await;
    }

    /// The value of a partition needn't be a time, here after another program had changed the partitioning and set it
    /// back. A dropped partition is noticed all the same, though other files that don't tell their times are left.
    #[tokio::test]
    async fn a_dropped_partition_is_noticed_if_its_value_is_no_time() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        change_metadata(&t, |metadata| {
            let specs = metadata["partition-specs"].as_array_mut().unwrap();
            specs.push(serde_json::json!({"spec-id": 1, "fields": []}));
        })
        .await;
        let mut raw = reopen(&store).table("iot.r").await.unwrap();
        for device in [1, 2] {
            raw = append_unsorted(&raw, Some(device), batch(&[(T0, device, 1.0)])).await;
        }
        let files = raw.files().await.unwrap();
        assert!(files.iter().all(|f| raw.partition_of(f).is_none()));

        let newer = append_unsorted(&raw, Some(3), batch(&[(T0, 3, 1.0)])).await;
        assert!(has_partitions_of(&newer, &raw).await.unwrap());
        let removed = files.iter().filter(|f| file_partition(&f.data_file) == Some(1)).cloned().collect();
        let change = Change::Delete { removed, lvi_cutoff: None, dropped_before: None };
        let (newer, _) = commit(&newer, change, HashMap::new(), Uploads::default()).await.unwrap();
        assert!(!has_partitions_of(&newer, &raw).await.unwrap());
    }

    /// Rows that another program deleted from the oldest day look like a dropped day with late readings. As long as its
    /// snapshot tells, or if a row that is left came in time, the day isn't taken for one. Else, it is: the buckets
    /// stay, and queries on the raw table count its rows alone.
    #[tokio::test]
    async fn a_day_with_deleted_rows_is_only_taken_for_a_dropped_one_if_nothing_tells() {
        for (expired, live) in [(false, false), (true, false), (true, true)] {
            let case = format!("expired: {expired}, in time: {live}");
            let came = |rows: RecordBatch| if live { in_time(&rows) } else { rows };
            let (rows, today) = (came(days(&[14, 13, 12, 11, 0], 0, &[1, 2])), came(days(&[0], 1, &[1, 2])));
            let store = with_rows(&WIDTHS[..2], "12d", &rows, &today).await;
            assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
            without_record(&store).await;
            rewrite_day(&store, 12, came(days(&[12], 0, &[1]))).await;
            if expired {
                let t = reopen(&store).table("iot.r").await.unwrap();
                change_metadata(&t, |metadata| {
                    let current = metadata["current-snapshot-id"].clone();
                    metadata["snapshots"].as_array_mut().unwrap().retain(|s| s["snapshot-id"] == current);
                })
                .await;
            }
            let before = stored(&store, "r_day").await;
            let report = maintain(&store).await.unwrap();
            let taken = expired && !live;
            let label = crate::Chunk::Day.label(day_number(12));
            assert_eq!(report.partitions_taken_for_dropped, taken.then_some(label).as_slice(), "{case}");
            let t = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(t.contract().dropped_before, Some(days_ago(if taken { 11 } else { 12 })), "{case}");
            if taken {
                assert_eq!(stored(&store, "r_day").await, before);
                check_answers(&store, &case).await;
            }
        }
    }

    /// Days with rows that came in time were never dropped. So a table that has only such days never reads its rollups
    /// for the record, and a late reading for one of them goes into the rollups without a look.
    #[tokio::test]
    async fn a_table_whose_rows_came_in_time_does_not_read_its_rollups_for_the_record() {
        let (rows, today) = (in_time(&days(&[14, 13, 0], 0, &[1, 2])), in_time(&days(&[0], 1, &[1, 2])));
        let store = with_rows(&WIDTHS[..2], "3650d", &rows, &today).await;
        maintain(&store).await.unwrap();
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.append(&[days(&[14], 7, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        for (name, width) in [("iot.r_hour", DAY / 24), ("iot.r_day", DAY)] {
            let rollup = raw.lake().table(name).await.unwrap();
            assert!(!unsure(&raw, &rollup, width).await.unwrap(), "{name}");
        }
        let read = store.read().len();
        assert!(begin_record(&raw).await.unwrap().is_some());
        let read = store.read().split_off(read);
        assert!(!read.iter().any(|path| path.contains("/data/")), "{read:?}");
        crate::flush().await;
        maintain(&store).await.unwrap();
        check_answers(&store, "a late reading").await;
    }

    /// The first look for a record reads the counts of each rollup, and no row of the raw table. After that, nothing is
    /// read for it.
    #[tokio::test]
    async fn the_look_for_a_record_reads_each_rollup_once() {
        let store = before_retention(&WIDTHS[..2], "12d", &[14, 13, 12, 11, 0], &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
        for recorded in [true, false, true] {
            if !recorded {
                without_record(&store).await;
            }
            let raw = reopen(&store).table("iot.r").await.unwrap();
            let read = store.read().len();
            begin_record(&raw).await.unwrap();
            crate::flush().await;
            let read = store.read().split_off(read);
            let reads = |folder: &str| read.iter().any(|path| path.contains(folder));
            assert_eq!((reads("iot/r_hour/data"), reads("iot/r_day/data")), (!recorded, !recorded), "{read:?}");
            assert!(!reads("iot/r/data"), "{read:?}");
        }
    }

    /// Nothing was dropped or deleted of a table that got its readings later than they were measured, two files a day.
    /// If these can't have copies of the same readings, the look reads none of their rows. Else it reads those of the
    /// first day, and of the others in its week, for the rollup with buckets of one: each once.
    #[tokio::test]
    async fn the_look_for_a_record_reads_the_rows_of_one_bucket() {
        for (minutes, can_have_copies) in [([[0, 1], [2, 3]], false), ([[0, 2], [1, 3]], true)] {
            let ages = [14, 13, 12, 11];
            let [first, second] = minutes.map(|minutes| {
                let rows = minutes.map(|minute| days(&ages, minute, &[1, 2]));
                arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap()
            });
            let store = with_rows(&WIDTHS, "3650d", &first, &second).await;
            let o = MaintainOptions { compact: false, ..MaintainOptions::default() };
            maintain_with(&store, o).await.unwrap();
            without_record(&store).await;
            let raw = reopen(&store).table("iot.r").await.unwrap();
            let before = store.read().len();
            let recorded = begin_record(&raw).await.unwrap().unwrap();
            assert_eq!(recorded.refilled, Vec::<String>::new());
            crate::flush().await;
            let read = store.read().split_off(before);
            let mut read: Vec<_> = read.into_iter().filter(|path| path.contains("iot/r/data")).collect();
            read.sort_unstable();
            let week = |age: i64| (days_ago(age) / DAY).div_euclid(7);
            let of_the_first_week = ages.iter().filter(|&&age| week(age) == week(ages[0])).count();
            let files = if can_have_copies { 2 * of_the_first_week } else { 0 };
            assert_eq!(read.len(), files, "{read:#?}");
            read.dedup();
            assert_eq!(read.len(), files);
        }
    }

    /// A rollup can count a column that is often null, and nothing else. Then a few late readings are as many as it
    /// counts of a dropped day. So the look compares that count with the values there, each reading's once. A day that
    /// has all its values wasn't dropped.
    #[tokio::test]
    async fn counts_of_a_column_are_compared_with_its_values() {
        let without_value = |rows: &RecordBatch| {
            let null = arrow::array::new_null_array(&DataType::Float64, rows.num_rows());
            RecordBatch::try_new(rows.schema(), vec![rows.column(0).clone(), rows.column(1).clone(), null]).unwrap()
        };
        let none = |ages: &[i64], device: i32| without_value(&days(ages, 20, &[device]));
        let value = days(&[14, 13], 20, &[1]);
        for (dropped, twice, late) in [
            (true, false, vec![none(&[14, 13], 1), none(&[14, 13], 2)]),
            (true, false, vec![value.clone(), value, none(&[14, 13], 2)]),
            (false, false, vec![none(&[14], 1)]),
            (false, true, vec![none(&[14], 1)]),
        ] {
            let case = format!("dropped: {dropped}, twice: {twice}, {} late", late.len());
            let ages = [14, 13, 12, 11, 0];
            let (rows, others) = (days(&ages, 0, &[1, 2]), without_value(&days(&ages, 1, &[1, 2])));
            let store = with_rows(&[], "3650d", &rows, &others).await;
            let mut t = reopen(&store).table("iot.r").await.unwrap();
            if twice {
                t = t.append(&[rows], no_maintenance()).await.unwrap().0;
            }
            let sql = "SELECT time_bucket(INTERVAL '1 day', time) AS bucket, device, max(value) AS total,
                       count(value) AS n FROM iot.r GROUP BY 1, device";
            answer(&Session::new(t.lake().clone()), &format!("CREATE MATERIALIZED ROLLUP iot.r_day AS {sql}"))
                .await
                .unwrap();
            if dropped {
                t = t.refresh().await.unwrap().set_properties(&[("retention", Some("12d"))]).await.unwrap();
                assert_eq!(t.maintain(MaintainOptions::default()).await.unwrap().1.partitions_dropped, 2);
            }
            crate::flush().await;
            without_record(&store).await;
            t = reopen(&store).table("iot.r").await.unwrap();
            t = t.set_properties(&[("retention", None)]).await.unwrap();
            for rows in late {
                t = t.append(&[rows], no_maintenance()).await.unwrap().0;
            }
            crate::flush().await;
            let before = stored(&store, "r_day").await;
            let report = maintain(&store).await.unwrap();
            let taken: Vec<_> = [14, 13].map(|age| crate::Chunk::Day.label(day_number(age))).to_vec();
            assert_eq!(report.partitions_taken_for_dropped, if dropped { taken } else { vec![] }, "{case}");
            let end = if dropped { days_ago(12) } else { floor(-FAR, 1000) };
            let raw = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(raw.contract().dropped_before, Some(end), "{case}");
            assert_eq!(stored(&store, "r_day").await, before, "{case}");
            let (routed, unrouted) = (Session::new(raw.lake().clone()), Session::new(raw.lake().clone()));
            unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
            let sql = format!("{sql} ORDER BY 1, 2");
            assert_eq!(answer(&routed, &sql).await.unwrap(), answer(&unrouted, &sql).await.unwrap(), "{case}");
        }
    }

    /// By their files, days that late readings have begun again can look as old as all others: another program has
    /// written the whole table anew, in one commit or with the late readings first, or compaction has merged the other
    /// days with newer rows. The rollups count more rows there than the table has.
    #[tokio::test]
    async fn the_age_of_files_does_not_hide_which_days_were_dropped() {
        for order in ["later", "first", "together", "compacted"] {
            for late in [&[13][..], &[14, 13]] {
                let case = format!("{order}, {late:?}");
                let store = before_retention(&WIDTHS[..2], "12d", &[14, 13, 12, 11, 0], &[0]).await;
                assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
                without_record(&store).await;
                let want = [stored(&store, "r_hour").await, stored(&store, "r_day").await];
                let mut t = reopen(&store).table("iot.r").await.unwrap();
                t = t.set_properties(&[("retention", None)]).await.unwrap();
                let (again, kept) = (days(late, 7, &[1]), [days(&[12, 11, 0], 0, &[1, 2]), days(&[0], 1, &[1, 2])]);
                let batches = match order {
                    "later" => vec![vec![again]],
                    "first" | "compacted" => vec![vec![again], kept.to_vec()],
                    _ => vec![[&kept[..], &[again]].concat()],
                };
                if order == "first" || order == "together" {
                    t = without_rows(&t).await;
                }
                for rows in batches {
                    t = t.append(&rows, no_maintenance()).await.unwrap().0;
                }
                if order == "compacted" {
                    let o = MaintainOptions { retention: false, expire: false, ..MaintainOptions::default() };
                    let o = MaintainOptions { rollups: RollupRefresh::Never, ..o };
                    assert!(t.maintain(o).await.unwrap().1.files_rewritten > 0);
                }
                crate::flush().await;

                let report = maintain(&store).await.unwrap();
                let taken: Vec<_> = late.iter().map(|age| crate::Chunk::Day.label(day_number(*age))).collect();
                assert_eq!(report.partitions_taken_for_dropped, taken, "{case}");
                let t = reopen(&store).table("iot.r").await.unwrap();
                assert_eq!(t.contract().dropped_before, Some(days_ago(12)), "{case}");
                assert_eq!([stored(&store, "r_hour").await, stored(&store, "r_day").await], want, "{case}");
                check_answers(&store, &case).await;
            }
        }
    }

    /// A reading that was sent twice counts once in a rollup. So copies don't stand for readings that were dropped, and
    /// a day that has copies isn't short of rows. Either can only be told by reading the day.
    #[tokio::test]
    async fn copies_of_readings_count_once_in_the_look_for_dropped_days() {
        // Day 13 was dropped, and a late reading for it came four times: in four appends, or in one file of another
        // engine that names the table's sort order.
        for in_one_file in [false, true] {
            let case = format!("a late reading sent four times, in one file: {in_one_file}");
            let store = before_retention(&WIDTHS[..2], "12d", &[13, 12, 11, 0], &[0]).await;
            assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 1);
            without_record(&store).await;
            let want = stored(&store, "r_day").await;
            let mut t = reopen(&store).table("iot.r").await.unwrap();
            t = t.set_properties(&[("retention", None)]).await.unwrap();
            if in_one_file {
                append_by_sort_order(&t, Some(day_number(13)), days(&[13; 4], 7, &[1])).await;
            } else {
                for _ in 0..4 {
                    t = t.append(&[days(&[13], 7, &[1])], no_maintenance()).await.unwrap().0;
                }
            }
            crate::flush().await;
            let day = vec![crate::Chunk::Day.label(day_number(13))];
            assert_eq!(maintain(&store).await.unwrap().partitions_taken_for_dropped, day, "{case}");
            assert_eq!(stored(&store, "r_day").await, want, "{case}");
            check_answers(&store, &case).await;
        }

        // Nothing was dropped. One of the two readings of day 13 came again, with a new one.
        let store = before_retention(&WIDTHS[..2], "3650d", &[13, 12, 0], &[0]).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.append(&[days(&[13], 0, &[1]), days(&[13], 7, &[2])], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain_with(&store, MaintainOptions { compact: false, ..MaintainOptions::default() }).await.unwrap();
        without_record(&store).await;
        let raw = reopen(&store).table("iot.r").await.unwrap();
        assert!(raw.files().await.unwrap().len() > 3, "day 13 still has two files");
        assert_eq!(dropped_unrecorded(&raw).await.unwrap(), Dropped::Nothing);
    }

    /// `timelake upgrade` writes the first record before it changes data. If it stops after that, the next run finds
    /// the record done.
    #[tokio::test]
    async fn an_upgrade_records_what_was_dropped_first() {
        let store = before_retention(&WIDTHS[..2], "12d", &[14, 13, 12, 11, 0], &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
        let mut t = reopen(&store).table("iot.r").await.unwrap();
        t = t.set_properties(&[("retention", None)]).await.unwrap();
        t = t.append(&[days(&[13], 7, &[1])], no_maintenance()).await.unwrap().0;
        for minute in 10..40 {
            t = t.append(&[days(&[0], minute, &[1])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        without_record(&store).await;
        let (before, today) = (stored(&store, "r_day").await, crate::Chunk::Day.label(day_number(0)));

        let t = reopen(&store).table("iot.r").await.unwrap();
        let dry_run = UpgradeOptions { dry_run: true, ..UpgradeOptions::default() };
        let (_, plan) = t.upgrade(&dry_run).await.unwrap();
        let refilled = vec![crate::Chunk::Day.label(day_number(13))];
        let record = UpgradeStep::RecordDropped { before: Some(days_ago(12)), refilled };
        assert_eq!(plan.steps[0], record);
        assert!(matches!(plan.steps[1], UpgradeStep::Compact { .. }), "{:?}", plan.steps);
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().contract().dropped_before, None, "a dry run");

        store.fail(Op::Put, "iot/r/data");
        t.upgrade(&UpgradeOptions::default()).await.unwrap_err();
        store.heal();
        crate::flush().await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.contract().dropped_before, Some(days_ago(12)));
        let (_, report) = t.upgrade(&UpgradeOptions::default()).await.unwrap();
        assert!(!report.steps.iter().any(|s| matches!(s, UpgradeStep::RecordDropped { .. })), "{:?}", report.steps);
        crate::flush().await;
        maintain(&store).await.unwrap();
        // Today's buckets have grown, the others are as they were. The columns of the text are wider now.
        let is_old = |line: &&str| line.starts_with("| 2") && !line.contains(&today);
        let old = |rows: String| rows.lines().filter(is_old).map(|l| l.replace(' ', "")).collect::<Vec<_>>();
        assert_eq!(old(stored(&store, "r_day").await), old(before));
        check_answers(&store, "after an upgrade").await;
    }

    /// The rows of the raw table that the buckets of rollup `iot.<name>` count.
    async fn counted(store: &Arc<FaultyStore>, name: &str) -> i64 {
        let s = Session::new(reopen(store));
        let batches = s.sql(&format!("SELECT sum(n) FROM iot.{name}")).await.unwrap().collect().await.unwrap();
        batches[0].column(0).as_primitive::<Int64Type>().value(0)
    }

    /// After what an earlier release dropped, nothing arrived for weeks. That time isn't recorded as dropped: once the
    /// devices send what they kept, the rollups take it.
    #[tokio::test]
    async fn readings_from_an_outage_after_a_drop_are_computed() {
        // The day that a week begins with.
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 35;
        let reflected: Vec<i64> = (week - 6..=week).rev().chain([0]).collect();
        for rollups in [&WIDTHS[..1], &WIDTHS[2..], &WIDTHS[..]] {
            let store = before_retention(rollups, &format!("{}d", week - 7), &reflected, &[0]).await;
            assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 7);
            without_record(&store).await;
            maintain(&store).await.unwrap();
            let t = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(t.contract().dropped_before, Some(days_ago(week - 7)), "{rollups:?}");
            let kept: Vec<i64> = (1..=week - 7).rev().collect();
            t.append(&[days(&kept, 5, &[1, 2])], no_maintenance()).await.unwrap();
            crate::flush().await;
            assert_eq!(maintain(&store).await.unwrap().rollup_rows_skipped, 0, "{rollups:?}");
            for (name, _) in rollups {
                // Two devices, and today twice.
                assert_eq!(counted(&store, name).await, 2 * (7 + 2 + (week - 7)), "{name}");
            }
            check_answers(&store, "after an outage").await;
        }
    }

    /// The first days of a week are dropped, and nothing arrived on the others. The hours tell where the drop ended,
    /// and take what arrives for the other days. The week can't, and stays.
    #[tokio::test]
    async fn the_rollup_that_tells_most_says_where_a_drop_ended() {
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        let reflected: Vec<i64> = [week, week - 1, week - 2].into_iter().chain((0..=week - 7).rev()).collect();
        let rollups = [WIDTHS[0], WIDTHS[2]];
        let store = before_retention(&rollups, &format!("{}d", week - 3), &reflected, &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.set_properties(&[("retention", None)]).await.unwrap();
        crate::flush().await;
        maintain(&store).await.unwrap();
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.contract().dropped_before, Some(days_ago(week - 3)));
        let (hours, weeks) = (counted(&store, "r_hour").await, stored(&store, "r_week").await);
        t.append(&[days(&[week - 3, week - 6], 5, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(maintain(&store).await.unwrap().rollup_rows_skipped, 2);
        assert_eq!(counted(&store, "r_hour").await, hours + 2);
        assert_eq!(stored(&store, "r_week").await, weeks);
        check_answers(&store, "readings for the other days").await;
    }

    /// What one rollup shows of an earlier release's drop counts for the others too, in the same run, and when only one
    /// of them is refreshed. Here the hours show that days are gone, and the week doesn't.
    #[tokio::test]
    async fn what_one_rollup_shows_counts_for_all() {
        // The day that a week begins with. It and the next one are dropped.
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        let reflected: Vec<i64> = (0..=week).rev().collect();
        for alone in [false, true] {
            let rollups = [WIDTHS[0], WIDTHS[2]];
            let store = before_retention(&rollups, &format!("{}d", week - 2), &reflected, &[0]).await;
            assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 2);
            without_record(&store).await;
            let t = reopen(&store).table("iot.r").await.unwrap();
            let t = t.set_properties(&[("retention", None)]).await.unwrap();
            t.append(&[days(&[week], 7, &[1])], no_maintenance()).await.unwrap();
            crate::flush().await;
            let before = stored(&store, "r_week").await;
            if alone {
                let s = Session::new(reopen(&store));
                answer(&s, "REFRESH MATERIALIZED ROLLUP iot.r_week").await.unwrap();
                crate::flush().await;
            } else {
                maintain(&store).await.unwrap();
            }
            assert_eq!(stored(&store, "r_week").await, before, "alone: {alone}");
            let t = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(t.contract().dropped_before, Some(days_ago(week - 2)), "alone: {alone}");
            check_answers(&store, &format!("alone: {alone}")).await;
        }
    }

    /// Maintenance that drops partitions without a refresh first records what an earlier release dropped, too. If it
    /// can't find that out, the partitions stay until the next run. It does the rest, and says so.
    #[tokio::test]
    async fn a_drop_without_refreshes_hides_nothing() {
        let store = before_retention(&WIDTHS[..2], "20d", &[30, 29, 28, 2, 0], &[0]).await;
        assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let mut t = t.set_properties(&[("retention", Some("90d"))]).await.unwrap();
        // The last one is older than the new retention.
        for age in [0, 0, 100] {
            t = t.append(&[days(&[age], 3 + age, &[1])], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        let no_refresh = || MaintainOptions { rollups: RollupRefresh::Never, ..MaintainOptions::default() };
        store.fail(Op::Get, "iot/r_hour/data/");
        let (report, message) = not_refreshed(maintain_with(&store, no_refresh()).await);
        assert_eq!((report.partitions_dropped, report.partitions_compacted), (0, 1), "{message}");
        assert!(message.starts_with("iot.r keeps its partitions past the retention until the next run"), "{message}");
        // An append reports it as well, and is done.
        let t = reopen(&store).table("iot.r").await.unwrap();
        let (t, result) = t.append(&[days(&[0], 5, &[1])], AppendOptions::default()).await.unwrap();
        assert_eq!((result.rows, t.contract().dropped_before), (1, None));
        let (report, message) = not_refreshed(result.maintenance.unwrap());
        assert_eq!(report.partitions_dropped, 0, "{message}");
        assert!(message.contains("iot.r keeps its partitions past the retention until the next run"), "{message}");
        crate::flush().await;
        store.heal();
        assert_eq!(maintain_with(&store, no_refresh()).await.unwrap().partitions_dropped, 1);
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.contract().dropped_before, Some(days_ago(27)));
        // A late reading for a day that the earlier release dropped. Today's come before it, to compare the rest.
        assert_eq!(maintain(&store).await.unwrap().rollup_rows_skipped, 0);
        let before = stored(&store, "r_hour").await;
        t.append(&[days(&[29], 7, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        assert_eq!(maintain(&store).await.unwrap().rollup_rows_skipped, 2);
        assert_eq!(stored(&store, "r_hour").await, before);
        check_answers(&store, "a late reading").await;
    }

    /// No refresh reads a rollup's history again to look for what an earlier release dropped: once found, it is
    /// recorded.
    #[tokio::test]
    async fn refreshes_look_through_a_rollup_once_at_most() {
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        let days_of_weeks: Vec<i64> = (0..=week).rev().collect();
        for (rollups, end) in [(&WIDTHS[..1], week - 3), (&WIDTHS[2..], week - 7)] {
            let store = before_retention(rollups, &format!("{}d", week - 3), &days_of_weeks, &[0]).await;
            assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
            without_record(&store).await;
            let t = reopen(&store).table("iot.r").await.unwrap();
            t.set_properties(&[("retention", Some("3650d"))]).await.unwrap();
            for run in 1..=3 {
                let t = reopen(&store).table("iot.r").await.unwrap();
                t.append(&[days(&[0], 10 + run, &[1, 2])], no_maintenance()).await.unwrap();
                crate::flush().await;
                // Not the file that the refresh writes: its footer goes into the head.
                let rollup = reopen(&store).table(&format!("iot.{}", rollups[0].0)).await.unwrap();
                let history = rollup.files().await.unwrap();
                let before = store.read().len();
                assert_eq!(maintain(&store).await.unwrap().rollups_refreshed, 1);
                let mut read = store.read().split_off(before);
                read.retain(|path| history.iter().any(|f| f.data_file.file_path().ends_with(path)));
                assert_eq!(!read.is_empty(), run == 1, "run {run} of {rollups:?} read {read:?}");
            }
            let t = reopen(&store).table("iot.r").await.unwrap();
            assert_eq!(t.contract().dropped_before, Some(days_ago(end)));
        }
    }

    /// A day that another program deleted between others isn't what a retention drops: the days before it still take
    /// late readings.
    #[tokio::test]
    async fn a_day_deleted_by_another_program_is_not_taken_for_a_retention() {
        let store = before_retention(&WIDTHS[..2], "3650d", &[12, 0], &[11, 10, 0]).await;
        maintain(&store).await.unwrap();
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let day =
            |f: &LiveEntry| f.time_bounds(t.time_field_id().unwrap()).0.is_some_and(|t| floor(t, DAY) == days_ago(11));
        let removed: Vec<_> = t.files().await.unwrap().iter().filter(|f| day(f)).cloned().collect();
        assert_eq!(removed.len(), 1);
        let change = Change::Delete { removed, lvi_cutoff: None, dropped_before: None };
        let (t, _) = commit(&t, change, HashMap::new(), Uploads::default()).await.unwrap();
        crate::flush().await;
        maintain(&store).await.unwrap();
        assert_eq!(t.refresh().await.unwrap().contract().dropped_before, Some(floor(-FAR, 1000)));
        t.append(&[days(&[12], 7, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let want = complete(&store, "r_hour").await;
        assert_eq!(maintain(&store).await.unwrap().rollup_rows_skipped, 0);
        assert_eq!(stored(&store, "r_hour").await, want);
        check_answers(&store, "a deleted day").await;
    }

    /// Rows written from new to old, as in a backfill, leave the older files behind the newer ones, as late readings
    /// after a drop would. A day that never had any isn't taken for a dropped one: the rollups have no bucket there. If
    /// a week begins with it, the count of its bucket tells.
    #[tokio::test]
    async fn a_day_without_readings_in_a_backfill_is_not_taken_for_a_dropped_one() {
        // The day that a week begins with.
        let week = days_ago(0).div_euclid(DAY).rem_euclid(7) + 14;
        for (rollups, off) in [(&WIDTHS[..2], week), (&WIDTHS[..], week - 2), (&WIDTHS[..], week), (&WIDTHS[2..], week)]
        {
            let store = before_retention(rollups, "3650d", &[0], &[0]).await;
            for age in (1..=week + 7).filter(|age| *age != off) {
                let t = reopen(&store).table("iot.r").await.unwrap();
                t.append(&[days(&[age], 0, &[1])], no_maintenance()).await.unwrap();
                crate::flush().await;
            }
            maintain(&store).await.unwrap();
            without_record(&store).await;
            let mut want = vec![];
            for (name, _) in rollups {
                want.push(stored(&store, name).await);
            }
            maintain(&store).await.unwrap();
            let t = reopen(&store).table("iot.r").await.unwrap();
            let nothing = Some(floor(-FAR, 1000));
            assert_eq!(t.contract().dropped_before, nothing, "{rollups:?}, no readings {off} days ago");
            for ((name, _), want) in rollups.iter().zip(want) {
                assert_eq!(stored(&store, name).await, want, "{name}");
            }
            check_answers(&store, "a backfill").await;
        }
    }

    /// The rollups can have rows that arrived after an outdated version. That is no drop: a record goes by the newest.
    #[tokio::test]
    async fn an_outdated_version_takes_no_new_rows_for_dropped_ones() {
        let store = before_retention(&WIDTHS[..2], "3650d", &[3, 0], &[0]).await;
        maintain(&store).await.unwrap();
        without_record(&store).await;
        let old = reopen(&store).table("iot.r").await.unwrap();
        old.append(&[days(&[20], 0, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let lake = reopen(&store);
        for name in ["r_hour", "r_day"] {
            answer(&Session::new(lake.clone()), &format!("REFRESH MATERIALIZED ROLLUP iot.{name}")).await.unwrap();
        }
        crate::flush().await;
        let nothing = Some(floor(-FAR, 1000));
        let t = reopen(&store).table("iot.r").await.unwrap();
        assert_eq!(t.contract().dropped_before, nothing, "a refresh on request looks as well");
        // An earlier release refreshes without a record.
        without_record(&store).await;
        let recorded = begin_record(&old).await.unwrap().unwrap();
        assert_eq!(recorded.table.contract().dropped_before, nothing);
    }

    /// What an earlier release dropped after an outdated version is in the first record, without a refresh in between.
    /// Also what it drops while this one looks, or writes the record.
    #[tokio::test]
    async fn a_first_record_has_what_was_dropped_after_an_outdated_version() {
        let before = before_retention(&WIDTHS[..2], "20d", &[30, 29, 28, 2, 0], &[0]).await;
        without_record(&before).await;
        let (looks, writes) = ((Op::Get, "iot/r_hour/metadata/"), (Op::Put, "iot/r/metadata/v"));
        let mut records = vec![];
        for held in [None, Some(looks), Some(writes)] {
            let store = before.fork();
            let old = reopen(&store).table("iot.r").await.unwrap();
            let mut look = None;
            if let Some((op, path)) = held {
                let (mut gate, old) = (store.hold(op, path), old.clone());
                let run = tokio::spawn(async move { begin_record(&old).await });
                gate.arrived().await;
                look = Some((gate, run));
            }
            // The earlier release.
            assert_eq!(maintain(&store).await.unwrap().partitions_dropped, 3);
            without_record(&store).await;
            let recorded = match look {
                Some((gate, run)) => {
                    gate.release();
                    run.await.unwrap()
                }
                None => begin_record(&old).await,
            };
            records.push(recorded.unwrap().and_then(|t| t.table.contract().dropped_before));
        }
        assert_eq!(records, [Some(days_ago(27)); 3], "before the look, during it, and as it is recorded");
    }

    /// A record that can't be written doesn't stop maintenance, and the next run writes it. That one returns the
    /// version with the record.
    #[tokio::test]
    async fn maintenance_goes_on_without_a_record() {
        let store = before_retention(&WIDTHS[..1], "3650d", &[3, 0], &[0]).await;
        maintain(&store).await.unwrap();
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        store.fail(Op::Put, "iot/r/metadata/v");
        let (same, _) = t.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!((same.version(), same.contract().dropped_before), (t.version(), None));
        store.heal();
        let (next, _) = t.maintain(MaintainOptions::default()).await.unwrap();
        assert_eq!((next.version(), next.contract().dropped_before), (t.version() + 1, Some(floor(-FAR, 1000))));
        assert_eq!(t.refresh().await.unwrap().version(), next.version());
    }

    /// A partition that isn't one of time says nothing about what was dropped.
    #[tokio::test]
    async fn files_without_a_partition_begin_no_record() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        answer(&Session::new(lake), &create_rollup("r_day", "1 day")).await.unwrap();
        t.append(&[days(&[3, 0], 0, &[1])], no_maintenance()).await.unwrap();
        crate::flush().await;
        maintain(&store).await.unwrap();
        without_record(&store).await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        let t = t.set_properties(&[("retention", Some("3650d"))]).await.unwrap();
        // As another program leaves it.
        let t = update_properties(&t, |_| Ok((vec![], vec![property::CHUNK.into()]))).await.unwrap();
        assert_eq!(t.contract().chunk, None);
        crate::flush().await;
        let rollups_only = MaintainOptions { compact: false, expire: false, ..MaintainOptions::default() };
        reopen(&store).table("iot.r").await.unwrap().maintain(rollups_only).await.unwrap();
        crate::flush().await;
        assert_eq!(reopen(&store).table("iot.r").await.unwrap().contract().dropped_before, None);
    }

    /// A retention that another process shortens while a rollup is created, which it can't know of, is checked before
    /// the rollup is added to the table.
    #[tokio::test]
    async fn a_retention_shortened_during_the_creation_of_a_rollup_is_noticed() {
        let store = before_retention(&WIDTHS, "30d", &[12, 0], &[0]).await;
        // Once the raw table lists the rollup, its retention can't get as short.
        let mut begun = store.hold(Op::Put, "iot/r_month/metadata/v1");
        let created = tokio::spawn({
            let s = Session::new(reopen(&store));
            async move { answer(&s, &create_rollup("r_month", "30 days")).await }
        });
        begun.arrived().await;
        let t = reopen(&store).table("iot.r").await.unwrap();
        t.set_properties(&[("retention", Some("8d"))]).await.unwrap();
        begun.release();
        let refused = created.await.unwrap().unwrap_err().to_string();
        assert!(refused.contains("a retention of 8d is too short for buckets of 30d"), "{refused}");
        let lake = reopen(&store);
        assert!(matches!(lake.table("iot.r_month").await, Err(Error::NotFound(_))));
        assert_eq!(lake.table("iot.r").await.unwrap().contract().rollups.len(), 3);
    }

    /// Before the raw table lists the rollup, and afterwards.
    #[tokio::test]
    async fn a_rollback_during_the_creation_of_a_rollup_counts() {
        for (held, listed) in [("iot/r_day/metadata/v1", 0), ("iot/r_day/data/", 1)] {
            let store = before_retention(&[], "3650d", &[2], &[1]).await;
            let raw = async || reopen(&store).table("iot.r").await.unwrap();
            let mut computed = store.hold(Op::Put, held);
            let created = tokio::spawn({
                let s = Session::new(reopen(&store));
                async move { answer(&s, &create_rollup("r_day", "1 day")).await }
            });
            computed.arrived().await;
            let t = raw().await;
            let first = t.metadata().current_snapshot().unwrap().parent_snapshot_id().unwrap();
            let t = t.rollback(first).await.unwrap();
            t.append(&[days(&[0], 5, &[1])], no_maintenance()).await.unwrap();
            let t = raw().await;
            let t =
                t.set_properties(&[("snapshot-retention", Some("0s")), ("min-snapshots", Some("1"))]).await.unwrap();
            let t = t.maintain(MaintainOptions::default()).await.unwrap().0;
            assert_eq!((t.metadata().snapshots().len(), t.contract().rollups.len()), (1, listed));
            computed.release();
            created.await.unwrap().unwrap();
            assert_eq!(raw().await.contract().rollups.len(), 1);
            check_answers(&store, "after the creation").await;
            maintain(&store).await.unwrap();
            assert_eq!(stored(&store, "r_day").await, complete(&store, "r_day").await);
            check_answers(&store, "after a refresh").await;
        }
    }

    #[test]
    fn ranges_start_where_the_raw_table_is_complete() {
        assert_eq!(starting_at(vec![0..60, 120..240, 300..360], 180), [180..240, 300..360]);
        assert_eq!(starting_at(vec![0..60, 60..90], 90), Ranges::new());
        assert_eq!((ceil(60, 60), ceil(61, 60), ceil(-61, 60)), (60, 120, -60));
    }

    /// A state's layout is its field names: Iceberg's round trip (list item names, nullability,
    /// field ids) doesn't change it, a field more or less does.
    #[test]
    fn state_layouts() {
        use arrow::datatypes::Field;

        let list = |item: &str, names: &[&str], nullable: bool| {
            let fields: Vec<Field> = names
                .iter()
                .map(|n| {
                    Field::new(*n, DataType::Float64, nullable)
                        .with_metadata(HashMap::from([("id".into(), "1".into())]))
                })
                .collect();
            DataType::List(Arc::new(Field::new(item, DataType::Struct(fields.into()), true)))
        };
        let names = ["first_time", "area", "growth"];
        assert_eq!(layout(&list("item", &names, false)), layout(&list("element", &names, true)));
        assert_ne!(layout(&list("item", &names, false)), layout(&list("item", &names[..2], false)));
    }
}
