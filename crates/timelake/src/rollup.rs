//! Materialized rollups (spec 27): tables of aggregates per time bucket that Timelake keeps up
//! to date from a raw table, and that the Timelake reader answers matching queries from.
//!
//! A rollup is an ordinary Timelake table (time column `bucket`, series key the grouping columns,
//! dedup on) whose properties hold its definition. Each of its snapshots records the raw table's
//! snapshot it reflects. A refresh recomputes the buckets covered by raw data files committed since
//! then and appends them; dedup on read keeps the newest copy of each bucket.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::DataType;
use timelake_format::{Chunk, Contract, duration_micros};

use crate::TableName;
use crate::alter::update_properties;
use crate::append::AppendOptions;
use crate::commit::{Change, commit};
use crate::error::{Error, Result};
use crate::lake::Lake;
use crate::ranges::{FAR, Ranges, ceil, complement, floor, merge};
use crate::storage::Uploads;
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;
use crate::{format_duration, parse_duration, property, summary};

/// Rows a refresh appends per commit, at most about.
const ROWS_PER_COMMIT: usize = 1 << 20;
/// A refresh recomputes at least this much time per query (a window of whole buckets).
const MIN_WINDOW_MICROS: i64 = crate::query::time::DAY_MICROS;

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
    /// The definition of `rollup`, from its properties.
    pub(crate) fn of(rollup: &Table) -> Result<Self> {
        let props = rollup.metadata().properties();
        let get =
            |key: &str| props.get(key).ok_or_else(|| Error::invalid(format!("{} is not a rollup", rollup.name())));
        let source: TableName = get(property::ROLLUP_SOURCE)?.parse()?;
        let width = duration_micros(parse_duration(get(property::ROLLUP_BUCKET)?)?);
        let aggregates = timelake_format::rollup::parse_aggregates(get(property::ROLLUP_AGGREGATES)?)?;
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

/// What of its raw table a refreshed rollup reflects, as its snapshot summary records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reflects {
    /// Nothing: the raw table went back past what the rollup held (a rollback), so it is
    /// computed again from every raw file.
    Nothing,
    /// The raw table's snapshot with this id and sequence number.
    Snapshot { id: i64, sequence: i64 },
}

impl Reflects {
    /// How the summary records [`Reflects::Nothing`]: what every Timelake version reads as a
    /// snapshot older than any raw file.
    const NOTHING: (&str, &str) = ("none", "-1");

    /// What `rollup` reflects; `None` if it was never refreshed.
    pub(crate) fn of(rollup: &Table) -> Option<Self> {
        let sequence: i64 = rollup.summary_value(summary::ROLLUP_SOURCE_SEQUENCE)?.parse().ok()?;
        let id = rollup.summary_value(summary::ROLLUP_SOURCE_SNAPSHOT).and_then(|s| s.parse().ok());
        match id {
            Some(id) if sequence >= 0 => Some(Self::Snapshot { id, sequence }),
            _ => Some(Self::Nothing),
        }
    }

    /// The raw table's data files committed after this sequence number are new to the rollup;
    /// `None` when all are.
    pub(crate) fn sequence(self) -> Option<i64> {
        match self {
            Self::Nothing => None,
            Self::Snapshot { sequence, .. } => Some(sequence),
        }
    }

    /// The snapshot summary properties that record this.
    fn record(self) -> HashMap<String, String> {
        let (id, sequence) = match self {
            Self::Nothing => (Self::NOTHING.0.to_string(), Self::NOTHING.1.to_string()),
            Self::Snapshot { id, sequence } => (id.to_string(), sequence.to_string()),
        };
        HashMap::from([
            (summary::ROLLUP_SOURCE_SNAPSHOT.to_string(), id),
            (summary::ROLLUP_SOURCE_SEQUENCE.to_string(), sequence),
        ])
    }
}

/// Whether the raw table snapshot `rollup` reflects is in the history of `raw`'s current snapshot.
/// `false` after a rollback past it: the rollup may hold rows the raw table no longer has. When
/// expiry has removed the snapshots in between, it can't tell and says `true`.
pub(crate) fn in_history(raw: &Table, rollup: &Table) -> bool {
    let Some(Reflects::Snapshot { id, sequence }) = Reflects::of(rollup) else { return true };
    let metadata = raw.metadata();
    let mut snapshot = metadata.current_snapshot();
    while let Some(s) = snapshot {
        if s.snapshot_id() == id {
            return true;
        }
        if s.sequence_number() <= sequence {
            return false;
        }
        let Some(parent) = s.parent_snapshot_id() else { return false };
        snapshot = metadata.snapshot_by_id(parent);
    }
    true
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
    let chunk = table.contract().chunk?;
    let partitions: Option<HashSet<i32>> = files.iter().map(|f| file_partition(&f.data_file)).collect();
    let span = |p| Some(chunk.start_micros(p).ok()?..chunk.end_micros(p).ok()?);
    partitions?.into_iter().map(span).collect::<Option<_>>().map(merge)
}

/// `ranges` cut into windows of whole buckets, at least a day long where the range is.
fn windows(ranges: &[Range<i64>], width: i64) -> Ranges {
    let window = (MIN_WINDOW_MICROS.saturating_add(width - 1) / width).max(1).saturating_mul(width);
    let mut out = vec![];
    for r in ranges {
        let mut start = r.start;
        while start < r.end {
            let end = start.saturating_add(window).min(r.end);
            out.push(start..end);
            start = end;
        }
    }
    out
}

/// One query per range.
fn each(ranges: Ranges) -> Vec<Option<Range<i64>>> {
    ranges.into_iter().map(Some).collect()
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
        for name in contract.rollups.iter().filter_map(|n| n.parse::<TableName>().ok()) {
            let rollup = match table.lake().load(&name).await {
                Ok(rollup) => rollup,
                Err(Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            let Ok(def) = Definition::of(&rollup) else { continue };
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
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Refreshed {
    /// Rollups that took new rows.
    pub rollups: usize,
    /// Rows appended to them.
    pub rows: u64,
    /// Rows of the raw table that rollups will never have ([`Refresh::skipped`]).
    pub skipped: u64,
}

/// What refreshing one rollup did.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Refresh {
    /// Rows appended to it.
    pub rows: u64,
    /// Rows of the raw table left out: they came after the table may have dropped the rest of their bucket.
    pub skipped: u64,
}

/// The rows of `files` committed after sequence number `after`: all of them for `None`.
fn rows_after(files: &[LiveEntry], after: Option<i64>) -> u64 {
    let new = files.iter().filter(|f| after.is_none_or(|s| f.sequence_number > s));
    new.map(|f| f.data_file.record_count()).sum()
}

/// The rows of `dropped`, files that retention just dropped from `raw`, that its rollups don't have, counted for each.
/// A rollup that can't be read isn't counted.
pub(crate) async fn rows_rollups_lack(raw: &Table, dropped: &[LiveEntry]) -> u64 {
    let names = raw.contract().rollups.iter().filter_map(|n| n.parse::<TableName>().ok());
    let lacking = names.map(|name| async move {
        let rollup = raw.lake().table(&name).await.ok()?;
        Some(rows_after(dropped, Reflects::of(&rollup).and_then(Reflects::sequence)))
    });
    futures::future::join_all(lacking).await.into_iter().flatten().sum()
}

/// Refreshes the rollups of `raw` (`mode` picks which). A rollup that no longer exists is skipped. With
/// [`RollupRefresh::Due`], one that lacks rows of `expired`, the files retention is about to drop, is due as well,
/// unless it is only refreshed on request.
pub(crate) async fn refresh_all(raw: &Table, mode: RollupRefresh, expired: &[LiveEntry]) -> Result<Refreshed> {
    let mut done = Refreshed::default();
    if mode == RollupRefresh::Never {
        return Ok(done);
    }
    // Narrowest buckets first: a wider rollup is then computed from an up-to-date narrower one.
    let names = raw.contract().rollups.iter().filter_map(|n| n.parse::<TableName>().ok());
    let widths = names.map(|name| async move {
        let Ok(t) = raw.lake().table(&name).await else { return (i64::MAX, name, false) };
        let width = Definition::of(&t).map_or(i64::MAX, |d| d.width);
        let lacks = rows_after(expired, Reflects::of(&t).and_then(Reflects::sequence)) > 0;
        (width, name, lacks && t.contract().rollup_refresh_interval.is_some())
    });
    let mut rollups = futures::future::join_all(widths).await;
    rollups.sort();
    for (_, name, last_chance) in rollups {
        let mode = if last_chance { RollupRefresh::Always } else { mode };
        if mode == RollupRefresh::Due && !due(raw, &name) {
            continue;
        }
        match refresh(raw.lake(), &name, Some(raw), mode).await {
            Ok(Refresh { rows, skipped }) => {
                done.rollups += usize::from(rows > 0);
                done.rows += rows;
                done.skipped += skipped;
            }
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}

/// Whether a rollup may need a refresh, judged from the version this process last saw (no
/// requests); `true` when it saw none.
fn due(raw: &Table, name: &TableName) -> bool {
    let Some((_, rollup)) = raw.lake().caches().tables.get(name) else { return true };
    let current = raw.current_snapshot().map(|s| s.sequence_number());
    if Reflects::of(&rollup).and_then(Reflects::sequence).is_some_and(|r| current.is_some_and(|c| r >= c)) {
        return false;
    }
    is_due(&rollup)
}

/// Whether `rollup`'s last commit is older than its refresh interval.
fn is_due(rollup: &Table) -> bool {
    let Some(interval) = rollup.contract().rollup_refresh_interval else { return false };
    let last = rollup.current_snapshot().map_or(0, |s| s.timestamp_ms());
    let age = chrono::Utc::now().timestamp_millis().saturating_sub(last);
    u128::try_from(age).unwrap_or(0) >= interval.as_millis()
}

/// Brings rollup `name` up to date with its raw table (`raw`, when the caller has it loaded):
/// recomputes the buckets the raw table's data files committed since the last refresh cover, and
/// appends them.
pub(crate) fn refresh<'a>(
    lake: &'a Lake,
    name: &'a TableName,
    raw: Option<&'a Table>,
    mode: RollupRefresh,
) -> Pin<Box<dyn Future<Output = Result<Refresh>> + Send + 'a>> {
    // Boxed: a refresh appends to the rollup, whose inline maintenance refreshes rollups.
    Box::pin(refresh_now(lake, name, raw, mode))
}

async fn refresh_now(lake: &Lake, name: &TableName, raw: Option<&Table>, mode: RollupRefresh) -> Result<Refresh> {
    let mut rollup = lake.load(name).await?;
    let mut done = Refresh::default();
    if mode == RollupRefresh::Due && !is_due(&rollup) {
        return Ok(done);
    }
    let def = Definition::of(&rollup)?;
    let raw = match raw {
        Some(t) if *t.name() == def.source => t.clone(),
        _ => lake.load(&def.source).await?,
    };
    let Some(snapshot) = raw.current_snapshot() else { return Ok(done) };
    let (snapshot_id, sequence) = (snapshot.snapshot_id(), snapshot.sequence_number());
    // Raw files committed after this sequence number are new to the rollup (all for `None`).
    let mut after = Reflects::of(&rollup).and_then(Reflects::sequence);
    if !in_history(&raw, &rollup) {
        // The raw table went back (a rollback): start over, recording that nothing is reflected
        // yet, so routing reads the raw table until the rollup is computed again.
        let removed = rollup.files().await?.to_vec();
        let change = Change::Delete { removed, lvi_cutoff: Some(i64::MAX), dropped_before: None };
        rollup = commit(&rollup, change, Reflects::Nothing.record(), Uploads::default()).await?.0;
        after = None;
    } else if after.is_some_and(|r| r >= sequence) {
        return Ok(done);
    }
    let files = raw.files().await?;
    let changed = changed(&raw, &files, after, def.width);
    // A bucket the raw table has dropped rows of stays as an earlier refresh computed it: computed again, from a
    // reading that arrived late, it would lose the rest. The first refresh takes what there is.
    let from = match after {
        Some(after) => dropped_before(&raw, &files, after, changed.as_deref(), &rollup, def.width).await?,
        None => None,
    };
    let from = from.map(|t| ceil(t, def.width));
    if let Some(from) = from {
        done.skipped = rows_before(&raw, &files, after, from).await?;
    }
    let windows: Vec<Option<Range<i64>>> = match (changed, from) {
        (Some(ranges), Some(from)) => each(windows(&starting_at(ranges, from), def.width)),
        (Some(ranges), None) => each(windows(&ranges, def.width)),
        // No time bounds on a changed file: recompute everything, in one query.
        (None, from) => vec![from.map(|from| from..i64::MAX)],
    };
    let record = Reflects::Snapshot { id: snapshot_id, sequence }.record();
    if windows.is_empty() && done.skipped > 0 {
        // Nothing to compute, but recorded, so that the next refresh doesn't look at these rows again.
        let nothing = Change::Delete { removed: vec![], lvi_cutoff: None, dropped_before: None };
        commit(&rollup, nothing, record, Uploads::default()).await?;
        return Ok(done);
    }
    let session = crate::query::refresh_session(lake, raw.name(), name).await?;
    let mut pending: Vec<RecordBatch> = vec![];
    for (i, window) in windows.iter().enumerate() {
        let ranges = window.clone().map(|w| vec![w]);
        let frame = crate::query::rollup_frame(&session, &raw, &def, ranges.as_deref())?;
        if i == 0 {
            same_states(&rollup, frame.schema().as_arrow())?;
        }
        let batches = frame.collect().await?;
        pending.extend(batches.into_iter().filter(|b| b.num_rows() > 0));
        let last = i + 1 == windows.len();
        let pending_rows: usize = pending.iter().map(RecordBatch::num_rows).sum();
        if pending_rows == 0 || !(last || pending_rows >= ROWS_PER_COMMIT) {
            continue;
        }
        // Only the last commit records the raw snapshot: until then, the rollup's record still
        // names the older snapshot, so the buckets written so far count as changed.
        let properties = if last { record.clone() } else { HashMap::new() };
        let (next, result) =
            rollup.append(&std::mem::take(&mut pending), AppendOptions { properties, ..Default::default() }).await?;
        rollup = next;
        done.rows += u64::try_from(result.rows).unwrap_or(u64::MAX);
    }
    Ok(done)
}

/// Up to where retention has dropped partitions of `raw`, as recorded. If a changed bucket is older than the retention,
/// it also looks for what an earlier release dropped without a record ([`dropped_unrecorded`]), and records it before
/// the rollup leaves any bucket out, so that routing leaves the same ones out.
async fn dropped_before(
    raw: &Table,
    files: &[LiveEntry],
    after: i64,
    changed: Option<&[Range<i64>]>,
    rollup: &Table,
    width: i64,
) -> Result<Option<i64>> {
    let recorded = raw.contract().dropped_before;
    let Some(kept_from) = raw.contract().kept_from(chrono::Utc::now().timestamp_micros()) else { return Ok(recorded) };
    let oldest = changed.map_or(Some(i64::MIN), |ranges| ranges.first().map(|r| r.start));
    if oldest.is_none_or(|oldest| oldest >= kept_from) || recorded >= Some(kept_from) {
        return Ok(recorded);
    }
    let known: Vec<LiveEntry> = files.iter().filter(|f| f.sequence_number <= after).cloned().collect();
    let from = recorded.unwrap_or(-FAR);
    let Some(end) = dropped_unrecorded(raw, &known, rollup, width, from..kept_from).await? else {
        return Ok(recorded);
    };
    let millis = end.div_euclid(1000).to_string();
    update_properties(raw, |raw| {
        let new = raw.contract().dropped_before.is_none_or(|before| before < end);
        Ok((new.then(|| (property::DROPPED_BEFORE.into(), millis.clone())).into_iter().collect(), vec![]))
    })
    .await?;
    Ok(Some(end))
}

/// The end of the last time in `within` that `raw` has dropped, judged by what is stored: `rollup` has buckets that no
/// partition of `known`, the raw files it reflects, could have given it.
async fn dropped_unrecorded(
    raw: &Table,
    known: &[LiveEntry],
    rollup: &Table,
    width: i64,
    within: Range<i64>,
) -> Result<Option<i64>> {
    let Some(known) = partitions(raw, known) else { return Ok(None) };
    let gaps = complement(&known, within.start, within.end);
    let inside = gaps.iter().map(|gap| ceil(gap.start, width)..floor(gap.end, width)).filter(|r| !r.is_empty());
    let last = crate::query::last_time_in(rollup, inside.collect()).await?;
    Ok(last.and_then(|last| gaps.iter().find(|gap| gap.contains(&last)).map(|gap| gap.end)))
}

/// The rows of `files` committed after sequence number `after` that are older than `until`.
async fn rows_before(raw: &Table, files: &[LiveEntry], after: Option<i64>, until: i64) -> Result<u64> {
    let Some(id) = raw.time_field_id() else { return Ok(0) };
    let old = files.iter().filter(|f| f.time_bounds(id).0.is_none_or(|lo| lo < until)).cloned();
    let (whole, partly): (Vec<_>, Vec<_>) = old.partition(|f| f.time_bounds(id).1.is_some_and(|hi| hi < until));
    let mut rows = rows_after(&whole, after);
    if rows_after(&partly, after) > 0 {
        let partly = partly.into_iter().filter(|f| after.is_none_or(|s| f.sequence_number > s)).collect();
        rows += crate::query::rows_older_than(&raw.clone().with_files(std::sync::Arc::new(partly)), until).await?;
    }
    Ok(rows)
}

/// Checks that `rollup` stores its states (`m4`, the signal aggregates) as `computed` gives them: a
/// state's layout can change between versions, and a rollup with an older one can't take new rows.
fn same_states(rollup: &Table, computed: &arrow::datatypes::Schema) -> Result<()> {
    let stored = rollup.schema();
    for field in computed.fields().iter().filter(|f| matches!(f.data_type(), DataType::List(_))) {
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

/// Creates rollup `name` of `raw` with `def` (`opts` for the rollup table), computes it, and adds
/// it to the raw table's rollups. Returns the rows written.
pub(crate) async fn create(
    raw: &Table,
    name: &TableName,
    def: &Definition,
    schema: &arrow::datatypes::Schema,
    opts: crate::TableOptions,
) -> Result<u64> {
    let lake = raw.lake();
    let mut properties = opts.properties.clone();
    properties.retain(|key, _| key == property::ROLLUP_REFRESH_INTERVAL);
    let interval = Contract::from_properties(&properties)?.rollup_refresh_interval;
    check_retention(name, def.width, interval, raw.name(), raw.contract())?;
    lake.create_table_with(name, schema, opts, def.properties()?).await?;
    // Compute before registering, so appends to the raw table meanwhile don't start a second full
    // refresh; what they add counts as changed until the next refresh.
    let rows = refresh(lake, name, Some(raw), RollupRefresh::Always).await?.rows;
    let raw = lake.load(raw.name()).await?;
    let registered = update_properties(&raw, |raw| {
        // Another process can have shortened the retention meanwhile, while the table had no such rollup.
        check_retention(name, def.width, interval, raw.name(), raw.contract())?;
        let mut names = raw.contract().rollups.clone();
        if !names.contains(&name.to_string()) {
            names.push(name.to_string());
        }
        Ok((vec![(property::ROLLUPS.into(), names.join(","))], vec![]))
    })
    .await;
    if let Err(Error::Invalid(_)) = registered {
        lake.drop_table(name).await?;
    }
    registered?;
    Ok(rows)
}

/// Drops rollup `name`: takes it out of its raw table's rollups, then deletes it.
pub(crate) async fn drop(lake: &Lake, name: &TableName) -> Result<()> {
    let rollup = lake.load(name).await?;
    let def = Definition::of(&rollup)?;
    match lake.load(&def.source).await {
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
    lake.drop_table(name).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::testing::{Cut, FaultyStore, answer, batch, faulty_lake, no_maintenance, opts, reopen, schema};
    use crate::{MaintainOptions, Session, TableOptions};

    #[test]
    fn ranges_merge_and_split_into_windows() {
        assert_eq!(merge(vec![5..7, 0..2, 2..3, 6..9]), vec![0..3, 5..9]);
        let day = MIN_WINDOW_MICROS;
        let hour = day / 24;
        assert_eq!(
            windows(std::slice::from_ref(&(0..2 * day + hour)), hour),
            vec![0..day, day..2 * day, 2 * day..2 * day + hour]
        );
        // A bucket wider than a day is one window.
        assert_eq!(windows(std::slice::from_ref(&(0..4 * day)), 2 * day), vec![0..2 * day, 2 * day..4 * day]);
        assert_eq!(floor(-1, 60), -60);
    }

    /// Table `iot.r` with rollups by the hour and the day, which lack rows that its retention is about to drop.
    async fn before_retention() -> Arc<FaultyStore> {
        let day = MIN_WINDOW_MICROS;
        let today = floor(chrono::Utc::now().timestamp_micros(), day);
        let rows = |ages: &[i64], minute: i64| {
            let at = |age: &i64| today - age * day + minute * 60_000_000;
            batch(&ages.iter().flat_map(|age| [(at(age), 1, 1.0), (at(age), 2, 2.0)]).collect::<Vec<_>>())
        };
        let (lake, store) = faulty_lake();
        let o = TableOptions { chunk: Some("1d".parse().unwrap()), ..opts() };
        let t = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let s = Session::new(lake);
        for (name, width) in [("r_hour", "1 hour"), ("r_day", "1 day")] {
            let sql = format!(
                "CREATE MATERIALIZED ROLLUP iot.{name} AS SELECT time_bucket(INTERVAL '{width}', time) AS bucket, device,
                 sum(value) AS total, count(*) AS n FROM iot.r GROUP BY 1, device"
            );
            answer(&s, &sql).await.unwrap();
        }
        let t = t.append(&[rows(&[6, 5, 0], 0)], no_maintenance()).await.unwrap().0;
        t.maintain(MaintainOptions::default()).await.unwrap();
        // The rollups don't have these: a row for a bucket they have, and for one they don't.
        let t = t.refresh().await.unwrap().append(&[rows(&[6, 4, 0], 1)], no_maintenance()).await.unwrap().0;
        t.set_properties(&[("retention", Some("3d"))]).await.unwrap();
        crate::flush().await;
        store
    }

    /// Queries on `iot.r` give what its rows give.
    async fn check_answers(store: &Arc<FaultyStore>, case: &str) {
        let (routed, unrouted) = (Session::new(reopen(store)), Session::new(reopen(store)));
        unrouted.sql("SET timelake.rollup_routing = false").await.unwrap();
        for width in ["1 hour", "1 day", "2 days"] {
            let sql = format!(
                "SELECT time_bucket(INTERVAL '{width}', time) AS b, device, sum(value), count(*) FROM iot.r
                 GROUP BY b, device ORDER BY b, device"
            );
            assert_eq!(answer(&routed, &sql).await.unwrap(), answer(&unrouted, &sql).await.unwrap(), "{width}, {case}");
        }
    }

    /// Maintenance that stops at any of its requests, whether that one takes effect or not, costs a rollup no row that
    /// retention drops: the next run completes it. Queries on the raw table give what its rows give at all times.
    #[tokio::test]
    async fn a_run_that_stops_on_the_way_costs_rollups_no_rows() {
        let healthy = before_retention().await;
        let stored = async |store: &Arc<FaultyStore>, name: &str| {
            let sql = format!("SELECT bucket, device, total, n FROM iot.{name} ORDER BY 1, 2");
            answer(&Session::new(reopen(store)), &sql).await.unwrap()
        };
        let maintain = async |store: &Arc<FaultyStore>| {
            let t = reopen(store).table("iot.r").await?;
            let done = t.maintain(MaintainOptions::default()).await;
            crate::flush().await;
            done.map(|(_, report)| report)
        };

        let whole = healthy.fork();
        whole.cut(None);
        let report = maintain(&whole).await.unwrap();
        assert_eq!((report.partitions_dropped, report.rollups_refreshed, report.rollup_rows_skipped), (3, 2, 0));
        let requests = whole.requests();
        let want = [stored(&whole, "r_hour").await, stored(&whole, "r_day").await];
        assert_eq!(want.each_ref().map(|t| t.lines().count() - 4), [8, 8], "{want:?}");
        for (request, takes_effect) in (1..=requests).flat_map(|n| [(n, false), (n, true)]) {
            let case = format!("request {request} of {requests}, which takes effect: {takes_effect}");
            let store = healthy.fork();
            store.cut(Some(Cut { request, takes_effect, stays_down: true }));
            let _ = maintain(&store).await;
            store.cut(None);
            check_answers(&store, &format!("stopped at {case}")).await;
            maintain(&store).await.unwrap();
            check_answers(&store, &format!("completed after a stop at {case}")).await;
            assert_eq!([stored(&store, "r_hour").await, stored(&store, "r_day").await], want, "{case}");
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
