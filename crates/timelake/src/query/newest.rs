//! Newest-first scans (spec 25): `ORDER BY time DESC LIMIT k`, or the newest `k` buckets of a
//! `GROUP BY time_bucket(…)`, reads time partitions newest first and stops once older ones can't
//! hold any of the `k` newest rows or buckets. This is threshold-style top-k (Fagin, Lotem and
//! Naor, PODS 2001), a partition's newest time its bound. While partitions don't fill the `k`, it
//! reads more and more of them at once.

use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{SchemaRef, TimestampMicrosecondType};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::provider_as_source;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, Sort};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::utils::conjunction_opt;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::common::spawn_buffered;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;

use super::provider::{Kind, TimelakeProvider, scan_under};
use super::rollup::{bucket_width, unalias};
use super::settings::NEWEST_FIRST;

/// The optimizer rule: a sort by the time column, descending, with a limit, over a scan of a
/// time-partitioned Timelake table (through filters and plain projections) makes the scan
/// newest-first; so does a sort by a `time_bucket` of the time column grouped by. The sort can go
/// on with other columns: the scan reads every row of the k-th newest time, or bucket.
#[derive(Debug)]
pub(super) struct NewestFirst;

impl OptimizerRule for NewestFirst {
    fn name(&self) -> &'static str {
        "timelake_newest_first"
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        let options = config.options();
        plan.transform_down(|node| {
            let LogicalPlan::Sort(sort) = &node else { return Ok(Transformed::no(node)) };
            match newest_first(sort, &options)? {
                Some(input) => Ok(Transformed::yes(LogicalPlan::Sort(Sort { input: Arc::new(input), ..sort.clone() }))),
                None => Ok(Transformed::no(node)),
            }
        })
    }
}

/// The sort's input with its scan made newest-first, if the sort qualifies.
/// The setting `newest-first` (the session's, else the table's) can turn it off.
fn newest_first(sort: &Sort, options: &ConfigOptions) -> DfResult<Option<LogicalPlan>> {
    let (Some(k), [by, ..]) = (sort.fetch, sort.expr.as_slice()) else { return Ok(None) };
    let Expr::Column(column) = &by.expr else { return Ok(None) };
    if by.asc {
        return Ok(None);
    }
    // Down to the scan through what keeps every row's time (filters, column projections,
    // aliases), following the sort column, and through one aggregate grouping by a bucket of it.
    let mut name = column.name.clone();
    let mut bucket: Option<&Expr> = None;
    let mut filtered = false;
    let scan = scan_under(&sort.input, |node| match node {
        LogicalPlan::Filter(f) => {
            filtered |= bucket.is_none();
            Some(&f.input)
        }
        LogicalPlan::Projection(p) if bucket.is_none() => {
            let (e, _) = p.expr.iter().zip(p.schema.fields().iter()).find(|(_, f)| *f.name() == name)?;
            let Expr::Column(c) = unalias(e) else { return None };
            name.clone_from(&c.name);
            Some(&p.input)
        }
        // A filter above the aggregate (`HAVING`) drops buckets: more than k could be needed.
        LogicalPlan::Aggregate(a) if bucket.is_none() && !filtered => {
            let (e, _) = a.group_expr.iter().zip(a.schema.fields().iter()).find(|(_, f)| *f.name() == name)?;
            bucket = Some(e);
            Some(&a.input)
        }
        _ => None,
    });
    let Some(scan) = scan else { return Ok(None) };
    let Some(p) = TimelakeProvider::of_scan(scan) else { return Ok(None) };
    let contract = p.table().contract();
    let partitioned = contract.chunk.is_some();
    if !NEWEST_FIRST.of(options, contract) {
        return Ok(None);
    }
    let Some(time) = contract.time_column.as_deref() else { return Ok(None) };
    let width = match bucket {
        Some(e) => match bucket_width(e, time) {
            Some(w) => Some(w),
            None => return Ok(None),
        },
        None if name == time => None,
        None => return Ok(None),
    };
    if p.kind() != Kind::Data || p.is_routed() || !partitioned {
        return Ok(None);
    }
    let newest = Newest { k, width, nulls_first: by.nulls_first };
    let newest = provider_as_source(Arc::new(TimelakeProvider::newest(p.table().clone(), newest)));
    let rewritten = sort.input.as_ref().clone().transform_up(|node| match node {
        LogicalPlan::TableScan(mut s) if s.table_name == scan.table_name => {
            s.source = Arc::clone(&newest);
            Ok(Transformed::yes(LogicalPlan::TableScan(s)))
        }
        other => Ok(Transformed::no(other)),
    })?;
    Ok(Some(rewritten.data))
}

/// What a newest-first scan stops after: the `k` newest rows, or the rows of the `k` newest
/// buckets of `width` µs (aligned to the Unix epoch).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Newest {
    pub k: usize,
    pub width: Option<i64>,
    /// Whether rows without a time come before all others.
    pub nulls_first: bool,
}

/// The partitions' scans, newest first, read one after another until the rest can't matter.
#[derive(Debug)]
pub(super) struct NewestFirstExec {
    /// Newest first.
    waves: Vec<Wave>,
    newest: Newest,
    /// The time column in the scans' output, if it was read (else every partition is read).
    time: Option<usize>,
    /// What all output partitions have read, shared: each moves on to older time partitions only
    /// while what they've read together leaves those a chance (a plan runs once).
    progress: Arc<Mutex<Progress>>,
    properties: Arc<PlanProperties>,
}

/// A time partition.
#[derive(Clone, Debug)]
struct Wave {
    scan: Arc<dyn ExecutionPlan>,
    /// The newest time (µs) it can hold.
    newest: i64,
    /// How many partitions of files the scan reads. It can have more partitions than that: DataFusion spreads the batches
    /// of a small scan over as many streams as a query has, for the filter or the aggregate after it.
    reads: usize,
}

impl Wave {
    fn new((scan, newest): (Arc<dyn ExecutionPlan>, i64)) -> Self {
        fn reads(plan: &Arc<dyn ExecutionPlan>) -> usize {
            match plan.children()[..] {
                [] => plan.output_partitioning().partition_count(),
                ref children => children.iter().map(|child| reads(child)).sum(),
            }
        }
        let reads = reads(&scan);
        Self { scan, newest, reads }
    }

    fn partitions(&self) -> usize {
        self.scan.output_partitioning().partition_count()
    }

    fn is_spread(&self) -> bool {
        self.partitions() > self.reads
    }

    /// How many streams a scan of rows makes of it: one for each partition of files, or a single one if the batches of these
    /// are spread, since they come together again right away.
    fn streams(&self) -> usize {
        if self.is_spread() { 1 } else { self.partitions() }
    }
}

impl NewestFirstExec {
    pub(super) fn try_new(waves: Vec<(Arc<dyn ExecutionPlan>, i64)>, newest: Newest, time: &str) -> DfResult<Self> {
        let first = waves
            .first()
            .ok_or_else(|| DataFusionError::Internal("a newest-first scan needs at least one partition".to_string()))?;
        let time = first.0.schema().index_of(time).ok();
        Ok(Self::with_waves(waves.into_iter().map(Wave::new).collect(), newest, time))
    }

    fn with_waves(waves: Vec<Wave>, newest: Newest, time: Option<usize>) -> Self {
        // For buckets, output partition i reads partition i of each time partition's scan in turn,
        // so the aggregate above runs in parallel; rows go to one top-k (several measured 8% slower).
        let outputs = match newest.width {
            Some(_) => waves.iter().map(Wave::partitions).max().unwrap_or(1),
            None => 1,
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(waves[0].scan.schema()),
            Partitioning::UnknownPartitioning(outputs.max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        let left = waves.iter().map(if newest.width.is_some() { Wave::partitions } else { Wave::streams }).collect();
        let progress = Arc::new(Mutex::new(Progress { seen: Seen::new(newest), left, found: 0, barren: false }));
        Self { waves, newest, time, progress, properties: Arc::new(properties) }
    }

    fn schema(&self) -> SchemaRef {
        self.waves[0].scan.schema()
    }
}

impl DisplayAs for NewestFirstExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (n, k) = (self.waves.len(), self.newest.k);
        match self.newest.width {
            None => write!(f, "NewestFirstExec: {n} partitions, newest first, stop at {k} rows"),
            Some(w) => write!(f, "NewestFirstExec: {n} partitions, newest first, stop at {k} buckets of {w} µs"),
        }
    }
}

impl ExecutionPlan for NewestFirstExec {
    fn name(&self) -> &'static str {
        "NewestFirstExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.waves.iter().map(|w| &w.scan).collect()
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let waves = children.into_iter().zip(self.waves.iter().map(|w| w.newest)).map(Wave::new).collect();
        Ok(Arc::new(Self::with_waves(waves, self.newest, self.time)))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    // Filters above (the query's, and the sort's runtime filter) go into every partition's scan.
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DfResult<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    // A scan that doesn't filter its rows (filter pushdown off) gets the filters it didn't take
    // right above it, below this node: the rows counted toward k must be the ones the query keeps.
    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let filters = &child_pushdown_result.parent_filters;
        let mut waves = self.waves.clone();
        let mut changed = false;
        for (i, wave) in waves.iter_mut().enumerate() {
            let missed = filters.iter().filter(|f| matches!(f.child_results.get(i), Some(PushedDown::No)));
            if let Some(predicate) = conjunction_opt(missed.map(|f| Arc::clone(&f.filter))) {
                wave.scan = Arc::new(FilterExec::try_new(predicate, Arc::clone(&wave.scan))?);
                changed = true;
            }
        }
        let propagation = FilterPushdownPropagation::with_parent_pushdown_result(vec![PushedDown::Yes; filters.len()]);
        Ok(if changed {
            propagation.with_updated_node(Arc::new(Self::with_waves(waves, self.newest, self.time)))
        } else {
            propagation
        })
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let state = NewestFirstRead {
            waves: self.waves.clone(),
            output: self.newest.width.map(|_| partition),
            next: (0, 0),
            running: vec![],
            at_once: context.session_config().target_partitions(),
            progress: Arc::clone(&self.progress),
            time: self.time,
            context,
        };
        let stream = futures::stream::try_unfold(state, NewestFirstRead::next_batch);
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), stream)))
    }
}

/// What the output partitions have read together.
#[derive(Debug)]
struct Progress {
    seen: Seen,
    /// For each wave, how many streams of its scan haven't been read to the end.
    left: Vec<usize>,
    /// How many of the `k` there were when the last wave ended, and whether that one had none of them.
    found: usize,
    barren: bool,
}

impl Progress {
    /// A stream of a wave's scan was read to the end.
    fn ended(&mut self, wave: usize) {
        self.left[wave] = self.left[wave].saturating_sub(1);
        if self.left[wave] == 0 {
            let (found, _) = self.seen.found();
            (self.barren, self.found) = (found == self.found, found);
        }
    }

    /// How many waves to read at once: one more than have been read to the end, so 1, 2, 4, 8, and so on while they don't
    /// fill the `k`. But no more than are needed if the next ones hold as much as those, unless the last one had nothing.
    fn waves_at_once(&self) -> usize {
        let read = self.left.iter().filter(|&&left| left == 0).count();
        let (found, k) = self.seen.found();
        if found == 0 || self.barren {
            return read + 1;
        }
        let needed = k.saturating_sub(found).saturating_mul(read.max(1)).div_ceil(found);
        needed.clamp(1, read + 1)
    }
}

/// The state of a newest-first read.
struct NewestFirstRead {
    waves: Vec<Wave>,
    /// For buckets, the output partition: it reads this partition of each wave's scan. Rows have one output partition,
    /// which reads all of them (`None`).
    output: Option<usize>,
    /// The wave that has the next stream to read, and how many of that wave this has begun.
    next: (usize, usize),
    /// What is being read, newest wave first.
    running: Vec<Running>,
    /// How many partitions of files are read at once: as many as a scan of the whole table has.
    at_once: usize,
    progress: Arc<Mutex<Progress>>,
    time: Option<usize>,
    context: Arc<TaskContext>,
}

/// A stream of a wave's scan.
struct Running {
    wave: usize,
    /// How many partitions of files it stands for. For buckets, every output partition reads a part of the same ones.
    reads: usize,
    stream: SendableRecordBatchStream,
}

/// The newest of what a read has seen, up to `k`.
#[derive(Debug)]
enum Seen {
    /// Row times (a min-heap: its top is the k-th newest).
    Rows { newest: BinaryHeap<Reverse<i64>>, k: usize },
    /// Distinct starts of buckets of `width` µs.
    Buckets { newest: BTreeSet<i64>, k: usize, width: i64 },
}

impl Seen {
    fn new(newest: Newest) -> Self {
        match newest.width {
            None => Self::Rows { newest: BinaryHeap::new(), k: newest.k },
            Some(width) => Self::Buckets { newest: BTreeSet::new(), k: newest.k, width },
        }
    }

    /// One that has seen nothing, and keeps the same.
    fn cleared(&self) -> Self {
        match self {
            Self::Rows { k, .. } => Self::Rows { newest: BinaryHeap::new(), k: *k },
            Self::Buckets { k, width, .. } => Self::Buckets { newest: BTreeSet::new(), k: *k, width: *width },
        }
    }

    /// How many of the `k` it has, and `k`.
    fn found(&self) -> (usize, usize) {
        match self {
            Self::Rows { newest, k } => (newest.len(), *k),
            Self::Buckets { newest, k, .. } => (newest.len(), *k),
        }
    }

    /// `self` with what `other` has seen too.
    fn absorb(&mut self, other: Seen) {
        match other {
            Self::Rows { newest, .. } => newest.into_iter().for_each(|t| self.add(t.0)),
            Self::Buckets { newest, .. } => newest.into_iter().for_each(|t| self.add(t)),
        }
    }

    /// The k-th newest, once there are `k`.
    fn kth(&self) -> Option<i64> {
        match self {
            Self::Rows { newest, k } => (newest.len() >= *k).then(|| newest.peek().map(|t| t.0)).flatten(),
            Self::Buckets { newest, k, .. } => (newest.len() >= *k).then(|| newest.first().copied()).flatten(),
        }
    }

    fn add(&mut self, t: i64) {
        match self {
            Self::Rows { newest, k } => {
                if newest.len() < *k {
                    newest.push(Reverse(t));
                } else if newest.peek().is_some_and(|m| t > m.0) {
                    newest.pop();
                    newest.push(Reverse(t));
                }
            }
            Self::Buckets { newest, k, width } => {
                let start = t - t.rem_euclid(*width);
                // Most rows are in a bucket already kept, or older than all kept.
                if newest.len() >= *k && newest.first().is_some_and(|&kth| start <= kth) || newest.contains(&start) {
                    return;
                }
                newest.insert(start);
                if newest.len() > *k {
                    newest.pop_first();
                }
            }
        }
    }
}

impl NewestFirstRead {
    async fn next_batch(mut self) -> DfResult<Option<(RecordBatch, Self)>> {
        loop {
            self.move_on()?;
            if self.running.is_empty() {
                return Ok(None);
            }
            let (i, batch) = std::future::poll_fn(|cx| poll_first(&mut self.running, cx)).await;
            if let Some(batch) = batch {
                let batch = batch?;
                self.observe(&batch);
                return Ok(Some((batch, self)));
            }
            let wave = self.running.remove(i).wave;
            self.progress().ended(wave);
        }
    }

    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stops reading the partitions that can't matter any more, and starts with the next ones.
    fn move_on(&mut self) -> DfResult<()> {
        // No wave is newer than the one before. If the k-th newest row is newer than anything in a wave, neither that one
        // nor those after it can hold one of the k newest rows, or one with the same time as the k-th, which further
        // sort columns could put before it. For buckets, `kth` is the start of the k-th newest. What's seen only grows,
        // so it is right to stop for good.
        let kth = self.progress().seen.kth();
        if let (Some(kth), Some(_)) = (kth, self.time) {
            let left = self.waves.partition_point(|w| w.newest >= kth);
            self.waves.truncate(left);
            self.running.retain(|r| r.wave < left);
        }
        while let Some(next) = self.waves.get(self.next.0) {
            let (wave, begun) = self.next;
            let streams = match self.output {
                None => 0..next.streams(),
                Some(i) => i..next.partitions().min(i + 1),
            };
            let Some(stream) = streams.clone().nth(begun) else {
                self.next = (wave + 1, 0);
                continue;
            };
            let alone = self.running.is_empty();
            let reads = if self.output.is_some() || next.is_spread() { next.reads } else { 1 };
            let reading: usize = self.running.iter().map(|r| r.reads).sum();
            if !alone && (reading + reads > self.at_once || self.newer_than(wave) >= self.progress().waves_at_once()) {
                break;
            }
            let context = Arc::clone(&self.context);
            let stream = match self.output {
                None if next.is_spread() => CoalescePartitionsExec::new(Arc::clone(&next.scan)).execute(0, context)?,
                _ => next.scan.execute(stream, context)?,
            };
            // What is read beside something else needs a task of its own. A spread scan has one already.
            let own_task = next.is_spread() || alone && streams.len() == 1;
            let stream = if own_task { stream } else { spawn_buffered(stream, 1) };
            self.running.push(Running { wave, reads, stream });
            self.next.1 += 1;
        }
        Ok(())
    }

    /// How many waves before `wave` are being read.
    fn newer_than(&self, wave: usize) -> usize {
        self.running.chunk_by(|a, b| a.wave == b.wave).filter(|streams| streams[0].wave != wave).count()
    }

    fn observe(&mut self, batch: &RecordBatch) {
        let Some(times) = self.time.map(|i| batch.column(i)) else { return };
        let Some(times) = times.as_primitive_opt::<TimestampMicrosecondType>() else { return };
        // The batch's own newest first, then one lock to add them; rows no newer than the k-th seen
        // so far (most, once there are k) are passed over.
        let (mut own, kth) = {
            let progress = self.progress();
            (progress.seen.cleared(), progress.seen.kth().unwrap_or(i64::MIN))
        };
        for t in times.iter().flatten().filter(|&t| t > kth) {
            own.add(t);
        }
        self.progress().seen.absorb(own);
    }
}

/// The next batch that is ready, of the newest wave that has one, or `None` for a stream that has ended.
fn poll_first(running: &mut [Running], cx: &mut Context<'_>) -> Poll<(usize, Option<DfResult<RecordBatch>>)> {
    for (i, r) in running.iter_mut().enumerate() {
        if let Poll::Ready(batch) = r.stream.poll_next_unpin(cx) {
            return Poll::Ready((i, batch));
        }
    }
    Poll::Pending
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow::array::{ArrayRef, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
    use arrow::datatypes::{Field, Schema};

    use crate::testing::{
        FaultyStore, T0, answer, append_mistagged, append_unsorted, assert_rows_once, batch, change_fields,
        faulty_lake, in_partitions, no_maintenance, opts, readings, reopen, schema,
    };
    use crate::{Session, Table, property};

    use super::{Newest, NewestFirstExec};

    const MINUTE: i64 = 60_000_000;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;

    /// For rows and for buckets, of which it has fewer than it may return.
    #[tokio::test]
    async fn rows_come_once_from_an_input_with_other_partitions() {
        let rows = readings(200);
        for width in [None, Some(10)] {
            let newest = Newest { k: 1000, width, nulls_first: false };
            let operator = NewestFirstExec::try_new(vec![(in_partitions(&rows, 3), T0 + DAY)], newest, "time").unwrap();
            assert_rows_once(Arc::new(operator), &rows).await;
        }
    }

    /// A table with a file per day, which has the rows of `rows(day)`. The head has no footers.
    async fn one_file_a_day(days: i64, rows: impl Fn(i64) -> Vec<(i64, i32, f64)>) -> (Table, Arc<FaultyStore>) {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(property::HEAD_FORMAT.into(), "none".into());
        let table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        let rows: Vec<_> = (0..days).flat_map(rows).collect();
        (table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0, store)
    }

    /// The answers with newest-first and without it, and how many files each opened.
    async fn with_and_without(table: &Table, set: &[&str], sql: &str) -> [(String, u64); 2] {
        let mut answers = vec![];
        for on in ["true", "false"] {
            let s = Session::new(table.lake().clone());
            for setting in set.iter().map(ToString::to_string).chain([format!("timelake.newest_first = {on}")]) {
                s.sql(&format!("SET {setting}")).await.unwrap();
            }
            let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
            // If no file can meet the condition, there is nothing to read.
            let on = on == "true" && !plan.contains("EmptyExec");
            assert_eq!(plan.contains("NewestFirstExec"), on, "{sql}\n{plan}");
            let result = s.sql_with_stats(sql).await.unwrap();
            let rows = arrow::util::pretty::pretty_format_batches(&result.batches).unwrap().to_string();
            answers.push((rows, result.stats.scan.files_opened));
        }
        answers.try_into().unwrap()
    }

    /// With filter pushdown off, the scan returns rows the filter above drops: newest-first must
    /// count only the rows that pass it, or it stops before reaching the older partitions that hold
    /// them.
    #[tokio::test]
    async fn newest_first_counts_filtered_rows_without_pushdown() {
        let (lake, _) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
        // Three days, one reading a minute; values grow with time, so `value % 10000 < 100` (which file
        // statistics can't prune with) is in the first day.
        let rows: Vec<(i64, i32, f64)> = (0..3 * 24 * 60).map(|i| (T0 + i * MINUTE, 1, i as f64)).collect();
        t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        for sql in [
            "SELECT time, value FROM iot.r WHERE value % 10000 < 100 ORDER BY time DESC LIMIT 10",
            "SELECT time_bucket(INTERVAL '10 minutes', time) AS b, count(*) AS n FROM iot.r WHERE value % 10000 < 100
             GROUP BY 1 ORDER BY 1 DESC LIMIT 3",
        ] {
            let mut answers = vec![];
            for on in ["true", "false"] {
                let s = Session::new(lake.clone());
                s.sql("SET timelake.filter_pushdown = false").await.unwrap();
                s.sql(&format!("SET timelake.newest_first = {on}")).await.unwrap();
                let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
                assert_eq!(plan.contains("NewestFirstExec"), on == "true", "{sql}\n{plan}");
                answers.push(answer(&s, sql).await.unwrap());
            }
            assert_eq!(answers[0], answers[1], "{sql}");
            assert!(answers[0].contains("| 99.0  |") || answers[0].contains("| 10 |"), "{sql}\n{}", answers[0]);
        }
    }

    /// Planning a newest-first scan reads the partitions' footers at once, not one after another.
    #[tokio::test(start_paused = true)]
    async fn partitions_are_planned_concurrently() {
        const RTT: Duration = Duration::from_millis(100);
        let (lake, store) = faulty_lake();
        let mut o = opts();
        // No head, so the footers aren't in it.
        o.properties.insert(crate::property::HEAD_FORMAT.into(), "none".into());
        let t = lake.create_table("iot.r", &crate::testing::schema(), o).await.unwrap();
        let rows: Vec<(i64, i32, f64)> = (0..6).map(|d| (T0 + d * 24 * 60 * MINUTE, 1, 1.0)).collect();
        t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        let s = Session::new(crate::testing::reopen(&store));
        // Loads the table, but no footer.
        s.sql("DESCRIBE iot.r").await.unwrap().collect().await.unwrap();
        store.set_latency(RTT);
        let started = tokio::time::Instant::now();
        let df = s.sql("SELECT * FROM iot.r ORDER BY time DESC LIMIT 3").await.unwrap();
        df.create_physical_plan().await.unwrap();
        let round_trips = started.elapsed().as_millis() / RTT.as_millis();
        assert!(round_trips <= 2, "{round_trips} round trips for 6 partitions");
    }

    /// Newest-first gives the rows a full scan gives, across partitions, with filters, and
    /// shows in the plan.
    #[tokio::test]
    async fn newest_first_gives_the_rows_a_full_scan_gives() {
        let (lake, _) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
        // Five days, one reading a minute, each from one of 7 devices: every time is distinct.
        let rows: Vec<(i64, i32, f64)> =
            (0..5 * 24 * 60).map(|i| (T0 + i * MINUTE, i32::try_from(i % 7).unwrap(), i as f64)).collect();
        t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        let queries = [
            "SELECT time, device, value FROM iot.r ORDER BY time DESC LIMIT 3",
            // More rows than the newest day holds.
            "SELECT time, value FROM iot.r ORDER BY time DESC LIMIT 2000",
            "SELECT * FROM iot.r WHERE time <= TIMESTAMP '2026-01-03 12:00:00' ORDER BY time DESC LIMIT 5",
            "SELECT time FROM iot.r WHERE device = 3 AND value < 4000 ORDER BY time DESC LIMIT 50",
            // The newest buckets: within a day, across days, with more keys, renamed, filtered first.
            "SELECT time_bucket(INTERVAL '1 hour', time) AS h, max(value) FROM iot.r GROUP BY 1 ORDER BY 1 DESC LIMIT 5",
            "SELECT time_bucket(INTERVAL '1 hour', time) AS h, count(*) FROM iot.r GROUP BY 1 ORDER BY h DESC LIMIT 30",
            "SELECT date_bin(INTERVAL '1 minute', time) AS m, device, avg(value) FROM iot.r WHERE device < 3
             GROUP BY 1, 2 ORDER BY 1 DESC LIMIT 4",
            "SELECT b, n FROM (SELECT time_bucket(INTERVAL '6 hours', time) AS b, count(*) AS n FROM iot.r
             WHERE time < TIMESTAMP '2026-01-04 03:00:00' GROUP BY 1) ORDER BY b DESC LIMIT 6",
        ];
        for sql in queries {
            let mut answers = vec![];
            for on in ["true", "false"] {
                let s = Session::new(lake.clone());
                s.sql(&format!("SET timelake.newest_first = {on}")).await.unwrap();
                let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
                assert_eq!(plan.contains("NewestFirstExec"), on == "true", "{sql}\n{plan}");
                answers.push(answer(&s, sql).await.unwrap());
            }
            assert_eq!(answers[0], answers[1], "{sql}");
        }
        // Not these: groups dropped after grouping, the oldest buckets, a bucket from another origin.
        let s = Session::new(lake.clone());
        for sql in [
            "SELECT time_bucket(INTERVAL '1 hour', time) AS h, max(value) AS m FROM iot.r GROUP BY 1 HAVING max(value) > 10
             ORDER BY 1 DESC LIMIT 5",
            "SELECT time_bucket(INTERVAL '1 hour', time) AS h, max(value) FROM iot.r GROUP BY 1 ORDER BY 1 LIMIT 5",
            "SELECT date_bin(INTERVAL '1 hour', time, TIMESTAMP '2026-01-01 00:30:00') AS h, max(value) FROM iot.r
             GROUP BY 1 ORDER BY 1 DESC LIMIT 5",
        ] {
            let plan = answer(&s, &format!("EXPLAIN {sql}")).await.unwrap();
            assert!(!plan.contains("NewestFirstExec"), "{sql}\n{plan}");
        }
    }

    /// A sort by time and other columns stops where one by the time alone does: after the partition with the k-th newest
    /// row, as long as the others are older. The rows of that time are in order by the other columns.
    #[tokio::test]
    async fn further_sort_columns_read_no_more_partitions() {
        // Each day, five devices send at noon.
        let noon = |day: i64| (0..5).map(|d| (T0 + day * DAY + 12 * HOUR, d, f64::from(d % 2))).collect();
        let (table, _store) = one_file_a_day(6, noon).await;
        let queries = [
            ("SELECT time FROM iot.r ORDER BY time DESC LIMIT 3", 1),
            ("SELECT * FROM iot.r ORDER BY time DESC, device LIMIT 3", 1),
            ("SELECT * FROM iot.r ORDER BY time DESC NULLS LAST, value DESC, device DESC LIMIT 5", 1),
            // The third row of the sort is in the second day, all of whose rows have one time.
            ("SELECT * FROM iot.r WHERE value = 1 ORDER BY time DESC, device DESC LIMIT 3", 2),
            ("SELECT * FROM iot.r ORDER BY time DESC, value, device LIMIT 7 OFFSET 2", 2),
            (
                "SELECT time_bucket(INTERVAL '1 hour', time) AS h, device, count(*) FROM iot.r GROUP BY 1, 2
                 ORDER BY h DESC, device DESC LIMIT 2",
                2,
            ),
        ];
        for (sql, opened) in queries {
            let [on, off] = with_and_without(&table, &[], sql).await;
            assert_eq!(on.0, off.0, "{sql}");
            assert_eq!((on.1, off.1), (opened, 6), "{sql}");
        }
        // The time has to come first, and descending.
        let s = Session::new(table.lake().clone());
        for order in ["device, time DESC", "time, device"] {
            let plan = answer(&s, &format!("EXPLAIN SELECT * FROM iot.r ORDER BY {order} LIMIT 3")).await.unwrap();
            assert!(!plan.contains("NewestFirstExec"), "{order}\n{plan}");
        }
    }

    /// Rows that few meet the condition of are in many partitions: 1, 2, 4, 8, … are read at once, as many as a full
    /// scan would read. A query that the newest ones answer reads no more than before.
    #[tokio::test(start_paused = true)]
    async fn partitions_without_enough_rows_are_followed_by_more_at_once() {
        const RTT: Duration = Duration::from_millis(100);
        const DAYS: i64 = 60;
        // Ten readings a day, one of them with the number of the day. No file can be left out by its lowest and highest value.
        let rows = |day: i64| {
            let value = |i: i64| match i {
                0 => -1.0,
                1 => 1000.0,
                2 => day as f64,
                _ => 500.0,
            };
            (0..10).map(|i| (T0 + day * DAY + i * HOUR, 1, value(i))).collect()
        };
        let (_, store) = one_file_a_day(DAYS, rows).await;
        store.set_latency(RTT);
        let mut took = vec![];
        for (on, at_once, split, pushdown) in [
            ("true", 64, false, true),
            // As on object storage: a filter above the scan of each day, and not in it.
            ("true", 64, false, false),
            ("true", 4, false, true),
            ("true", 4, true, true),
            ("true", 1, false, true),
            ("false", 64, false, true),
        ] {
            let s = Session::new(reopen(&store));
            s.sql(&format!("SET timelake.newest_first = {on}")).await.unwrap();
            s.sql(&format!("SET timelake.filter_pushdown = {pushdown}")).await.unwrap();
            s.sql(&format!("SET datafusion.execution.target_partitions = {at_once}")).await.unwrap();
            // With large files, the scan of a day has as many partitions as the query. All but one of them have nothing to
            // read here, since each file has one row group.
            let min_size = if split { 1 } else { 10 << 20 };
            s.sql(&format!("SET datafusion.optimizer.repartition_file_min_size = {min_size}")).await.unwrap();
            // Only the oldest day has it.
            let query = "SELECT time FROM iot.r WHERE value = 0 ORDER BY time DESC LIMIT 5";
            let df = s.sql(query).await.unwrap();
            let task = Arc::new(df.task_ctx());
            let plan = df.create_physical_plan().await.unwrap();
            let scan = datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string();
            assert_eq!(scan.contains("file_groups={4 groups"), split, "{scan}");
            let started = tokio::time::Instant::now();
            let rows = datafusion::physical_plan::collect(plan, task).await.unwrap();
            assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
            took.push(started.elapsed().as_millis() / RTT.as_millis());
        }
        let [all, filtered, four, split, one, off] = took[..] else { unreachable!() };
        assert!(all <= 7 * off && filtered <= 7 * off, "{took:?} round trips");
        assert!(one >= 60 && four <= one / 3 && split <= one / 3 && all <= one / 5, "{took:?} round trips");

        // How many files a query opens, by how many it needs.
        let s = Session::new(reopen(&store));
        s.sql("SET datafusion.execution.target_partitions = 64").await.unwrap();
        for (condition, limit, needed, opened) in [
            ("true", 10, 1, 1),
            // Ten rows a day: after the first, the number of days left is known.
            ("true", 11, 2, 2),
            ("true", 55, 6, 7),
            ("value = 58", 1, 2, 3),
            ("value = 50", 1, 10, 15),
        ] {
            let sql = format!("SELECT time FROM iot.r WHERE {condition} ORDER BY time DESC LIMIT {limit}");
            let stats = s.sql_with_stats(&sql).await.unwrap().stats.scan;
            assert!(
                (needed..=opened).contains(&stats.files_opened),
                "{} files, not {opened}: {sql}",
                stats.files_opened
            );
        }
    }

    /// Rows without a time come first in a descending sort, wherever they are. Another program can write them, also into a
    /// file with other rows, whose bounds don't tell.
    #[tokio::test]
    async fn rows_without_a_time_come_first() {
        let fields = schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<Field>>();
        let nullable = Arc::new(Schema::new(fields));
        let rows = |times: [Option<i64>; 2], device: i32| {
            let times = TimestampMicrosecondArray::from(times.to_vec()).with_timezone("UTC");
            let columns: Vec<ArrayRef> = vec![
                Arc::new(times),
                Arc::new(Int32Array::from(vec![device; 2])),
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
            ];
            RecordBatch::try_new(Arc::clone(&nullable), columns).unwrap()
        };
        let (lake, _store) = faulty_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        // The other program makes the column optional first.
        change_fields(&table, |fields| fields[0]["required"] = serde_json::json!(false)).await;
        let mut table = lake.table("iot.r").await.unwrap();
        let day = |n: i64| i32::try_from(T0 / DAY + n).unwrap();
        for n in 0..4 {
            let first = (n != 1).then_some(T0 + n * DAY);
            let device = i32::try_from(n).unwrap();
            table = append_unsorted(&table, Some(day(n)), rows([first, Some(T0 + n * DAY + HOUR)], device)).await;
        }
        for (nulls, first) in [("", "||1|"), ("NULLS LAST", "|2026-01-04T01:00:00Z|3|")] {
            for order in [format!("time DESC {nulls}"), format!("time DESC {nulls}, device")] {
                let sql = format!("SELECT time, device FROM iot.r ORDER BY {order} LIMIT 1");
                let [on, off] = with_and_without(&table, &[], &sql).await;
                assert_eq!(on.0, off.0, "{sql}");
                assert!(on.0.replace(' ', "").contains(first), "{sql}\n{}", on.0);
            }
        }
    }

    /// A table that has no rows, or none for the filters, has no partition to begin with.
    #[tokio::test]
    async fn nothing_to_read_is_an_empty_answer() {
        let (table, _store) = one_file_a_day(3, |day| vec![(T0 + day * DAY, 1, 1.0)]).await;
        let (empty, _store) = one_file_a_day(0, |_| vec![]).await;
        for (table, condition) in [(&table, "time < TIMESTAMP '2020-01-01'"), (&table, "device = 7"), (&empty, "true")]
        {
            let s = Session::new(table.lake().clone());
            let sql = format!("SELECT * FROM iot.r WHERE {condition} ORDER BY time DESC, device LIMIT 3");
            assert_eq!(s.sql(&sql).await.unwrap().count().await.unwrap(), 0, "{sql}");
        }
    }

    /// The same answers as a full scan, for random tables, conditions, sorts, and limits. Many rows share a time, also with
    /// rows of another partition: another program can have written them to a partition of another day.
    #[tokio::test(flavor = "multi_thread")]
    async fn random_tables_give_the_rows_a_full_scan_gives() {
        let mut seed = 11u64;
        let mut rand = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            i64::try_from((seed >> 33) % n).unwrap()
        };
        for case in 0..30 {
            let (lake, _store) = faulty_lake();
            let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            let days = 1 + rand(9);
            for file in 0..=rand(12) {
                let own_device = 10 + i32::try_from(file).unwrap();
                let strays = rand(4) == 0;
                let mut rows: Vec<_> = (0..=rand(12))
                    .map(|i| {
                        let time = T0 + rand(days.unsigned_abs()) * DAY + rand(3) * 8 * HOUR;
                        // A stray's times differ by a µs, so that no key is there twice.
                        let device = if strays { own_device } else { i32::try_from(rand(4)).unwrap() };
                        (time + if strays { i } else { 0 }, device, rand(5) as f64)
                    })
                    .collect();
                // Strays' files say that they are sorted.
                rows.sort_by_key(|&(time, device, _)| (device, time));
                table = if strays {
                    let day = i32::try_from(T0 / DAY + rand(days.unsigned_abs())).unwrap();
                    append_mistagged(&table, Some(day), batch(&rows), "device").await
                } else {
                    table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0
                };
            }
            for _ in 0..6 {
                let (columns, order) = [
                    ("time", "time DESC"),
                    ("*", "time DESC, device"),
                    ("*", "time DESC NULLS LAST, value DESC, device DESC"),
                    ("time AS t, device, value + 1 AS v", "t DESC, v, device"),
                ][usize::try_from(rand(4)).unwrap()];
                let condition = match rand(5) {
                    0 => "true".to_string(),
                    1 => format!("value = {}", rand(6)),
                    2 => format!("device = {}", rand(5)),
                    3 => format!("time <= to_timestamp_micros({})", T0 + rand(9) * DAY),
                    _ => format!("value < {} AND device >= {}", rand(6), rand(12)),
                };
                let limit = format!("LIMIT {} OFFSET {}", 1 + rand(12), rand(2) * rand(6));
                let sql = if rand(3) == 0 {
                    format!(
                        "SELECT time_bucket(INTERVAL '{} hours', time) AS b, device, count(*), sum(value) FROM iot.r
                         WHERE {condition} GROUP BY 1, 2 ORDER BY b DESC, device {limit}",
                        [1, 12, 48][usize::try_from(rand(3)).unwrap()]
                    )
                } else {
                    format!("SELECT {columns} FROM iot.r WHERE {condition} ORDER BY {order} {limit}")
                };
                let pushdown = format!("timelake.filter_pushdown = {}", rand(2) == 0);
                let at_once = format!(
                    "datafusion.execution.target_partitions = {}",
                    [1, 2, 8][usize::try_from(rand(3)).unwrap()]
                );
                let [on, off] = with_and_without(&table, &[&pushdown, &at_once], &sql).await;
                assert_eq!(on.0, off.0, "case {case}, {pushdown}, {at_once}: {sql}");
            }
        }
    }
}
