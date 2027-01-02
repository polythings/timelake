//! Limits on a session's queries (spec 21): the memory they may use, how long one may run, and how many time buckets
//! one may group by. A query past a limit fails with [`Error::LimitExceeded`], which names the setting; it never
//! returns a part of its answer.

use std::fmt;
use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::logical_expr::utils::{grouping_set_to_exprlist, split_conjunction_owned};
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, Projection};
use datafusion::optimizer::AnalyzerRule;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use datafusion::prelude::{DataFrame, SessionConfig};
use futures::StreamExt;
use tokio::time::Instant;

use super::dedup::time_span;
use super::provider::{Kind, TimelakeProvider, scan_under};
use super::rollup::{bucket, unalias};
use super::route::time_bounds;
use super::settings::session;
use super::spill::SpillFiles;
use crate::error::{Error, Result};
use crate::property;

/// With a memory limit, a query runs in at most one partition per this much of it: every partition of a sort or an
/// aggregation needs some memory before it can spill.
const PARTITION_MEMORY: usize = 16 << 20;
/// The default of `max-merged-spill-files`. Each of these files needs a buffer, so a sort with more can run out of memory.
const MERGED_SPILL_FILES: u64 = 256;

/// The memory of a session's queries, which they share.
#[derive(Clone)]
pub(super) struct SessionMemory {
    runtime: Arc<Mutex<Option<LimitedRuntime>>>,
    /// At most one partition per this much of a limit.
    per_partition: usize,
}

impl Default for SessionMemory {
    fn default() -> Self {
        Self::with_partitions_of(PARTITION_MEMORY)
    }
}

/// The runtime made for a limit, and for queries with so many partitions.
type LimitedRuntime = ((MemoryLimit, usize), Arc<RuntimeEnv>);

/// The settings `memory-limit`, `spill-to-disk`, and `max-merged-spill-files`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MemoryLimit {
    bytes: usize,
    spill: bool,
    /// How many temporary files a query may merge at once. 0 for any number.
    merged_files: usize,
}

/// What the system says if a process can't have another open file.
const NONE_LEFT: i32 = if cfg!(windows) { 4 } else { 24 };

/// The errors of the system that `e` comes from. Arrow wraps those of a file that it writes, and others add the path.
fn io_causes(e: &DataFusionError) -> impl Iterator<Item = &io::Error> {
    std::iter::successors(Some(e as &dyn std::error::Error), |e| e.source()).filter_map(|e| e.downcast_ref())
}

/// Whether the session has a memory limit.
pub(super) fn has_memory_limit(options: &ConfigOptions) -> bool {
    MemoryLimit::of(options).is_some()
}

impl MemoryLimit {
    fn of(options: &ConfigOptions) -> Option<Self> {
        let bytes = session::<u64>(options, property::MEMORY_LIMIT).filter(|&b| b > 0)?;
        let spill = session(options, property::SPILL_TO_DISK).unwrap_or(true);
        let merged_files = session::<u64>(options, property::MAX_MERGED_SPILL_FILES).unwrap_or(MERGED_SPILL_FILES);
        let [bytes, merged_files] = [bytes, merged_files].map(|n| usize::try_from(n).unwrap_or(usize::MAX));
        Some(Self { bytes, spill, merged_files })
    }

    /// `config` with partitions and sort buffers that fit the limit.
    fn fit(self, partition_memory: usize, config: &mut SessionConfig) {
        let options = &mut config.options_mut().execution;
        options.target_partitions = self.partitions(partition_memory, options.target_partitions);
        let per_partition = self.bytes / options.target_partitions;
        options.sort_spill_reservation_bytes = options.sort_spill_reservation_bytes.min(per_partition / 4);
    }

    fn partitions(self, partition_memory: usize, most: usize) -> usize {
        most.min(self.bytes / partition_memory).max(1)
    }

    /// Where queries with this many partitions write what doesn't fit. Each partition merges files of its own, and
    /// takes several rounds for more than its part of them.
    fn disk(self, partitions: usize) -> DiskManagerBuilder {
        let disk = DiskManagerBuilder::default();
        if !self.spill {
            return disk.with_mode(DiskManagerMode::Disabled);
        }
        let merged = if self.merged_files == 0 { 0 } else { (self.merged_files / partitions).max(2) };
        disk.with_temp_file_factory(Arc::new(SpillFiles::default())).with_max_spill_merge_fan_in(merged)
    }
}

impl SessionMemory {
    /// That of a session whose queries have at most one partition per `bytes` of a limit.
    pub(super) fn with_partitions_of(bytes: usize) -> Self {
        Self { runtime: Arc::default(), per_partition: bytes }
    }

    /// The runtime of queries under `limit` with this many `partitions`: `base` with a pool of that size, kept until one of
    /// them changes.
    fn runtime(&self, limit: MemoryLimit, partitions: usize, base: &RuntimeEnv) -> DfResult<Arc<RuntimeEnv>> {
        let mut current = self.runtime.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, runtime)) = current.as_ref().filter(|(made_for, _)| *made_for == (limit, partitions)) {
            return Ok(runtime.clone());
        }
        // Queries that began under the same limit may still run, and go on sharing it.
        let pool: Arc<dyn MemoryPool> = match current.as_ref() {
            Some(((made_for, _), runtime)) if made_for.bytes == limit.bytes => runtime.memory_pool.clone(),
            _ => Arc::new(FairSpillPool::new(limit.bytes)),
        };
        let runtime = RuntimeEnvBuilder::from_runtime_env(base)
            .with_memory_pool(pool)
            .with_disk_manager_builder(limit.disk(partitions))
            .build_arc()?;
        *current = Some(((limit, partitions), runtime.clone()));
        Ok(runtime)
    }

    /// `query`, run within the session's memory limit and what `planning` left of its timeout.
    pub(super) fn limited(&self, query: DataFrame, planning: Duration) -> Result<DataFrame> {
        let (mut state, plan) = query.into_parts();
        let options = state.config().options();
        let (memory, timeout) = (MemoryLimit::of(options), query_timeout(options));
        if memory.is_none() && timeout.is_none() {
            return Ok(DataFrame::new(state, plan));
        }
        if let Some(limit) = memory {
            let partitions = limit.partitions(self.per_partition, state.config().target_partitions());
            let runtime = self.runtime(limit, partitions, state.runtime_env())?;
            state = SessionStateBuilder::from(state).with_runtime_env(runtime).build();
            limit.fit(self.per_partition, state.config_mut());
        }
        let optimizing = Optimizing::default();
        if timeout.is_some() {
            let mut builder = SessionStateBuilder::from(state);
            if let Some(analyzer) = builder.analyzer() {
                analyzer.rules.insert(0, Arc::new(optimizing.clone()));
            }
            state = builder.build();
        }
        state.config_mut().set_extension(Arc::new(QueryLimits { memory, timeout, planning, optimizing }));
        Ok(DataFrame::new(state, plan))
    }
}

/// The setting `query-timeout`.
pub(super) fn query_timeout(options: &ConfigOptions) -> Option<Duration> {
    session::<Option<Duration>>(options, property::QUERY_TIMEOUT).flatten()
}

/// The result of `work`, or an error if it takes longer than what `spent` leaves of `timeout`.
pub(super) async fn within<T>(
    timeout: Option<Duration>,
    spent: Duration,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let Some(timeout) = timeout else { return work.await };
    tokio::time::timeout(timeout.saturating_sub(spent), work).await.unwrap_or_else(|_| Err(timed_out(timeout)))
}

fn timed_out(timeout: Duration) -> Error {
    Error::LimitExceeded(format!("the query ran longer than timelake.query_timeout, {timeout:?}"))
}

/// When DataFusion last began to optimize the query, which it does before it asks for a physical plan. As the first
/// rule it runs, this notes the time and leaves the plan as it is.
#[derive(Clone, Debug, Default)]
struct Optimizing(Arc<Mutex<Option<Instant>>>);

impl Optimizing {
    fn started(&self) -> Option<Instant> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

impl AnalyzerRule for Optimizing {
    fn name(&self) -> &'static str {
        "timelake_query_timeout"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
        Ok(plan)
    }
}

/// The limits one query runs under, carried by its session configuration to the planner.
#[derive(Clone, Debug, Default)]
pub(super) struct QueryLimits {
    memory: Option<MemoryLimit>,
    timeout: Option<Duration>,
    /// What loading its tables and planning it took of the timeout, and an earlier try that was outdated.
    planning: Duration,
    optimizing: Optimizing,
}

impl QueryLimits {
    pub(super) fn of(config: &SessionConfig) -> Self {
        config.get_extension::<Self>().as_deref().cloned().unwrap_or_default()
    }

    /// The physical plan `plan` makes, which ends with an error at the timeout, counted from when the query began to be
    /// optimized. A timeout too far away for the clock is none.
    pub(super) async fn enforce(
        self,
        plan: impl Future<Output = DfResult<Arc<dyn ExecutionPlan>>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let left = self.timeout.map(|t| t.saturating_sub(self.planning));
        let started = self.optimizing.started().unwrap_or_else(Instant::now);
        let deadline = left.and_then(|left| started.checked_add(left));
        let input = match (deadline, self.timeout) {
            (Some(deadline), Some(timeout)) => {
                let plan = tokio::time::timeout_at(deadline, plan).await;
                with_yielding_joins(plan.unwrap_or_else(|_| Err(timed_out(timeout).into()))?)?
            }
            _ => plan.await?,
        };
        if self.memory.is_none() && deadline.is_none() {
            return Ok(input);
        }
        Ok(Arc::new(LimitedExec { input, limits: self, deadline }))
    }

    /// `e`, saying which setting it comes from if memory ran out, or the disk for what doesn't fit, or the files that a
    /// process may have open.
    fn explain(&self, e: DataFusionError) -> DataFusionError {
        let Some(memory) = self.memory else { return e };
        if io_causes(&e).any(|cause| cause.kind() == io::ErrorKind::StorageFull) {
            return Error::LimitExceeded(format!(
                "the disk of {} is full. A query writes there what doesn't fit into timelake.memory_limit, {} bytes. Raise \
                 the limit, give temporary files another folder (TMPDIR), or read less: a shorter time range, fewer \
                 columns, or fewer groups ({e})",
                std::env::temp_dir().display(),
                memory.bytes
            ))
            .into();
        }
        if io_causes(&e).any(|cause| cause.raw_os_error() == Some(NONE_LEFT)) {
            return e.context(format!(
                "the process has as many open files as it may, connections included. Let it have more (ulimit -n). Without \
                 a memory limit, here {} bytes, queries open none for what doesn't fit",
                memory.bytes
            ));
        }
        let DataFusionError::ResourcesExhausted(cause) = e.find_root() else { return e };
        let spill = if memory.spill { "" } else { ", or allow timelake.spill_to_disk" };
        Error::LimitExceeded(format!(
            "the query needs more memory than timelake.memory_limit, {} bytes. Raise the limit{spill}, or read less: a \
             shorter time range, fewer columns, or fewer groups ({cause})",
            memory.bytes
        ))
        .into()
    }
}

/// `plan` with joins that let other tasks run, and the deadline be seen, between the batches they return. DataFusion's
/// operators do that when they read a batch, and a join can return millions of batches for one it reads.
fn with_yielding_joins(plan: Arc<dyn ExecutionPlan>) -> DfResult<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let joins = node.children().len() > 1;
        Ok(if joins { Transformed::yes(Arc::new(CooperativeExec::new(node))) } else { Transformed::no(node) })
    })
    .data()
}

/// The root of a limited query's plan: ends the query at its deadline, and explains its errors.
#[derive(Debug)]
struct LimitedExec {
    input: Arc<dyn ExecutionPlan>,
    limits: QueryLimits,
    deadline: Option<Instant>,
}

impl DisplayAs for LimitedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LimitedExec: memory={:?}, timeout={:?}", self.limits.memory.map(|m| m.bytes), self.limits.timeout)
    }
}

impl ExecutionPlan for LimitedExec {
    fn name(&self) -> &'static str {
        "LimitedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self { input: children.swap_remove(0), limits: self.limits.clone(), deadline: self.deadline }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context).map_err(|e| self.limits.explain(e))?;
        let schema = input.schema();
        let limits = self.limits.clone();
        let input = input.map(move |batch| batch.map_err(|e| limits.explain(e))).boxed();
        let (Some(deadline), Some(timeout)) = (self.deadline, self.limits.timeout) else {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, input)));
        };
        // At the deadline the input is dropped, which cancels its requests and tasks.
        let stream = futures::stream::unfold(Some(input), move |input| async move {
            let mut input = input?;
            let next = if Instant::now() < deadline {
                tokio::time::timeout_at(deadline, input.next()).await.ok()
            } else {
                None
            };
            match next {
                Some(batch) => batch.map(|b| (b, Some(input))),
                None => Some((Err(timed_out(timeout).into()), None)),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// The setting `max-time-buckets`; `None`: no cap.
pub(super) fn max_time_buckets(options: &ConfigOptions) -> Option<u64> {
    session(options, property::MAX_TIME_BUCKETS).filter(|&n| n > 0)
}

/// Errors if `plan` groups a table's rows by more time buckets than the setting `max-time-buckets` allows. The idea of
/// refusing such a query before running it is from `IceGate`.
pub(super) async fn check_time_buckets(plan: &LogicalPlan, options: &ConfigOptions) -> Result<()> {
    let Some(max) = max_time_buckets(options) else { return Ok(()) };
    if matches!(plan, LogicalPlan::Explain(_)) {
        return Ok(());
    }
    let mut bucketed = vec![];
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Aggregate(a) = node {
            bucketed.extend(Bucketed::read(a, max)?);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    for b in bucketed {
        let n = b.count(max).await?;
        if n > max {
            return Err(Error::LimitExceeded(format!(
                "the query groups {} into up to {n} time buckets of {:?}, more than timelake.max_time_buckets, {max}. \
                 Use wider buckets or a shorter time range, or raise the setting (0, the default: no cap)",
                b.provider.table().name(),
                Duration::from_micros(b.width.unsigned_abs())
            )));
        }
    }
    Ok(())
}

/// An aggregation of a table's rows by time bucket.
struct Bucketed {
    provider: TimelakeProvider,
    /// The width of the buckets and where one of them starts, and the inclusive bounds the query's filters put on the
    /// time, in microseconds.
    width: i64,
    origin: i64,
    from: i64,
    to: i64,
}

impl Bucketed {
    /// The buckets of `a`, unless it can't have more than `max`. Grouped by several widths, it has at least as many
    /// groups as the narrowest one has buckets.
    fn read(a: &Aggregate, max: u64) -> DfResult<Option<Self>> {
        let mut groups: Vec<Expr> = grouping_set_to_exprlist(&a.group_expr)?.into_iter().cloned().collect();
        let mut filters = vec![];
        let scan = scan_under(&a.input, |node| match node {
            LogicalPlan::Filter(f) => {
                filters.extend(split_conjunction_owned(f.predicate.clone()));
                Some(&f.input)
            }
            LogicalPlan::Projection(p) => {
                for e in groups.iter_mut().chain(&mut filters) {
                    *e = below(e, p)?;
                }
                Some(&p.input)
            }
            _ => None,
        });
        let Some(scan) = scan else { return Ok(None) };
        let Some(provider) = TimelakeProvider::of_scan(scan) else { return Ok(None) };
        match provider.kind() {
            Kind::Latest | Kind::NewestOfEach => return Ok(None),
            // The scan stops after the newest k buckets.
            Kind::Newest(n) if u64::try_from(n.k).is_ok_and(|k| k <= max) => return Ok(None),
            Kind::Newest(_) | Kind::Data => {}
        }
        let Some(time) = &provider.table().contract().time_column else { return Ok(None) };
        let narrowest = groups.iter().filter_map(|e| bucket(e, time)).min_by_key(|(width, _)| *width);
        let Some((width, origin)) = narrowest else { return Ok(None) };
        let origin = i64::try_from(origin.div_euclid(1000)).unwrap_or(0);
        let bounds = filters.iter().chain(&scan.filters).filter_map(|f| time_bounds(f, time));
        let (from, to) = bounds.fold((i64::MIN, i64::MAX), |(from, to), (lo, hi)| (from.max(lo), to.min(hi)));
        Ok(Some(Self { provider: provider.clone(), width, origin, from, to }))
    }

    /// At most how many buckets there are: those of the time the files read span, and no more than their rows. Stops
    /// at an estimate of `enough` or less, before looking at the files if it can.
    async fn count(&self, enough: u64) -> Result<u64> {
        let filtered = self.buckets(self.from, self.to);
        if filtered <= enough {
            return Ok(filtered);
        }
        let table = self.provider.table();
        let (mut first, mut last, mut rows) = (i64::MAX, i64::MIN, 0);
        for file in table.files().await?.iter() {
            let (lo, hi) = time_span(table, file);
            if hi < self.from || lo > self.to {
                continue;
            }
            (first, last) = (first.min(lo), last.max(hi));
            rows += file.data_file.record_count();
        }
        Ok(self.buckets(first.max(self.from), last.min(self.to)).min(rows))
    }

    /// The buckets with a time in `from..=to`.
    fn buckets(&self, from: i64, to: i64) -> u64 {
        let bucket = |t: i64| t.saturating_sub(self.origin).div_euclid(self.width);
        if to < from { 0 } else { bucket(to).abs_diff(bucket(from)).saturating_add(1) }
    }
}

/// `e`, which is over the output of `p`, over the input of `p` instead.
fn below(e: &Expr, p: &Projection) -> Option<Expr> {
    let input = |name: &str| p.schema.fields().iter().position(|f| f.name() == name).map(|i| unalias(&p.expr[i]));
    let replaced = e.clone().transform(|e| {
        Ok(match &e {
            Expr::Column(c) => input(&c.name).cloned().map_or_else(|| Transformed::no(e.clone()), Transformed::yes),
            _ => Transformed::no(e),
        })
    });
    replaced.data().ok()
}

#[cfg(test)]
mod tests {
    use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

    use super::*;
    use crate::testing::{
        T0, answer, assert_rows_once, batch, faulty_lake, in_partitions, no_maintenance, opts, readings, reopen, schema,
    };
    use crate::{Session, TableOptions};

    /// A session with `settings` (`SET name = value`).
    async fn session_with(session: Session, settings: &[(&str, &str)]) -> Session {
        for (name, value) in settings {
            session.sql(&format!("SET timelake.{name} = '{value}'")).await.unwrap();
        }
        session
    }

    fn limit_of(result: Result<String>) -> String {
        match result {
            Err(Error::LimitExceeded(m)) => m,
            other => panic!("not stopped by a limit: {other:?}"),
        }
    }

    #[tokio::test]
    async fn rows_come_once_from_an_input_with_other_partitions() {
        let rows = readings(200);
        let timeout = Some(Duration::from_secs(3600));
        let limits = QueryLimits { timeout, ..Default::default() };
        let deadline = timeout.map(|timeout| Instant::now() + timeout);
        let operator = LimitedExec { input: in_partitions(&rows, 3), limits, deadline };
        assert_rows_once(Arc::new(operator), &rows).await;
    }

    /// Two million groups don't fit 24 MiB: the query spills, or says what stopped it. Without a limit it answers the
    /// same.
    #[tokio::test]
    async fn a_query_over_the_memory_limit_spills_or_fails() {
        const GROUPS: &str = "SELECT count(*), sum(n) FROM (SELECT value % 2000000 AS g, count(*) AS n \
                              FROM generate_series(1, 2500000) GROUP BY g)";
        let lake = faulty_lake().0;
        let unlimited = answer(&Session::new(lake.clone()), GROUPS).await.unwrap();
        let limit = ("memory_limit", "25165824");
        let spills = session_with(Session::new(lake.clone()), &[limit]).await;
        assert_eq!(answer(&spills, GROUPS).await.unwrap(), unlimited);
        let fails = session_with(Session::new(lake), &[limit, ("spill_to_disk", "false")]).await;
        let message = limit_of(answer(&fails, GROUPS).await);
        assert!(message.contains("timelake.memory_limit") && message.contains("spill_to_disk"), "{message}");
        // The session goes on, and the limit can be lifted.
        assert!(answer(&fails, "SELECT 1").await.is_ok());
        let lifted = session_with(fails, &[("memory_limit", "0")]).await;
        assert_eq!(answer(&lifted, GROUPS).await.unwrap(), unlimited);
    }

    #[test]
    fn a_disk_without_room_and_too_many_open_files_say_what_to_change() {
        let memory = Some(MemoryLimit { bytes: 1000, spill: true, merged_files: 256 });
        let limits = QueryLimits { memory, ..Default::default() };
        let in_a_writer = |e: io::Error| DataFusionError::from(arrow::error::ArrowError::from(e));
        let at_a_path = |e: io::Error| io::Error::new(e.kind(), DataFusionError::IoError(e)).into();
        for wrap in [DataFusionError::IoError, in_a_writer, at_a_path] {
            let full = limits.explain(wrap(io::ErrorKind::StorageFull.into()));
            let full = limit_of(Err(full.into()));
            assert!(full.contains("TMPDIR") && full.contains("1000 bytes"), "{full}");
            let none_left = || wrap(io::Error::from_raw_os_error(NONE_LEFT));
            let said = Error::from(limits.explain(none_left())).to_string();
            assert!(said.contains("ulimit -n") && said.contains("1000 bytes"), "{said}");
            for (limits, e) in
                [(limits.clone(), wrap(io::ErrorKind::NotFound.into())), (QueryLimits::default(), none_left())]
            {
                let said = limits.explain(e).to_string();
                assert!(!said.contains("ulimit") && !said.contains("TMPDIR"), "{said}");
            }
        }
    }

    /// A query writes more temporary files than its process may have open, in a process of its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_writes_more_files_than_may_be_open() {
        const OPEN: usize = 64;
        const GROUPS: &str = "SELECT count(*), sum(n) FROM (SELECT value % 2000000 AS g, count(*) AS n \
                              FROM generate_series(1, 2500000) GROUP BY g)";
        if !crate::testing::has_few_open_files(OPEN, "query::limits::tests::a_query_writes_more_files_than_may_be_open")
        {
            return;
        }
        let limits = [("memory_limit", "2097152"), ("max_merged_spill_files", "16")];
        let session = session_with(Session::new(faulty_lake().0), &limits).await;
        let plan = answer(&session, &format!("EXPLAIN ANALYZE {GROUPS}")).await.unwrap();
        let written = plan.split("spill_count=").skip(1).filter_map(|rest| {
            let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
            rest[..digits].parse::<usize>().ok()
        });
        let written: usize = written.sum();
        assert!(written > OPEN, "{written} files: {plan}");
    }

    #[test]
    fn partitions_share_the_files_that_may_be_open() {
        let memory = SessionMemory::default();
        let limit = MemoryLimit { bytes: 1 << 30, spill: true, merged_files: 256 };
        let runtime = |limit, partitions: usize| memory.runtime(limit, partitions, &RuntimeEnv::default()).unwrap();
        let merged = |limit, partitions| runtime(limit, partitions).disk_manager.max_spill_merge_fan_in();
        assert_eq!([1, 32, 200].map(|partitions| merged(limit, partitions)), [256, 8, 2]);
        assert_eq!(merged(MemoryLimit { merged_files: 0, ..limit }, 32), 0);
        // And the memory, until the limit is another.
        let pool = runtime(limit, 1).memory_pool.clone();
        assert!(Arc::ptr_eq(&pool, &runtime(MemoryLimit { merged_files: 16, ..limit }, 32).memory_pool));
        assert!(!Arc::ptr_eq(&pool, &runtime(MemoryLimit { bytes: 1 << 20, ..limit }, 32).memory_pool));
    }

    /// An ASOF join keeps its whole right side, about 150 MB here. A second run finds the memory of the first free.
    #[tokio::test]
    async fn an_asof_join_over_the_memory_limit_fails() {
        const JOIN: &str = "WITH l AS (SELECT value AS t, value % 10 AS k FROM generate_series(1, 100)), \
                            r AS (SELECT value AS t, value % 10 AS k FROM generate_series(1, 2000000)) \
                            SELECT count(*), sum(r.t) FROM l ASOF JOIN r MATCH_CONDITION (l.t >= r.t) ON l.k = r.k";
        let lake = faulty_lake().0;
        let unlimited = answer(&Session::new(lake.clone()), JOIN).await.unwrap();
        assert!(unlimited.contains("| 100      | 5050"), "{unlimited}");
        for bytes in ["16777216", "50000000", "100000000"] {
            let session = session_with(Session::new(lake.clone()), &[("memory_limit", bytes)]).await;
            let message = limit_of(answer(&session, JOIN).await);
            assert!(message.contains("timelake.memory_limit") && message.contains("AsofJoinExec"), "{message}");
        }
        let session = session_with(Session::new(lake), &[("memory_limit", "200000000")]).await;
        for _ in 0..3 {
            assert_eq!(answer(&session, JOIN).await.unwrap(), unlimited);
        }
    }

    #[tokio::test]
    async fn a_query_past_its_timeout_ends() {
        let endless =
            "SELECT sum(a.value * b.value % 7) FROM generate_series(1, 1000000) a, generate_series(1, 1000000) b";
        let session = session_with(Session::new(faulty_lake().0), &[("query_timeout", "1s")]).await;
        let started = std::time::Instant::now();
        let message = limit_of(answer(&session, endless).await);
        assert!(message.contains("timelake.query_timeout"), "{message}");
        assert!(started.elapsed() < Duration::from_secs(20), "{:?}", started.elapsed());
        assert!(answer(&session, "SELECT 1").await.is_ok());
        // Longer than the clock goes.
        let session = session_with(session, &[("query_timeout", "9223372036854775808s")]).await;
        assert!(answer(&session, "SELECT 1").await.is_ok());
    }

    /// An optimizer rule that takes longer than a second, once.
    #[derive(Debug, Default)]
    struct Slow(std::sync::Once);

    impl OptimizerRule for Slow {
        fn name(&self) -> &'static str {
            "slow"
        }

        fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
            self.0.call_once(|| std::thread::sleep(Duration::from_millis(1100)));
            Ok(Transformed::no(plan))
        }
    }

    /// Optimizing the query, which DataFusion does before it asks for a physical plan, counts toward the timeout.
    #[tokio::test]
    async fn optimizing_counts_toward_the_timeout() {
        let session = session_with(Session::new(faulty_lake().0), &[("query_timeout", "1s")]).await;
        session.context().add_optimizer_rule(Arc::new(Slow::default()));
        assert!(limit_of(answer(&session, "SELECT 1").await).contains("timelake.query_timeout"));
        assert!(answer(&session, "SELECT 1").await.is_ok());
    }

    /// So does loading a table.
    #[tokio::test(start_paused = true)]
    async fn a_store_that_does_not_answer_times_out() {
        let (lake, store) = faulty_lake();
        lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        crate::flush().await;
        let session = session_with(Session::new(reopen(&store)), &[("query_timeout", "5s")]).await;
        store.set_latency(Duration::from_secs(3600));
        assert!(limit_of(answer(&session, "SELECT count(*) FROM iot.r").await).contains("query_timeout"));
    }

    /// Ten rows a day apart: at most ten buckets of any width, and as many days as the filter leaves.
    #[tokio::test]
    async fn queries_for_too_many_time_buckets_are_refused() {
        const DAY: i64 = 86_400_000_000;
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), TableOptions { ..opts() }).await.unwrap();
        let rows: Vec<_> = (0..10).map(|d| (T0 + d * DAY, 1, 1.0)).collect();
        t.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        let session = session_with(Session::new(lake), &[("max_time_buckets", "5")]).await;
        let grouped = |width: &str, filter: &str| {
            format!(
                "SELECT time_bucket(INTERVAL '{width}', time) AS b, device, count(*) FROM iot.r {filter} GROUP BY b, device"
            )
        };
        let message = limit_of(answer(&session, &grouped("1 day", "")).await);
        assert!(message.contains("iot.r into up to 10 time buckets"), "{message}");
        let filtered = grouped("1 second", "WHERE time >= '2026-01-02' AND time < '2026-01-09'");
        let second = "time_bucket(INTERVAL '1 second', time)";
        for refused in [
            filtered.clone(),
            // The narrowest buckets count, wherever they are.
            format!("SELECT count(*) FROM iot.r GROUP BY time_bucket(INTERVAL '5 days', time), {second}"),
            format!("SELECT count(*) FROM iot.r GROUP BY ROLLUP (device, {second})"),
            format!("SELECT DISTINCT {second} FROM iot.r"),
            format!("SELECT b, count(*) FROM (SELECT {second} AS b, device FROM iot.r) GROUP BY b"),
            format!(
                "WITH t AS (SELECT {second} AS b, value AS time FROM iot.r) SELECT b, avg(time) FROM t WHERE time < 9 GROUP BY b"
            ),
            "SELECT count(*) FROM iot.r GROUP BY time_bucket(INTERVAL '1 day', time, TIMESTAMP '1970-01-01 00:00:01')"
                .to_string(),
            format!("SELECT {second} AS b, count(*) FROM iot.r GROUP BY b ORDER BY b DESC LIMIT 6"),
        ] {
            let message = limit_of(answer(&session, &refused).await);
            assert!(message.contains("timelake.max_time_buckets"), "{refused}: {message}");
        }
        for allowed in [
            // The scan stops after the newest five.
            format!("SELECT {second} AS b, count(*) FROM iot.r GROUP BY b ORDER BY b DESC LIMIT 5"),
            grouped("2 days", ""),
            // Four rows, however fine the buckets.
            grouped("1 second", "WHERE time >= '2026-01-07'"),
            grouped("1 day", "WHERE time >= '2026-01-02' AND time < '2026-01-07'"),
            format!("EXPLAIN {}", grouped("1 day", "")),
        ] {
            answer(&session, &allowed).await.unwrap_or_else(|e| panic!("{allowed}: {e}"));
        }
        let made =
            "SELECT count(*) FROM time_buckets(INTERVAL '1 day', TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-09')";
        assert!(limit_of(answer(&session, made).await).contains("8 buckets"));
        // Off by default, except for `time_buckets`, whose rows come from nothing.
        let uncapped = session_with(session, &[("max_time_buckets", "0")]).await;
        assert!(answer(&uncapped, &filtered).await.is_ok());
        let year = |width: &str| {
            format!(
                "SELECT count(*) FROM time_buckets(INTERVAL '{width}', TIMESTAMP '2026-01-01', TIMESTAMP '2027-01-01')"
            )
        };
        assert!(limit_of(answer(&uncapped, &year("1 second")).await).contains("31536000 buckets, more than 10000000"));
        assert!(answer(&uncapped, &year("1 minute")).await.unwrap().contains("525600"));
        let raised = session_with(uncapped, &[("max_time_buckets", "32000000")]).await;
        assert!(answer(&raised, &year("1 second")).await.unwrap().contains("31536000"));
    }
}
