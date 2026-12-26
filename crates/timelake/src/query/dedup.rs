//! Dedup on read (spec 12): files that may hold the same `(series…, time)` are merged in key order
//! and only the newest write of each key is kept, so queries never see duplicates that compaction
//! hasn't removed yet.
//!
//! Every file is sorted by the key and free of duplicates on its own (a write keeps the last of
//! equal keys), so only files of one partition whose key bounds overlap can share a key. If another
//! program changed the table, the partition may not tell (see [`apart_in_time`]). Such files are read
//! with their commit rank as a constant column, split by a hash of the series (every copy of a key
//! lands in the same slice), each slice merged by `(series…, time, rank)`, and [`DedupExec`] keeps
//! the last row of each key in each slice.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch};
use arrow::compute::kernels::cmp::not_distinct;
use arrow::compute::{and, concat_batches, filter_record_batch};
use arrow::datatypes::{Field, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, LexOrdering, OrderingRequirements, PhysicalExpr, PhysicalSortExpr, conjunction,
};
use datafusion::physical_plan::execution_plan::apply_expression_roots;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{
    ChildFilterDescription, ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
    PushedDown,
};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties, SendableRecordBatchStream,
    StatisticsArgs,
};
use futures::StreamExt;

use super::stats::field_id;
use crate::table::{LiveEntry, Table};
use crate::write::file_partition;

/// The column that carries each file's commit rank in a deduplicated scan (dropped before output).
pub(super) const RANK: &str = "__timelake_rank";

/// `files` (indices) in sets that have no time in common: by partition, or by their bounds if
/// [the partitions don't tell](Table::partitions_tell_times). Files that may have rows without a time are in one set then.
pub(super) fn apart_in_time(table: &Table, files: &[LiveEntry]) -> Vec<Vec<usize>> {
    if table.partitions_tell_times() {
        let mut partitions: BTreeMap<Option<i32>, Vec<usize>> = BTreeMap::new();
        for (i, f) in files.iter().enumerate() {
            partitions.entry(file_partition(&f.data_file)).or_default().push(i);
        }
        return partitions.into_values().collect();
    }
    let mut spans: Vec<_> = files.iter().map(|f| times(table, f)).zip(0..).collect();
    spans.sort_unstable();
    let mut sets: Vec<Vec<usize>> = vec![];
    let mut end = i64::MIN;
    for ((start, last), i) in spans {
        match sets.last_mut() {
            Some(set) if start <= end => set.push(i),
            _ => sets.push(vec![i]),
        }
        end = end.max(last);
    }
    sets
}

/// Groups of two or more `files` (indices) that may hold rows with the same key: files that aren't
/// [apart in time](apart_in_time) and that may share values of every key column. A file in no group shares no key.
pub(super) fn overlapping_groups(table: &Table, files: &[LiveEntry]) -> DfResult<Vec<Vec<usize>>> {
    let schema = table.schema();
    let keys = table.contract().sort_columns();
    let column = |key: &String| {
        let i = schema.index_of(key)?;
        Ok((field_id(&schema, i), schema.field(i).is_nullable()))
    };
    let columns = keys.iter().map(column).collect::<DfResult<Vec<_>>>()?;
    if columns.is_empty() {
        return Ok(vec![]);
    }
    let mut parent: Vec<usize> = (0..files.len()).collect();
    for mut members in apart_in_time(table, files) {
        // Sweep in order of the earliest time: a file can only overlap the files still open.
        let span = |i: usize| times(table, &files[i]);
        members.sort_by_key(|&i| span(i));
        let mut open: Vec<usize> = vec![];
        for &i in &members {
            let (start, _) = span(i);
            open.retain(|&j| span(j).1 >= start);
            for &j in &open {
                if columns.iter().all(|&column| may_share_values(&files[i], &files[j], column)) {
                    union(&mut parent, i, j);
                }
            }
            open.push(i);
        }
    }
    let mut groups: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for i in 0..files.len() {
        groups.entry(find(&mut parent, i)).or_default().push(i);
    }
    Ok(groups.into_values().filter(|g| g.len() > 1).collect())
}

/// The bounds of `f`'s time column (the widest where its manifest entry lacks them).
pub(super) fn time_span(table: &Table, f: &LiveEntry) -> (i64, i64) {
    let (lo, hi) = table.time_field_id().map_or((None, None), |id| f.time_bounds(id));
    (lo.unwrap_or(i64::MIN), hi.unwrap_or(i64::MAX))
}

/// The times that rows of `f` can share with rows of other files: its bounds, or all if some of its rows
/// [may have no time](may_lack_times). Bounds leave these rows out, and any other such file can have another version of them.
fn times(table: &Table, f: &LiveEntry) -> (i64, i64) {
    if may_lack_times(table, f) { (i64::MIN, i64::MAX) } else { time_span(table, f) }
}

/// Whether rows of the file may have no time: the table allows it, and the file's manifest entry doesn't say that none is
/// null.
pub(super) fn may_lack_times(table: &Table, f: &LiveEntry) -> bool {
    let schema = table.schema();
    let time = table.contract().time_column.as_ref().and_then(|time| schema.field_with_name(time).ok());
    time.is_some_and(Field::is_nullable) && table.time_field_id().is_some_and(|id| may_have_nulls(f, id))
}

/// Whether the file's manifest entry doesn't say that no row has a null in the column.
fn may_have_nulls(f: &LiveEntry, id: i32) -> bool {
    f.data_file.null_value_counts().get(&id) != Some(&0)
}

/// Whether two files may have the same value in a column, given by its id and whether it can be null: their bounds overlap
/// or can't be compared, as with a NaN in one of them, or both may have nulls. These are equal in a key, and bounds leave
/// them out.
fn may_share_values(a: &LiveEntry, b: &LiveEntry, (id, nullable): (Option<i32>, bool)) -> bool {
    let Some(id) = id else { return true };
    if nullable && may_have_nulls(a, id) && may_have_nulls(b, id) {
        return true;
    }
    let before = |x: &LiveEntry, y: &LiveEntry| match (x.bounds(id).1, y.bounds(id).0) {
        (Some(hi), Some(lo)) => hi < lo,
        _ => false,
    };
    !before(a, b) && !before(b, a)
}

fn find(parent: &mut [usize], mut i: usize) -> usize {
    while parent[i] != i {
        parent[i] = parent[parent[i]];
        i = parent[i];
    }
    i
}

fn union(parent: &mut [usize], a: usize, b: usize) {
    let (ra, rb) = (find(parent, a), find(parent, b));
    parent[ra.max(rb)] = ra.min(rb);
}

/// The fewest values `filters` (all must hold) allow for one of the `series` columns: `col = literal` or
/// `col IN (literals…)`. `None` if no filter pins a series column.
pub(super) fn series_values(filters: &[Expr], series: &[String]) -> Option<usize> {
    let pinned = |e: &Expr| match e {
        Expr::BinaryExpr(b) if b.op == Operator::Eq => match (b.left.as_ref(), b.right.as_ref()) {
            (Expr::Column(c), Expr::Literal(..)) | (Expr::Literal(..), Expr::Column(c)) => {
                series.contains(&c.name).then_some(1)
            }
            _ => None,
        },
        Expr::InList(l) if !l.negated && l.list.iter().all(|v| matches!(v, Expr::Literal(..))) => {
            matches!(l.expr.as_ref(), Expr::Column(c) if series.contains(&c.name)).then_some(l.list.len())
        }
        _ => None,
    };
    filters.iter().flat_map(split_conjunction).filter_map(pinned).min()
}

/// Which rows [`DedupExec`] returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Keep {
    /// The newest write of each key: the deduplicated rows.
    Latest,
    /// The older copies of each key (strategy keys-first: what a later scan must leave out).
    Older,
    /// Every row: only the series order (for the signal aggregates without dedup).
    All,
}

/// How [`DedupExec`] splits rows into slices, its output partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Split {
    /// How many slices.
    pub slices: usize,
    /// What the hash that picks a row's slice is of.
    pub by: SplitBy,
}

/// What [`DedupExec`] hashes to pick a row's slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SplitBy {
    /// The series: each series whole in one slice, sorted by time. Without a series key, all rows are one series, and
    /// the other slices have none.
    Series,
    /// The whole key, series and time: every core busy when a query reads few series.
    Key,
}

/// The part of `ordering` that holds for groups. Files, sorts, and merges order a float column by its bits, all rows of
/// `-0.0` before those of `0.0`, but a group has both: the columns after it would start again inside a group, and an
/// aggregation over sorted input would return that group twice (#302). So the order ends with the first float column.
pub(super) fn order_of_groups(schema: &SchemaRef, ordering: LexOrdering) -> LexOrdering {
    let float = |sort: &PhysicalSortExpr| sort.expr.data_type(schema).is_ok_and(|t| t.is_floating());
    let end = ordering.iter().position(float).map_or(ordering.len(), |i| i + 1);
    LexOrdering::new(ordering.iter().take(end).cloned()).unwrap_or(ordering)
}

/// Rows in the order `ordering`, or in none, whatever a filter says about them. `level = 0` keeps rows of `-0.0` and of
/// `0.0`, and DataFusion then takes `level` for constant. It leaves it out of a merge, whose inputs aren't sorted without
/// it, and out of a sort, whose rows then come with both zeros mixed (#343).
#[derive(Debug)]
pub(super) struct InOrder {
    input: Arc<dyn ExecutionPlan>,
    /// The order in which the rows of each partition come.
    ordering: Option<LexOrdering>,
    properties: Arc<PlanProperties>,
}

impl InOrder {
    /// The partitions are those of the `input`. With another one, it has to be made anew: the optimizer can put an input
    /// with more partitions in its place, and rows in partitions that nobody knows of are lost.
    pub(super) fn new(input: Arc<dyn ExecutionPlan>, ordering: Option<LexOrdering>) -> Self {
        let eq = EquivalenceProperties::new_with_orderings(input.schema(), ordering.clone());
        let properties = PlanProperties::new(
            eq,
            input.properties().output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self { input, ordering, properties: Arc::new(properties) }
    }
}

impl DisplayAs for InOrder {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InOrder")
    }
}

impl ExecutionPlan for InOrder {
    fn name(&self) -> &'static str {
        "InOrder"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.swap_remove(0), self.ordering.clone())))
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.ordering.clone().map(OrderingRequirements::from)]
    }

    /// It hands on rows as they come, but doesn't say so if it says nothing of their order: the optimizer would move the
    /// sort above it below, where a column that a filter fixes counts as constant.
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![self.ordering.is_some()]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let [here, below] =
            [&self.properties, self.input.properties()].map(|p| p.output_partitioning().partition_count());
        if here != below {
            return internal_err!("InOrder has {here} partitions, and its input {below}");
        }
        self.input.execute(partition, context)
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DfResult<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }

    /// Takes every filter. A sort puts one that its input refuses in between, and would then take the column for
    /// constant after all.
    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> DfResult<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let refused = result.parent_filters.iter().filter(|f| matches!(f.all(), PushedDown::No));
        let refused: Vec<_> = refused.map(|f| f.filter.clone()).collect();
        let filters = vec![PushedDown::Yes; result.parent_filters.len()];
        if refused.is_empty() {
            return Ok(FilterPushdownPropagation { filters, updated_node: None });
        }
        let input = Arc::new(FilterExec::try_new(conjunction(refused), self.input.clone())?);
        let node = Arc::new(Self::new(input, self.ordering.clone()));
        Ok(FilterPushdownPropagation { filters, updated_node: Some(node) })
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        Ok(input_stats[0].clone())
    }
}

/// Keeps the newest write of each key. Its input is sorted by the key and the commit rank (each
/// partition on its own); it splits the rows into `slices` by a hash of the series (of the key,
/// without a series), so every copy of a key lands in the same slice, merges each slice in order
/// and keeps the last row of each key. `keys` are `(series…, time)`.
///
/// The split is built here, not left to the optimizer: DataFusion would replace an order-preserving
/// repartition with a plain one and a full sort of each slice unless `prefer_existing_sort` is on.
#[derive(Debug)]
pub(super) struct DedupExec {
    input: Arc<dyn ExecutionPlan>,
    /// The order-preserving hash split of `input`, shared by the output partitions.
    split: Arc<RepartitionExec>,
    /// Key column indices in the input schema.
    keys: Vec<usize>,
    ordering: LexOrdering,
    split_by: SplitBy,
    keep: Keep,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DedupExec {
    /// `ordering` is the input's sort order, the key columns `keys` first.
    pub(super) fn try_new(
        input: Arc<dyn ExecutionPlan>,
        keys: Vec<usize>,
        ordering: LexOrdering,
        split: Split,
        keep: Keep,
    ) -> DfResult<Self> {
        let schema = input.schema();
        // Copies share the series, so splitting by it alone is enough, and leaves each series whole
        // in one slice, sorted by time: what windows and groups by series need downstream. When a
        // query reads only a few series, splitting by the whole key keeps every core busy.
        let by = if split.by == SplitBy::Series { &keys[..keys.len() - 1] } else { &keys[..] };
        let hash = by.iter().map(|&k| Arc::new(Column::new(schema.field(k).name(), k)) as Arc<dyn PhysicalExpr>);
        let partitioning = Partitioning::Hash(hash.collect(), split.slices.max(1));
        let order = order_of_groups(&schema, ordering.clone());
        // Without floats in the order, a key that a filter fixes is constant: leaving it out makes the merge cheaper.
        let floats = order != ordering;
        let sorted = if floats { Arc::new(InOrder::new(input.clone(), Some(ordering.clone()))) } else { input.clone() };
        let repartition = Arc::new(RepartitionExec::try_new(sorted, partitioning.clone())?.with_preserve_order());
        let eq = EquivalenceProperties::new_with_orderings(schema, [order]);
        let properties =
            Arc::new(PlanProperties::new(eq, partitioning, EmissionType::Incremental, Boundedness::Bounded));
        let split_by = split.by;
        Ok(Self {
            input,
            split: repartition,
            keys,
            ordering,
            split_by,
            keep,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// Whether each series' rows are all in one slice, in the order of their time.
    pub(super) fn keeps_series_whole(&self) -> bool {
        self.split_by == SplitBy::Series
    }
}

impl DisplayAs for DedupExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let schema = self.input.schema();
        let keys: Vec<&str> = self.keys.iter().map(|&k| schema.field(k).name().as_str()).collect();
        let slices = self.properties.output_partitioning().partition_count();
        let keep = match self.keep {
            Keep::Latest => "last",
            Keep::Older => "older copies",
            Keep::All => "every row",
        };
        write!(f, "DedupExec: keep {keep} of [{}], {slices} slices by hash", keys.join(", "))
    }
}

impl ExecutionPlan for DedupExec {
    fn name(&self) -> &'static str {
        "DedupExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![Some(OrderingRequirements::from(self.ordering.clone()))]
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
        let split = Split { slices: self.properties.output_partitioning().partition_count(), by: self.split_by };
        let (keys, ordering, keep) = (self.keys.clone(), self.ordering.clone(), self.keep);
        Ok(Arc::new(Self::try_new(children.swap_remove(0), keys, ordering, split, keep)?))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        apply_expression_roots(self.ordering.iter().map(|sort| &sort.expr), f)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        let schema = self.input.schema();
        let mut state = match self.keep {
            Keep::Latest => State::Latest(LastOfKey { keys: self.keys.clone(), held: None }),
            Keep::Older => State::Older(OlderCopies { keys: self.keys.clone(), last: None }),
            Keep::All => State::All,
        };
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let input = self.split.execute(partition, context)?.map(Some).chain(futures::stream::once(async { None }));
        let output = input.filter_map(move |item| {
            let timer = baseline.elapsed_compute().timer();
            let out = match item {
                Some(Ok(batch)) => state.push(&batch).transpose(),
                Some(Err(e)) => Some(Err(e)),
                None => state.finish().map(Ok),
            };
            timer.done();
            if let Some(Ok(batch)) = &out {
                baseline.record_output(batch.num_rows());
            }
            futures::future::ready(out)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DfResult<FilterDescription> {
        // A filter on the key alone keeps or drops every copy of a row together, so it can run
        // before dedup (and prune row groups); any other filter must see only the newest copy.
        let keys: HashSet<usize> = self.keys.iter().copied().collect();
        let child = ChildFilterDescription::from_child_with_allowed_indices(&parent_filters, keys, &self.input)?;
        Ok(FilterDescription::new().with_child(child))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        Ok(Arc::new(match self.keep {
            // Nobody knows how many older copies there are. With the input's counts, an upper bound that is normally far
            // too high, DataFusion would turn the join of keys-first around and hold the rows of the scan in memory.
            Keep::Older => Statistics::new_unknown(&self.schema()),
            // Fewer rows than the input: the counts are an upper bound.
            Keep::Latest | Keep::All => Statistics::clone(&input_stats[0]).to_inexact(),
        }))
    }
}

/// The streaming state of a [`DedupExec`] partition.
enum State {
    Latest(LastOfKey),
    Older(OlderCopies),
    All,
}

impl State {
    fn push(&mut self, batch: &RecordBatch) -> DfResult<Option<RecordBatch>> {
        match self {
            Self::Latest(s) => s.push(batch),
            Self::Older(s) => s.push(batch),
            Self::All => Ok(Some(batch.clone())),
        }
    }

    fn finish(&mut self) -> Option<RecordBatch> {
        match self {
            Self::Latest(s) => s.finish(),
            // The last row seen has no newer copy.
            Self::Older(_) | Self::All => None,
        }
    }
}

/// The older copies of each key: every row followed by a row with the same key.
struct OlderCopies {
    keys: Vec<usize>,
    /// The previous batch's last row, until the next batch shows whether it has a newer copy.
    last: Option<RecordBatch>,
}

impl OlderCopies {
    fn push(&mut self, batch: &RecordBatch) -> DfResult<Option<RecordBatch>> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let mut out = vec![];
        if let Some(last) = self.last.replace(batch.slice(n - 1, 1))
            && same_keys(&self.keys, &last, &batch.slice(0, 1))?.value(0)
        {
            out.push(last);
        }
        if n > 1 {
            let same = same_keys(&self.keys, &batch.slice(0, n - 1), &batch.slice(1, n - 1))?;
            if same.true_count() > 0 {
                out.push(filter_record_batch(&batch.slice(0, n - 1), &same)?);
            }
        }
        match out.len() {
            0 => Ok(None),
            1 => Ok(out.pop()),
            _ => Ok(Some(concat_batches(&batch.schema(), &out)?)),
        }
    }
}

/// The streaming state of [`DedupExec`]. Each batch keeps the last of equal keys within it; the
/// previous batch is held back until the next one shows whether its last row has a newer copy.
/// Without copies (the common case) batches pass through unchanged.
struct LastOfKey {
    keys: Vec<usize>,
    held: Option<RecordBatch>,
}

impl LastOfKey {
    /// The held-back batch, now that `batch` follows it (minus its last row if `batch` starts with
    /// a newer copy of that row's key).
    fn push(&mut self, batch: &RecordBatch) -> DfResult<Option<RecordBatch>> {
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let current = self.last_of_each_key(batch)?;
        let out = match self.held.replace(current) {
            None => None,
            Some(held) => {
                let n = held.num_rows();
                let next = self.held.as_ref().map(|b| b.slice(0, 1));
                let superseded = next.map(|next| same_keys(&self.keys, &held.slice(n - 1, 1), &next)).transpose()?;
                let held = if superseded.is_some_and(|s| s.value(0)) { held.slice(0, n - 1) } else { held };
                (held.num_rows() > 0).then_some(held)
            }
        };
        Ok(out)
    }

    /// The last batch, at the end of the input.
    fn finish(&mut self) -> Option<RecordBatch> {
        self.held.take()
    }

    /// `batch` without rows whose next row has the same key (the batch itself if there are none).
    fn last_of_each_key(&self, batch: &RecordBatch) -> DfResult<RecordBatch> {
        let n = batch.num_rows();
        if n < 2 {
            return Ok(batch.clone());
        }
        let same = same_keys(&self.keys, &batch.slice(0, n - 1), &batch.slice(1, n - 1))?;
        if same.true_count() == 0 {
            return Ok(batch.clone());
        }
        let keep: BooleanArray = same.iter().map(|s| Some(s != Some(true))).chain([Some(true)]).collect();
        Ok(filter_record_batch(batch, &keep)?)
    }
}

/// Row by row, whether `a` and `b` (as long) have the same `keys`; nulls equal nulls.
fn same_keys(keys: &[usize], a: &RecordBatch, b: &RecordBatch) -> DfResult<BooleanArray> {
    let mut same: Option<BooleanArray> = None;
    for &k in keys {
        let column = not_distinct(a.column(k), b.column(k))?;
        same = Some(match same {
            Some(s) => and(&s, &column)?,
            None => column,
        });
    }
    Ok(same.unwrap_or_else(|| BooleanArray::from(vec![true; a.num_rows()])))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int32Array, StringArray, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Float64Type, Schema};

    use super::*;

    fn batch(keys: &[i32], tags: &[&str]) -> RecordBatch {
        let schema =
            Schema::new(vec![Field::new("k", DataType::Int32, false), Field::new("tag", DataType::Utf8, false)]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(keys.to_vec())), Arc::new(StringArray::from(tags.to_vec()))],
        )
        .unwrap()
    }

    fn tags(batches: &[RecordBatch]) -> Vec<String> {
        batches
            .iter()
            .flat_map(|b| {
                let t = b.column(1).as_any().downcast_ref::<StringArray>().unwrap().clone();
                (0..t.len()).map(move |i| t.value(i).to_string())
            })
            .collect()
    }

    /// Two writes of one time without a series are versions of one row, whichever other series their files have. The
    /// bounds of these say nothing of the nulls.
    #[tokio::test]
    async fn older_versions_without_a_series_go() {
        use crate::testing::{T0, answer, faulty_lake, no_maintenance, opts, schema};

        let (lake, _store) = faulty_lake();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for (other, value) in [(1, 1.0), (5, 2.0)] {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(TimestampMicrosecondArray::from(vec![T0; 2]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![None, Some(other)])),
                Arc::new(Float64Array::from(vec![value; 2])),
            ];
            let rows = RecordBatch::try_new(Arc::new(schema()), columns).unwrap();
            t = t.append(&[rows], no_maintenance()).await.unwrap().0;
        }
        for strategy in ["merge", "keys-first"] {
            let session = crate::Session::new(lake.clone());
            session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
            let found = answer(&session, "SELECT device, value FROM iot.r ORDER BY device NULLS FIRST").await.unwrap();
            let rows: Vec<_> =
                found.lines().skip(3).map(|row| row.replace(' ', "")).filter(|row| row.contains('|')).collect();
            assert_eq!(rows, ["||2.0|", "|1|1.0|", "|5|2.0|"], "{strategy}");
        }
    }

    /// The same for a series whose number is NaN, which bounds leave out, too.
    #[tokio::test]
    async fn older_versions_of_a_series_that_is_nan_go() {
        use crate::testing::{T0, answer, batch, faulty_lake, no_maintenance, opts, schema};

        let (lake, _store) = faulty_lake();
        let options = crate::TableOptions { series_key: vec!["value".into()], ..opts() };
        let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
        for (version, other) in [(1, 1.0), (2, 5.0)] {
            t = t.append(&[batch(&[(T0, version, other), (T0, version, f64::NAN)])], no_maintenance()).await.unwrap().0;
        }
        for strategy in ["merge", "keys-first"] {
            let session = crate::Session::new(lake.clone());
            session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
            let found = answer(&session, "SELECT value, device FROM iot.r ORDER BY value").await.unwrap();
            let rows: Vec<_> =
                found.lines().skip(3).map(|row| row.replace(' ', "")).filter(|row| row.contains('|')).collect();
            assert_eq!(rows, ["|1.0|1|", "|5.0|2|", "|NaN|2|"], "{strategy}");
        }
    }

    /// The same if the rows come from a source that takes no filters.
    #[tokio::test]
    async fn a_sort_keeps_a_float_that_a_refused_filter_fixes() {
        use arrow::array::{AsArray, Float64Array};
        use arrow::datatypes::Float64Type;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::physical_expr::expressions::{binary, col, lit};
        use datafusion::physical_optimizer::PhysicalOptimizerRule;
        use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
        use datafusion::physical_plan::{collect, sorts::sort::SortExec};
        use timelake_format::rows::ASCENDING;

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Float64, false),
            Field::new("time", DataType::Int32, false),
        ]));
        let zeros = Float64Array::from_iter_values((0..100).map(|i| if i % 2 == 0 { 0.0 } else { -0.0 }));
        let times = Int32Array::from_iter_values((0..100).map(|i| i / 2));
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(zeros), Arc::new(times)]).unwrap();
        let source = MemorySourceConfig::try_new_exec(&[vec![rows]], schema.clone(), None).unwrap();
        let by = ["value", "time"].map(|c| PhysicalSortExpr::new(col(c, &schema).unwrap(), ASCENDING));
        let sort = SortExec::new(LexOrdering::new(by).unwrap(), Arc::new(InOrder::new(source, None)));
        let zero = binary(col("value", &schema).unwrap(), Operator::Eq, lit(0.0), &schema).unwrap();
        let plan = Arc::new(FilterExec::try_new(zero, Arc::new(sort)).unwrap());

        let state = datafusion::prelude::SessionContext::new().state();
        let plan = FilterPushdown::new().optimize(plan, state.config_options()).unwrap();
        let sorted = collect(plan, state.task_ctx()).await.unwrap();
        let values = sorted.iter().flat_map(|b| b.column(0).as_primitive::<Float64Type>().values().to_vec());
        let negative: Vec<bool> = values.map(f64::is_sign_negative).collect();
        assert_eq!(negative, [[true; 50], [false; 50]].concat());
    }

    /// Files in no order are sorted by the key. A filter that keeps both zeros of a float in it must not take it out.
    #[tokio::test]
    async fn copies_at_both_zeros_go_in_files_without_an_order() {
        use crate::testing::{T0, answer, append_unsorted, batch as rows, faulty_lake, opts, schema};

        let (lake, _store) = faulty_lake();
        let mut options = opts();
        options.series_key = vec!["value".into()];
        let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
        let day = i32::try_from(T0 / crate::query::time::DAY_MICROS).unwrap();
        for device in [1, 2] {
            let both = |i: i64| [(T0 + i, device, 0.0), (T0 + i, device, -0.0), (T0 + i, device, 1.0)];
            t = append_unsorted(&t, Some(day), rows(&(0..400).flat_map(both).collect::<Vec<_>>())).await;
        }
        let session = crate::Session::new(lake.clone());
        for (setting, partitions) in [("merge", 1), ("merge", 4), ("keys-first", 4)] {
            session.sql(&format!("SET timelake.read_dedup_strategy = '{setting}'")).await.unwrap();
            session.sql(&format!("SET datafusion.execution.target_partitions = {partitions}")).await.unwrap();
            for (filter, count) in [("", 1200), ("WHERE value = 0", 800), ("WHERE value = 0 AND device < 5", 800)] {
                let sql = format!("SELECT count(*) AS n, sum(device) AS s FROM iot.r {filter}");
                let expected = format!("| {count} | {} |", 2 * count);
                let found = answer(&session, &sql).await.unwrap();
                assert!(found.contains(&expected), "{setting}, {partitions}, {sql}:\n{found}");
            }
        }
    }

    /// Files in no order are sorted by the key, and DataFusion can read them in more partitions than there are files. All
    /// rows count, each once, and of two copies the one that was written last.
    #[tokio::test]
    async fn every_row_comes_once_in_more_partitions_than_files() {
        use arrow::datatypes::{Int32Type, TimestampMicrosecondType};

        use crate::testing::{T0, append_unsorted, batch as rows, faulty_lake, opts, schema};

        const TIMES: i64 = 400;
        let (lake, _store) = faulty_lake();
        let options = crate::TableOptions { series_key: vec!["value".into()], ..opts() };
        let mut t = lake.create_table("iot.r", &schema(), options).await.unwrap();
        let day = i32::try_from(T0 / crate::query::time::DAY_MICROS).unwrap();
        for device in [1, 2] {
            // Each file has a copy of half of the other one's readings.
            let times = (0..TIMES).rev().map(|i| i + i64::from(device - 1) * TIMES / 2);
            let readings: Vec<_> = times.flat_map(|i| [(T0 + i, device, 1.5), (T0 + i, device, 2.5)]).collect();
            t = append_unsorted(&t, Some(day), rows(&readings)).await;
        }
        let device = |i: i64| if i < TIMES / 2 { 1 } else { 2 };
        let expected = |i: i64| [1.5, 2.5].map(|value: f64| (T0 + i, device(i), value.to_bits()));
        let expected: Vec<_> = (0..TIMES * 3 / 2).flat_map(expected).collect();
        for (strategy, partitions) in [("merge", 1), ("merge", 2), ("merge", 3), ("merge", 16), ("keys-first", 16)] {
            let mut config = crate::Session::config().with_target_partitions(partitions).with_batch_size(16);
            config.options_mut().optimizer.repartition_file_min_size = 0;
            let session = crate::Session::with_config(lake.clone(), config);
            session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
            let found = session.sql("SELECT * FROM iot.r").await.unwrap().collect().await.unwrap();
            let mut readings = vec![];
            for rows in &found {
                let times = rows["time"].as_primitive::<TimestampMicrosecondType>().values();
                let devices = rows["device"].as_primitive::<Int32Type>().values();
                let values = rows["value"].as_primitive::<Float64Type>().values();
                let rows = times.iter().zip(devices).zip(values);
                readings.extend(rows.map(|((time, device), value)| (*time, *device, value.to_bits())));
            }
            readings.sort_unstable();
            assert!(readings == expected, "{strategy}, {partitions}: {} of {} rows", readings.len(), expected.len());
        }
    }

    /// The optimizer can change how many partitions the input of an operator has.
    #[tokio::test]
    async fn rows_come_once_from_inputs_with_other_partitions() {
        use datafusion::physical_expr::expressions::col;
        use timelake_format::rows::ASCENDING;

        use crate::testing::{assert_rows_once, in_partitions, readings};

        let rows = readings(200);
        let by = ["value", "time"].map(|c| PhysicalSortExpr::new(col(c, &rows.schema()).unwrap(), ASCENDING));
        let ordering = LexOrdering::new(by).unwrap();
        for ordering in [None, Some(ordering.clone())] {
            let operator = InOrder::new(in_partitions(&rows, 3), ordering);
            assert_rows_once(Arc::new(operator), &rows).await;
        }
        for by in [SplitBy::Series, SplitBy::Key] {
            for keep in [Keep::Latest, Keep::All] {
                let split = Split { slices: 4, by };
                let operator = DedupExec::try_new(in_partitions(&rows, 3), vec![2, 0], ordering.clone(), split, keep);
                assert_rows_once(Arc::new(operator.unwrap()), &rows).await;
            }
        }
    }

    /// If it had partitions of an input that it doesn't have any more, it would lose rows without a word.
    #[tokio::test]
    async fn partitions_that_the_input_does_not_have_are_an_error() {
        use crate::testing::{in_partitions, readings};

        let rows = readings(20);
        let InOrder { ordering, properties, .. } = InOrder::new(in_partitions(&rows, 2), None);
        let changed = InOrder { input: in_partitions(&rows, 3), ordering, properties };
        let error = changed.execute(0, Arc::new(TaskContext::default())).err().unwrap().to_string();
        assert!(error.contains("InOrder has 2 partitions, and its input 3"), "{error}");
    }

    /// Another engine's file can say that it is in the order of the key and still hold a reading twice. Next to other
    /// copies, one of them counts, whichever strategy finds them.
    #[tokio::test]
    async fn a_file_that_holds_a_reading_twice_keeps_one() {
        use crate::testing::{T0, append_mistagged, batch as rows, faulty_lake, no_maintenance, opts, schema};

        let twice = rows(&[(T0, 1, 1.0), (T0, 1, 2.0), (T0 + 5, 1, 3.0), (T0 + 5, 1, 4.0), (T0 + 7, 1, 5.0)]);
        let once = rows(&[(T0 + 5, 1, 6.0), (T0 + 9, 1, 7.0)]);
        for twice_first in [true, false] {
            let t = faulty_lake().0.create_table("iot.r", &schema(), opts()).await.unwrap();
            let days = timelake_format::rows::sort_and_split(&t.schema(), t.contract(), std::slice::from_ref(&once), 0)
                .unwrap();
            let t = if twice_first {
                let t = append_mistagged(&t, days[0].0, twice.clone(), "device").await;
                t.append(std::slice::from_ref(&once), no_maintenance()).await.unwrap().0
            } else {
                let (t, _) = t.append(std::slice::from_ref(&once), no_maintenance()).await.unwrap();
                append_mistagged(&t, days[0].0, twice.clone(), "device").await
            };
            for strategy in ["merge", "keys-first"] {
                let session = crate::Session::new(t.lake().clone());
                session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
                // The other file was inserted later, whichever was committed first.
                let newest = "SELECT value FROM iot.r ORDER BY time";
                assert_eq!(values(&session, newest).await, [2.0, 6.0, 5.0, 7.0], "{twice_first}, {strategy}");
                let older = "SELECT value FROM iot.r WHERE value < 5 ORDER BY time";
                assert_eq!(values(&session, older).await, [2.0], "{twice_first}, {strategy}");
            }
        }
    }

    /// The sort order of a table is the series and the time. Another engine's file that names it can have the newer copy of
    /// a reading before the older one. The newer one counts, for queries and for compaction, and when the file lies alone.
    #[tokio::test]
    async fn the_newer_copy_counts_in_any_order_of_another_engines_file() {
        use timelake_format::rows::with_ingest_time;

        use crate::testing::{T0, append_by_sort_order, batch as rows, faulty_lake, no_maintenance, opts, schema};
        use crate::{MaintainOptions, Session};

        let written = |readings: &[(i64, i32, f64)], at| with_ingest_time(&rows(readings), "_ingest_ts", at).unwrap();
        let (newer, older) = (written(&[(T0, 1, 2.0)], T0 + 20), written(&[(T0, 1, 1.0)], T0 + 10));
        let next = [written(&[(T0 + 5, 1, 1.0)], T0 + 10), written(&[(T0 + 5, 1, 2.0)], T0 + 20)];
        let file = arrow::compute::concat_batches(newer.schema_ref(), [&newer, &older, &next[0], &next[1]]).unwrap();
        for beside in [false, true] {
            let t = faulty_lake().0.create_table("iot.r", &schema(), opts()).await.unwrap();
            let days = timelake_format::rows::sort_and_split(&t.schema(), t.contract(), std::slice::from_ref(&file), 0)
                .unwrap();
            let mut t = append_by_sort_order(&t, days[0].0, file.clone()).await;
            if beside {
                t = t.append(&[rows(&[(T0 + 1, 1, 2.0), (T0 + 9, 1, 2.0)])], no_maintenance()).await.unwrap().0;
            }
            let answer = vec![2.0; if beside { 4 } else { 2 }];
            for maintained in [false, true] {
                if maintained {
                    // Nothing in the manifest says that the file has copies. Alone, it stays.
                    let report = t.maintain(MaintainOptions::default()).await.unwrap().1;
                    assert_eq!(report.files_rewritten, if beside { 2 } else { 0 });
                }
                for strategy in ["merge", "keys-first"] {
                    let session = Session::new(t.lake().clone());
                    session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
                    for sql in [
                        "SELECT value FROM iot.r ORDER BY device, time",
                        "SELECT value FROM iot.r WHERE value > 0",
                        "SELECT value FROM iot.r ORDER BY time DESC LIMIT 10",
                    ] {
                        let what = format!("beside {beside}, maintained {maintained}, {strategy}: {sql}");
                        assert_eq!(values(&session, sql).await, answer, "{what}");
                    }
                    let older = values(&session, "SELECT value FROM iot.r WHERE value < 2").await;
                    assert!(older.is_empty(), "beside {beside}, maintained {maintained}, {strategy}");
                }
            }
        }
    }

    /// Another program can switch `timelake.dedup` off and on again (#360). A file that was written in between says that it
    /// can hold a reading twice, and queries remove the older copy, also if the file lies alone.
    #[tokio::test]
    async fn a_file_written_while_dedup_was_off_counts_each_reading_once() {
        use timelake_format::Contract;

        use crate::Session;
        use crate::testing::{T0, append_sorted, batch as rows, faulty_lake, opts, schema};

        let twice = rows(&[(T0, 1, 1.0), (T0, 1, 2.0), (T0 + 5, 1, 1.0), (T0 + 5, 1, 2.0), (T0 + 7, 1, 2.0)]);
        let t = faulty_lake().0.create_table("iot.r", &schema(), opts()).await.unwrap();
        let days =
            timelake_format::rows::sort_and_split(&t.schema(), t.contract(), std::slice::from_ref(&twice), 0).unwrap();
        let off = Contract { dedup: false, ..t.contract().clone() };
        let t = append_sorted(&t, days[0].0, twice, &off).await;
        for strategy in ["merge", "keys-first"] {
            let session = Session::new(t.lake().clone());
            session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
            for sql in
                ["SELECT value FROM iot.r ORDER BY device, time", "SELECT value FROM iot.r ORDER BY time DESC LIMIT 4"]
            {
                assert_eq!(values(&session, sql).await, [2.0, 2.0, 2.0], "{strategy}: {sql}");
            }
        }
    }

    /// The footers of 0.7.0's files don't say which columns the rows are sorted by. As long as no name of a key column has
    /// moved, nobody asks: such a table has the plans, the requests, and the compaction of one whose files say so.
    #[tokio::test]
    async fn files_of_older_versions_cost_nothing_more() {
        use crate::testing::{T0, append_sorted, batch as rows, faulty_lake, opts, reopen, schema};
        use crate::{MaintainOptions, Session};

        fn steps(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
            let below = plan.children().into_iter().flat_map(steps);
            std::iter::once(plan.name().to_string()).chain(below).collect()
        }

        let mut tables = vec![];
        for older in [false, true] {
            let (lake, store) = faulty_lake();
            let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            let mut contract = t.contract().clone();
            if older {
                contract.key_ids = None;
            }
            // Two files of the first day share a reading. The other days have a file each.
            for (day, from) in [(0, 0), (0, 5), (1, 0), (2, 0)] {
                let row = |i: i32| {
                    let time = T0 + i64::from(day) * crate::query::time::DAY_MICROS + i64::from(i);
                    (time, 1, f64::from(day * 10 + i))
                };
                let batch = rows(&(from..from + 6).map(row).collect::<Vec<_>>());
                let days =
                    timelake_format::rows::sort_and_split(&t.schema(), &contract, std::slice::from_ref(&batch), 0)
                        .unwrap();
                t = append_sorted(&t, days[0].0, batch, &contract).await;
            }
            crate::flush().await;

            let mut seen = vec![];
            for strategy in ["merge", "keys-first"] {
                let session = Session::new(reopen(&store));
                session.sql(&format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
                for sql in ["SELECT value FROM iot.r ORDER BY time", "SELECT sum(value) FROM iot.r WHERE device = 1"] {
                    let before = store.gets();
                    let plan = session.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
                    seen.push((steps(&plan), values(&session, sql).await, store.gets() - before));
                }
            }
            let before = store.gets();
            let (t, first) = t.maintain(MaintainOptions::default()).await.unwrap();
            let (_, again) = t.maintain(MaintainOptions::default()).await.unwrap();
            assert_eq!((first.files_rewritten, again.files_rewritten), (2, 0), "only the files that share a reading");
            tables.push((seen, store.gets() - before));
        }
        assert_eq!(tables[0].0[0].1.len(), 23);
        assert_eq!(tables[0], tables[1]);
    }

    /// Strategy keys-first keeps the list of older copies in memory while it reads the rows, never the rows, however few
    /// columns the query needs.
    #[tokio::test]
    async fn keys_first_holds_only_the_older_copies() {
        use crate::Session;
        use crate::testing::{T0, batch as rows, faulty_lake, no_maintenance, opts, schema};

        fn held(plan: &Arc<dyn ExecutionPlan>) -> usize {
            let here = plan.metrics().and_then(|m| m.sum_by_name("build_input_rows")).map_or(0, |v| v.as_usize());
            here + plan.children().into_iter().map(held).sum::<usize>()
        }

        let (lake, _store) = faulty_lake();
        let mut t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let readings =
            |times: std::ops::Range<i64>, value: f64| rows(&times.map(|i| (T0 + i, 1, value)).collect::<Vec<_>>());
        for batch in [readings(0..1000, 1.0), readings(500..510, 2.0)] {
            (t, _) = t.append(&[batch], no_maintenance()).await.unwrap();
        }
        let session = Session::new(lake);
        session.sql("SET timelake.read_dedup_strategy = 'keys-first'").await.unwrap();
        for (sql, answer) in [
            ("SELECT value FROM iot.r", 1000),
            ("SELECT value FROM iot.r WHERE value > 1", 10),
            ("SELECT * FROM iot.r", 1000),
        ] {
            let plan = session.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
            let batches = datafusion::physical_plan::collect(plan.clone(), session.context().task_ctx()).await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), answer, "{sql}");
            assert_eq!(held(&plan), 10, "{sql}");
        }
    }

    /// The first column of the answer to `sql`.
    async fn values(session: &crate::Session, sql: &str) -> Vec<f64> {
        let batches = session.sql(sql).await.unwrap().collect().await.unwrap();
        batches.iter().flat_map(|b| b.column(0).as_primitive::<Float64Type>().values().to_vec()).collect()
    }

    /// A file another engine wrote, unsorted and repeating a key, is deduplicated on its own; a
    /// Timelake file next to it is read as it is.
    #[tokio::test]
    async fn an_unsorted_file_is_deduplicated_on_its_own() {
        use crate::testing::{T0, append_unsorted, batch as rows, faulty_lake, opts, schema};

        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let day =
            timelake_format::rows::sort_and_split(&t.schema(), t.contract(), &[rows(&[(T0, 1, 0.0)])], 0).unwrap()[0].0;
        let t = append_unsorted(&t, day, rows(&[(T0 + 5, 2, 1.0), (T0, 1, 2.0), (T0 + 5, 2, 3.0)])).await;
        let later = T0 + 2 * crate::query::time::DAY_MICROS;
        t.append(&[rows(&[(later, 1, 4.0)])], crate::append::AppendOptions::default()).await.unwrap();
        let session = crate::Session::new(lake.clone());
        let sql = "SELECT device, value FROM iot.r ORDER BY time, device";
        let out = session.sql(sql).await.unwrap().collect().await.unwrap();
        let values: Vec<f64> = out
            .iter()
            .flat_map(|b| b.column(1).as_any().downcast_ref::<arrow::array::Float64Array>().unwrap().values().to_vec())
            .collect();
        assert_eq!(values, [2.0, 3.0, 4.0]);
    }

    /// The older-copies mode returns exactly the rows the default mode drops.
    #[test]
    fn lists_the_older_copies_across_batches() {
        let mut state = State::Older(OlderCopies { keys: vec![0], last: None });
        let mut out = vec![];
        for b in [batch(&[1, 1, 2], &["a", "b", "c"]), batch(&[2, 3], &["d", "e"]), batch(&[3, 3], &["f", "g"])] {
            out.extend(state.push(&b).unwrap());
        }
        out.extend(state.finish());
        assert_eq!(tags(&out), ["a", "c", "e", "f"]);
    }

    /// Runs of equal keys that span batches keep their last row, wherever it is.
    #[test]
    fn keeps_the_last_row_of_each_key_across_batches() {
        let mut state = LastOfKey { keys: vec![0], held: None };
        let mut out = vec![];
        for b in
            [batch(&[1, 1, 2], &["a", "b", "c"]), batch(&[2, 3], &["d", "e"]), batch(&[3], &["f"]), batch(&[], &[])]
        {
            out.extend(state.push(&b).unwrap());
        }
        out.extend(state.finish());
        assert_eq!(tags(&out), ["b", "d", "f"]);
        // Nulls equal nulls, and a run can span a whole batch.
        let mut state = LastOfKey { keys: vec![0], held: None };
        let nullable = |keys: &[Option<i32>], tags: &[&str]| {
            let schema =
                Schema::new(vec![Field::new("k", DataType::Int32, true), Field::new("tag", DataType::Utf8, false)]);
            RecordBatch::try_new(
                Arc::new(schema),
                vec![Arc::new(Int32Array::from(keys.to_vec())), Arc::new(StringArray::from(tags.to_vec()))],
            )
            .unwrap()
        };
        let mut out = vec![];
        for b in
            [nullable(&[None, None], &["a", "b"]), nullable(&[None], &["c"]), nullable(&[None, Some(1)], &["d", "e"])]
        {
            out.extend(state.push(&b).unwrap());
        }
        out.extend(state.finish());
        assert_eq!(tags(&out), ["d", "e"]);
    }
}
