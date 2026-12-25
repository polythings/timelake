//! Rows in the order of their time, for the aggregates over runs of readings ([`super::runs`]) whose input isn't a scan
//! in series order ([`super::series_order`]): a subquery with `DISTINCT` or `GROUP BY`, a join, another table.
//!
//! [`InTimeOrder`] stands between such an aggregate and its input. Its plan, [`InTimeOrderExec`], asks for what the
//! aggregate needs: each group whole in one partition, and the rows in the order of the time. DataFusion adds the
//! repartitioning and the sort that are missing; the sort spills to disk at the memory limit. If the input is a scan in
//! series order after all (a hash join streams its larger side as it comes), it asks for nothing.
//!
//! It has a partition per core, some without rows if its input has fewer: DataFusion would deal the batches of fewer
//! partitions out to all cores in turns, and no core would have readings that follow each other.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use arrow::compute::SortOptions;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchemaRef, Statistics, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::{Distribution, LexRequirement, OrderingRequirements, PhysicalSortRequirement};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{CardinalityEffect, apply_expression_roots};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, EmptyRecordBatchStream, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PhysicalExpr, PlanProperties, SendableRecordBatchStream, StatisticsArgs,
};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion::prelude::Expr;

use super::asof::AsofJoinExec;
use super::dedup::DedupExec;

/// `input` as an aggregate over runs needs it: each of `groups` in the order of `time`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(super) struct InTimeOrder {
    pub(super) input: LogicalPlan,
    pub(super) time: Expr,
    /// Empty if there is one group, or if the aggregate has several sets of them.
    pub(super) groups: Vec<Expr>,
    /// The columns with the series of the rows, as far as they are known, that aren't in the groups: the time counts
    /// within each series, so that a group that has several shows it.
    pub(super) series: Vec<Expr>,
    /// Whether the rows are those of a scan in series order, joined with others.
    pub(super) over_scan: bool,
}

impl UserDefinedLogicalNodeCore for InTimeOrder {
    fn name(&self) -> &'static str {
        "InTimeOrder"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        std::iter::once(&self.time).chain(&self.groups).chain(&self.series).cloned().collect()
    }

    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        HashSet::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let order: Vec<String> = self.series.iter().chain([&self.time]).map(ToString::to_string).collect();
        let groups: Vec<String> = self.groups.iter().map(ToString::to_string).collect();
        write!(f, "InTimeOrder: {}, groups [{}]", order.join(", "), groups.join(", "))
    }

    fn with_exprs_and_inputs(&self, mut exprs: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> DfResult<Self> {
        if exprs.len() != 1 + self.groups.len() + self.series.len() || inputs.len() != 1 {
            return internal_err!("rows in the order of their time have one input, a time, groups, and a series");
        }
        let series = exprs.split_off(1 + self.groups.len());
        let groups = exprs.split_off(1);
        Ok(Self { input: inputs.swap_remove(0), time: exprs.swap_remove(0), groups, series, ..self.clone() })
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![output_columns.to_vec()])
    }
}

/// Plans an [`InTimeOrder`] as an [`InTimeOrderExec`].
#[derive(Debug)]
pub(super) struct InTimeOrderPlanner;

#[async_trait]
impl ExtensionPlanner for InTimeOrderPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<InTimeOrder>() else { return Ok(None) };
        let ([logical], [input]) = (logical_inputs, physical_inputs) else {
            return internal_err!("rows in the order of their time have one input");
        };
        let physical = |e: &Expr| planner.create_physical_expr(e, logical.schema(), session, planning_ctx);
        let needs = Needs {
            time: physical(&node.time)?,
            groups: node.groups.iter().map(physical).collect::<DfResult<_>>()?,
            series: node.series.iter().map(physical).collect::<DfResult<_>>()?,
            over_scan: node.over_scan,
            partitions: session.config().target_partitions(),
        };
        Ok(Some(Arc::new(InTimeOrderExec::new(Arc::clone(input), needs))))
    }
}

/// What an [`InTimeOrderExec`] is for: rows in the order of `time` within each of `groups`, and there in each `series`.
#[derive(Clone, Debug)]
struct Needs {
    time: Arc<dyn PhysicalExpr>,
    groups: Vec<Arc<dyn PhysicalExpr>>,
    series: Vec<Arc<dyn PhysicalExpr>>,
    over_scan: bool,
    /// How many partitions it has at least.
    partitions: usize,
}

/// Its input's rows, which it needs in the order of their time.
#[derive(Debug)]
struct InTimeOrderExec {
    input: Arc<dyn ExecutionPlan>,
    needs: Needs,
    /// Whether the input comes in series order, so that nothing has to be done.
    as_read: bool,
    properties: Arc<PlanProperties>,
}

impl InTimeOrderExec {
    fn new(input: Arc<dyn ExecutionPlan>, needs: Needs) -> Self {
        let as_read = needs.over_scan && in_series_order(input.as_ref());
        let mut properties = Arc::clone(input.properties());
        if properties.output_partitioning().partition_count() < needs.partitions {
            let partitioning = Partitioning::UnknownPartitioning(needs.partitions);
            properties = Arc::new(PlanProperties::clone(&properties).with_partitioning(partitioning));
        }
        Self { input, needs, as_read, properties }
    }

    /// The order it needs: that of the time in each series, or if the input has it already, group after group.
    fn order(&self) -> Option<LexRequirement> {
        let ascending = SortOptions { descending: false, nulls_first: false };
        let time = PhysicalSortRequirement::new(Arc::clone(&self.needs.time), Some(ascending));
        let any = |e: &Arc<dyn PhysicalExpr>| PhysicalSortRequirement::new(Arc::clone(e), None);
        let in_series: Vec<_> = self.needs.series.iter().map(any).chain([time]).collect();
        let by_group = LexRequirement::new(self.needs.groups.iter().map(any).chain(in_series.clone()));
        let has = |order: &LexRequirement| {
            self.input.equivalence_properties().ordering_satisfy_requirement(order.clone()).unwrap_or(false)
        };
        by_group.filter(has).or_else(|| LexRequirement::new(in_series))
    }
}

/// Whether `plan` is a scan in series order, or keeps the rows of one in their order and partitions. Those of a group
/// are then runs that follow each other, or it has rows of several series.
fn in_series_order(plan: &dyn ExecutionPlan) -> bool {
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>() {
        return scan.data_source().downcast_ref::<FileScanConfig>().is_some_and(|files| files.preserve_order);
    }
    if let Some(merged) = plan.downcast_ref::<DedupExec>() {
        return merged.keeps_series_whole();
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        // It collects the left side, and streams the right one.
        return *join.partition_mode() == PartitionMode::CollectLeft
            && join.maintains_input_order()[1]
            && in_series_order(join.right().as_ref());
    }
    let keeps_order = plan.is::<FilterExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<CooperativeExec>()
        || plan.is::<AsofJoinExec>();
    if keeps_order {
        return in_series_order(plan.children()[0].as_ref());
    }
    // The parts of one scan.
    plan.is::<EmptyExec>()
        || plan.is::<UnionExec>() && plan.children().iter().all(|part| in_series_order(part.as_ref()))
}

impl DisplayAs for InTimeOrderExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Needs { time, groups, series, .. } = &self.needs;
        if self.as_read {
            return write!(f, "InTimeOrderExec: {time}, as read");
        }
        let order: Vec<String> = series.iter().chain([time]).map(ToString::to_string).collect();
        let groups: Vec<String> = groups.iter().map(ToString::to_string).collect();
        write!(f, "InTimeOrderExec: {}, groups [{}]", order.join(", "), groups.join(", "))
    }
}

impl ExecutionPlan for InTimeOrderExec {
    fn name(&self) -> &'static str {
        "InTimeOrderExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![if self.as_read {
            Distribution::UnspecifiedDistribution
        } else if self.needs.groups.is_empty() {
            Distribution::SinglePartition
        } else {
            Distribution::KeyPartitioned(self.needs.groups.clone())
        }]
    }

    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![self.order().filter(|_| !self.as_read).map(OrderingRequirements::new)]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    /// DataFusion has a file below read in parts by several partitions, whatever this says. It brings the groups together
    /// again only if this is true.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![!self.as_read && !self.needs.groups.is_empty()]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.swap_remove(0), self.needs.clone())))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        let Needs { time, groups, series, .. } = &self.needs;
        apply_expression_roots(groups.iter().chain(series).chain([time]), f)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        if partition >= self.input.output_partitioning().partition_count() {
            return Ok(Box::pin(EmptyRecordBatchStream::new(self.schema())));
        }
        self.input.execute(partition, context)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        let partitions = self.input.output_partitioning().partition_count();
        vec![if partition.is_some_and(|p| p >= partitions) { ChildStats::Skip } else { ChildStats::At(partition) }]
    }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], _args: &StatisticsArgs) -> DfResult<Arc<Statistics>> {
        Ok(Arc::clone(&input[0]))
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DfResult<FilterDescription> {
        FilterDescription::from_children(parent_filters, &self.children())
    }
}

#[cfg(test)]
mod tests {
    use datafusion::physical_expr::expressions::col;

    use super::*;
    use crate::testing::{assert_rows_once, in_partitions, readings};

    #[tokio::test]
    async fn rows_come_once_from_an_input_with_other_partitions() {
        let rows = readings(200);
        let column = |name| col(name, &rows.schema()).unwrap();
        let needs = Needs {
            time: column("time"),
            groups: vec![column("value")],
            series: vec![],
            over_scan: false,
            partitions: 4,
        };
        assert_rows_once(Arc::new(InTimeOrderExec::new(in_partitions(&rows, 3), needs)), &rows).await;
    }
}
