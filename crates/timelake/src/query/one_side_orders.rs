//! Joins that say they are sorted by both sides.
//!
//! DataFusion keeps for each step of a physical plan how its rows are sorted, and leaves out sorts that change nothing by
//! that. A hash join or sort-merge join keeps the order of one side, and says that rows which are equal in it come in the
//! order of the other. But each of them gets its matches from the start. So `ORDER BY p.a, b.x` sorted nothing if `p` and
//! `b` are sorted by these, and the rows came in the wrong order without an error
//! ([#809](https://github.com/polythings/timelake/issues/809)).
//!
//! So [`ForgetOrder`] puts an [`UnorderedExec`] below such a hash join, on the side whose order it doesn't keep. It hands the
//! rows on and says nothing about their order. It is only there if the input is sorted.
//!
//! Above a sort-merge join there is one, too. DataFusion would otherwise put a sort by columns of both sides below the
//! join, after this rule, and the join would say again that it keeps it.
//!
//! **Groupings by a constant:** an expression that a filter of a scan makes constant, such as `a.x + a.y = 2`, still counts
//! as one above a join by `a.x`, but no longer as sorted. An aggregation by it asks for rows that are sorted by it, and the
//! check at the end refuses the plan. DataFusion 56.0 and 56.1 do that, and 55 didn't. So [`ForgetOrder`] puts an
//! [`UnorderedExec`] below the aggregation that says nothing about constants either.
//!
//! DataFusion's main branch has joins right, for 57
//! ([apache/datafusion#25053](https://github.com/apache/datafusion/pull/25053)). The test `datafusion_needs_this` fails
//! then, and their part can go.

use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExprRef};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::{CardinalityEffect, ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::projection::{ProjectionExec, make_with_child};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, PlanProperties,
    SendableRecordBatchStream,
};

type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// DataFusion's `rules` for physical plans, with [`ForgetOrder`] before the one that leaves out sorts.
pub(super) fn forgetting_order(rules: Vec<Rule>) -> Vec<Rule> {
    let sorts = EnsureRequirements::new();
    let with_ours = |rule: Rule| {
        let ours: Option<Rule> = (rule.name() == sorts.name()).then(|| Arc::new(ForgetOrder) as Rule);
        ours.into_iter().chain([rule])
    };
    rules.into_iter().flat_map(with_ours).collect()
}

/// Puts an [`UnorderedExec`] at each join that would say too much.
#[derive(Debug)]
struct ForgetOrder;

impl PhysicalOptimizerRule for ForgetOrder {
    fn name(&self) -> &'static str {
        "forget_order"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> DfResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if says_both_orders(node.as_ref()) {
                return Ok(Transformed::yes(Arc::new(UnorderedExec::new(node, Equal::Said)) as _));
            }
            let changed = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
            if needs_order_of_constants(node.as_ref())? {
                let input = Arc::new(UnorderedExec::new(Arc::clone(node.children()[0]), Equal::Forgotten));
                return Ok(Transformed::yes(node.replace_children(vec![input], changed)?));
            }
            let first = match node.downcast_ref::<HashJoinExec>() {
                // The order it keeps is that of its second input.
                Some(join) if matches!(join.join_type(), JoinType::Inner | JoinType::Right) => join.left(),
                _ => return Ok(Transformed::no(node)),
            };
            if first.equivalence_properties().oeq_class().is_empty() {
                return Ok(Transformed::no(node));
            }
            let mut children: Vec<_> = node.children().into_iter().cloned().collect();
            children[0] = Arc::new(UnorderedExec::new(Arc::clone(first), Equal::Said));
            Ok(Transformed::yes(node.replace_children(children, changed)?))
        })
        .data()
    }
}

/// Whether `node` is a sort-merge join that says it is sorted by one side and then by the other, if both are.
fn says_both_orders(node: &dyn ExecutionPlan) -> bool {
    node.downcast_ref::<SortMergeJoinExec>()
        .is_some_and(|join| matches!(join.join_type(), JoinType::Inner | JoinType::Left | JoinType::Right))
}

/// Whether `node` is an aggregation that needs rows sorted by something that is constant in its input, and its input doesn't
/// count as sorted by it.
fn needs_order_of_constants(node: &dyn ExecutionPlan) -> DfResult<bool> {
    let Some(aggregate) = node.downcast_ref::<AggregateExec>() else { return Ok(false) };
    let says = aggregate.input().equivalence_properties();
    for order in aggregate.required_input_ordering().into_iter().flatten() {
        for by in order.into_single() {
            if says.is_expr_constant(&by.expr).is_some() && !says.ordering_satisfy_requirement([by])? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether an [`UnorderedExec`] says which columns are equal, and which are constant.
#[derive(Clone, Copy, Debug)]
enum Equal {
    Said,
    Forgotten,
}

/// The rows of its input, in an order that it says nothing about.
#[derive(Debug)]
struct UnorderedExec {
    input: Arc<dyn ExecutionPlan>,
    equal: Equal,
    properties: Arc<PlanProperties>,
}

impl UnorderedExec {
    fn new(input: Arc<dyn ExecutionPlan>, equal: Equal) -> Self {
        let mut says = EquivalenceProperties::new(input.schema());
        if matches!(equal, Equal::Said) {
            let group = input.equivalence_properties().eq_group().clone();
            says.add_equivalence_group(group).expect("columns of the same rows are equal");
        }
        let properties = Arc::new(PlanProperties::clone(input.properties()).with_eq_properties(says));
        Self { input, equal, properties }
    }
}

impl DisplayAs for UnorderedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UnorderedExec")
    }
}

impl ExecutionPlan for UnorderedExec {
    fn name(&self) -> &'static str {
        "UnorderedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    /// Not said, though it does: a sort that a step above needs would go below this one, which then doesn't say it is there.
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![false]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.swap_remove(0), self.equal)))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&PhysicalExprRef) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(&self, input: &[Arc<Statistics>], _args: &StatisticsArgs) -> DfResult<Arc<Statistics>> {
        Ok(Arc::clone(&input[0]))
    }

    fn try_swapping_with_projection(&self, projection: &ProjectionExec) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        Ok(Some(Arc::new(Self::new(make_with_child(projection, &self.input)?, self.equal))))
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
    use arrow::array::{Array, RecordBatch};
    use arrow::util::display::array_value_to_string;
    use datafusion::prelude::SessionContext;

    /// If this is right, see whether [`super`] is needed any more.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let p = "(SELECT * FROM (VALUES (1, 1), (1, 2), (2, 1), (3, 3), (3, 4)) v(a, id) ORDER BY a LIMIT 5) p";
        let q = "(SELECT * FROM (VALUES (1, 1), (2, 1), (1, 2), (2, 2)) v(id, b) ORDER BY b LIMIT 4) q";
        let both = format!("SELECT q.b FROM {p} JOIN {q} ON p.id = q.id");
        let mut answers = vec![];
        for by in ["p.a, q.b", "p.a, q.b DESC"] {
            let sorted = SessionContext::new().sql(&format!("{both} ORDER BY {by}")).await.unwrap();
            answers.push(first_column(&sorted.collect().await.unwrap()));
        }
        // Without a sort, at least one comes in the order that the rows have anyway.
        assert_ne!(answers, ["112212", "221121"], "DataFusion answers this itself: {both}");
    }

    /// The values of the first column, one after another, with `-` for NULL.
    fn first_column(rows: &[RecordBatch]) -> String {
        let value = |rows: &RecordBatch, at| {
            let column = rows.column(0);
            if column.is_null(at) { "-".into() } else { array_value_to_string(column, at).unwrap() }
        };
        rows.iter().flat_map(|batch| (0..batch.num_rows()).map(move |at| value(batch, at))).collect()
    }
}
