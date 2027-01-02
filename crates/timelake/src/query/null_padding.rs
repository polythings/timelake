//! Joins and grouping sets that are said to keep more of their input than they do.
//!
//! DataFusion keeps for each step of a physical plan how its rows are sorted, which columns have one value only, and which
//! are equal. It leaves out sorts that change nothing by that. In DataFusion 55, some steps hand on what they know of
//! their input though it isn't true of their own rows, and these came in the wrong order, without an error:
//!
//! - After `a LEFT JOIN (SELECT id, 2 AS k FROM …) b`, `b.k` counts as 2 in every row, also in those without a match. So
//!   `ORDER BY b.k` sorted nothing, and `OVER (ORDER BY b.k)` took rows that aren't next to each other for peers
//!   ([#764](https://github.com/polythings/timelake/issues/764)).
//! - `GROUP BY ROLLUP (k, v)`, `CUBE`, and `GROUPING SETS` say it of a column with one value only in their input, though
//!   many of their rows have NULL there ([#795](https://github.com/polythings/timelake/issues/795)).
//! - A hash join or sort-merge join keeps the order of one side, and says that rows which are equal in it come in the
//!   order of the other. But each of them gets its matches from the start. So `ORDER BY p.a, b.x` sorted nothing if `p`
//!   and `b` are sorted by these ([#809](https://github.com/polythings/timelake/issues/809)).
//!
//! So [`ForgetPadded`] puts a [`PaddedExec`] below such a step, which hands the rows on and says less about them. Where
//! NULL is put in, only that columns are equal to each other, since they are NULL together, and for grouping sets nothing.
//! For the side whose order a hash join doesn't keep, all but the order. It is only there if the input has something to forget.
//!
//! Above a sort-merge join there is one, too, which says nothing about its order. DataFusion would otherwise put a sort by
//! columns of both sides below the join, after this rule, and the join would say again that it keeps it.
//!
//! DataFusion 56 has NULL right, and its main branch, for 57, the orders
//! ([apache/datafusion#25053](https://github.com/apache/datafusion/pull/25053)). The test `datafusion_needs_this` fails at
//! the first one, and this file can go after the last.

use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::equivalence::{EquivalenceClass, EquivalenceGroup};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExprRef};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::execution_plan::{CardinalityEffect, ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::projection::{ProjectionExec, make_with_child};
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, PlanProperties,
    SendableRecordBatchStream,
};

/// What is left to say about rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Left {
    /// How they are sorted, and which columns are equal.
    OrderAndEqualColumns,
    EqualColumns,
    AllButOrder,
    Nothing,
}

impl Left {
    fn order(self) -> bool {
        self == Self::OrderAndEqualColumns
    }
}

type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// DataFusion's `rules` for physical plans, with [`ForgetPadded`] before the one that leaves out sorts. Filters are in the
/// scans by then, which say more with them: `WHERE k = 2` makes `k` a column with one value only.
pub(super) fn forgetting_padded(rules: Vec<Rule>) -> Vec<Rule> {
    let sorts = EnsureRequirements::new();
    let with_ours = |rule: Rule| {
        let ours: Option<Rule> = (rule.name() == sorts.name()).then(|| Arc::new(ForgetPadded) as Rule);
        ours.into_iter().chain([rule])
    };
    rules.into_iter().flat_map(with_ours).collect()
}

/// Puts a [`PaddedExec`] below each step that would keep too much of what is known of its input.
#[derive(Debug)]
struct ForgetPadded;

impl PhysicalOptimizerRule for ForgetPadded {
    fn name(&self) -> &'static str {
        "forget_padded"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, _: &ConfigOptions) -> DfResult<Arc<dyn ExecutionPlan>> {
        let changed = ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute);
        plan.transform_up(|node| {
            let mut any = false;
            let children: Vec<_> = padded(node.as_ref())
                .into_iter()
                .zip(node.children())
                .map(|(left, child)| match left {
                    Some(left) if says_more(child, left) => {
                        any = true;
                        Arc::new(PaddedExec::new(Arc::clone(child), left)) as Arc<dyn ExecutionPlan>
                    }
                    _ => Arc::clone(child),
                })
                .collect();
            let node =
                if any { Transformed::yes(node.replace_children(children, changed)?) } else { Transformed::no(node) };
            Ok(if says_both_orders(node.data.as_ref()) {
                Transformed::yes(Arc::new(PaddedExec::new(node.data, Left::AllButOrder)))
            } else {
                node
            })
        })
        .data()
    }
}

/// Whether `node` is a sort-merge join that says it is sorted by one side and then by the other, if both are.
fn says_both_orders(node: &dyn ExecutionPlan) -> bool {
    node.downcast_ref::<SortMergeJoinExec>()
        .is_some_and(|join| matches!(join.join_type(), JoinType::Inner | JoinType::Left | JoinType::Right))
}

/// For each input of `node` about which not all stays true, what is left to say about it. Empty if there is none.
fn padded(node: &dyn ExecutionPlan) -> Vec<Option<Left>> {
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        return if aggregate.group_expr().has_grouping_set() { vec![Some(Left::Nothing)] } else { vec![] };
    }
    let join = if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        *join.join_type()
    } else if let Some(join) = node.downcast_ref::<NestedLoopJoinExec>() {
        *join.join_type()
    } else if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
        join.join_type()
    } else {
        return vec![];
    };
    let padded = Some(Left::OrderAndEqualColumns);
    let hash = node.is::<HashJoinExec>();
    match join {
        // A hash join keeps the order of its second input.
        JoinType::Inner if hash => vec![Some(Left::AllButOrder), None],
        JoinType::Right if hash => vec![Some(Left::EqualColumns), None],
        JoinType::Left => vec![None, padded],
        JoinType::Right => vec![padded, None],
        JoinType::Full => vec![padded, padded],
        _ => vec![],
    }
}

/// Whether `input` says more about its rows than what is `left`.
fn says_more(input: &Arc<dyn ExecutionPlan>, left: Left) -> bool {
    let known = input.equivalence_properties();
    let computed = |class: &EquivalenceClass| class.iter().any(|expr| !expr.is::<Column>());
    let ordered = !known.oeq_class().is_empty();
    match left {
        Left::OrderAndEqualColumns | Left::EqualColumns => {
            !known.constants().is_empty() || known.eq_group().iter().any(computed) || (ordered && !left.order())
        }
        Left::AllButOrder => ordered,
        Left::Nothing => !known.eq_group().is_empty() || ordered,
    }
}

/// The rows of its input, about which it says no more than what is [`Left`].
#[derive(Debug)]
struct PaddedExec {
    input: Arc<dyn ExecutionPlan>,
    left: Left,
    properties: Arc<PlanProperties>,
}

impl PaddedExec {
    fn new(input: Arc<dyn ExecutionPlan>, left: Left) -> Self {
        let known = input.equivalence_properties();
        let orders = known.oeq_class().iter().filter(|_| left.order()).cloned();
        let mut says = EquivalenceProperties::new_with_orderings(input.schema(), orders);
        let columns =
            |class: &EquivalenceClass| EquivalenceClass::new(class.iter().filter(|expr| expr.is::<Column>()).cloned());
        let equal = match left {
            Left::OrderAndEqualColumns | Left::EqualColumns => {
                EquivalenceGroup::new(known.eq_group().iter().map(columns))
            }
            Left::AllButOrder => known.eq_group().clone(),
            Left::Nothing => EquivalenceGroup::default(),
        };
        says.add_equivalence_group(equal).expect("columns of the same rows are equal");
        let properties = Arc::new(PlanProperties::clone(input.properties()).with_eq_properties(says));
        Self { input, left, properties }
    }
}

impl DisplayAs for PaddedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PaddedExec")
    }
}

impl ExecutionPlan for PaddedExec {
    fn name(&self) -> &'static str {
        "PaddedExec"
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
        Ok(Arc::new(Self::new(children.swap_remove(0), self.left)))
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
        Ok(Some(Arc::new(Self::new(make_with_child(projection, &self.input)?, self.left))))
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

    /// If one of these is right, see whether [`super`] is needed any more.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let b = "(SELECT v AS id, 2 AS k FROM (VALUES (1), (2)) t(v)) b";
        let joined = format!("SELECT b.k FROM (VALUES (1), (3), (2), (4), (1)) a(id) LEFT JOIN {b} ON a.id = b.id");
        let constant = "(SELECT 2 AS k, v FROM (VALUES (1)) t(v)) c";
        let rolled_up = format!("SELECT k FROM {constant} GROUP BY ROLLUP (k, v)");
        let p = "(SELECT * FROM (VALUES (1, 1), (1, 2), (2, 1), (3, 3), (3, 4)) v(a, id) ORDER BY a LIMIT 5) p";
        let q = "(SELECT * FROM (VALUES (1, 1), (2, 1), (1, 2), (2, 2)) v(id, b) ORDER BY b LIMIT 4) q";
        let both = format!("SELECT q.b FROM {p} JOIN {q} ON p.id = q.id");
        for (sql, [first, last], right) in [
            (joined, ["k NULLS FIRST", "k NULLS LAST"], ["--222", "222--"]),
            (rolled_up, ["k NULLS FIRST", "k NULLS LAST"], ["-22", "22-"]),
            (both, ["p.a, q.b", "p.a, q.b DESC"], ["112212", "221121"]),
        ] {
            let mut answers = vec![];
            for by in [first, last] {
                let sorted = SessionContext::new().sql(&format!("{sql} ORDER BY {by}")).await.unwrap();
                answers.push(first_column(&sorted.collect().await.unwrap()));
            }
            // Without a sort, at least one comes in the order that the rows have anyway.
            assert_ne!(answers, right, "DataFusion answers this itself: {sql}");
        }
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
