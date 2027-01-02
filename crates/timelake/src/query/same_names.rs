//! Filters that joins give to the scans below them, where two columns have the same name.
//!
//! A join tells the scan of its other side which keys it looks for. Many plan nodes that such a filter goes through take
//! its columns by their names, and DataFusion 55 finds the first column of that name. Below a join of two tables that both
//! have an `id`, that can be the wrong one, and the scan leaves out rows that the query needs, without an error
//! ([#731](https://github.com/polythings/timelake/issues/731)). The same happens where a column has another name below, and
//! its name is that of another column there: a semi join by `b.v = c.k` passes a filter on `b.v` on to `c.v`.
//!
//! So [`BySingleNames`] runs DataFusion's rule with a [`Gate`] above each node with such names. It lets the filters
//! through that use none of these. The gates are gone when the plan runs. Such a plan is slower than it
//! could be, as its scans read rows that a join leaves out. A query that doesn't need both columns has only one of them.
//!
//! DataFusion 56 takes the columns by their places
//! ([apache/datafusion#25259](https://github.com/apache/datafusion/pull/25259)). The test `datafusion_needs_this` fails
//! with it. Then this file can go.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{JoinType, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter_pushdown::{ChildFilterDescription, FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties, SendableRecordBatchStream,
};

type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// DataFusion's rules for physical plans, with [`BySingleNames`] around those that give filters to scans.
pub(super) fn physical_optimizer_rules() -> Vec<Rule> {
    let those = [FilterPushdown::new(), FilterPushdown::new_post_optimization()];
    let gated = |rule: Rule| -> Rule {
        if those.iter().any(|r| r.name() == rule.name()) { Arc::new(BySingleNames(rule)) } else { rule }
    };
    PhysicalOptimizer::new().rules.into_iter().map(gated).collect()
}

/// A rule that gives filters to scans, kept from filters by a name that leads to another column.
#[derive(Debug)]
struct BySingleNames(Rule);

impl PhysicalOptimizerRule for BySingleNames {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn schema_check(&self) -> bool {
        self.0.schema_check()
    }

    fn optimize(&self, plan: Arc<dyn ExecutionPlan>, config: &ConfigOptions) -> DfResult<Arc<dyn ExecutionPlan>> {
        let gated = plan.transform_up(|node| {
            let shared = misleading_names(&node);
            Ok(if shared.is_empty() {
                Transformed::no(node)
            } else {
                Transformed::yes(Arc::new(Gate { input: node, shared }) as Arc<dyn ExecutionPlan>)
            })
        })?;
        let plan = self.0.optimize(gated.data, config)?;
        if !gated.transformed {
            return Ok(plan);
        }
        let without_gates = plan.transform_up(|node| {
            Ok(match node.downcast_ref::<Gate>() {
                Some(gate) => Transformed::yes(Arc::clone(&gate.input)),
                None => Transformed::no(node),
            })
        });
        without_gates.data()
    }
}

/// The names of `node`'s columns by which a filter finds another column than its own, in `node` or in a child.
///
/// A node whose columns are those of its input, in the same places, can only go wrong by a name that it has twice itself.
/// Timelake's own nodes that hand on filters are such: `InOrder`, `DedupExec`, and `NewestFirstExec` stand above scans of
/// one table, and `InTimeOrderExec` can stand above a join.
fn misleading_names(node: &Arc<dyn ExecutionPlan>) -> HashSet<String> {
    let mut names = shared_names(&node.schema());
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        // Filters on the keys of the side that a semi join returns go to the other side as well.
        let other = match join.join_type() {
            JoinType::LeftSemi => join.right(),
            JoinType::RightSemi => join.left(),
            _ => return names,
        };
        let of_other = |(left, right): &(PhysicalExprRef, PhysicalExprRef)| {
            if join.join_type() == &JoinType::LeftSemi {
                (left.clone(), right.clone())
            } else {
                (right.clone(), left.clone())
            }
        };
        let keys: Vec<_> = join.on().iter().map(of_other).collect();
        names.extend(renamed(
            keys.iter().filter_map(|(own, below)| Some((own.downcast_ref::<Column>()?.name(), below))),
            other,
        ));
    } else if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        let keys = aggregate.group_expr().expr().iter().map(|(below, name)| (name.as_str(), below));
        names.extend(renamed(keys, aggregate.input()));
    } else if node.is::<UnionExec>() {
        // The columns of a union's inputs go by their places.
        for input in node.children() {
            let (own, below) = (node.schema(), input.schema());
            let elsewhere = |(at, name): (usize, &str)| below.index_of(name).is_ok_and(|found| found != at);
            let fields = own.fields().iter().map(|f| f.name().as_str()).enumerate();
            names.extend(fields.filter(|field| elsewhere(*field)).map(|(_, name)| name.to_owned()));
        }
    }
    names
}

/// The names of `keys` that `input` has for another column than the key's expression.
fn renamed<'a>(
    keys: impl Iterator<Item = (&'a str, &'a PhysicalExprRef)>,
    input: &Arc<dyn ExecutionPlan>,
) -> Vec<String> {
    let schema = input.schema();
    let elsewhere = |(name, key): &(&str, &PhysicalExprRef)| {
        let is_it = |found| key.downcast_ref::<Column>().is_some_and(|c| c.index() == found);
        schema.index_of(name).is_ok_and(|found| !is_it(found))
    };
    keys.filter(elsewhere).map(|(name, _)| name.to_owned()).collect()
}

/// The names that several columns of `schema` have.
fn shared_names(schema: &Schema) -> HashSet<String> {
    let mut seen = HashSet::new();
    schema.fields().iter().filter(|f| !seen.insert(f.name())).map(|f| f.name().clone()).collect()
}

/// Lets filters through to `input` that use none of the `shared` names, which lead to several columns. It is only there
/// while filters are given to scans.
#[derive(Debug)]
struct Gate {
    input: Arc<dyn ExecutionPlan>,
    shared: HashSet<String>,
}

impl DisplayAs for Gate {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Gate")
    }
}

impl ExecutionPlan for Gate {
    fn name(&self) -> &'static str {
        "Gate"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self { input: children.swap_remove(0), shared: self.shared.clone() }))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn execute(&self, _partition: usize, _context: Arc<TaskContext>) -> DfResult<SendableRecordBatchStream> {
        internal_err!("a gate for filters isn't part of a plan that runs")
    }

    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> DfResult<FilterDescription> {
        let of_one_column =
            |f: &Arc<dyn PhysicalExpr>| collect_columns(f).iter().all(|c| !self.shared.contains(c.name()));
        // Each filter has to get an answer, in the same order: one that can't go through isn't looked up.
        let columns = parent_filters.iter().filter(|f| of_one_column(f)).flat_map(collect_columns);
        let known: HashSet<usize> = columns.map(|c| c.index()).collect();
        let child = ChildFilterDescription::from_child_with_allowed_indices(&parent_filters, known, &self.input)?;
        Ok(FilterDescription::new().with_child(child))
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::RecordBatch;
    use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

    /// If this is right, see whether [`super`] is needed any more.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = SessionConfig::new().with_target_partitions(4);
        config.options_mut().execution.parquet.pushdown_filters = true;
        let ctx = SessionContext::new_with_config(config);
        for (name, rows) in [
            ("machines", "SELECT value AS id FROM generate_series(0, 9)"),
            ("readings", "SELECT value AS id, (value + 1) % 10 AS machine FROM generate_series(0, 999)"),
            ("picked", "VALUES (5), (500)"),
        ] {
            let path = dir.path().join(format!("{name}.parquet"));
            let path = path.to_str().unwrap();
            let rows = if name == "picked" { format!("SELECT column1 AS id FROM ({rows})") } else { rows.into() };
            ctx.sql(&format!("COPY ({rows}) TO '{path}'")).await.unwrap().collect().await.unwrap();
            ctx.register_parquet(name, path, ParquetReadOptions::default()).await.unwrap();
        }
        for (from, right) in [
            ("machines m JOIN (readings r JOIN picked p ON r.id = p.id) ON r.machine = m.id", 2),
            // The filter on `m.id` has to look for `r.machine`, not for `r.id`.
            (
                "picked JOIN (machines m LEFT SEMI JOIN readings r ON r.machine = m.id AND r.id > m.id) ON m.id = picked.id",
                1,
            ),
        ] {
            let rows = ctx.sql(&format!("SELECT * FROM {from}")).await.unwrap().collect().await.unwrap();
            let rows: usize = rows.iter().map(RecordBatch::num_rows).sum();
            assert_ne!(rows, right, "DataFusion answers this itself: {from}");
        }
    }
}
