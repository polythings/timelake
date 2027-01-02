//! What a plan says about which columns are a key, and which columns follow from others.
//!
//! DataFusion keeps both for each step of a plan, and leaves work out because of them: a `DISTINCT`, a column to sort or group
//! by, the other rows that a join finds. Two kinds of steps say more than is true, and queries above them gave wrong rows
//! without an error ([#747](https://github.com/polythings/timelake/issues/747)):
//!
//! - After `GROUP BY m.id, r.day`, `m.id` counts as a key, and `r.day` as following from it, if `m` was grouped by `id`
//!   before the join ([apache/datafusion#27112](https://github.com/apache/datafusion/issues/27112), fixed for 57).
//! - `unnest` keeps the keys of its input, though it makes several rows of one
//!   ([#793](https://github.com/polythings/timelake/issues/793), right with DataFusion 56).
//!
//! [`corrected`] says what is true after such a step, and [`with_true_keys`] works out again what the steps above it say.
//! Every rule that changes a plan can bring the wrong keys back, so this happens before each step that relies on them: in
//! `FROM` before the query around it is planned ([`TrueKeysInFrom`]), before the check of subqueries that may return one
//! row only, and before each of the rules in [`RELYING`] ([`TrueKeys`]).
//!
//! The test `datafusion_needs_this` fails once DataFusion does without. Then this file can go.

use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{DFSchemaRef, Dependency, FunctionalDependence, FunctionalDependencies};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::planner::{PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning};
use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, Unnest};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{AnalyzerRule, OptimizerConfig, OptimizerRule};
use datafusion::sql::sqlparser::ast::TableFactor;

type Rule = Arc<dyn OptimizerRule + Send + Sync>;

/// The rules of DataFusion that rely on keys.
const RELYING: [&str; 4] =
    ["replace_distinct_aggregate", "eliminate_join", "eliminate_duplicated_expr", "optimize_projections"];

/// DataFusion's `rules`, with [`TrueKeys`] before each that relies on keys.
pub(super) fn relying_on_true_keys(rules: Vec<Rule>) -> Vec<Rule> {
    let with_ours = |rule: Rule| {
        let ours: Option<Rule> = RELYING.contains(&rule.name()).then(|| Arc::new(TrueKeys) as Rule);
        // Going up, a rule meets the steps that it has just changed.
        let goes_up = ours.is_some() && rule.apply_order() == Some(ApplyOrder::BottomUp);
        ours.into_iter().chain([if goes_up { Arc::new(AfterEachStep(rule)) } else { rule }])
    };
    rules.into_iter().flat_map(with_ours).collect()
}

/// `plan` without keys that aren't any.
pub(super) fn with_true_keys(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let mut wrong = false;
    plan.apply_with_subqueries(|node| {
        wrong = true_dependencies(node).is_some();
        Ok(if wrong { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    if !wrong {
        return Ok(Transformed::no(plan));
    }
    // The steps above a corrected one come after it, and what they say follows from it.
    let mut any = false;
    plan.transform_up_with_subqueries(|node| {
        let node = corrected(if any { node.recompute_schema()? } else { node })?;
        any |= node.transformed;
        Ok(Transformed::new_transformed(node.data, any))
    })
}

/// `node` without keys that aren't any, if what the steps below say is true.
fn corrected(mut node: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let Some(dependencies) = true_dependencies(&node) else { return Ok(Transformed::no(node)) };
    let (LogicalPlan::Aggregate(Aggregate { schema, .. }) | LogicalPlan::Unnest(Unnest { schema, .. })) = &mut node
    else {
        return Ok(Transformed::no(node));
    };
    *schema = with_dependencies(schema, dependencies)?;
    Ok(Transformed::yes(node))
}

fn with_dependencies(schema: &DFSchemaRef, dependencies: Vec<FunctionalDependence>) -> DfResult<DFSchemaRef> {
    let dependencies = FunctionalDependencies::new(dependencies);
    Ok(Arc::new(schema.as_ref().clone().with_functional_dependencies(dependencies)?))
}

/// What is true after `node`, if it says something else.
fn true_dependencies(node: &LogicalPlan) -> Option<Vec<FunctionalDependence>> {
    let (below, schema) = match node {
        LogicalPlan::Aggregate(aggregate) => (&aggregate.input, &aggregate.schema),
        LogicalPlan::Unnest(unnest) => (&unnest.input, &unnest.schema),
        _ => return None,
    };
    if below.schema().functional_dependencies().is_empty() {
        return None;
    }
    let right = match node {
        LogicalPlan::Aggregate(aggregate) => after_grouping(aggregate)?,
        LogicalPlan::Unnest(unnest) => after_unnest(unnest),
        _ => return None,
    };
    (schema.functional_dependencies()[..] != right[..]).then_some(right)
}

/// A grouping has a key of its input only if it is unique there, or if all that is grouped by follows from it. What follows
/// from other columns still does. All columns together are a key, without those that follow from the rest of them.
fn after_grouping(aggregate: &Aggregate) -> Option<Vec<FunctionalDependence>> {
    // With grouping sets, nothing is known.
    if aggregate.group_expr.iter().any(|e| matches!(e, Expr::GroupingSet(_))) {
        return None;
    }
    let mut groups: Vec<(String, &Expr)> = vec![];
    for expr in &aggregate.group_expr {
        let name = expr.schema_name().to_string();
        if groups.iter().all(|(known, _)| *known != name) {
            groups.push((name, expr));
        }
    }
    let below = aggregate.input.schema();
    let names = below.field_names();
    let all: Vec<usize> = (0..aggregate.schema.fields().len()).collect();
    let mut dependencies = vec![];
    let mut key: Vec<usize> = (0..groups.len()).collect();
    for known in below.functional_dependencies().iter() {
        let place = |at: &usize| groups.iter().position(|(name, _)| *name == names[*at]);
        let Some(source) = known.source_indices.iter().map(place).collect::<Option<HashSet<_>>>() else { continue };
        let mut source: Vec<usize> = source.into_iter().collect();
        source.sort_unstable();
        let fixed: HashSet<&String> =
            known.source_indices.iter().chain(&known.target_indices).map(|&at| &names[at]).collect();
        let follows = |at: &usize| {
            let (name, expr) = &groups[*at];
            source.contains(at) || fixed.contains(name) || computed_from(expr, &fixed)
        };
        let following: Vec<usize> = (0..groups.len()).filter(follows).collect();
        if source.iter().all(|at| key.contains(at)) {
            key.retain(|at| source.contains(at) || !following.contains(at));
        }
        let unique = known.mode == Dependency::Single || following.len() == groups.len();
        let (targets, mode) = if unique { (all.clone(), Dependency::Single) } else { (following, Dependency::Multi) };
        dependencies.push(FunctionalDependence::new(source, targets, known.nullable).with_mode(mode));
    }
    if !groups.is_empty() && dependencies.iter().all(|known| known.mode != Dependency::Single) {
        let nullable = key.iter().any(|&at| aggregate.schema.field(at).is_nullable());
        dependencies.push(FunctionalDependence::new(key, all, nullable).with_mode(Dependency::Single));
    }
    Some(dependencies)
}

/// Whether `expr` has one value only for each value of the columns with the names `fixed`.
fn computed_from(expr: &Expr, fixed: &HashSet<&String>) -> bool {
    !expr.is_volatile()
        && !expr.contains_outer()
        && !expr.contains_scalar_subquery()
        && expr.column_refs().iter().all(|column| fixed.contains(&column.flat_name()))
}

/// The rows that `unnest` makes of one have the same values in its other columns, but no key of the input is one any more.
fn after_unnest(unnest: &Unnest) -> Vec<FunctionalDependence> {
    let lists: HashSet<usize> = unnest.list_type_columns.iter().map(|(at, _)| *at).collect();
    let changed = |at: &usize| lists.contains(at) || unnest.struct_type_columns.contains(at);
    let place = |at: &usize| unnest.dependency_indices.iter().position(|from| from == at);
    let known = unnest.input.schema().functional_dependencies().iter();
    let after = |known: &FunctionalDependence| {
        if known.source_indices.iter().any(changed) {
            return None;
        }
        let source = known.source_indices.iter().map(place).collect::<Option<Vec<_>>>()?;
        let unique = known.mode == Dependency::Single && lists.is_empty();
        let follows =
            |(_, from): &(usize, &usize)| unique || known.target_indices.contains(from) && !lists.contains(from);
        let targets = unnest.dependency_indices.iter().enumerate().filter(follows).map(|(at, _)| at).collect();
        let mode = if unique { Dependency::Single } else { Dependency::Multi };
        Some(FunctionalDependence::new(source, targets, known.nullable).with_mode(mode))
    };
    known.filter_map(after).collect()
}

/// Takes keys that aren't any out of the plan, before a rule that relies on them, and at the end of the analyzer.
#[derive(Debug)]
pub(super) struct TrueKeys;

impl OptimizerRule for TrueKeys {
    fn name(&self) -> &'static str {
        "true_keys"
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        with_true_keys(plan)
    }
}

impl AnalyzerRule for TrueKeys {
    fn name(&self) -> &'static str {
        "true_keys"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> DfResult<LogicalPlan> {
        Ok(with_true_keys(plan)?.data)
    }
}

/// A rule that goes up a plan, and looks at the keys of the steps that it has changed below.
#[derive(Debug)]
struct AfterEachStep(Rule);

impl OptimizerRule for AfterEachStep {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(&self, plan: LogicalPlan, config: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        self.0.rewrite(plan, config)?.transform_data(corrected)
    }
}

thread_local! {
    /// Whether [`TrueKeysInFrom`] has asked for the next relation itself.
    static ASKED: Cell<bool> = const { Cell::new(false) };
}

/// Takes keys that aren't any out of subqueries and common table expressions in `FROM`. The planner relies on them for
/// `GROUP BY`, where it adds the columns that follow from a key, and for the frame of `OVER (ORDER BY …)`.
#[derive(Debug)]
pub(super) struct TrueKeysInFrom;

impl RelationPlanner for TrueKeysInFrom {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        let asked = ASKED.replace(false);
        if asked || !matches!(relation, TableFactor::Derived { .. } | TableFactor::Table { .. }) {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        // The planner comes back here first for the same relation.
        ASKED.set(true);
        let plan = context.plan(relation);
        ASKED.set(false);
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(with_true_keys(plan?)?.data, None))))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    /// If one of these is right, see whether [`super`] is needed any more.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let grouped = "(SELECT id, max(v) AS v FROM (VALUES (1, 1), (1, 2), (2, 3)) m(id, v) GROUP BY id) m";
        let days = format!(
            "(SELECT m.id, r.day, count(*) AS n FROM {grouped} JOIN (VALUES (1, 1), (1, 2), (2, 1)) r(id, day) \
             ON r.id = m.id GROUP BY m.id, r.day) d"
        );
        let twice = format!("(SELECT id, unnest([1, 2]) AS u FROM {grouped}) d");
        for (sql, right) in [
            (format!("SELECT DISTINCT id FROM {days}"), 2),
            (format!("SELECT * FROM (SELECT sum(day) OVER (ORDER BY id) AS s FROM {days}) WHERE s = 3"), 2),
            (format!("SELECT DISTINCT id FROM {twice}"), 2),
        ] {
            let rows = SessionContext::new().sql(&sql).await.unwrap().count().await.unwrap();
            assert_ne!(rows, right, "DataFusion answers this itself: {sql}");
        }
    }
}
