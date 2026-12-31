//! Joins keep all their conditions, and `=` never finds NULL, next to `IS NOT DISTINCT FROM`, which does.
//!
//! DataFusion takes the equalities of a join as its keys. A join has one answer to whether NULL is equal to NULL, for all
//! its keys. In DataFusion 55 and 56, three things go wrong with that, without an error:
//!
//! - `eliminate_cross_join` takes a chain of inner joins apart, and joins the tables again by their pairs of equal keys. A
//!   key with columns of two tables, such as `t.y = r.x + s.plus`, belongs to no pair, and can get lost
//!   ([apache/datafusion#26058](https://github.com/apache/datafusion/issues/26058), fixed for 57).
//! - That rule also gives all joins of the chain the last one's answer about NULL, and the equalities of a `WHERE` above.
//! - `extract_equijoin_predicate` adds an `=` to the keys of a join by `IS NOT DISTINCT FROM`, such as one that
//!   `push_down_filter` has brought there from `WHERE`. It finds NULL then, too
//!   ([apache/datafusion#27215](https://github.com/apache/datafusion/issues/27215), fixed for 57).
//!
//! Against the first two, [`KeepJoinsApart`] puts a projection of all columns between such a join and the join or
//! filter above. The rule stops there, and `optimize_projections` takes the projection out again. The two are then
//! joined as the query says. Against the third, [`KeepNullsApart`] makes a condition of `IS NOT DISTINCT FROM` again if
//! there are others. `extract_equijoin_predicate` then takes one kind for the keys.
//!
//! The test `datafusion_needs_this` fails once DataFusion does without. Then this file can go.

use std::sync::Arc;

use datafusion::common::NullEquality;
use datafusion::common::tree_node::Transformed;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan, Operator, Projection, binary_expr};
use datafusion::optimizer::eliminate_cross_join::EliminateCrossJoin;
use datafusion::optimizer::extract_equijoin_predicate::ExtractEquijoinPredicate;
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

type Rule = Arc<dyn OptimizerRule + Send + Sync>;

/// DataFusion's `rules`, with those of this module, each before the one that it is for.
pub(super) fn keeping_join_keys(rules: Vec<Rule>) -> Vec<Rule> {
    let with_ours = |rule: Rule| {
        let ours: Option<Rule> = if rule.name() == ExtractEquijoinPredicate::new().name() {
            Some(Arc::new(KeepNullsApart))
        } else if rule.name() == EliminateCrossJoin::new().name() {
            Some(Arc::new(KeepJoinsApart))
        } else {
            None
        };
        ours.into_iter().chain([rule])
    };
    rules.into_iter().flat_map(with_ours).collect()
}

/// Keeps `=` from becoming a key of a join that takes NULL as equal to NULL.
#[derive(Debug)]
struct KeepNullsApart;

impl OptimizerRule for KeepNullsApart {
    fn name(&self) -> &'static str {
        "keep_nulls_apart"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        Ok(match plan {
            LogicalPlan::Join(mut join)
                if join.null_equality == NullEquality::NullEqualsNull && join.filter.is_some() =>
            {
                let keys = std::mem::take(&mut join.on).into_iter();
                let conditions = keys.map(|(left, right)| binary_expr(left, Operator::IsNotDistinctFrom, right));
                join.filter = conjunction(join.filter.take().into_iter().chain(conditions));
                join.null_equality = NullEquality::NullEqualsNothing;
                Transformed::yes(LogicalPlan::Join(join))
            }
            plan => Transformed::no(plan),
        })
    }
}

/// Keeps `eliminate_cross_join` from taking joins apart that it would put together wrong.
#[derive(Debug)]
struct KeepJoinsApart;

impl OptimizerRule for KeepJoinsApart {
    fn name(&self) -> &'static str {
        "keep_joins_apart"
    }

    fn rewrite(&self, plan: LogicalPlan, _: &dyn OptimizerConfig) -> DfResult<Transformed<LogicalPlan>> {
        plan.transform_down_with_subqueries(|node| {
            if let LogicalPlan::Filter(filter) = &node
                && inner(&filter.input).is_some_and(|join| join.null_equality == NullEquality::NullEqualsNull)
            {
                let mut filter = filter.clone();
                filter.input = apart(&filter.input);
                return Ok(Transformed::yes(LogicalPlan::Filter(filter)));
            }
            let Some(join) = inner(&node) else { return Ok(Transformed::no(node)) };
            let left = has_to_stay(join, &join.left, join.on.iter().map(|(left, _)| left));
            let right = has_to_stay(join, &join.right, join.on.iter().map(|(_, right)| right));
            if !left && !right {
                return Ok(Transformed::no(node));
            }
            let mut join = join.clone();
            for (side, stays) in [(&mut join.left, left), (&mut join.right, right)] {
                if stays {
                    *side = apart(side);
                }
            }
            Ok(Transformed::yes(LogicalPlan::Join(join)))
        })
    }
}

/// `plan` below a projection of all its columns.
fn apart(plan: &Arc<LogicalPlan>) -> Arc<LogicalPlan> {
    let schema = Arc::clone(plan.schema());
    Arc::new(LogicalPlan::Projection(Projection::new_from_schema(Arc::clone(plan), schema)))
}

fn inner(plan: &LogicalPlan) -> Option<&Join> {
    match plan {
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => Some(join),
        _ => None,
    }
}

/// Whether `side` of `join` is a join that can't be taken apart with it, where `keys` are those of this side.
fn has_to_stay<'a>(join: &Join, side: &LogicalPlan, mut keys: impl Iterator<Item = &'a Expr>) -> bool {
    inner(side).is_some_and(|below| below.null_equality != join.null_equality || keys.any(|key| tables(side, key) > 1))
}

/// How many of the tables that the inner joins of `plan` join have columns of `key`.
fn tables(plan: &LogicalPlan, key: &Expr) -> usize {
    match inner(plan) {
        Some(join) => tables(&join.left, key) + tables(&join.right, key),
        None => usize::from(key.column_refs().into_iter().any(|column| plan.schema().has_column(column))),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;

    /// If one of these is right, see whether [`super`] is needed any more.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let r = "(VALUES (1, 1), (1, 2), (1, 3)) r(k, x)";
        let lost = format!(
            "SELECT * FROM (VALUES (1, 11), (1, 12), (1, 99)) t(k, y) JOIN ({r} JOIN (VALUES (1, 10)) s(k, plus) \
             ON s.k = r.k) ON t.k = r.k AND t.y = r.x + s.plus"
        );
        let null = "(VALUES (1), (NULL))";
        let chain = format!(
            "SELECT * FROM {null} a(k) JOIN ({null} b(k) JOIN {null} c(k) ON b.k = c.k) ON a.k IS NOT DISTINCT FROM b.k"
        );
        let pair = "(VALUES (1, 1), (1, NULL))";
        let both =
            format!("SELECT * FROM {pair} a(k, v) JOIN {pair} b(k, v) ON a.k IS NOT DISTINCT FROM b.k WHERE a.v = b.v");
        for (sql, right) in [(lost, 2), (chain, 1), (both, 1)] {
            let rows = SessionContext::new().sql(&sql).await.unwrap().count().await.unwrap();
            assert_ne!(rows, right, "DataFusion answers this itself: {sql}");
        }
    }
}
