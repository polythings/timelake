//! `EXISTS` among the columns of a query (spec 21), as in `SELECT EXISTS (SELECT 1 FROM …)`.
//!
//! DataFusion only runs it in a condition, where it becomes a join. [`SelectedExists`] makes it a scalar subquery, which
//! DataFusion runs anywhere: `(SELECT max(1) FROM …) IS NOT NULL`, since `max` of no rows is NULL.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::logical_expr::expr::Exists;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, lit, scalar_subquery};
use datafusion::optimizer::AnalyzerRule;

/// Runs `EXISTS` where DataFusion doesn't: in a projection.
#[derive(Debug)]
pub(super) struct SelectedExists;

impl AnalyzerRule for SelectedExists {
    fn name(&self) -> &'static str {
        "timelake_selected_exists"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            if !matches!(plan, LogicalPlan::Projection(_)) {
                return Ok(Transformed::no(plan));
            }
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                Ok(expr.transform_up(as_scalar)?.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

/// `EXISTS (…)` as a scalar subquery. One that refers to the outer query becomes a join, which only looks for the values
/// that are in the subquery's rows. So there it has to be one without an aggregate, which can have a row for no rows.
fn as_scalar(expr: Expr) -> DfResult<Transformed<Expr>> {
    let Expr::Exists(Exists { subquery, negated }) = &expr else { return Ok(Transformed::no(expr)) };
    let rows = LogicalPlanBuilder::from(Arc::clone(&subquery.subquery));
    let rows = if subquery.outer_ref_columns.is_empty() {
        rows.limit(0, Some(1))?
    } else if subquery.subquery.exists(|node| Ok(!keeps_rows(node)))? {
        return Ok(Transformed::no(expr));
    } else {
        rows
    };
    let found = scalar_subquery(Arc::new(rows.aggregate(Vec::<Expr>::new(), [max(lit(1))])?.build()?));
    Ok(Transformed::yes(if *negated { found.is_null() } else { found.is_not_null() }))
}

/// Whether the node's rows are some of those of its inputs.
fn keeps_rows(node: &LogicalPlan) -> bool {
    use LogicalPlan::{Distinct, Filter, Join, Projection, SubqueryAlias, TableScan};
    matches!(node, Distinct(_) | Filter(_) | Join(_) | Projection(_) | SubqueryAlias(_) | TableScan(_))
}

#[cfg(test)]
mod tests {
    use crate::query::Session;
    use crate::testing::{T0, answer, batch, faulty_lake, memory_table, no_maintenance, opts, schema};

    #[tokio::test]
    async fn exists_can_be_selected() {
        let (lake, _store) = faulty_lake();
        let t = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        t.append(&[batch(&[(T0, 1, 1.0), (T0 + 9, 2, 2.0), (T0, 2, 3.0)])], no_maintenance()).await.unwrap();
        let s = Session::new(lake);
        memory_table(&s, "list", batch(&[(T0, 1, 1.0), (T0, 2, 2.0), (T0, 3, 3.0)]));
        let of = "SELECT 1 FROM iot.r WHERE r.device = l.device";
        for (columns, expected) in [
            ("EXISTS (SELECT 1 FROM iot.r)".to_string(), [true; 3]),
            ("EXISTS (SELECT 1 FROM iot.r WHERE value > 5)".into(), [false; 3]),
            ("NOT EXISTS (SELECT * FROM iot.r WHERE value > 5)".into(), [true; 3]),
            ("EXISTS (SELECT max(value) FROM iot.r WHERE value > 5)".into(), [true; 3]),
            (format!("EXISTS ({of})"), [true, true, false]),
            (format!("NOT EXISTS ({of} AND r.value > 2.5)"), [true, false, true]),
            (
                format!("CASE WHEN EXISTS ({of} AND value < 2) THEN l.device = 1 ELSE l.device = 2 END"),
                [true, true, false],
            ),
            (format!("EXISTS (SELECT EXISTS ({}) FROM iot.r)", of.replace("l.device", "1")), [true; 3]),
        ] {
            let found = answer(&s, &format!("SELECT {columns} AS found FROM memory.t.list l ORDER BY l.device")).await;
            let found = found.unwrap_or_else(|e| panic!("{columns}: {e}"));
            let rows: Vec<bool> = found
                .lines()
                .filter(|l| l.contains("e "))
                .filter_map(|l| l.trim_matches(['|', ' ']).parse().ok())
                .collect();
            assert_eq!(rows, expected, "{columns}\n{found}");
        }
        // The name of the column is that of the query, as without the rewrite.
        let named = answer(&s, "SELECT EXISTS (SELECT 1 FROM iot.r)").await.unwrap();
        assert!(named.contains("EXISTS") && named.contains("true"), "{named}");
        // An aggregate has a row for a device without rows, too, which a join wouldn't find.
        let sql = "SELECT EXISTS (SELECT count(*) FROM iot.r WHERE r.device = l.device) FROM memory.t.list l";
        assert!(answer(&s, sql).await.is_err());
    }
}
