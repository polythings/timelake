//! The frame of window functions beside `GROUP BY CUBE`, `ROLLUP`, and `GROUPING SETS`, written out before DataFusion
//! plans them ([#794](https://github.com/polythings/timelake/issues/794)).
//!
//! `sum(x) OVER (ORDER BY id)` has the frame `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`: rows with the same `id`
//! get the same sum. If `id` is a key, no two rows have the same, and DataFusion's planner takes `ROWS`, which needs no
//! look at the rows that follow. But it asks whether `id` is a key of the rows before they are grouped. With grouping
//! sets, each of these rows can become several. A plan doesn't say whether the query named its frame, so this looks at
//! the query. To name the frame that a window has anyway changes no answer.

use std::ops::ControlFlow;

use datafusion::sql::parser::{CopyToSource, CopyToStatement, Statement};
use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, NamedWindowExpr, Query, Select, SetExpr, VisitMut, VisitorMut, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowSpec, WindowType,
};

/// Gives each window without a frame its default one, in the queries of `statement` that have grouping sets.
pub(super) fn write_out(statement: &mut Statement) {
    let visited = match statement {
        Statement::Statement(s) => s.visit(&mut QueriesWithSets),
        Statement::CopyTo(CopyToStatement { source: CopyToSource::Query(query), .. }) => {
            query.visit(&mut QueriesWithSets)
        }
        Statement::Explain(e) => return write_out(&mut e.statement),
        _ => return,
    };
    debug_assert!(visited.is_continue(), "nothing here ends the visit early");
}

struct QueriesWithSets;

impl VisitorMut for QueriesWithSets {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        // The query and not only its SELECT: its ORDER BY can have window functions, too.
        if has_sets(&query.body) { query.visit(&mut Frames) } else { ControlFlow::Continue(()) }
    }
}

fn has_sets(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(select) => match &select.group_by {
            GroupByExpr::Expressions(by, modifiers) => {
                let is_set = |e: &Expr| matches!(e, Expr::GroupingSets(_) | Expr::Cube(_) | Expr::Rollup(_));
                !modifiers.is_empty() || by.iter().any(is_set)
            }
            GroupByExpr::All(modifiers) => !modifiers.is_empty(),
        },
        SetExpr::SetOperation { left, right, .. } => has_sets(left) || has_sets(right),
        // A query in parentheses is visited by itself.
        _ => false,
    }
}

struct Frames;

impl VisitorMut for Frames {
    type Break = ();

    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        for window in &mut select.named_window {
            if let NamedWindowExpr::WindowSpec(window) = &mut window.1 {
                write_out_frame(window);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::Function(function) = e
            && let Some(WindowType::WindowSpec(window)) = &mut function.over
        {
            write_out_frame(window);
        }
        ControlFlow::Continue(())
    }
}

/// Without `ORDER BY`, the frame is the whole partition, and DataFusion gets it right.
fn write_out_frame(window: &mut WindowSpec) {
    if window.window_frame.is_none() && !window.order_by.is_empty() {
        window.window_frame = Some(WindowFrame {
            units: WindowFrameUnits::Range,
            start_bound: WindowFrameBound::Preceding(None),
            end_bound: Some(WindowFrameBound::CurrentRow),
        });
    }
}

#[cfg(test)]
mod tests {
    use arrow::util::display::array_value_to_string;
    use datafusion::prelude::SessionContext;

    /// If this is right, see whether [`super`] is needed any more.
    #[tokio::test]
    async fn datafusion_needs_this() {
        let sql = "SELECT id, v, count(*) OVER (ORDER BY id) AS n
            FROM (SELECT id, max(v) AS v FROM (VALUES (1, 5)) t(id, v) GROUP BY id) a GROUP BY GROUPING SETS ((id, v), (id))";
        let rows = SessionContext::new().sql(sql).await.unwrap().collect().await.unwrap();
        let values = rows
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(|row| array_value_to_string(batch.column(2), row).unwrap()));
        // Both rows have the `id` 1.
        assert_ne!(values.collect::<String>(), "22", "DataFusion answers this itself");
    }
}
