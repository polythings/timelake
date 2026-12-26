//! A rule's conditions in SQL, each evaluated on one row at a time.

use std::sync::Arc;

use timelake::arrow::array::{AsArray, BooleanArray, BooleanBuilder, RecordBatch};
use timelake::arrow::datatypes::DataType;
use timelake::datafusion::common::DFSchema;
use timelake::datafusion::common::tree_node::TreeNode;
use timelake::datafusion::error::DataFusionError;
use timelake::datafusion::logical_expr::{Expr, ExprSchemable, Volatility};
use timelake::datafusion::physical_expr::PhysicalExpr;
use timelake::{Error, Session};

/// A condition on the columns of a row.
#[derive(Debug)]
pub(super) struct Condition {
    expr: Expr,
    physical: Arc<dyn PhysicalExpr>,
}

impl Condition {
    /// The condition `sql` on rows of `schema`.
    pub(super) fn new(session: &Session, schema: &DFSchema, sql: &str) -> Result<Self, String> {
        let failed = |e: DataFusionError| format!("{sql:?}: {}", e.strip_backtrace());
        let expr = session.expression(sql, schema).map_err(|e| match e {
            Error::DataFusion(e) => failed(e),
            e => format!("{sql:?}: {e}"),
        })?;
        if let Some(function) = changing_function(&expr) {
            return Err(format!(
                "{sql:?}: {function} gives another result each time, and a rule is about the times and values of rows"
            ));
        }
        let physical = session.context().state().create_physical_expr(expr.clone(), schema).map_err(failed)?;
        match expr.get_type(schema).map_err(failed)? {
            DataType::Boolean => Ok(Self { expr, physical }),
            other => Err(format!("{sql:?} is a value of the type {other}, not a condition")),
        }
    }

    /// The condition `sql` in a session of its own, for tests.
    #[cfg(test)]
    pub(super) fn alone(schema: &DFSchema, sql: &str) -> Result<Self, String> {
        let folder = tempfile::tempdir().unwrap();
        let lake = timelake::Lake::open(folder.path().to_str().unwrap(), std::collections::HashMap::new()).unwrap();
        Self::new(&Session::new(lake), schema, sql)
    }

    /// The columns it is about.
    pub(super) fn columns(&self) -> impl Iterator<Item = String> + '_ {
        self.expr.column_refs().into_iter().map(|column| column.name.clone())
    }

    /// The condition as a part of a query of the table.
    pub(super) fn expr(&self) -> Expr {
        self.expr.clone()
    }

    /// Whether the condition is true for each of `rows`. Where it fails, for example because it
    /// divides by zero, it is null. Also returns for how many rows that is.
    pub(super) fn evaluate(&self, rows: &RecordBatch) -> (BooleanArray, usize) {
        if let Ok(all) = self.evaluate_all(rows) {
            return (all, 0);
        }
        // One row makes it fail for all of them. The others still count, so it is looked for in halves.
        let (mut found, mut failed) = (BooleanBuilder::with_capacity(rows.num_rows()), 0);
        let mut left = vec![rows.clone()];
        while let Some(part) = left.pop() {
            match self.evaluate_all(&part) {
                Ok(part) => found.append_array(&part),
                Err(e) if part.num_rows() == 1 => {
                    tracing::debug!(error = %e, "a rule's condition failed on a row");
                    found.append_null();
                    failed += 1;
                }
                Err(_) => {
                    let half = part.num_rows() / 2;
                    left.push(part.slice(half, part.num_rows() - half));
                    left.push(part.slice(0, half));
                }
            }
        }
        (found.finish(), failed)
    }

    fn evaluate_all(&self, rows: &RecordBatch) -> Result<BooleanArray, DataFusionError> {
        let found = self.physical.evaluate(rows)?.into_array(rows.num_rows())?;
        Ok(found.as_boolean().clone())
    }
}

/// A function in `expr` whose result doesn't only depend on its arguments, such as `now`. It would
/// have the value from when the pipeline was opened, or another one when a batch is sent again.
fn changing_function(expr: &Expr) -> Option<String> {
    let mut found = None;
    let changing = expr.exists(|e| {
        if let Expr::ScalarFunction(f) = e
            && f.func.signature().volatility != Volatility::Immutable
        {
            found = Some(f.func.name().to_string());
        }
        Ok(found.is_some())
    });
    found.filter(|_| changing.unwrap_or(true))
}

#[cfg(test)]
mod tests {
    use timelake::arrow::array::{Array, Decimal128Array, Int64Array, StringArray};

    use super::*;

    fn rows() -> RecordBatch {
        let schema = timelake::parse_schema("n:long, tag:string").unwrap();
        let n = Int64Array::from(vec![Some(4), Some(0), None, Some(1), Some(0)]);
        let tag = StringArray::from(vec!["a", "b", "c", "d", "e"]);
        RecordBatch::try_new(schema, vec![Arc::new(n), Arc::new(tag)]).unwrap()
    }

    fn condition(sql: &str) -> Result<Condition, String> {
        let schema = DFSchema::try_from(rows().schema()).unwrap();
        Condition::alone(&schema, sql)
    }

    /// A row the condition fails on counts for nothing, and takes no other row with it.
    #[test]
    fn a_row_that_makes_a_condition_fail_does_not_stop_the_others() {
        let evaluate = |sql: &str, rows: &RecordBatch| {
            let (found, failed) = condition(sql).unwrap().evaluate(rows);
            (found.iter().collect::<Vec<_>>(), failed)
        };
        let (yes, no) = (Some(true), Some(false));
        assert_eq!(evaluate("n > 0", &rows()), (vec![yes, no, None, yes, no], 0));
        assert_eq!(evaluate("8 / n > 2", &rows()), (vec![no, None, None, yes, None], 2));
        assert_eq!(evaluate("tag IN ('a', 'e')", &rows()), (vec![yes, no, no, no, yes], 0));
        assert_eq!(evaluate("8 / n > 2", &rows().slice(1, 1)), (vec![None], 1));
        assert_eq!(evaluate("8 / n > 2", &rows().slice(0, 0)), (vec![], 0));
        assert_eq!(evaluate("true", &rows()).0.len(), rows().column(0).len());
    }

    /// As in a query, and not as the `double` nearest to it (#541).
    #[test]
    fn a_decimal_is_compared_with_the_number_as_it_is_written() {
        let schema = timelake::parse_schema("price: decimal(10,2)").unwrap();
        let prices = Decimal128Array::from(vec![123_456_788, 123_456_789, 123_456_790]);
        let prices = prices.with_precision_and_scale(10, 2).unwrap();
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(prices)]).unwrap();
        let schema = DFSchema::try_from(schema).unwrap();
        for (sql, expected) in [
            ("price = 1234567.89", [false, true, false]),
            ("price > 1234567.89", [false, false, true]),
            ("price <= 1234567.89", [true, true, false]),
            ("price > 1234567.885", [false, true, true]),
            ("1234567.89 NOT IN (price)", [true, false, true]),
        ] {
            let (found, failed) = Condition::alone(&schema, sql).unwrap().evaluate(&rows);
            assert_eq!((found, failed), (BooleanArray::from(expected.to_vec()), 0), "{sql}");
        }
    }

    #[test]
    fn a_condition_that_cannot_work_is_refused() {
        for (sql, expected) in [
            ("n >", "n >"),
            ("missing > 1", "missing"),
            ("n + 1", "not a condition"),
            ("n > 1; DROP TABLE x", "end of expression"),
            ("max(n) > 1", "max"),
            ("n > lag(n) OVER (ORDER BY tag)", "lag"),
            ("n IN (SELECT 1)", "n IN"),
            ("n > (SELECT 1)", "SELECT"),
            ("now() > '2026-01-01'", "now gives another result"),
            ("n > random()", "random gives another result"),
        ] {
            let error = condition(sql).map(drop).expect_err(sql);
            assert!(error.contains(expected), "{sql}: {error}");
        }
    }
}
