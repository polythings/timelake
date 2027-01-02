//! A number with a decimal point is compared with a decimal as it was written (spec 21).
//!
//! DataFusion reads `1234567.89` as a `double`, and compares that with a decimal as `decimal(30, 15)`. A `double` has 15
//! to 17 digits, so the last ones that this cast makes are noise (`1234567.889999999795200`), and no row is equal to it
//! (<https://github.com/apache/datafusion/issues/28053>). [`DecimalLiterals`] runs before types are matched and makes the
//! literal the decimal with the fewest digits that is read as this `double`. Up to 15 digits, that is the number in the
//! query. It keeps all its digits, so `price > 1.005` stays right for a price with two.

use arrow::array::types::{Decimal128Type, Decimal256Type, DecimalType};
use arrow::datatypes::{DataType, i256};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::AnalyzerRule;

/// Makes the `double` literals that a query compares with decimals into decimals.
#[derive(Debug)]
pub(super) struct DecimalLiterals;

impl AnalyzerRule for DecimalLiterals {
    fn name(&self) -> &'static str {
        "timelake_decimal_literals"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        let mut any = false;
        plan.apply_with_subqueries(|node| {
            any = has_double(node)?;
            Ok(if any { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
        })?;
        if !any {
            return Ok(plan);
        }
        plan.transform_up_with_subqueries(|plan| {
            if !has_double(&plan)? {
                return Ok(Transformed::no(plan));
            }
            let mut schema = merge_schema(&plan.inputs());
            if let LogicalPlan::TableScan(scan) = &plan {
                let table = DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?;
                schema.merge(&table);
            }
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                Ok(decimal_literals(expr, &schema)?.update_data(|expr| name.restore(expr)))
            })
        })
        .data()
    }
}

/// `expr`, on rows of `schema`, with the `double` literals that it compares with decimals as decimals.
pub(super) fn decimal_literals(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    expr.transform_up(|mut expr| {
        let changed = match &mut expr {
            Expr::BinaryExpr(e) if is_comparison(e.op) => compare(&mut e.left, vec![&mut *e.right], schema),
            Expr::Between(e) => compare(&mut e.expr, vec![&mut *e.low, &mut *e.high], schema),
            Expr::InList(e) => compare(&mut e.expr, e.list.iter_mut().collect(), schema),
            Expr::Case(e) => {
                let whens = e.when_then_expr.iter_mut().map(|(when, _)| &mut **when).collect();
                e.expr.as_mut().is_some_and(|expr| compare(expr, whens, schema))
            }
            _ => false,
        };
        Ok(if changed { Transformed::yes(expr) } else { Transformed::no(expr) })
    })
}

pub(super) fn is_comparison(op: Operator) -> bool {
    use Operator::{Eq, Gt, GtEq, IsDistinctFrom, IsNotDistinctFrom, Lt, LtEq, NotEq};
    matches!(op, Eq | NotEq | Lt | LtEq | Gt | GtEq | IsDistinctFrom | IsNotDistinctFrom)
}

/// Makes the literals of a comparison of `one` with each of `others` decimals, if the other side is one. Returns whether
/// there were any.
fn compare(one: &mut Expr, others: Vec<&mut Expr>, schema: &DFSchema) -> bool {
    let digits = |expr: &Expr| Digits::of_type(&expr.get_type(schema).ok()?);
    if let Some(value) = double(one) {
        let widest = others.iter().filter_map(|other| digits(other)).reduce(Digits::and);
        return replace(one, value, widest);
    }
    let doubles: Vec<(&mut Expr, f64)> = others.into_iter().filter_map(|e| double(e).map(|value| (e, value))).collect();
    if doubles.is_empty() {
        return false;
    }
    let with = digits(one);
    doubles.into_iter().fold(false, |changed, (literal, value)| replace(literal, value, with) || changed)
}

/// Makes `literal` a decimal that can be compared with decimals of `with`, if there are any, and it can.
fn replace(literal: &mut Expr, value: f64, with: Option<Digits>) -> bool {
    let Some(decimal) = with.and_then(|with| as_written(value, with)) else { return false };
    *literal = Expr::Literal(decimal, None);
    true
}

/// The value of a `double` literal.
fn double(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Literal(ScalarValue::Float64(value), _) => *value,
        Expr::Negative(expr) => double(expr).map(|value| -value),
        _ => None,
    }
}

/// Whether there is a `double` literal in the expressions of `node`.
fn has_double(node: &LogicalPlan) -> DfResult<bool> {
    let mut found = false;
    node.apply_expressions(|expr| {
        found = expr.exists(|e| Ok(matches!(e, Expr::Literal(ScalarValue::Float64(Some(_)), _))))?;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// How many digits decimals have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Digits {
    before_the_point: i32,
    after_the_point: i32,
}

impl Digits {
    fn of_type(data_type: &DataType) -> Option<Self> {
        use DataType::{Decimal32, Decimal64, Decimal128, Decimal256};
        let (Decimal32(p, s) | Decimal64(p, s) | Decimal128(p, s) | Decimal256(p, s)) = data_type else { return None };
        Some(Self { before_the_point: i32::from(*p) - i32::from(*s), after_the_point: i32::from(*s) })
    }

    /// What it takes for both.
    fn and(self, other: Self) -> Self {
        Self {
            before_the_point: self.before_the_point.max(other.before_the_point),
            after_the_point: self.after_the_point.max(other.after_the_point),
        }
    }

    fn all(self) -> i32 {
        self.before_the_point + self.after_the_point
    }
}

/// The decimal with the fewest digits that is read as `value`, in a type that decimals of `with` can be compared with
/// without a loss: DataFusion casts both sides to a decimal with the digits of both. `None` if no type has as many.
fn as_written(value: f64, with: Digits) -> Option<ScalarValue> {
    let text = format!("{value:e}");
    let (number, exponent) = text.split_once('e')?;
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let exponent = exponent.parse::<i32>().ok()? - i32::try_from(fraction.len()).ok()?;
    let zeros = usize::try_from(exponent).unwrap_or(0);
    let after_the_point = (-exponent).max(0);
    let count = i32::try_from(whole.trim_start_matches('-').len() + fraction.len() + zeros).ok()?;
    let literal = Digits { before_the_point: (count - after_the_point).max(0), after_the_point };
    let needed = with.and(literal).all();
    if needed > i32::from(Decimal256Type::MAX_PRECISION) {
        return None;
    }
    let unscaled = format!("{whole}{fraction}{}", "0".repeat(zeros));
    let (precision, scale) = (u8::try_from(literal.all().max(1)).ok()?, i8::try_from(after_the_point).ok()?);
    Some(if needed <= i32::from(Decimal128Type::MAX_PRECISION) {
        ScalarValue::Decimal128(Some(unscaled.parse().ok()?), precision, scale)
    } else {
        ScalarValue::Decimal256(Some(i256::from_string(&unscaled)?), precision, scale)
    })
}

#[cfg(test)]
mod tests;
