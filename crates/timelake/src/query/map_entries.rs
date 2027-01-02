//! Entries of a map inside a struct, `column['map']['key']` (#377).
//!
//! DataFusion makes one access of it, `get_field(column, 'map', 'key')`, as if the key were a field of a struct. The
//! Parquet scan then looks for a column of the file with the path `column.map.key`. There is none, so it doesn't read
//! the column, and the query fails. And it accepts a condition on such an access when it is planned, but may not
//! recognize it when it opens a file, and leaves it out.
//!
//! So plans get two accesses instead, `get_field(get_field(column, 'map'), 'key')`. Then the scan reads the column, and
//! leaves conditions to a filter above it. It has to be the last step before the physical plan, since DataFusion's
//! optimizer would make one access of the two again.

use std::borrow::Cow;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ExprSchema};
use datafusion::error::Result as DfResult;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{Expr, LogicalPlan};

/// `plan` with two accesses for each entry of a map inside a struct. Its columns keep their names.
pub(super) fn split_map_entries(plan: &LogicalPlan) -> DfResult<Cow<'_, LogicalPlan>> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found |= has_paths(node)?;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    if !found {
        return Ok(Cow::Borrowed(plan));
    }
    let split = plan.clone().transform_down_with_subqueries(|node| {
        if !has_paths(&node)? {
            return Ok(Transformed::no(node));
        }
        let schema = match &node {
            // Its conditions, which may be on columns that the query doesn't read.
            LogicalPlan::TableScan(scan) => {
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            _ => merge_schema(&node.inputs()),
        };
        let names = NamePreserver::new(&node);
        node.map_expressions(|expr| {
            let name = names.save(&expr);
            let split = expr.transform_up(|e| Ok(split(e, &schema)))?;
            Ok(split.update_data(|e| name.restore(e)))
        })
    });
    Ok(Cow::Owned(split?.data))
}

/// Whether an expression of `node` has a [`path`] in it.
fn has_paths(node: &LogicalPlan) -> DfResult<bool> {
    let mut found = false;
    node.apply_expressions(|expr| {
        found |= expr.exists(|e| Ok(path(e).is_some()))?;
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })?;
    Ok(found)
}

/// The function, the column, and the names and keys of an access to something at least two steps inside a column.
fn path(expr: &Expr) -> Option<(&ScalarFunction, &Column, &[Expr])> {
    let Expr::ScalarFunction(access) = expr else { return None };
    match access.args.as_slice() {
        [Expr::Column(column), keys @ ..] if keys.len() > 1 && access.func.inner().is::<GetFieldFunc>() => {
            Some((access, column, keys))
        }
        _ => None,
    }
}

fn split(expr: Expr, schema: &DFSchema) -> Transformed<Expr> {
    let split = path(&expr).and_then(|(access, column, keys)| {
        let map = keys_to_map(schema.field_from_column(column).ok()?.data_type(), keys)?;
        let part = |of: Expr, keys: &[Expr]| {
            let args = std::iter::once(of).chain(keys.iter().cloned()).collect();
            Expr::ScalarFunction(ScalarFunction::new_udf(access.func.clone(), args))
        };
        Some(part(part(Expr::Column(column.clone()), &keys[..map]), &keys[map..]))
    });
    split.map_or_else(|| Transformed::no(expr), Transformed::yes)
}

/// How many of `keys` lead from a struct to a map in it, if they go on inside that map.
fn keys_to_map(mut data_type: &DataType, keys: &[Expr]) -> Option<usize> {
    for (before, key) in keys.iter().enumerate() {
        match (data_type, key) {
            (DataType::Struct(fields), Expr::Literal(name, _)) => {
                data_type = fields.find(name.try_as_str()??)?.1.data_type();
            }
            (DataType::Map(..), _) if before > 0 => return Some(before),
            _ => return None,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Fields, Schema};
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::datasource::provider_as_source;
    use datafusion::functions::core::get_field;
    use datafusion::logical_expr::{LogicalPlanBuilder, TableScanBuilder, TableSource, col, lit};

    use super::*;

    fn structs(fields: Vec<Field>) -> DataType {
        DataType::Struct(Fields::from(fields))
    }

    /// A table `r` with `device`, `s['n']`, and the map `s['t']['m']`.
    fn table() -> Arc<dyn TableSource> {
        let entry = vec![Field::new("key", DataType::Utf8, false), Field::new("value", DataType::Int32, true)];
        let map = DataType::Map(Arc::new(Field::new("entries", structs(entry), false)), false);
        let t = structs(vec![Field::new("m", map, true)]);
        let s = structs(vec![Field::new("n", DataType::Int32, true), Field::new("t", t, true)]);
        let schema = Schema::new(vec![Field::new("device", DataType::Int32, false), Field::new("s", s, true)]);
        provider_as_source(Arc::new(EmptyTable::new(Arc::new(schema))))
    }

    /// One access to what is inside `s`.
    fn inside(keys: &[&str]) -> Expr {
        get_field().call(std::iter::once(col("r.s")).chain(keys.iter().map(|&key| lit(key))).collect())
    }

    /// A scan has the conditions that the optimizer gave it, also on columns that the query doesn't read.
    #[test]
    fn the_conditions_of_a_scan_are_split() {
        let conditions = vec![inside(&["t", "m", "k"]).gt(lit(1)), inside(&["n"]).gt(lit(1))];
        let scan = TableScanBuilder::new("r", table()).with_projection(Some(vec![0])).with_filters(conditions);
        let plan = LogicalPlan::TableScan(scan.build().unwrap());
        let split = split_map_entries(&plan).unwrap();
        let LogicalPlan::TableScan(scan) = split.as_ref() else { panic!("{split}") };
        let conditions: Vec<String> = scan.filters.iter().map(ToString::to_string).collect();
        let entry = r#"get_field(get_field(r.s, Utf8("t"), Utf8("m")), Utf8("k")) > Int32(1)"#;
        assert_eq!(conditions, [entry, r#"get_field(r.s, Utf8("n")) > Int32(1)"#]);
    }

    #[test]
    fn columns_keep_their_names() {
        let read = LogicalPlanBuilder::scan("r", table(), None).unwrap();
        let read = read.project([inside(&["t", "m", "k"]), inside(&["t", "m", "k"]).alias("k")]).unwrap();
        let plan = read.build().unwrap();
        let split = split_map_entries(&plan).unwrap();
        assert_eq!(split.schema(), plan.schema());
        let LogicalPlan::Projection(columns) = split.as_ref() else { panic!("{split}") };
        let names: Vec<String> = columns.expr.iter().map(|e| e.schema_name().to_string()).collect();
        assert_eq!(names, ["r.s[t][m][k]", "k"]);
        assert_eq!(split.to_string().matches("get_field(get_field(").count(), 2, "{split}");
    }

    #[test]
    fn a_plan_without_them_stays_as_it_is() {
        let scan = LogicalPlanBuilder::scan("r", table(), None).unwrap();
        let plan = scan.filter(inside(&["n"]).gt(lit(1))).unwrap().build().unwrap();
        assert!(matches!(split_map_entries(&plan).unwrap(), Cow::Borrowed(_)));
    }
}
