//! Casts of the structs, lists, and maps in a file to the types of the table, field by field (#371).
//!
//! If a column has another type in a file than in the table, DataFusion's scan casts it. It finds the fields of a
//! struct by their names, also in a list. But it leaves a map, and a list of another kind, to Arrow. If the file lacks
//! one of the table's fields there, Arrow goes by position: a field gets the values of another. [`NestedCasts`] takes
//! over the columns where that can happen. All others are cast as before.

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use datafusion::physical_plan::PhysicalExpr;
use timelake_format::nested::fit_column;

/// The adapter for scans of a table with `schema`: `other`, which also takes over nested columns if there are any.
pub(super) fn with_nested_casts(
    schema: &Schema,
    other: Option<Arc<dyn PhysicalExprAdapterFactory>>,
) -> Option<Arc<dyn PhysicalExprAdapterFactory>> {
    if !schema.fields().iter().any(|f| holds_struct(f.data_type())) {
        return other;
    }
    let others = other.unwrap_or_else(|| Arc::new(DefaultPhysicalExprAdapterFactory));
    Some(Arc::new(NestedCasts { others }))
}

/// Whether a value of `data_type` has a struct in it. The entries of a map don't count as one.
fn holds_struct(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(_) => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => holds_struct(f.data_type()),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(both) => both.iter().any(|f| holds_struct(f.data_type())),
            _ => false,
        },
        _ => false,
    }
}

/// Whether DataFusion can cast `file` to `table`, and finds every field by its name.
fn is_cast_by_name(file: &DataType, table: &DataType) -> bool {
    match (file, table) {
        (file, table) if file == table => true,
        (DataType::Struct(file), DataType::Struct(table)) => {
            let mut found = table.iter().filter_map(|t| Some((file.find(t.name())?.1, t))).peekable();
            // DataFusion refuses structs that have no name in common.
            found.peek().is_some() && found.all(|(f, t)| is_cast_by_name(f.data_type(), t.data_type()))
        }
        (DataType::List(file), DataType::List(table)) => is_cast_by_name(file.data_type(), table.data_type()),
        (_, table) => !holds_struct(table),
    }
}

/// Makes the adapters for the expressions of a scan, one per file.
#[derive(Debug)]
struct NestedCasts {
    /// Makes those for all other columns.
    others: Arc<dyn PhysicalExprAdapterFactory>,
}

impl PhysicalExprAdapterFactory for NestedCasts {
    fn create(&self, table: SchemaRef, file: SchemaRef) -> DfResult<Arc<dyn PhysicalExprAdapter>> {
        let mut columns = HashMap::new();
        let mut fields = table.fields().to_vec();
        for field in &mut fields {
            if let Some((_, there)) = file.fields().find(field.name())
                && !is_cast_by_name(there.data_type(), field.data_type())
            {
                let table = std::mem::replace(field, Arc::clone(there));
                columns.insert(table.name().clone(), table);
            }
        }
        if columns.is_empty() {
            return self.others.create(table, file);
        }
        // To the other adapter, these columns have the types that they have in the file, so it leaves them alone.
        let others = Schema::new_with_metadata(fields, table.metadata().clone());
        let others = self.others.create(Arc::new(others), Arc::clone(&file))?;
        Ok(Arc::new(NestedAdapter { columns, file, others }))
    }
}

#[derive(Debug)]
struct NestedAdapter {
    /// The columns to cast, as the table has them.
    columns: HashMap<String, FieldRef>,
    file: SchemaRef,
    others: Arc<dyn PhysicalExprAdapter>,
}

impl PhysicalExprAdapter for NestedAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> DfResult<Arc<dyn PhysicalExpr>> {
        let cast = |e: Arc<dyn PhysicalExpr>| {
            let new = match self.field_access(&e)? {
                Some(field) => Some(field),
                None => self.column(&e)?,
            };
            Ok(match new {
                Some(new) => Transformed::new(new, true, TreeNodeRecursion::Jump),
                None => Transformed::no(e),
            })
        };
        self.others.rewrite(expr.transform_down(cast)?.data)
    }
}

impl NestedAdapter {
    /// One of the columns to cast, cast.
    fn column(&self, e: &Arc<dyn PhysicalExpr>) -> DfResult<Option<Arc<dyn PhysicalExpr>>> {
        let Some((column, field)) = self.taken(e) else { return Ok(None) };
        let column = Arc::new(Column::new_with_schema(column.name(), &self.file)?);
        Ok(Some(Arc::new(NestedCast { value: column, field: Arc::clone(field) })))
    }

    /// A field of such a column, `column['a']['b']`, cast after it is read. In a condition on a field, the cast may not
    /// come between the two: the scan knows only `column['a']` as something it can filter rows with while decoding, and
    /// would ignore a condition that it took over when it was planned.
    fn field_access(&self, e: &Arc<dyn PhysicalExpr>) -> DfResult<Option<Arc<dyn PhysicalExpr>>> {
        let Some(access) = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(e.as_ref()) else { return Ok(None) };
        let Some((of, names)) = access.args().split_first() else { return Ok(None) };
        let Some((column, field)) = self.taken(of) else { return Ok(None) };
        let path: Option<Vec<&str>> =
            names.iter().map(|name| name.downcast_ref::<Literal>()?.value().try_as_str()?).collect();
        let Some(field) = path.as_ref().and_then(|path| field_at(field, path)) else { return Ok(None) };
        let Some(there) = path.and_then(|path| field_at(self.file.field_with_name(column.name()).ok()?, &path)) else {
            let null = ScalarValue::try_new_null(field.data_type())?;
            return Ok(Some(Arc::new(Literal::new_with_metadata(null, Some(FieldMetadata::from(field))))));
        };
        let mut args: Vec<Arc<dyn PhysicalExpr>> = access.args().to_vec();
        args[0] = Arc::new(Column::new_with_schema(column.name(), &self.file)?);
        let (function, options) = (Arc::new(access.fun().clone()), Arc::new(access.config_options().clone()));
        let value: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(function, args, &self.file, options)?);
        let field = Arc::new(field.clone());
        Ok(Some(if *there == *field {
            value
        } else if is_cast_by_name(there.data_type(), field.data_type()) {
            Arc::new(CastExpr::new_with_target_field(value, field, None))
        } else {
            Arc::new(NestedCast { value, field })
        }))
    }

    /// The column that `e` is and its field in the table, if it is one of those to cast.
    fn taken<'a>(&'a self, e: &'a Arc<dyn PhysicalExpr>) -> Option<(&'a Column, &'a FieldRef)> {
        let column = e.downcast_ref::<Column>()?;
        Some((column, self.columns.get(column.name())?))
    }
}

/// The field that `path` leads to in the struct `field`.
fn field_at<'a>(field: &'a Field, path: &[&str]) -> Option<&'a Field> {
    path.iter().try_fold(field, |field, name| match field.data_type() {
        DataType::Struct(fields) => fields.find(name).map(|(_, inner)| inner.as_ref()),
        _ => None,
    })
}

/// A nested value of a file with the type that `field` has in the table.
#[derive(Debug, Eq)]
struct NestedCast {
    value: Arc<dyn PhysicalExpr>,
    field: FieldRef,
}

// By hand, since the derived `eq` would move the value out of its `Arc` (rust-lang/rust#78808).
impl PartialEq for NestedCast {
    fn eq(&self, other: &Self) -> bool {
        self.value.eq(&other.value) && self.field == other.field
    }
}

impl Hash for NestedCast {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.value.hash(state);
        self.field.hash(state);
    }
}

impl fmt::Display for NestedCast {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CAST_FIELDS({} AS {})", self.value, self.field.data_type())
    }
}

impl PhysicalExpr for NestedCast {
    fn data_type(&self, _: &Schema) -> DfResult<DataType> {
        Ok(self.field.data_type().clone())
    }

    fn nullable(&self, input: &Schema) -> DfResult<bool> {
        Ok(self.field.is_nullable() || self.value.nullable(input)?)
    }

    fn return_field(&self, _: &Schema) -> DfResult<FieldRef> {
        Ok(Arc::clone(&self.field))
    }

    fn evaluate(&self, batch: &RecordBatch) -> DfResult<ColumnarValue> {
        let value = self.value.evaluate(batch)?.into_array(batch.num_rows())?;
        // First the values, as DataFusion casts them everywhere else, and then the fields around them.
        let types = with_values_of(value.data_type(), self.field.data_type());
        let strict = CastOptions { safe: false, ..CastOptions::default() };
        let value = if types == *value.data_type() { value } else { cast_with_options(&value, &types, &strict)? };
        let fitted = fit_column(&value, &self.field)
            .map_err(|e| DataFusionError::Execution(format!("column {:?}: {e}", self.field.name())))?;
        Ok(ColumnarValue::Array(fitted))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.value]
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn PhysicalExpr>>) -> DfResult<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self { value: Arc::clone(&children[0]), field: Arc::clone(&self.field) }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CAST_FIELDS(")?;
        self.value.fmt_sql(f)?;
        write!(f, " AS {})", self.field.data_type())
    }
}

/// `file` with its own fields, whose values have the types that they have in `table`. It has the same fields at every
/// place, so a cast to it moves none.
fn with_values_of(file: &DataType, table: &DataType) -> DataType {
    use DataType::{FixedSizeList, LargeList, List, Map, Struct};
    let field = |file: &FieldRef, table: &FieldRef| {
        Arc::new(file.as_ref().clone().with_data_type(with_values_of(file.data_type(), table.data_type())))
    };
    match (file, table) {
        (Struct(file), Struct(table)) => {
            let known = |f: &FieldRef| table.find(f.name()).map_or_else(|| Arc::clone(f), |(_, t)| field(f, t));
            Struct(file.iter().map(known).collect())
        }
        (List(file), List(table)) => List(field(file, table)),
        (LargeList(file), List(table)) => LargeList(field(file, table)),
        (FixedSizeList(file, size), List(table)) => FixedSizeList(field(file, table), *size),
        (Map(file, sorted), Map(table, _)) => match (file.data_type(), table.data_type()) {
            // The key and the value, whatever a writer calls them.
            (Struct(both), Struct(table)) => {
                let both: Fields = both.iter().zip(table).map(|(f, t)| field(f, t)).collect();
                Map(Arc::new(file.as_ref().clone().with_data_type(Struct(both))), *sorted)
            }
            _ => Map(Arc::clone(file), *sorted),
        },
        (file, table) if holds_struct(table) => file.clone(),
        (_, table) => table.clone(),
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, AsArray, StructArray, TimestampNanosecondArray};
    use arrow::datatypes::{TimeUnit, TimestampMicrosecondType};

    use super::*;

    fn structs(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(fields.iter().map(|(name, t)| Field::new(*name, t.clone(), true)).collect())
    }

    fn element(t: DataType) -> FieldRef {
        Arc::new(Field::new("element", t, true))
    }

    fn map(value: DataType) -> DataType {
        let both = [Field::new("key", DataType::Int32, false), Field::new("value", value, true)];
        DataType::Map(Arc::new(Field::new("entries", DataType::Struct(both.into_iter().collect()), false)), false)
    }

    /// A column stays with DataFusion where that finds every field, so what the scan recognizes stays the same.
    #[test]
    fn only_columns_that_need_it_are_taken_over() {
        let int = DataType::Int32;
        let (then, now) =
            (structs(&[("x", int.clone()), ("y", int.clone())]), structs(&[("x", int.clone()), ("z", int)]));
        let other = structs(&[("a", DataType::Int32)]);
        for (file, table, by_name) in [
            (then.clone(), now.clone(), true),
            (DataType::List(element(then.clone())), DataType::List(element(now.clone())), true),
            (DataType::LargeList(element(DataType::Int32)), DataType::List(element(DataType::Int64)), true),
            (map(DataType::Int32), map(DataType::Int64), true),
            (map(then.clone()), map(then.clone()), true),
            (map(then.clone()), map(now.clone()), false),
            (DataType::LargeList(element(then.clone())), DataType::List(element(now.clone())), false),
            (DataType::FixedSizeList(element(then.clone()), 2), DataType::List(element(now.clone())), false),
            (structs(&[("m", map(then.clone()))]), structs(&[("m", map(now.clone()))]), false),
            (other, now, false),
        ] {
            assert_eq!(is_cast_by_name(&file, &table), by_name, "{file} to {table}");
        }

        let plain = Schema::new(vec![Field::new("l", DataType::List(element(DataType::Int32)), true)]);
        assert!(with_nested_casts(&plain, None).is_none());
        let nested = Schema::new(vec![Field::new("m", map(then), true)]);
        assert!(with_nested_casts(&nested, None).is_some());
    }

    /// Values change their types as in columns that aren't nested: digits that microseconds can't hold are cut off.
    #[test]
    fn values_are_cast_as_everywhere_else() {
        let time = |unit| DataType::Timestamp(unit, None);
        let fields = Fields::from(vec![Field::new("t", time(TimeUnit::Nanosecond), true)]);
        let times: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1_999), None]));
        let file: ArrayRef = Arc::new(StructArray::new(fields, vec![times], None));
        let batch = RecordBatch::try_from_iter([("s", file)]).unwrap();
        let table = structs(&[("new", DataType::Int32), ("t", time(TimeUnit::Microsecond))]);
        let value = Arc::new(Column::new("s", 0));
        let cast = NestedCast { value, field: Arc::new(Field::new("s", table.clone(), true)) };
        let answer = cast.evaluate(&batch).unwrap().into_array(2).unwrap();
        assert_eq!(answer.data_type(), &table);
        let answer = answer.as_struct();
        assert_eq!(answer.column(0).null_count(), 2);
        let times = answer.column(1).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(times.iter().collect::<Vec<_>>(), [Some(1), None]);
    }
}
