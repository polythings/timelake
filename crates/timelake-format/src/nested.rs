//! Columns written with an earlier schema, in the types the table has now. Another program can add,
//! drop, rename, and widen the fields inside structs, lists, and maps, as it can columns.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, MapArray, StructArray, new_null_array};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, FieldRef, Fields};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::error::{WriteError, WriteResult};
use crate::rows::convert;

/// The fields `now` of the table or of a struct, from `columns` with the fields `then`, `rows` long.
///
/// As in Iceberg, a field is known by its id: one that was renamed keeps its values, one that was
/// dropped is left out, and a new one is null, or an error if it is required. Names count only if
/// none of `then` has an id.
pub fn fit_fields(then: &Fields, columns: &[ArrayRef], now: &Fields, rows: usize) -> WriteResult<Vec<ArrayRef>> {
    let fit_field = |now: &FieldRef| match position(then, now) {
        Some(i) => fit_column(&columns[i], now),
        None if now.is_nullable() => Ok(new_null_array(now.data_type(), rows)),
        None => Err(WriteError::invalid(format!("required column {:?} is missing", now.name()))),
    };
    now.iter().map(fit_field).collect()
}

/// Which of the fields `then` is the table's field `now`.
fn position(then: &Fields, now: &Field) -> Option<usize> {
    let id = |f: &Field| f.metadata().get(PARQUET_FIELD_ID_META_KEY).cloned();
    let by_id = then.iter().any(|f| id(f).is_some());
    then.iter().position(|then| match id(then) {
        Some(then) => Some(then) == id(now),
        // Among fields with ids, one without is none of the table's.
        None => !by_id && then.name() == now.name(),
    })
}

/// Whether a value of the type `then` lacks a field of `now` that is required, at any depth.
pub fn lacks_required(then: &DataType, now: &DataType) -> bool {
    use DataType::{FixedSizeList, LargeList, List, Map, Struct};
    match (then, now) {
        (Struct(then), Struct(now)) => now.iter().any(|now| match position(then, now) {
            Some(i) => lacks_required(then[i].data_type(), now.data_type()),
            None => !now.is_nullable(),
        }),
        (List(then) | LargeList(then) | FixedSizeList(then, _), List(now)) => {
            lacks_required(then.data_type(), now.data_type())
        }
        (Map(then, _), Map(now, _)) => match (then.data_type(), now.data_type()) {
            // The key and the value, whatever a writer calls them.
            (Struct(then), Struct(now)) => {
                then.iter().zip(now).any(|(then, now)| lacks_required(then.data_type(), now.data_type()))
            }
            _ => false,
        },
        _ => false,
    }
}

/// `column` with the type of `now`, the same column in the table: its fields as [`fit_fields`] has
/// them, and its values converted as [`crate::rows::align_batch`] does.
pub fn fit_column(column: &ArrayRef, now: &Field) -> WriteResult<ArrayRef> {
    let nulls = column.nulls().cloned();
    Ok(match (column.data_type(), now.data_type()) {
        (from, to) if from == to => column.clone(),
        (DataType::Struct(then), DataType::Struct(now)) => {
            let columns = fit_fields(then, column.as_struct().columns(), now, column.len())?;
            Arc::new(StructArray::try_new_with_length(now.clone(), columns, nulls, column.len())?)
        }
        // As files keep the lists of other writers, a fixed size among them.
        (DataType::LargeList(then) | DataType::FixedSizeList(then, _), DataType::List(_)) => {
            fit_column(&cast(column, &DataType::List(then.clone()))?, now)?
        }
        (DataType::List(_), DataType::List(element)) => {
            let list = column.as_list::<i32>();
            let values = fit_column(list.values(), element)?;
            Arc::new(ListArray::try_new(element.clone(), list.offsets().clone(), values, nulls)?)
        }
        (DataType::Map(..), DataType::Map(entry, sorted)) => {
            let map = column.as_map();
            let entries = fit_entries(map, entry)?;
            Arc::new(MapArray::try_new(entry.clone(), map.offsets().clone(), entries, nulls, *sorted)?)
        }
        _ => convert(column, now)?,
    })
}

/// The entries of `map` with the type of `now`. Writers name the key and the value differently, but
/// the key is always the first.
fn fit_entries(map: &MapArray, now: &Field) -> WriteResult<StructArray> {
    let DataType::Struct(fields) = now.data_type() else {
        return Err(WriteError::invalid(format!("the entries of a map can't be {}", now.data_type())));
    };
    let columns = [map.keys(), map.values()].into_iter().zip(fields).map(|(c, f)| fit_column(c, f));
    Ok(StructArray::try_new(fields.clone(), columns.collect::<WriteResult<Vec<_>>>()?, None)?)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow_array::types::Int64Type;
    use arrow_array::{Float64Array, Int64Array};

    use super::*;

    fn field(id: i32, name: &str, data_type: DataType) -> Field {
        let id = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())]);
        Field::new(name, data_type, true).with_metadata(id)
    }

    fn numbers(v: i64) -> ArrayRef {
        Arc::new(Int64Array::from(vec![v, v + 100]))
    }

    /// Two structs with `fields` and `columns`, the second one null; both in a list, with an empty
    /// one after it; and the same as the values of a map.
    fn nested(fields: &Fields, columns: Vec<ArrayRef>) -> (Fields, Vec<ArrayRef>) {
        let nulls = Int64Array::from(vec![Some(0), None]).nulls().cloned();
        let values = StructArray::new(fields.clone(), columns, nulls);
        let data_type = values.data_type().clone();
        let both_and_none = [Some(vec![Some(0), Some(0)]), Some(vec![])];
        let offsets = ListArray::from_iter_primitive::<Int64Type, _, _>(both_and_none).offsets().clone();
        let element = Arc::new(field(20, "element", data_type.clone()));
        let list = ListArray::new(element, offsets.clone(), Arc::new(values.clone()), None);
        let key = field(30, "key", DataType::Int64).with_nullable(false);
        let entry = Fields::from(vec![key, field(31, "value", data_type)]);
        let entries = StructArray::new(entry, vec![numbers(7), Arc::new(values.clone())], None);
        let entry = Arc::new(Field::new("key_value", entries.data_type().clone(), false));
        let map = MapArray::new(entry, offsets, entries, None, false);
        let columns: Vec<ArrayRef> = vec![Arc::new(values), Arc::new(list), Arc::new(map)];
        let named = ["s", "l", "m"].into_iter().zip(1..).zip(&columns);
        (named.map(|((name, id), c)| field(id, name, c.data_type().clone())).collect(), columns)
    }

    #[test]
    fn fields_are_known_by_their_id_at_any_depth() {
        let long = |id, name| field(id, name, DataType::Int64);
        let then = Fields::from(vec![long(10, "a"), long(11, "b"), long(12, "gone"), long(13, "wide")]);
        let (then, columns) = nested(&then, vec![numbers(1), numbers(2), numbers(3), numbers(4)]);
        // `a` and `b` changed names, `gone` is another field now, and `wide` has a wider type.
        let wide = field(13, "wide", DataType::Float64);
        let now = Fields::from(vec![long(11, "a"), long(10, "b"), wide, long(14, "gone")]);
        let floats = Arc::new(Float64Array::from(vec![4.0, 104.0]));
        let values = vec![numbers(2), numbers(1), floats, Arc::new(Int64Array::new_null(2))];
        let (table, expected) = nested(&now, values);
        assert_eq!(fit_fields(&then, &columns, &table, 2).unwrap(), expected);

        let required: Fields = now.iter().map(|f| f.as_ref().clone().with_nullable(f.name() != "gone")).collect();
        let error =
            fit_column(&columns[0], &field(1, "s", DataType::Struct(required.clone()))).unwrap_err().to_string();
        assert!(error.contains("required column \"gone\" is missing"), "{error}");
        let missing: Fields = vec![field(14, "gone", DataType::Int64).with_nullable(false)].into();
        let missing = nested(&missing, vec![numbers(1)]).0;
        for ((then, now), missing) in then.iter().zip(&table).zip(&missing) {
            assert!(!lacks_required(then.data_type(), now.data_type()), "{now}");
            assert!(lacks_required(then.data_type(), missing.data_type()), "{missing}");
        }
    }

    /// Another writer may leave out the ids; then the names say which field is which.
    #[test]
    fn fields_without_ids_are_known_by_name() {
        let plain = |name| Field::new(name, DataType::Int64, true);
        let then = Fields::from(vec![plain("b"), plain("a")]);
        let now = Fields::from(vec![field(1, "a", DataType::Int64), field(2, "c", DataType::Int64)]);
        let fitted = fit_fields(&then, &[numbers(1), numbers(2)], &now, 2).unwrap();
        assert_eq!(fitted, [numbers(2), Arc::new(Int64Array::new_null(2))]);

        // Except for the key and the value of a map, which have other names in other writers.
        let map = |key: Field, value: &str, column: ArrayRef| {
            let value = Field::new(value, column.data_type().clone(), true);
            let entries = StructArray::new(vec![key, value].into(), vec![numbers(7), column], None);
            let entry = Arc::new(Field::new("entries", entries.data_type().clone(), false));
            let one_each = [Some(vec![Some(0)]), Some(vec![Some(0)])];
            let offsets = ListArray::from_iter_primitive::<Int64Type, _, _>(one_each).offsets().clone();
            Arc::new(MapArray::new(entry, offsets, entries, None, false)) as ArrayRef
        };
        let floats = Arc::new(Float64Array::from(vec![1.0, 101.0]));
        let expected = map(field(30, "key", DataType::Int64).with_nullable(false), "value", floats);
        let written = map(plain("keys").with_nullable(false), "values", numbers(1));
        let now = Field::new("m", expected.data_type().clone(), true);
        assert_eq!(&fit_column(&written, &now).unwrap(), &expected);
    }
}
