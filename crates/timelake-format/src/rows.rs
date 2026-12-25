//! Preparing rows for a table, shared by the engine and the WASM writer: aligning batches to the
//! table schema, stamping the insertion time, sorting by `(partition, series…, time, insertion
//! time)`, splitting by partition, and keeping the latest write of each `(series…, time)` — every
//! file is then sorted and free of duplicates on its own, which dedup on read and streaming
//! compaction rely on.

use std::collections::{BTreeMap, HashMap};
use std::panic::resume_unwind;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{
    Array, ArrayRef, Int32Array, ListArray, MapArray, RecordBatch, StructArray, TimestampMicrosecondArray, UInt32Array,
    UInt64Array, new_null_array,
};
use arrow_cast::{CastOptions, cast, cast_with_options};
use arrow_ord::partition::partition;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, SortOptions, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::nullif::nullif;
use arrow_select::take::{take, take_record_batch};
use arrow_select::zip::zip;

use crate::Contract;
use crate::error::{WriteError, WriteResult};
use crate::lvi;
use crate::merge::{Merge, MergeOptions, Step};
use crate::order::stable_order;
use crate::text::{self, Misfit};

/// Ascending with nulls first: the order Timelake writes and declares for `(series…, time)`.
pub const ASCENDING: SortOptions = SortOptions { descending: false, nulls_first: true };

/// The time zone timestamps with any zone are stored in.
pub const UTC: &str = "+00:00";

/// Rows of one time partition (`None` for unpartitioned tables), sorted by the table's write order,
/// in one or more batches.
pub type PartitionRows = (Option<i32>, Vec<RecordBatch>);

/// Casts and reorders a batch to the table schema by column name. Missing nullable columns are
/// filled with nulls; extra columns are an error. Only conversions that keep every value are made
/// (see [`converts`]); a value that doesn't fit is an error, never a null.
pub fn align_batch(batch: &RecordBatch, schema: &SchemaRef) -> WriteResult<RecordBatch> {
    let input = batch.schema();
    if let Some(extra) = input.fields().iter().find(|f| schema.field_with_name(f.name()).is_err()) {
        return Err(WriteError::invalid(format!("column {:?} is not in the table schema", extra.name())));
    }
    let columns = schema
        .fields()
        .iter()
        .map(|f| match input.index_of(f.name()) {
            Ok(i) if batch.column(i).data_type() == f.data_type() => Ok(batch.column(i).clone()),
            Ok(i) => convert(batch.column(i), f),
            Err(_) if f.is_nullable() => Ok(new_null_array(f.data_type(), batch.num_rows())),
            Err(_) => Err(WriteError::invalid(format!("required column {:?} is missing", f.name()))),
        })
        .collect::<WriteResult<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| WriteError::invalid(format!("batch does not fit the table schema: {e}")))
}

/// How a column of one type becomes another without losing values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Conversion {
    /// A cast that errs on a value it can't convert (an integer out of range) rather than making it
    /// null.
    Checked,
    /// Each value must come back unchanged when cast back (between integers, floats and decimals,
    /// where a cast may round, and to a coarser time unit, where it truncates).
    RoundTrip,
    /// Text that is read ([`text::parse`]) as a value it has all of.
    Read,
}

/// Whether a column of type `from` can be written to a table column of type `to`, as long as its
/// values fit.
fn converts(from: &DataType, to: &DataType) -> bool {
    use DataType::{Dictionary, FixedSizeList, LargeList, LargeListView, List, ListView, Map, Struct};
    match (from, to) {
        (Dictionary(_, values), _) => converts(values, to),
        // Nested field names and metadata (Parquet field ids) don't matter.
        _ if from.equals_datatype(to) => true,
        (List(a) | LargeList(a) | FixedSizeList(a, _) | ListView(a) | LargeListView(a), List(b)) => {
            converts(a.data_type(), b.data_type())
        }
        (Struct(a), Struct(b)) => {
            let has_all = a.len() == b.len() && b.iter().all(|field| a.find(field.name()).is_some());
            has_all && all_convert(fields_for(a, b))
        }
        // The key and the value, whatever a writer calls them.
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) => all_convert(a.iter().zip(b)),
            _ => false,
        },
        _ => conversion(from, to).is_some(),
    }
}

/// Whether each of the `fields` can become the one beside it.
fn all_convert<'a>(mut fields: impl Iterator<Item = (&'a FieldRef, &'a FieldRef)>) -> bool {
    fields.all(|(from, to)| converts(from.data_type(), to.data_type()))
}

/// How single values of type `from` become ones of type `to`, if they can.
fn conversion(from: &DataType, to: &DataType) -> Option<Conversion> {
    use DataType::{
        Binary, BinaryView, Date32, Date64, Decimal128, Decimal256, Float16, Float32, Float64, LargeBinary, Null,
        Timestamp,
    };
    let int = DataType::is_integer;
    let float_bits = |t: &DataType| match t {
        Float16 => Some(16),
        Float32 => Some(32),
        Float64 => Some(64),
        _ => None,
    };
    let number = |t: &DataType| int(t) || float_bits(t).is_some() || matches!(t, Decimal128(..) | Decimal256(..));
    Some(match (from, to) {
        (Null, _) => Conversion::Checked,
        // A finer unit holds every value (a cast errs on overflow); a coarser one truncates.
        (Timestamp(..) | Date32 | Date64, Timestamp(..)) | (Date32 | Date64, Date32 | Date64) => {
            if tick_nanos(from)? >= tick_nanos(to)? { Conversion::Checked } else { Conversion::RoundTrip }
        }
        _ if int(from) && int(to) => Conversion::Checked,
        _ if float_bits(from).zip(float_bits(to)).is_some_and(|(f, t)| f <= t) => Conversion::Checked,
        _ if number(from) && number(to) => Conversion::RoundTrip,
        _ if is_text(from) && is_text(to) => Conversion::Checked,
        _ if is_text(from) && text::is_read_as(to) => Conversion::Read,
        (Binary | LargeBinary | BinaryView, Binary | LargeBinary | BinaryView) => Conversion::Checked,
        _ => return None,
    })
}

/// Where the struct `from` has the fields of the struct `to`: by their names if it has them all, else
/// in the same places, as in Arrow's cast.
fn places(from: &Fields, to: &Fields) -> Vec<usize> {
    let in_order = from.iter().zip(to).all(|(from, to)| from.name() == to.name());
    let by_name: Option<Vec<usize>> = to.iter().map(|field| Some(from.find(field.name())?.0)).collect();
    by_name.filter(|_| !in_order).unwrap_or_else(|| (0..to.len()).collect())
}

/// Each field of the struct `to`, after the one of `from` that becomes it.
fn fields_for<'a>(from: &'a Fields, to: &'a Fields) -> impl Iterator<Item = (&'a FieldRef, &'a FieldRef)> {
    places(from, to).into_iter().filter_map(|place| from.get(place)).zip(to)
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// Whether a file's column of type `from` can be rewritten as the table's type `to`: there is a
/// conversion, and the fields inside structs have the same names in the same places. A cast takes
/// them all by place if one of the names is missing, which would put values into the wrong field for
/// good.
pub fn rewritable(from: &DataType, to: &DataType) -> bool {
    same_names(from, to) && (from == to || converts(from, to))
}

fn same_names(from: &DataType, to: &DataType) -> bool {
    use DataType::{FixedSizeList, LargeList, List, Map, Struct};
    match (from, to) {
        (Struct(a), Struct(b)) => {
            let same =
                |(x, y): (&FieldRef, &FieldRef)| x.name() == y.name() && same_names(x.data_type(), y.data_type());
            a.len() == b.len() && a.iter().zip(b).all(same)
        }
        (List(a) | LargeList(a) | FixedSizeList(a, _), List(b) | LargeList(b) | FixedSizeList(b, _)) => {
            same_names(a.data_type(), b.data_type())
        }
        // What the key and the value are called differs between writers; which is which doesn't.
        (Map(a, _), Map(b, _)) => match (a.data_type(), b.data_type()) {
            (Struct(a), Struct(b)) => a.iter().zip(b).all(|(x, y)| same_names(x.data_type(), y.data_type())),
            _ => false,
        },
        _ => true,
    }
}

/// Nanoseconds in one unit of a date or timestamp type.
fn tick_nanos(t: &DataType) -> Option<i64> {
    Some(match t {
        DataType::Date32 => 86_400_000_000_000,
        DataType::Date64 | DataType::Timestamp(TimeUnit::Millisecond, _) => 1_000_000,
        DataType::Timestamp(TimeUnit::Second, _) => 1_000_000_000,
        DataType::Timestamp(TimeUnit::Microsecond, _) => 1_000,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => 1,
        _ => return None,
    })
}

/// `column` as `field`'s type, or an error naming the column if a value would be lost.
pub fn convert(column: &ArrayRef, field: &Field) -> WriteResult<ArrayRef> {
    let (from, to) = (column.data_type(), field.data_type());
    let name = field.name();
    if !converts(from, to) {
        return Err(WriteError::invalid(format!("column {name:?}: {from} can't be written to the table's {to}")));
    }
    cast_strictly(column, to).map_err(|e| {
        let why = if let ArrowError::CastError(why) = e { why } else { e.to_string() };
        WriteError::invalid(format!("column {name:?}: {why}"))
    })
}

/// `column` as type `to`, or an error if a value doesn't convert: any kind of list as a list, a struct
/// field by field, and a map by its keys and values. Arrow's own cast keeps the name that some kinds of
/// lists have for their elements, and refuses a map whose keys are sorted. Values that no row shows,
/// outside a slice or below a null, aren't converted, so they can't be the reason for an error.
fn cast_strictly(column: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    use DataType::{Dictionary, FixedSizeList, LargeList, LargeListView, List, ListView, Map, Struct};
    let nulls = column.nulls().cloned();
    Ok(match (column.data_type(), to) {
        (from, to) if from == to => column.clone(),
        // Unpacked first, so that a value no row has isn't converted.
        (Dictionary(_, values), to) => cast_strictly(&cast(column, values)?, to)?,
        (LargeList(element) | FixedSizeList(element, _) | ListView(element) | LargeListView(element), List(_)) => {
            cast_strictly(&cast(column, &List(element.clone()))?, to)?
        }
        (List(_), List(element)) => {
            let list = column.as_list::<i32>();
            let column = only_shown(column, list.value_offsets(), list.values())?;
            let list = column.as_list::<i32>();
            let values = cast_strictly(list.values(), element.data_type())?;
            Arc::new(ListArray::try_new(element.clone(), list.offsets().clone(), values, nulls)?)
        }
        (Struct(given), Struct(fields)) => {
            let columns = column.as_struct().columns();
            let columns = places(given, fields).into_iter().filter_map(|i| columns.get(i));
            let columns: Vec<_> = if column.null_count() == 0 {
                columns.cloned().collect()
            } else {
                let hidden = arrow_arith::boolean::is_null(column)?;
                columns.map(|values| nullif(values, &hidden)).collect::<Result<_, _>>()?
            };
            let columns = cast_each(&columns, fields)?;
            Arc::new(StructArray::try_new_with_length(fields.clone(), columns, nulls, column.len())?)
        }
        (Map(..), Map(entry, sorted)) => {
            let map = column.as_map();
            let column = only_shown(column, map.value_offsets(), map.keys())?;
            let map = column.as_map();
            let Struct(fields) = entry.data_type() else {
                return Err(ArrowError::CastError(format!("a map can't have {} for its entries", entry.data_type())));
            };
            let columns = cast_each(&[map.keys().clone(), map.values().clone()], fields)?;
            check_keys(map.keys(), &columns[0], map.value_offsets())?;
            let entries = StructArray::try_new(fields.clone(), columns, None)?;
            Arc::new(MapArray::try_new(entry.clone(), map.offsets().clone(), entries, nulls, *sorted)?)
        }
        _ => cast_values(column, to)?,
    })
}

/// Single `values` as type `to`, or an error if one of them doesn't convert or would change.
fn cast_values(values: &ArrayRef, to: &DataType) -> Result<ArrayRef, ArrowError> {
    let from = values.data_type();
    let how = conversion(from, to);
    if how == Some(Conversion::Read) {
        return text::parse(values, to)?.map_err(|Misfit(row)| {
            let value = text::values(values).ok().and_then(|mut values| values.nth(row).flatten()).unwrap_or_default();
            ArrowError::CastError(format!("{value:?} can't be stored as {to}, the table's type, without changing it"))
        });
    }
    let out = cast_with_options(values, to, &CastOptions { safe: false, ..CastOptions::default() })
        .map_err(|e| ArrowError::CastError(format!("{from} can't be cast to the table's {to}: {e}")))?;
    if how == Some(Conversion::RoundTrip) {
        let back = cast(&out, from)?;
        if *back != **values {
            let example = first_changed(values, &back).map_or_default(|value| format!(", such as {value}"));
            return Err(ArrowError::CastError(format!(
                "some {from} values are not exactly {to}, the table's type{example}; cast them first"
            )));
        }
    }
    Ok(out)
}

/// The first of `values` that isn't the same `back`, as text.
fn first_changed(values: &ArrayRef, back: &ArrayRef) -> Option<String> {
    let row = (0..values.len()).find(|row| *values.slice(*row, 1) != *back.slice(*row, 1))?;
    let text = cast(&values.slice(row, 1), &DataType::Utf8).ok()?;
    text.is_valid(0).then(|| text.as_string::<i32>().value(0).to_string())
}

/// The lists or maps of `column`, whose `offsets` lead into `values`, without the values that no row
/// shows.
fn only_shown(column: &ArrayRef, offsets: &[i32], values: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let ends = [offsets.first(), offsets.last()].map(|end| end.and_then(|&end| usize::try_from(end).ok()));
    if column.null_count() == 0 && ends == [Some(0), Some(values.len())] {
        return Ok(column.clone());
    }
    take(column, &UInt64Array::from_iter_values((0..).take(column.len())), None)
}

fn cast_each(columns: &[ArrayRef], fields: &Fields) -> Result<Vec<ArrayRef>, ArrowError> {
    columns.iter().zip(fields).map(|(column, field)| cast_strictly(column, field.data_type())).collect()
}

/// Errs if two keys of one map were different when `given` and are the same now, as the texts `1` and
/// `01` are as numbers.
fn check_keys(given: &ArrayRef, keys: &ArrayRef, offsets: &[i32]) -> Result<(), ArrowError> {
    if given.data_type().equals_datatype(keys.data_type()) || is_text(keys.data_type()) {
        return Ok(());
    }
    let rows = |keys: &ArrayRef| {
        RowConverter::new(vec![SortField::new(keys.data_type().clone())])?.convert_columns(std::slice::from_ref(keys))
    };
    let (given, keys) = (rows(given)?, rows(keys)?);
    for map in offsets.windows(2) {
        let mut seen = HashMap::new();
        for entry in (map[0]..map[1]).filter_map(|entry| usize::try_from(entry).ok()) {
            let one = given.row(entry);
            if seen.insert(keys.row(entry), one).is_some_and(|other| other != one) {
                return Err(ArrowError::CastError("two keys of a map would be the same".into()));
            }
        }
    }
    Ok(())
}

/// `batch` with its insertion-time `column` set to `now` (µs since the epoch) where it is missing or
/// null; values a caller supplied (an import keeping arrival times) stay.
pub fn with_ingest_time(batch: &RecordBatch, column: &str, now: i64) -> WriteResult<RecordBatch> {
    let n = batch.num_rows();
    let fill = || Arc::new(TimestampMicrosecondArray::from_value(now, n).with_timezone(UTC)) as ArrayRef;
    let ty = DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()));
    let schema = batch.schema();
    let Ok(i) = schema.index_of(column) else {
        let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(column, ty, false)));
        let mut columns = batch.columns().to_vec();
        columns.push(fill());
        return Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?);
    };
    if batch.column(i).null_count() == 0 {
        return Ok(batch.clone());
    }
    // Strict, so a value that doesn't convert is an error rather than a null stamped with `now`.
    let given = convert(batch.column(i), &Field::new(column, ty, true))?;
    let filled = zip(&arrow_arith::boolean::is_not_null(&given)?, &given, &fill())?;
    let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
    fields[i] = Arc::new(Field::new(column, filled.data_type().clone(), false));
    let mut columns = batch.columns().to_vec();
    columns[i] = filled;
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Input is sorted in groups of at most about this many bytes: a group is concatenated and sorted
/// at once, and an append of several groups merges its sorted groups. An Arrow string or binary
/// array holds at most 2 GiB, so no single sort may hold more.
const SORT_GROUP_BYTES: usize = 1 << 30;

/// The partition of each row, as a key column while sorted groups are merged.
const PARTITION: &str = "_timelake_partition";

/// Aligns `batches` to `schema`, stamps the insertion time `now`, sorts by `(partition, series…,
/// time, insertion time)` with input order as the tiebreak, splits by partition and, when dedup
/// is on, keeps the last of rows with the same `(series…, time)`.
pub fn sort_and_split(
    schema: &SchemaRef,
    contract: &Contract,
    batches: &[RecordBatch],
    now: i64,
) -> WriteResult<Vec<PartitionRows>> {
    sort_and_split_in_groups(schema, contract, batches, now, SORT_GROUP_BYTES)
}

fn sort_and_split_in_groups(
    schema: &SchemaRef,
    contract: &Contract,
    batches: &[RecordBatch],
    now: i64,
    group_bytes: usize,
) -> WriteResult<Vec<PartitionRows>> {
    let ingest = contract.ingest_time_column.as_deref();
    let aligned = batches
        .iter()
        .filter(|b| b.num_rows() > 0)
        .map(|b| align_batch(&ingest.map_or_else(|| Ok(b.clone()), |c| with_ingest_time(b, c, now))?, schema))
        .collect::<WriteResult<Vec<_>>>()?;
    let groups = groups_of(aligned, group_bytes);
    if let [group] = groups.as_slice() {
        return sort_group(schema, contract, group);
    }
    merge_groups(schema, contract, &groups)
}

/// `batches` in consecutive groups of at most `bytes` each (a larger batch is a group of its own).
fn groups_of(batches: Vec<RecordBatch>, bytes: usize) -> Vec<Vec<RecordBatch>> {
    let mut groups: Vec<Vec<RecordBatch>> = vec![];
    let mut size = 0;
    for batch in batches {
        let n = batch.get_array_memory_size();
        match groups.last_mut() {
            Some(group) if size + n <= bytes => {
                size += n;
                group.push(batch);
            }
            _ => {
                size = n;
                groups.push(vec![batch]);
            }
        }
    }
    groups
}

/// One group's rows, sorted, split by partition and deduplicated.
fn sort_group(schema: &SchemaRef, contract: &Contract, group: &[RecordBatch]) -> WriteResult<Vec<PartitionRows>> {
    let all = concat_batches(schema, group)?;
    let partitions = partition_values(&all, contract)?;
    let mut keys: Vec<ArrayRef> =
        partitions.iter().map(|p| Arc::new(Int32Array::from(p.clone())) as ArrayRef).collect();
    keys.extend(columns(&all, &contract.write_order())?);
    let runs = match partitions {
        None => vec![(None, all.num_rows())],
        // Sorted, the rows of a partition are one run.
        Some(p) => {
            let mut counts = BTreeMap::new();
            p.chunk_by(|a, b| a == b).for_each(|run| *counts.entry(Some(run[0])).or_default() += run.len());
            counts.into_iter().collect()
        }
    };
    let sorted = in_order(all, &keys)?;
    let dedup = contract.dedup && !contract.sort_columns().is_empty();
    let mut out = vec![];
    let mut offset = 0;
    for (partition, len) in runs {
        let rows = sorted.slice(offset, len);
        let rows = if dedup { last_per_group(&rows, &contract.sort_columns())? } else { rows };
        out.push((partition, vec![rows]));
        offset += len;
    }
    Ok(out)
}

/// Sorts each group with its partition as a leading key column, then merges the groups in that
/// order (with dedup: the last write of each key kept), split by partition into batches of
/// `row_group_rows`.
fn merge_groups(
    schema: &SchemaRef,
    contract: &Contract,
    groups: &[Vec<RecordBatch>],
) -> WriteResult<Vec<PartitionRows>> {
    let partitioned = contract.time_column.is_some() && contract.chunk.is_some();
    let mut fields: Vec<_> = schema.fields().iter().cloned().collect();
    if partitioned {
        fields.push(Arc::new(Field::new(PARTITION, DataType::Int32, false)));
    }
    let keyed = Arc::new(Schema::new(fields));
    let mut keys: Vec<String> = partitioned.then(|| PARTITION.to_string()).into_iter().collect();
    keys.extend(contract.write_order());
    let mut runs = vec![];
    for group in groups {
        let all = concat_batches(schema, group)?;
        let mut columns = all.columns().to_vec();
        if let Some(p) = partition_values(&all, contract)? {
            columns.push(Arc::new(Int32Array::from(p)));
        }
        let all = RecordBatch::try_new(keyed.clone(), columns)?;
        runs.push(Some(stable_sort(&all, &keys)?));
    }
    let sort_columns = contract.sort_columns();
    let unique =
        if contract.dedup && !sort_columns.is_empty() { usize::from(partitioned) + sort_columns.len() } else { 0 };
    let names: Vec<&str> = keys.iter().map(String::as_str).collect();
    let options = MergeOptions { inputs: runs.len(), unique, batch_rows: contract.row_group_rows };
    let mut merge = Merge::new(keyed, &names, options)?;
    let mut out: Vec<PartitionRows> = vec![];
    loop {
        match merge.step()? {
            Step::Need(i) => merge.push(i, runs[i].take())?,
            Step::Output(batch) => {
                for (partition, rows) in split_partitions(&batch, partitioned)? {
                    match out.last_mut() {
                        Some((p, batches)) if *p == partition => batches.push(rows),
                        _ => out.push((partition, vec![rows])),
                    }
                }
            }
            Step::Done => break,
        }
    }
    Ok(out)
}

/// A merged batch's rows by partition, without the partition column.
fn split_partitions(batch: &RecordBatch, partitioned: bool) -> WriteResult<Vec<(Option<i32>, RecordBatch)>> {
    if !partitioned {
        return Ok(vec![(None, batch.clone())]);
    }
    let last = batch.num_columns() - 1;
    let values = batch.column(last).as_any().downcast_ref::<Int32Array>().expect("the partition column");
    let rows = batch.project(&(0..last).collect::<Vec<_>>())?;
    let mut out = vec![];
    let mut offset = 0;
    for run in values.values().chunk_by(|a, b| a == b) {
        out.push((Some(run[0]), rows.slice(offset, run.len())));
        offset += run.len();
    }
    Ok(out)
}

/// Partition value of every row (`None` for unpartitioned tables).
fn partition_values(batch: &RecordBatch, contract: &Contract) -> WriteResult<Option<Vec<i32>>> {
    let (Some(time_column), Some(chunk)) = (&contract.time_column, contract.chunk) else { return Ok(None) };
    let times =
        cast(batch.column(batch.schema().index_of(time_column)?), &DataType::Timestamp(TimeUnit::Microsecond, None))?;
    let Some(times) = times.as_any().downcast_ref::<TimestampMicrosecondArray>() else {
        return Err(WriteError::invalid(format!("time column {time_column:?} is not a timestamp")));
    };
    if times.null_count() > 0 {
        return Err(WriteError::invalid(format!("time column {time_column:?} contains nulls")));
    }
    let values = times.values().iter().map(|&t| chunk.value(t)).collect::<crate::Result<_>>()?;
    Ok(Some(values))
}

/// The columns of `batch` named `names`, in that order.
pub fn columns(batch: &RecordBatch, names: &[String]) -> WriteResult<Vec<ArrayRef>> {
    let schema = batch.schema();
    names.iter().map(|n| Ok(batch.column(schema.index_of(n)?).clone())).collect()
}

/// Row indices that sort by `keys` (ascending, nulls first), keeping input order among equal keys.
pub fn stable_sort_indices(keys: &[ArrayRef], rows: usize) -> WriteResult<UInt32Array> {
    let n = u32::try_from(rows).map_err(|_| too_many_rows(rows))?;
    Ok(stable_order(keys, rows)?.unwrap_or_else(|| UInt32Array::from_iter_values(0..n)))
}

/// `batch` sorted by `keys`, one value of each for a row, keeping input order among equal keys.
fn in_order(batch: RecordBatch, keys: &[ArrayRef]) -> WriteResult<RecordBatch> {
    let rows = batch.num_rows();
    if u32::try_from(rows).is_err() {
        return Err(too_many_rows(rows));
    }
    match stable_order(keys, rows)? {
        None => Ok(batch),
        Some(order) => taken(&batch, &order),
    }
}

/// The `rows` of `batch`, in this order.
fn taken(batch: &RecordBatch, rows: &UInt32Array) -> WriteResult<RecordBatch> {
    let columns = each_at_once(batch.num_columns(), batch.num_rows(), |i| take(batch.column(i), rows, None))?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// What `make` gives for each of `n` columns, on as many threads as there are cores if there are many rows. WebAssembly
/// has one.
fn each_at_once<T: Send>(
    n: usize,
    rows: usize,
    make: impl Fn(usize) -> Result<T, ArrowError> + Sync,
) -> Result<Vec<T>, ArrowError> {
    // Asking for the cores reads files on Linux, which takes longer than sorting a small append.
    let cores = || std::thread::available_parallelism().map_or(1, usize::from);
    let threads = if rows < 32 * 1024 { 1 } else { cores().min(n) };
    if threads < 2 {
        return (0..n).map(make).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let work = || {
        let more = || Some(next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)).filter(|i| *i < n);
        std::iter::from_fn(more).map(|i| (i, make(i))).collect::<Vec<_>>()
    };
    let mut made: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..threads).map(|_| scope.spawn(work)).collect();
        let joined = threads.into_iter().map(|thread| thread.join().unwrap_or_else(|panic| resume_unwind(panic)));
        joined.flatten().collect()
    });
    made.sort_unstable_by_key(|(i, _)| *i);
    made.into_iter().map(|(_, made)| made).collect()
}

/// `batch` sorted by its columns `names`, keeping input order among equal keys.
pub fn stable_sort(batch: &RecordBatch, names: &[String]) -> WriteResult<RecordBatch> {
    if names.is_empty() || batch.num_rows() == 0 {
        return Ok(batch.clone());
    }
    in_order(batch.clone(), &columns(batch, names)?)
}

/// The last row of each run of equal values in the columns `names` of a sorted batch (the last
/// row overall if `names` is empty).
pub fn last_per_group(sorted: &RecordBatch, names: &[String]) -> WriteResult<RecordBatch> {
    let rows = sorted.num_rows();
    if rows == 0 {
        return Ok(sorted.clone());
    }
    if names.is_empty() {
        return Ok(sorted.slice(rows - 1, 1));
    }
    let groups = partition(&columns(sorted, names)?)?.ranges();
    if groups.len() == rows {
        return Ok(sorted.clone());
    }
    let last: UInt32Array =
        groups.iter().map(|g| u32::try_from(g.end - 1)).collect::<Result<_, _>>().map_err(|_| too_many_rows(rows))?;
    Ok(take_record_batch(sorted, &last)?)
}

/// Newest row per series among `batches`, or `None` without a time column or rows. On equal
/// times the later insertion wins, then the later row (later input position), matching dedup's
/// "latest write wins".
pub fn latest_per_series(
    schema: &SchemaRef,
    contract: &Contract,
    batches: &[RecordBatch],
) -> WriteResult<Option<RecordBatch>> {
    if contract.time_column.is_none() || batches.iter().all(|b| b.num_rows() == 0) {
        return Ok(None);
    }
    let sorted = stable_sort(&concat_batches(schema, batches)?, &contract.write_order())?;
    Ok(Some(last_per_group(&sorted, &contract.series_key)?))
}

/// Newest row per series among `parts`, each already the newest rows of something, one per series
/// and sorted by the write order (as indexes are): merged, not sorted again, so extending an index
/// of a million series by an append costs a pass over it. Later parts win ties, as in
/// [`latest_per_series`]. Parts written before the table's `schema` changed are fitted to it.
///
/// `timelake upgrade` up to 0.7.0 built indexes that aren't sorted, and an append to one can have left a series in it
/// twice (#361). If a part isn't sorted, everything is sorted as in [`latest_per_series`], which puts that right.
pub fn merge_latest(
    schema: &SchemaRef,
    contract: &Contract,
    parts: &[RecordBatch],
) -> WriteResult<Option<RecordBatch>> {
    let parts = parts.iter().filter(|p| p.num_rows() > 0).map(|p| lvi::fit(p, schema));
    let parts = parts.collect::<WriteResult<Vec<_>>>()?;
    if contract.series_key.is_empty() || contract.time_column.is_none() {
        return latest_per_series(schema, contract, &parts);
    }
    let rows: usize = parts.iter().map(RecordBatch::num_rows).sum();
    if rows == 0 {
        return Ok(None);
    }
    let order = contract.write_order();
    let keys: Vec<&str> = order.iter().map(String::as_str).collect();
    let options = MergeOptions { inputs: parts.len(), unique: contract.series_key.len(), batch_rows: rows };
    let mut merge = Merge::new(schema.clone(), &keys, options)?;
    let mut inputs: Vec<Option<RecordBatch>> = parts.iter().cloned().map(Some).collect();
    let mut out = vec![];
    loop {
        match merge.step()? {
            Step::Need(i) => {
                merge.push(i, inputs[i].take())?;
                if !merge.is_sorted(i) {
                    return latest_per_series(schema, contract, &parts);
                }
            }
            Step::Output(batch) => out.push(batch),
            Step::Done => break,
        }
    }
    Ok(Some(concat_batches(schema, &out)?))
}

/// Newest row per series among partitions that [`sort_and_split`] returned: each is sorted by the
/// write order, so its last row per series is its newest, and only those few rows are sorted to
/// pick the newest across partitions. The same rows as [`latest_per_series`] of the partitions,
/// without sorting the whole append again.
pub fn latest_of_sorted(
    schema: &SchemaRef,
    contract: &Contract,
    partitions: &[PartitionRows],
) -> WriteResult<Option<RecordBatch>> {
    if contract.time_column.is_none() {
        return Ok(None);
    }
    let lasts = partitions
        .iter()
        .flat_map(|(_, batches)| batches)
        .filter(|rows| rows.num_rows() > 0)
        .map(|rows| last_per_group(rows, &contract.series_key))
        .collect::<WriteResult<Vec<_>>>()?;
    latest_per_series(schema, contract, &lasts)
}

/// The newest time in an append (µs since the epoch), of which `latest` has the newest row per series, or all rows.
pub fn newest_time(contract: &Contract, latest: Option<&RecordBatch>) -> WriteResult<Option<i64>> {
    let time = latest.zip(contract.time_column.as_ref()).and_then(|(rows, name)| rows.column_by_name(name));
    let Some(time) = time else { return Ok(None) };
    let times = cast(time, &DataType::Timestamp(TimeUnit::Microsecond, None))?;
    Ok(arrow_arith::aggregate::max(times.as_primitive::<TimestampMicrosecondType>()))
}

/// An error if a row of an append is too far ahead of the clock for the table ([`Contract::check_ahead`]). `partitions`
/// is what [`sort_and_split`] returned at `now`.
pub fn check_ahead(contract: &Contract, partitions: &[PartitionRows], now: i64) -> WriteResult<()> {
    if contract.max_time_ahead.is_none() {
        return Ok(());
    }
    for rows in partitions.iter().flat_map(|(_, batches)| batches) {
        if let Some(newest) = newest_time(contract, Some(rows))? {
            contract.check_ahead(newest, now)?;
        }
    }
    Ok(())
}

fn too_many_rows(rows: usize) -> WriteError {
    WriteError::invalid(format!("{rows} rows are too many to sort at once"))
}

#[cfg(test)]
mod tests {
    use arrow_array::types::{Int32Type, TimestampMicrosecondType};
    use arrow_array::{
        FixedSizeListArray, Float32Array, Float64Array, Int32Array, Int64Array, StringArray, TimestampNanosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn batch(keys: &[Option<i32>], tags: &[&str]) -> RecordBatch {
        let schema =
            Schema::new(vec![Field::new("k", DataType::Int32, true), Field::new("tag", DataType::Utf8, false)]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(keys.to_vec())), Arc::new(StringArray::from(tags.to_vec()))],
        )
        .unwrap()
    }

    fn tags(b: &RecordBatch) -> Vec<&str> {
        let tags = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        (0..tags.len()).map(|i| tags.value(i)).collect()
    }

    /// Every column follows its row, also those that the sort doesn't look at, and with several threads.
    #[test]
    fn sorted_rows_stay_whole() {
        for rows in [3, 1_000, 40_000] {
            let numbers: Vec<_> = (0..rows).map(|i| i * 7_919 % 1_009).collect();
            let text = || numbers.iter().map(|n| (n % 11 > 0).then(|| format!("value {n}")));
            let words = StringArray::from_iter(text());
            let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
            let columns: Vec<(&str, ArrayRef)> = vec![
                ("place", Arc::new(Int32Array::from_iter_values(0..rows))),
                ("half", Arc::new(Int32Array::from_iter_values(numbers.iter().map(|n| n / 2)))),
                ("words", cast(&words, &dictionary).unwrap()),
                ("view", cast(&words, &DataType::Utf8View).unwrap()),
                ("number", Arc::new(Int64Array::from_iter_values(numbers.iter().map(|n| i64::from(*n))))),
            ];
            let batch =
                RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, c)| (n, c, true))).unwrap();
            let sorted = stable_sort(&batch, &["half".into()]).unwrap();
            let mut expected: Vec<u32> = (0..).take(numbers.len()).collect();
            expected.sort_by_key(|row| numbers[*row as usize] / 2);
            assert_eq!(sorted, take_record_batch(&batch, &UInt32Array::from(expected)).unwrap());
        }
    }

    /// `values` (one column, `from`) aligned to a table column of type `to`.
    fn convert(values: ArrayRef, to: DataType) -> WriteResult<ArrayRef> {
        let input = Schema::new(vec![Field::new("c", values.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(input), vec![values]).unwrap();
        let table = Arc::new(Schema::new(vec![Field::new("c", to, true)]));
        Ok(align_batch(&batch, &table)?.column(0).clone())
    }

    #[test]
    fn converts_only_without_loss() {
        use arrow_array::{
            BooleanArray, Date32Array, Date64Array, DictionaryArray, Int8Array, LargeStringArray, types::Int8Type,
        };
        let ts = DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()));
        let allowed: Vec<(ArrayRef, DataType)> = vec![
            (Arc::new(Int8Array::from(vec![-3, 7])), DataType::Int64),
            (Arc::new(Int64Array::from(vec![-3, 7])), DataType::Int32),
            (Arc::new(Float32Array::from(vec![1.5])), DataType::Float64),
            (Arc::new(Float64Array::from(vec![1.5, 2.0])), DataType::Float32),
            (Arc::new(Int64Array::from(vec![1 << 53])), DataType::Float64),
            (Arc::new(Float64Array::from(vec![3.0, -1.0])), DataType::Int32),
            (Arc::new(TimestampNanosecondArray::from(vec![1_000]).with_timezone("Europe/Kyiv")), ts.clone()),
            (Arc::new(StringArray::from(vec!["2026-01-01T00:00:00Z"])), ts.clone()),
            (Arc::new(StringArray::from(vec!["12", "-4"])), DataType::Int32),
            (Arc::new(StringArray::from(vec!["2026-01-01T00:00:00.123456000Z"])), ts.clone()),
            (Arc::new(StringArray::from(vec!["1.230", "1e3"])), DataType::Decimal128(10, 2)),
            (Arc::new(LargeStringArray::from(vec!["0.1"])), DataType::Float32),
            (Arc::new(DictionaryArray::<Int8Type>::from_iter(["1.0", "2", "1.0"])), DataType::Int64),
            (Arc::new(Date32Array::from(vec![20_454])), ts.clone()),
            (Arc::new(TimestampNanosecondArray::from(vec![2_000, 3_000])), ts.clone()),
            (Arc::new(Date64Array::from(vec![2 * 86_400_000])), DataType::Date32),
            (Arc::new(Date32Array::from(vec![2])), DataType::Date64),
            (Arc::new(LargeStringArray::from(vec!["a"])), DataType::Utf8),
            (Arc::new(DictionaryArray::<Int8Type>::from_iter(["a", "b", "a"])), DataType::Utf8),
            (new_null_array(&DataType::Null, 2), DataType::Float64),
        ];
        for (values, to) in allowed {
            let from = values.data_type().clone();
            let out = convert(values, to.clone()).unwrap_or_else(|e| panic!("{from} → {to}: {e}"));
            assert_eq!(out.data_type(), &to);
        }

        let rejected: Vec<(ArrayRef, DataType, &str)> = vec![
            (Arc::new(Int64Array::from(vec![1 << 40])), DataType::Int32, "can't be cast"),
            (Arc::new(Float64Array::from(vec![1.5])), DataType::Int32, "not exactly"),
            (Arc::new(Float64Array::from(vec![0.1])), DataType::Float32, "not exactly"),
            (Arc::new(Int64Array::from(vec![(1 << 53) + 1])), DataType::Float64, "not exactly"),
            (Arc::new(StringArray::from(vec!["12", "twelve"])), DataType::Int32, "\"twelve\" can't be stored"),
            (Arc::new(StringArray::from(vec!["yesterday"])), ts.clone(), "can't be stored"),
            (Arc::new(StringArray::from(vec!["1.23", "1.239"])), DataType::Decimal128(10, 2), "\"1.239\" can't be"),
            (Arc::new(LargeStringArray::from(vec!["9007199254740993"])), DataType::Float64, "can't be stored"),
            (Arc::new(DictionaryArray::<Int8Type>::from_iter(["1", "1.5"])), DataType::Int64, "\"1.5\" can't be"),
            (Arc::new(StringArray::from(vec!["2026-01-01T00:00:00.1234567Z"])), ts.clone(), "can't be stored"),
            (Arc::new(StringArray::from(vec!["2026-01-01T13:00:00Z"])), DataType::Date32, "can't be stored"),
            (Arc::new(BooleanArray::from(vec![true])), DataType::Int32, "can't be written"),
            (Arc::new(TimestampNanosecondArray::from(vec![1])), DataType::Int64, "can't be written"),
            // Two values a truncating cast would make one.
            (Arc::new(TimestampNanosecondArray::from(vec![1_001, 1_002])), ts.clone(), "not exactly"),
            (Arc::new(Date64Array::from(vec![86_400_000 + 1])), DataType::Date32, "not exactly"),
            (Arc::new(Int32Array::from(vec![1])), DataType::Utf8, "can't be written"),
        ];
        for (values, to, msg) in rejected {
            let from = values.data_type().clone();
            let err = convert(values, to.clone()).map(|_| ()).unwrap_err().to_string();
            assert!(err.contains("column \"c\"") && err.contains(msg), "{from} → {to}: {err}");
        }
    }

    /// Two lists with two values and one, their elements as Iceberg names them.
    fn list_of(values: ArrayRef) -> ArrayRef {
        let lengths = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![None; 2]), Some(vec![None])]);
        let element = Arc::new(Field::new("element", values.data_type().clone(), true));
        Arc::new(ListArray::new(element, lengths.offsets().clone(), values, None))
    }

    /// Two maps with two entries and one, as Iceberg has them, or as pyarrow does.
    fn map_of(keys: ArrayRef, values: ArrayRef, pyarrow: bool) -> ArrayRef {
        let [entry, key, value] = if pyarrow { ["entries", "keys", "values"] } else { ["key_value", "key", "value"] };
        let key = Field::new(key, keys.data_type().clone(), false);
        let fields = Fields::from(vec![key, Field::new(value, values.data_type().clone(), true)]);
        let entries = StructArray::new(fields, vec![keys, values], None);
        let entry = Arc::new(Field::new(entry, entries.data_type().clone(), false));
        Arc::new(MapArray::new(entry, list_of(ints([0; 3])).as_list::<i32>().offsets().clone(), entries, None, pyarrow))
    }

    fn struct_of(first: &str, a: ArrayRef, second: &str, b: ArrayRef) -> ArrayRef {
        Arc::new(StructArray::try_from(vec![(first, a), (second, b)]).unwrap())
    }

    fn ints(values: [i32; 3]) -> ArrayRef {
        Arc::new(Int32Array::from(values.to_vec()))
    }

    fn longs(values: [i64; 3]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    fn doubles(values: [f64; 3]) -> ArrayRef {
        Arc::new(Float64Array::from(values.to_vec()))
    }

    fn texts(values: [&str; 3]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    /// Maps by their keys and values, and every kind of list as a list, also inside each other.
    #[test]
    fn converts_what_lists_and_maps_hold() {
        let kind = |list: ArrayRef, kind: fn(FieldRef) -> DataType| {
            let element = Arc::new(Field::new("item", list.as_list::<i32>().value_type(), true));
            cast(&list, &kind(element)).unwrap()
        };
        let fixed = |a: [i32; 2], b: [i32; 2]| {
            let lists = [Some(a.map(Some)), None, Some(b.map(Some))];
            Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(lists, 2)) as ArrayRef
        };
        let of_fixed = |values: ArrayRef| {
            let lists = [Some(vec![None; 2]), None, Some(vec![None; 2])];
            let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(lists);
            let element = Arc::new(Field::new("element", values.data_type().clone(), true));
            Arc::new(ListArray::new(element, lists.offsets().clone(), values, lists.nulls().cloned())) as ArrayRef
        };
        let keys = || texts(["a", "b", "a"]);
        let large = cast(&keys(), &DataType::LargeUtf8).unwrap();
        let shared = cast(&keys(), &DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))).unwrap();
        let halves: ArrayRef = Arc::new(Float32Array::from(vec![0.5, 1.0, 1.5]));
        for (given, expected) in [
            (map_of(keys(), ints([1, 2, 3]), true), map_of(keys(), longs([1, 2, 3]), false)),
            (map_of(keys(), ints([1, 2, 3]), true), map_of(keys(), ints([1, 2, 3]), false)),
            (map_of(large, shared, true), map_of(keys(), keys(), false)),
            (map_of(keys(), doubles([0.5, 1.0, 1.5]), true), map_of(keys(), halves, false)),
            // In two maps, and twice in one that had it twice.
            (map_of(texts(["1", "2", "01"]), keys(), true), map_of(ints([1, 2, 1]), keys(), false)),
            (map_of(texts(["1", "1", "01"]), keys(), true), map_of(ints([1, 1, 1]), keys(), false)),
            (kind(list_of(ints([1, 2, 3])), DataType::LargeList), list_of(longs([1, 2, 3]))),
            (kind(list_of(ints([1, 2, 3])), DataType::ListView), list_of(ints([1, 2, 3]))),
            (kind(list_of(doubles([1.0, 2.0, 3.0])), DataType::LargeListView), list_of(ints([1, 2, 3]))),
            (fixed([1, 2], [3, 4]), of_fixed(Arc::new(Int32Array::from(vec![1, 2, 3, 4])))),
            (fixed([1, 2], [3, 4]), of_fixed(Arc::new(Int64Array::from(vec![1, 2, 3, 4])))),
            (fixed([1, 2], [3, 4]), of_fixed(Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])))),
            // Each by its own rule: a text needn't come back as it was.
            (
                struct_of("x", texts(["1.0", "2", "3"]), "y", doubles([1.0, 2.0, 3.0])),
                struct_of("x", ints([1, 2, 3]), "y", ints([1, 2, 3])),
            ),
            // The fields of a struct by their names.
            (struct_of("x", ints([1, 2, 3]), "y", keys()), struct_of("y", keys(), "x", longs([1, 2, 3]))),
            (
                struct_of("x", ints([1, 2, 3]), "y", ints([4, 5, 6])),
                struct_of("y", ints([4, 5, 6]), "x", ints([1, 2, 3])),
            ),
            (map_of(keys(), struct_of("x", doubles([1.0, 2.0, 3.0]), "y", keys()), true), {
                map_of(keys(), struct_of("y", keys(), "x", ints([1, 2, 3])), false)
            }),
            (map_of(keys(), fixed([1, 2], [3, 4]), true), {
                map_of(keys(), of_fixed(Arc::new(Int64Array::from(vec![1, 2, 3, 4]))), false)
            }),
        ] {
            let (from, to) = (given.data_type().clone(), expected.data_type().clone());
            let out = |given: ArrayRef| convert(given, to.clone()).unwrap_or_else(|e| panic!("{from} → {to}: {e}"));
            assert_eq!(&out(given.clone()), &expected, "{from}");
            assert_eq!(&out(given.slice(1, 1)), &expected.slice(1, 1), "a slice of {from}");
        }

        let to_ints = |keys| map_of(keys, ints([0; 3]), false).data_type().clone();
        let many = [1, 3_000_000_000, 2];
        for (given, to, msg) in [
            (map_of(keys(), longs(many), true), to_ints(keys()), "can't be cast"),
            (map_of(longs(many), ints([0; 3]), true), to_ints(ints([0; 3])), "can't be cast"),
            (map_of(texts(["1", "01", "2"]), ints([0; 3]), true), to_ints(ints([0; 3])), "two keys"),
            (map_of(texts(["1", "one", "2"]), ints([0; 3]), true), to_ints(ints([0; 3])), "\"one\" can't be stored"),
            (map_of(keys(), doubles([1.0, 1.5, 2.0]), true), to_ints(keys()), "not exactly"),
            (map_of(ints([1, 2, 3]), ints([0; 3]), true), to_ints(keys()), "can't be written"),
            (map_of(keys(), ints([0; 3]), true), list_of(ints([0; 3])).data_type().clone(), "can't be written"),
            (list_of(longs(many)), list_of(ints([0; 3])).data_type().clone(), "can't be cast"),
            (
                kind(list_of(doubles([1.0, 1.5, 2.0])), DataType::ListView),
                { list_of(ints([0; 3])).data_type().clone() },
                "not exactly",
            ),
        ] {
            let from = given.data_type().clone();
            let err = convert(given, to.clone()).map(|_| ()).unwrap_err().to_string();
            assert!(err.contains("column \"c\"") && err.contains(msg), "{from} → {to}: {err}");
        }
    }

    /// The second row is null, or a slice leaves it out, and the value below it has no conversion.
    #[test]
    fn a_value_that_no_row_shows_is_no_reason_for_an_error() {
        let many = || longs([1, 3_000_000_000, 3]);
        let parts = longs([0; 3]);
        let one_each = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![None]); 3]).offsets().clone();
        let second_null = Int32Array::from(vec![Some(0), None, Some(0)]).nulls().cloned();
        let element = |values: &ArrayRef| Arc::new(Field::new("element", values.data_type().clone(), true));
        let list = |values: ArrayRef, nulls| {
            Arc::new(ListArray::new(element(&values), one_each.clone(), values, nulls)) as ArrayRef
        };
        let fixed =
            |values: ArrayRef, nulls| Arc::new(FixedSizeListArray::new(element(&values), 1, values, nulls)) as ArrayRef;
        let object = |values: ArrayRef, nulls| {
            let fields = Fields::from(vec![Field::new("x", values.data_type().clone(), true)]);
            Arc::new(StructArray::new(fields, vec![values], nulls)) as ArrayRef
        };
        let map = |keys: ArrayRef, values: ArrayRef, nulls| {
            let map = map_of(keys, values, false);
            let DataType::Map(entry, _) = map.data_type() else { panic!("{}", map.data_type()) };
            let entries = map.as_map().entries().clone();
            Arc::new(MapArray::new(entry.clone(), one_each.clone(), entries, nulls, false)) as ArrayRef
        };
        let few = || ints([1, 2, 3]);
        for (given, expected) in [
            (list(many(), second_null.clone()), list(few(), second_null.clone())),
            (fixed(many(), second_null.clone()), list(few(), second_null.clone())),
            (object(many(), second_null.clone()), object(few(), second_null.clone())),
            (map(parts.clone(), many(), second_null.clone()), map(ints([0; 3]), few(), second_null.clone())),
            (map(many(), parts, second_null.clone()), map(few(), ints([0; 3]), second_null.clone())),
            // The null is around the list that has the value.
            (object(list(many(), None), second_null.clone()), object(list(few(), None), second_null.clone())),
            (list(object(many(), None), second_null.clone()), list(object(few(), None), second_null.clone())),
        ] {
            let (from, to) = (given.data_type().clone(), expected.data_type().clone());
            let out = |given: ArrayRef| convert(given, to.clone()).unwrap_or_else(|e| panic!("{from} → {to}: {e}"));
            assert_eq!(&out(given.clone()), &expected, "{from}");
            assert_eq!(&out(given.slice(2, 1)), &expected.slice(2, 1), "a slice of {from}");
        }
        for given in [list(many(), None), fixed(many(), None), object(many(), None)] {
            let to =
                if matches!(given.data_type(), DataType::Struct(_)) { object(few(), None) } else { list(few(), None) };
            assert_eq!(&convert(given.slice(2, 1), to.data_type().clone()).unwrap(), &to.slice(2, 1));
            assert!(convert(given, to.data_type().clone()).is_err(), "all of it");
        }
    }

    /// A supplied insertion time that doesn't parse is an error, not a null stamped with `now`, and so
    /// is one that is finer than a microsecond.
    #[test]
    fn a_bad_ingest_time_is_an_error() {
        let given = |given: ArrayRef| {
            let schema = Schema::new(vec![Field::new("_ingest_ts", given.data_type().clone(), true)]);
            let b = RecordBatch::try_new(Arc::new(schema), vec![given]).unwrap();
            with_ingest_time(&b, "_ingest_ts", 7)
                .map(|b| b.column(0).as_primitive::<TimestampMicrosecondType>().clone())
        };
        let text = |last| Arc::new(StringArray::from(vec![Some("1970-01-01T00:00:01Z"), None, last])) as ArrayRef;
        assert_eq!(given(text(None)).unwrap().values(), &[1_000_000, 7, 7]);
        assert!(given(text(Some("soon"))).is_err());
        assert!(given(text(Some("1970-01-01T00:00:01.1234567Z"))).is_err());
        let nanos = |last| Arc::new(TimestampNanosecondArray::from(vec![Some(1_000), None, last])) as ArrayRef;
        assert_eq!(given(nanos(Some(2_000))).unwrap().values(), &[1, 7, 2]);
        let error = given(nanos(Some(2_001))).unwrap_err().to_string();
        assert!(error.contains("not exactly") && error.contains("such as 1970-01-01T00:00:00.000002001"), "{error}");
    }

    #[test]
    fn sorts_nulls_first_and_keeps_input_order_on_ties() {
        let b = batch(&[Some(2), None, Some(1), Some(2), Some(1)], &["a", "b", "c", "d", "e"]);
        let sorted = stable_sort(&b, &["k".into()]).unwrap();
        assert_eq!(tags(&sorted), ["b", "c", "e", "a", "d"]);
        assert_eq!(tags(&last_per_group(&sorted, &["k".into()]).unwrap()), ["b", "e", "d"]);
    }

    #[test]
    fn without_keys_keeps_the_last_row() {
        let b = batch(&[Some(1), Some(2)], &["a", "b"]);
        assert_eq!(tags(&stable_sort(&b, &[]).unwrap()), ["a", "b"]);
        assert_eq!(tags(&last_per_group(&b, &[]).unwrap()), ["b"]);
    }

    /// The newest row per series from sorted partitions is what sorting everything gives.
    #[test]
    fn latest_of_sorted_partitions_matches_sorting_everything() {
        const DAY: i64 = 86_400_000_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(UTC.into())), false),
            Field::new("device", DataType::Int32, true),
            Field::new("value", DataType::Float64, true),
        ]));
        let contract = Contract::from_properties(&HashMap::from([
            (crate::property::TIME_COLUMN.to_string(), "time".to_string()),
            (crate::property::SERIES_KEY.to_string(), "device".to_string()),
            (crate::property::CHUNK.to_string(), "day".to_string()),
        ]))
        .unwrap();
        let rows: Vec<(i64, i32, f64)> = (0..200)
            .map(|i| {
                ((i * 7919) % 5 * DAY + i % 13, i32::try_from(i % 6).unwrap(), f64::from(i32::try_from(i).unwrap()))
            })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|r| r.0)).with_timezone(UTC)),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap();
        let partitions = sort_and_split(&schema, &contract, &[batch], 0).unwrap();
        assert!(partitions.len() > 1);
        let all: Vec<RecordBatch> = partitions.iter().flat_map(|(_, b)| b.clone()).collect();
        let expected = latest_per_series(&schema, &contract, &all).unwrap();
        assert_eq!(latest_of_sorted(&schema, &contract, &partitions).unwrap(), expected);
    }

    /// An append sorted in several groups and merged gives the rows sorting it at once gives, with
    /// dedup across groups (the later write wins) and with dedup off.
    #[test]
    fn merged_groups_match_one_sort() {
        const DAY: i64 = 86_400_000_000;
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(UTC.into())), false),
            Field::new("device", DataType::Utf8, true),
            Field::new("value", DataType::Float64, true),
        ]));
        let batch = |from: i64| {
            // Times repeat across batches (every batch writes the same keys), over three days.
            let rows: Vec<i64> = (0..300).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(
                        TimestampMicrosecondArray::from_iter_values(rows.iter().map(|i| i % 3 * DAY + i % 50))
                            .with_timezone(UTC),
                    ),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|i| format!("d{}", (i * 7) % 11)))),
                    Arc::new(Float64Array::from_iter_values(rows.iter().map(|i| (from + i) as f64))),
                ],
            )
            .unwrap()
        };
        let batches: Vec<RecordBatch> = (0..4).map(|b| batch(b * 1000)).collect();
        for dedup in ["true", "false"] {
            let contract = Contract::from_properties(&HashMap::from([
                (crate::property::TIME_COLUMN.to_string(), "time".to_string()),
                (crate::property::SERIES_KEY.to_string(), "device".to_string()),
                (crate::property::CHUNK.to_string(), "day".to_string()),
                (crate::property::DEDUP.to_string(), dedup.to_string()),
                (crate::property::ROW_GROUP_ROWS.to_string(), "64".to_string()),
            ]))
            .unwrap();
            let flat = |p: Vec<PartitionRows>| -> Vec<(Option<i32>, RecordBatch)> {
                p.into_iter().map(|(p, b)| (p, concat_batches(&schema, &b).unwrap())).collect()
            };
            let once = flat(sort_and_split_in_groups(&schema, &contract, &batches, 0, usize::MAX).unwrap());
            let merged = sort_and_split_in_groups(&schema, &contract, &batches, 0, 1).unwrap();
            assert!(merged.iter().any(|(_, b)| b.len() > 1), "batches of row_group_rows");
            assert_eq!(flat(merged), once, "dedup {dedup}");
            assert_eq!(once.len(), 3);
        }
    }

    /// The last of the rows with one series and time stays, wherever they are: in one batch or in several, and sorted
    /// at once or in groups that are merged. Checked against the input.
    #[test]
    fn the_last_row_of_each_key_stays() {
        // The series and the time of each row.
        type Key = fn(i64) -> (i64, i64);
        const ROWS: i64 = 42_000; // so many that several threads copy the columns
        const BATCHES: i64 = 6;
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(UTC.into())), false),
            Field::new("device", DataType::Utf8, true),
            Field::new("row", DataType::Int64, true),
        ]));
        let contract = Contract::from_properties(&HashMap::from([
            (crate::property::TIME_COLUMN.to_string(), "time".to_string()),
            (crate::property::SERIES_KEY.to_string(), "device".to_string()),
            (crate::property::CHUNK.to_string(), "day".to_string()),
            (crate::property::DEDUP.to_string(), "true".to_string()),
        ]))
        .unwrap();
        let mixed = |i: i64| (i.wrapping_mul(0x5851_F42D_4C95_7F2D).cast_unsigned() >> 33).cast_signed() % ROWS;
        let kinds: [(&str, Key); 5] = [
            ("one key", |_| (0, 0)),
            ("five rows a key, in turns", |i| (i % 80, i / 80 % 100)),
            ("ten rows a key, one series", |i| (0, i % 4_000)),
            ("a key a series", |i| (i % 9_000, 0)),
            ("three days", |i| (i % 7, i % 3 * 86_400_000_000 + i % 11)),
        ];
        for (what, key) in kinds {
            for shuffled in [false, true] {
                let key = |i: i64| key(if shuffled { mixed(i) } else { i });
                let last: HashMap<_, _> = (0..ROWS).map(|i| (key(i), i)).collect();
                let mut expected: Vec<i64> = last.into_values().collect();
                expected.sort_unstable();
                let batches: Vec<RecordBatch> = (0..BATCHES)
                    .map(|batch| {
                        let rows = batch * ROWS / BATCHES..(batch + 1) * ROWS / BATCHES;
                        let times = TimestampMicrosecondArray::from_iter_values(rows.clone().map(|i| key(i).1));
                        let devices = StringArray::from_iter_values(rows.clone().map(|i| format!("d{}", key(i).0)));
                        let columns: Vec<ArrayRef> = vec![
                            Arc::new(times.with_timezone(UTC)),
                            Arc::new(devices),
                            Arc::new(Int64Array::from_iter_values(rows)),
                        ];
                        RecordBatch::try_new(schema.clone(), columns).unwrap()
                    })
                    .collect();
                // All batches at once, each one a group, and groups of two or three.
                let size = batches[0].get_array_memory_size();
                for group_bytes in [usize::MAX, 1, size * 5 / 2] {
                    let sorted = sort_and_split_in_groups(&schema, &contract, &batches, 0, group_bytes).unwrap();
                    let mut kept: Vec<i64> = sorted
                        .iter()
                        .flat_map(|(_, batches)| batches)
                        .flat_map(|b| b["row"].as_primitive::<arrow_array::types::Int64Type>().values().to_vec())
                        .collect();
                    kept.sort_unstable();
                    assert!(kept == expected, "{what}, shuffled: {shuffled}, groups of {group_bytes} bytes");
                }
            }
        }
    }

    #[test]
    fn empty_input() {
        let b = batch(&[], &[]);
        assert_eq!(last_per_group(&stable_sort(&b, &["k".into()]).unwrap(), &["k".into()]).unwrap().num_rows(), 0);
    }

    /// Merging indexes gives what sorting their rows gives: the newest per series, later parts
    /// winning ties, late rows of a part losing to newer ones of another.
    #[test]
    fn merged_indexes_match_sorted_ones() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new("device", DataType::Utf8, true),
            Field::new("value", DataType::Float64, true),
        ]));
        let props = HashMap::from([
            (crate::property::TIME_COLUMN.to_string(), "time".to_string()),
            (crate::property::SERIES_KEY.to_string(), "device".to_string()),
        ]);
        let contract = Contract::from_properties(&props).unwrap();
        let part = |rows: &[(i64, Option<&str>, f64)]| {
            let b = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(arrow_array::Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(rows.iter().map(|r| r.1).collect::<StringArray>()),
                    Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
                ],
            )
            .unwrap();
            latest_per_series(&schema, &contract, &[b]).unwrap().unwrap()
        };
        let base = part(&[(5, Some("a"), 1.0), (7, Some("b"), 2.0), (1, None, 3.0), (9, Some("d"), 4.0)]);
        let late = part(&[(4, Some("a"), 5.0), (7, Some("b"), 6.0), (2, None, 7.0), (3, Some("c"), 8.0)]);
        let newer = part(&[(8, Some("a"), 9.0), (1, Some("e"), 10.0)]);
        let parts = [base, late, newer];
        let merged = merge_latest(&schema, &contract, &parts).unwrap().unwrap();
        assert_eq!(merged, latest_per_series(&schema, &contract, &parts).unwrap().unwrap());
        let values = merged.column(2).as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec();
        assert_eq!(values, [7.0, 9.0, 6.0, 8.0, 4.0, 10.0]);
        // An index of `timelake upgrade` 0.7.0: not sorted, and with an old row of `d` beside the new one (#361).
        for order in [[4, 0, 1, 3, 2], [0, 1, 3, 2, 4], [0, 1, 2, 4, 3]] {
            let old = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(arrow_array::Int64Array::from(vec![1, 5, 7, 9, 3])),
                    Arc::new(StringArray::from(vec![None, Some("a"), Some("b"), Some("d"), Some("d")])),
                    Arc::new(Float64Array::from(vec![3.0, 1.0, 2.0, 4.0, 0.0])),
                ],
            );
            let old = arrow_select::take::take_record_batch(&old.unwrap(), &UInt32Array::from(order.to_vec())).unwrap();
            let [_, late, newer] = parts.clone();
            assert_eq!(merge_latest(&schema, &contract, &[old, late, newer]).unwrap().unwrap(), merged, "{order:?}");
        }
    }

    /// Batches matched to a table by column name (moved from the engine with `align_batch`).
    mod align {
        use arrow_array::{Array, Int8Array, Int32Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        use super::super::*;

        fn table_schema() -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, true),
            ]))
        }

        #[test]
        fn aligns_by_name_and_casts() {
            let input = Arc::new(Schema::new(vec![Field::new("id", DataType::Int8, false)]));
            let batch = RecordBatch::try_new(input, vec![Arc::new(Int8Array::from(vec![1, 2]))]).unwrap();
            let aligned = align_batch(&batch, &table_schema()).unwrap();
            assert_eq!(aligned.schema(), table_schema());
            assert_eq!(aligned.column(0).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[1, 2]);
            assert_eq!(aligned.column(1).null_count(), 2);

            let reordered = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("name", DataType::Utf8, true),
                    Field::new("id", DataType::Int32, false),
                ])),
                vec![Arc::new(StringArray::from(vec!["a"])), Arc::new(Int32Array::from(vec![7]))],
            )
            .unwrap();
            let aligned = align_batch(&reordered, &table_schema()).unwrap();
            assert_eq!(aligned.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 7);
        }

        #[test]
        fn rejects_extra_and_missing_required_columns() {
            let extra = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("x", DataType::Int32, true),
                ])),
                vec![Arc::new(Int32Array::from(vec![1])), Arc::new(Int32Array::from(vec![1]))],
            )
            .unwrap();
            assert!(align_batch(&extra, &table_schema()).is_err());

            let missing = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)])),
                vec![Arc::new(StringArray::from(vec!["a"]))],
            )
            .unwrap();
            assert!(align_batch(&missing, &table_schema()).is_err());
        }
    }

    /// The newest row per series (moved from the engine with `latest_per_series`).
    mod latest {
        use std::collections::HashMap;

        use arrow_array::{Array, Float64Array, Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        use super::super::*;
        use crate::property;

        fn schema() -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("time", DataType::Int64, false),
                Field::new("device", DataType::Utf8, true),
                Field::new("value", DataType::Float64, true),
            ]))
        }

        fn batch(rows: &[(i64, Option<&str>, f64)]) -> RecordBatch {
            RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(rows.iter().map(|r| r.1).collect::<StringArray>()),
                    Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
                ],
            )
            .unwrap()
        }

        fn contract(time: Option<&str>, key: &str) -> Contract {
            let mut p = HashMap::from([(property::SERIES_KEY.to_string(), key.to_string())]);
            if let Some(t) = time {
                p.insert(property::TIME_COLUMN.into(), t.into());
            }
            Contract::from_properties(&p).unwrap()
        }

        fn values(b: &RecordBatch) -> Vec<f64> {
            b.column(2).as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec()
        }

        #[test]
        fn newest_row_per_series() {
            let c = contract(Some("time"), "device");
            let b = batch(&[(2, Some("a"), 1.0), (1, Some("b"), 2.0), (3, Some("a"), 3.0), (1, Some("b"), 4.0)]);
            let latest = latest_per_series(&schema(), &c, &[b]).unwrap().unwrap();
            // Device b has two rows at time 1: the later one wins.
            assert_eq!(values(&latest), [3.0, 4.0]);
        }

        #[test]
        fn equal_times_across_batches_take_the_later_batch() {
            let c = contract(Some("time"), "device");
            let first = batch(&[(5, Some("a"), 1.0)]);
            let second = batch(&[(5, Some("a"), 2.0), (4, Some("a"), 3.0)]);
            let latest = latest_per_series(&schema(), &c, &[first, second]).unwrap().unwrap();
            assert_eq!(values(&latest), [2.0]);
        }

        #[test]
        fn null_series_key_is_its_own_series() {
            let c = contract(Some("time"), "device");
            let b = batch(&[(1, None, 1.0), (2, Some("a"), 2.0), (3, None, 3.0)]);
            let latest = latest_per_series(&schema(), &c, &[b]).unwrap().unwrap();
            assert_eq!(values(&latest), [3.0, 2.0]);
            assert!(latest.column(1).is_null(0));
        }

        #[test]
        fn empty_series_key_keeps_the_single_newest_row() {
            let c = contract(Some("time"), "");
            let b = batch(&[(2, Some("a"), 1.0), (9, Some("b"), 2.0), (9, Some("c"), 3.0), (1, Some("d"), 4.0)]);
            let latest = latest_per_series(&schema(), &c, &[b]).unwrap().unwrap();
            assert_eq!(values(&latest), [3.0]);
        }

        #[test]
        fn nothing_without_time_column_or_rows() {
            let b = batch(&[(1, Some("a"), 1.0)]);
            assert!(latest_per_series(&schema(), &contract(None, "device"), &[b]).unwrap().is_none());
            let c = contract(Some("time"), "device");
            assert!(latest_per_series(&schema(), &c, &[]).unwrap().is_none());
            assert!(latest_per_series(&schema(), &c, &[batch(&[])]).unwrap().is_none());
        }
    }
}
