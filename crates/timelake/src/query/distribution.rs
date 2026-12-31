//! Distributions (spec 49): which values a group has and how often, or for how long.
//! - `distribution(value)` counts each row once;
//! - `time_weighted_distribution(time, value)` counts each value for as long as it held, until the next reading, as
//!   `time_weighted_mean` does.
//!
//! Both give a state of bins ([`bins`]) that merges: called with states, they merge them. A rollup stores it, and answers
//! wider buckets from it. What can be read from it ([`shape`]):
//! - `distribution_quantile(state, q)`;
//! - `distribution_share(state, low, high)`: the share of the values above `low` and up to `high`, either of which can be null;
//! - `distribution_mean(state [, low, high])`: their mean;
//! - `distribution_groups(state [, rows])`: the groups that the values fall into, such as those of a machine that is off and
//!   running. One group is an answer from so many rows on;
//! - `distribution_bins(state)`: the bins themselves, for a heat map.

mod bins;
mod shape;

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int32Array, Int64Array, ListArray, NullBufferBuilder, StructArray,
    new_null_array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    ArrowNativeType, DataType, Field, FieldRef, Fields, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::cast::{as_float64_array, as_struct_array};
use datafusion::common::{exec_err, plan_err};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, GroupsAccumulator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use timelake_format::rollup::Weight;

use self::bins::{Bin, Bins};
use self::shape::{Group, Shape};
use super::groups::{AllGroups, Fold, GroupState, OneGroup};
use super::lists::{list_of_structs, list_type};
use super::runs::{self, OVERLAP, RunFunction};

/// The aggregate whose values have the weight `by`.
pub(crate) fn udaf(by: Weight) -> AggregateUDF {
    match by {
        Weight::Rows => AggregateUDF::from(OfRows { signature: Signature::user_defined(Volatility::Immutable) }),
        // Over readings in the order of their time.
        Weight::Time => runs::udaf(by.function(), Distributions(by)),
    }
}

/// The functions that read a state, to register.
pub(super) fn readers() -> impl Iterator<Item = ScalarUDF> {
    let signature = Signature::user_defined(Volatility::Immutable);
    [Reader::Quantile, Reader::Share, Reader::Mean, Reader::Groups, Reader::Bins]
        .into_iter()
        .map(move |reader| ScalarUDF::from(OfState { reader, signature: signature.clone() }))
}

/// A group's values.
#[derive(Clone, Debug, Default)]
pub(super) struct Distribution {
    /// Without the first value of each run.
    bins: Bins,
    /// Runs of readings in time order. The last value of each holds until the next run.
    runs: Vec<HeldRun>,
}

/// A run of readings that follow each other. Of several at one time, the largest value counts. The run before this one can
/// have a larger one at the time of the first, so how long that held isn't in the bins yet.
#[derive(Clone, Copy, Debug)]
struct HeldRun {
    first_time: i64,
    first_value: f64,
    /// 0 if all readings are at one time.
    first_held: i64,
    last_time: i64,
    last_value: f64,
}

impl HeldRun {
    fn of(time: i64, value: f64) -> Self {
        Self { first_time: time, first_value: value, first_held: 0, last_time: time, last_value: value }
    }

    /// Adds `next`, which begins at the end of this run or later.
    fn join(&mut self, next: &Self, bins: &mut Bins) {
        let held = next.first_time - self.last_time;
        let value = if held > 0 {
            self.hold_last(held, bins);
            next.first_value
        } else {
            // 0 and -0 are the same value.
            let larger = self.last_value.max(next.first_value) + 0.0;
            if self.first_held == 0 {
                self.first_value = larger;
            }
            larger
        };
        (self.last_time, self.last_value) = (next.first_time, value);
        if next.first_held > 0 {
            self.hold_last(next.first_held, bins);
            (self.last_time, self.last_value) = (next.last_time, next.last_value);
        }
    }

    /// The last value held for so long.
    fn hold_last(&mut self, held: i64, bins: &mut Bins) {
        if self.first_held == 0 {
            self.first_held = held;
        } else {
            bins.add(self.last_value, held);
        }
    }
}

impl Distribution {
    /// Adds a reading, whose value holds until the next one.
    fn hold(&mut self, time: i64, value: f64) {
        let reading = HeldRun::of(time, value);
        match self.runs.last_mut() {
            Some(run) if time >= run.last_time => run.join(&reading, &mut self.bins),
            _ => self.runs.push(reading),
        }
    }

    fn merge(&mut self, other: &Self) {
        self.bins.merge(&other.bins);
        self.runs.extend(&other.runs);
    }

    /// As one run, whose parts mustn't have come between each other.
    fn joined(&self) -> DfResult<Self> {
        let mut runs = self.runs.clone();
        runs.sort_unstable_by_key(|run| (run.first_time, run.last_time));
        let mut bins = self.bins.clone();
        let mut runs = runs.into_iter();
        let mut whole = runs.next();
        if let Some(whole) = &mut whole {
            for run in runs {
                if run.first_time < whole.last_time {
                    return exec_err!("{OVERLAP}");
                }
                whole.join(&run, &mut bins);
            }
        }
        Ok(Self { bins, runs: whole.into_iter().collect() })
    }

    /// All values, also the first of each run.
    fn shape(&self) -> Shape {
        let mut bins = self.bins.clone();
        for run in self.runs.iter().filter(|run| run.first_held > 0) {
            bins.add(run.first_value, run.first_held);
        }
        Shape::of(&bins)
    }

    fn is_empty(&self) -> bool {
        self.bins.is_empty() && self.runs.is_empty()
    }
}

impl GroupState for Distribution {
    fn heap_size(&self) -> usize {
        self.bins.rest.capacity() * size_of::<Bin>() + self.runs.capacity() * size_of::<HeldRun>()
    }
}

fn run_fields() -> Fields {
    Fields::from(vec![
        Field::new("first_time", DataType::Int64, false),
        Field::new("first_value", DataType::Float64, false),
        Field::new("first_held", DataType::Int64, false),
        Field::new("last_time", DataType::Int64, false),
        Field::new("last_value", DataType::Float64, false),
    ])
}

fn list_of(items: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(items, true)))
}

fn state_fields() -> Fields {
    Fields::from(vec![
        Field::new("exponent", DataType::Int32, true),
        Field::new("zero_rows", DataType::Int64, true),
        Field::new("zero_weight", DataType::Int64, true),
        Field::new("starts", list_of(DataType::Float64), true),
        Field::new("rows", list_of(DataType::Int64), true),
        Field::new("weights", list_of(DataType::Int64), true),
        Field::new("runs", list_type(run_fields()), true),
    ])
}

/// The state: the zeros, the bins, which are 2 to the power `exponent` wide (null: each is one value), and the runs of
/// readings. Weights and runs are null if each row counts once.
pub(crate) fn state_type() -> DataType {
    DataType::Struct(state_fields())
}

/// Whether `t` is the type of a state, also as a file has it, whose fields have ids.
fn is_state(t: &DataType) -> bool {
    fn same(a: &DataType, b: &DataType) -> bool {
        match (a, b) {
            (DataType::Struct(a), DataType::Struct(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b).all(|(a, b)| a.name() == b.name() && same(a.data_type(), b.data_type()))
            }
            (DataType::List(a), DataType::List(b)) => same(a.data_type(), b.data_type()),
            _ => a == b,
        }
    }
    same(t, &state_type())
}

/// The states of `groups` as a column; null for a group without values.
fn to_states<'a>(by: Weight, groups: impl Iterator<Item = &'a Distribution>) -> ArrayRef {
    let mut nulls = NullBufferBuilder::new(0);
    let groups: Vec<Distribution> = groups
        .map(|group| {
            nulls.append(!group.is_empty());
            Distribution { bins: group.bins.settled(), runs: group.runs.clone() }
        })
        .collect();
    let nulls = nulls.finish();
    // What only the weight by time needs.
    let by_time = match by {
        Weight::Time => nulls.clone(),
        Weight::Rows => Some(NullBuffer::new_null(groups.len())),
    };
    let zeros = |of: fn(&Bin) -> i64, nulls: Option<NullBuffer>| -> ArrayRef {
        Arc::new(Int64Array::new(groups.iter().map(|g| of(&g.bins.zeros)).collect(), nulls))
    };
    let each_bin = || groups.iter().flat_map(|g| &g.bins.rest);
    let lists = |items: DataType, values: ArrayRef| -> ArrayRef {
        let offsets = OffsetBuffer::from_lengths(groups.iter().map(|g| g.bins.rest.len()));
        Arc::new(ListArray::new(Arc::new(Field::new_list_field(items, true)), offsets, values, None))
    };
    let weights = match by {
        Weight::Time => {
            lists(DataType::Int64, Arc::new(Int64Array::from_iter_values(each_bin().map(|bin| bin.weight))))
        }
        Weight::Rows => new_null_array(&list_of(DataType::Int64), groups.len()),
    };
    let each_run = || groups.iter().flat_map(|g| &g.runs);
    let runs = match by {
        Weight::Time => {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(each_run().map(|run| run.first_time))),
                Arc::new(Float64Array::from_iter_values(each_run().map(|run| run.first_value))),
                Arc::new(Int64Array::from_iter_values(each_run().map(|run| run.first_held))),
                Arc::new(Int64Array::from_iter_values(each_run().map(|run| run.last_time))),
                Arc::new(Float64Array::from_iter_values(each_run().map(|run| run.last_value))),
            ];
            Arc::new(list_of_structs(run_fields(), columns, groups.iter().map(|g| g.runs.len())))
        }
        Weight::Rows => new_null_array(&list_type(run_fields()), groups.len()),
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter(groups.iter().map(|g| g.bins.exponent))),
        zeros(|bin| bin.rows, nulls.clone()),
        zeros(|bin| bin.weight, by_time),
        lists(DataType::Float64, Arc::new(Float64Array::from_iter_values(each_bin().map(|bin| bin.start)))),
        lists(DataType::Int64, Arc::new(Int64Array::from_iter_values(each_bin().map(|bin| bin.rows)))),
        weights,
        runs,
    ];
    Arc::new(StructArray::new(state_fields(), columns, nulls))
}

/// Checks that a column of states has the weights `by`: its type is the same for both.
fn check_weights(states: &ArrayRef, by: Weight) -> DfResult<()> {
    let states = as_struct_array(states)?;
    let Some(weights) = states.column_by_name("weights") else { return exec_err!("expected a distribution") };
    let (other, of) = match by {
        Weight::Rows => (Weight::Time, "time"),
        Weight::Time => (Weight::Rows, "rows"),
    };
    if (0..states.len()).any(|row| states.is_valid(row) && weights.is_valid(row) != (by == Weight::Time)) {
        return exec_err!("{} can't merge distributions weighted by {of}: use {}", by.function(), other.function());
    }
    Ok(())
}

/// The distributions in a column of states, with `None` for null.
fn of_states(states: &ArrayRef) -> DfResult<impl Iterator<Item = Option<Distribution>> + '_> {
    let states = as_struct_array(states)?;
    let [exponents, zero_rows, zero_weights, starts, rows, weights, runs] = states.columns() else {
        return exec_err!("expected the state of a distribution");
    };
    let exponents = exponents.as_primitive::<Int32Type>();
    let (zero_rows, zero_weights) = (zero_rows.as_primitive::<Int64Type>(), zero_weights.as_primitive::<Int64Type>());
    let (starts, rows, weights) = (starts.as_list::<i32>(), rows.as_list::<i32>(), weights.as_list::<i32>());
    let (bin_starts, bin_rows) = (as_float64_array(starts.values())?, rows.values().as_primitive::<Int64Type>());
    let bin_weights = weights.values().as_primitive::<Int64Type>();
    let runs = runs.as_list::<i32>();
    let run_columns = as_struct_array(runs.values())?;
    let whole = |i: usize| run_columns.column(i).as_primitive::<Int64Type>();
    let (first_time, first_held, last_time) = (whole(0), whole(2), whole(3));
    let first_value = as_float64_array(run_columns.column(1))?;
    let last_value = as_float64_array(run_columns.column(4))?;
    let range = |lists: &ListArray, row: usize| {
        let offsets = lists.value_offsets();
        if lists.is_null(row) { 0..0 } else { offsets[row].as_usize()..offsets[row + 1].as_usize() }
    };
    Ok((0..states.len()).map(move |row| {
        if states.is_null(row) {
            return None;
        }
        let by_time = weights.is_valid(row);
        let start_of_weights = range(weights, row).start;
        let bins = range(starts, row).zip(range(rows, row)).enumerate().map(|(i, (start, at))| {
            let rows = bin_rows.value(at);
            let weight = if by_time { bin_weights.value(start_of_weights + i) } else { rows };
            Bin { start: bin_starts.value(start), rows, weight }
        });
        let runs = range(runs, row).map(|i| HeldRun {
            first_time: first_time.value(i),
            first_value: first_value.value(i),
            first_held: first_held.value(i),
            last_time: last_time.value(i),
            last_value: last_value.value(i),
        });
        let zeros = zero_rows.value(row);
        let zeros = Bin { start: 0.0, rows: zeros, weight: if by_time { zero_weights.value(row) } else { zeros } };
        let exponent = exponents.is_valid(row).then(|| exponents.value(row));
        Some(Distribution { bins: Bins { exponent, zeros, rest: bins.collect() }, runs: runs.collect() })
    }))
}

/// The aggregate that makes distributions of values, or merges states.
#[derive(Debug)]
struct Distributions(Weight);

/// What a row adds to its group.
enum Item {
    Value(f64),
    Reading(i64, f64),
    State(Distribution),
}

impl Fold for Distributions {
    type Group = Distribution;
    type Item = Item;

    fn items(&self, columns: &[ArrayRef], mut add: impl FnMut(usize, Item)) -> DfResult<()> {
        match columns {
            [states] if matches!(states.data_type(), DataType::Struct(_)) => {
                check_weights(states, self.0)?;
                for (row, state) in of_states(states)?.enumerate() {
                    if let Some(state) = state {
                        add(row, Item::State(state));
                    }
                }
            }
            [values] => {
                for (row, value) in as_float64_array(values)?.iter().enumerate() {
                    if let Some(value) = value {
                        add(row, Item::Value(value));
                    }
                }
            }
            [times, values] => {
                let (times, values) = (times.as_primitive::<TimestampMicrosecondType>(), as_float64_array(values)?);
                for (row, (time, value)) in times.iter().zip(values).enumerate() {
                    if let Some((time, value)) = time.zip(value) {
                        add(row, Item::Reading(time, value));
                    }
                }
            }
            _ => return exec_err!("expected values or states"),
        }
        Ok(())
    }

    fn fold(&self, group: &mut Distribution, item: Item) {
        match item {
            Item::Value(value) => group.bins.add(value, 1),
            Item::Reading(time, value) => group.hold(time, value),
            Item::State(state) => group.merge(&state),
        }
    }

    fn states<'a>(&self, groups: impl Iterator<Item = &'a Distribution>) -> ArrayRef {
        to_states(self.0, groups)
    }

    fn results<'a>(&self, groups: impl Iterator<Item = &'a Distribution>) -> DfResult<ArrayRef> {
        let joined: Vec<Distribution> = groups.map(Distribution::joined).collect::<DfResult<_>>()?;
        Ok(to_states(self.0, joined.iter()))
    }
}

impl RunFunction for Distributions {
    fn coerce_types(&self, given: &[DataType]) -> DfResult<Vec<DataType>> {
        match (self.0, given) {
            (_, [state]) if is_state(state) => Ok(vec![state.clone()]),
            (Weight::Rows, [value]) if value.is_numeric() => Ok(vec![DataType::Float64]),
            (Weight::Time, [DataType::Timestamp(_, tz), value]) if value.is_numeric() => {
                Ok(vec![DataType::Timestamp(TimeUnit::Microsecond, tz.clone()), DataType::Float64])
            }
            (Weight::Rows, _) => plan_err!("distribution takes a number, or the state of a distribution"),
            (Weight::Time, _) => {
                plan_err!("time_weighted_distribution takes (time, value), or the state of a distribution")
            }
        }
    }

    fn return_type(&self) -> DataType {
        state_type()
    }

    fn state_type(&self) -> DataType {
        state_type()
    }

    fn one_group(&self, _args: &AccumulatorArgs<'_>) -> DfResult<Box<dyn Accumulator>> {
        Ok(Box::new(OneGroup::new(Self(self.0))))
    }

    fn all_groups(&self, _args: &AccumulatorArgs<'_>) -> DfResult<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(AllGroups::new(Self(self.0))))
    }
}

/// `distribution`, whose rows can come in any order.
#[derive(Debug, PartialEq, Eq, Hash)]
struct OfRows {
    signature: Signature,
}

impl AggregateUDFImpl for OfRows {
    fn name(&self) -> &'static str {
        Weight::Rows.function()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, given: &[DataType]) -> DfResult<Vec<DataType>> {
        Distributions(Weight::Rows).coerce_types(given)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(state_type())
    }

    fn state_fields(&self, args: StateFieldsArgs<'_>) -> DfResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format_state_name(args.name, "bins"), state_type(), true))])
    }

    fn accumulator(&self, args: AccumulatorArgs<'_>) -> DfResult<Box<dyn Accumulator>> {
        Distributions(Weight::Rows).one_group(&args)
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs<'_>) -> bool {
        true
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs<'_>) -> DfResult<Box<dyn GroupsAccumulator>> {
        Distributions(Weight::Rows).all_groups(&args)
    }
}

/// From so many rows on, one group is an answer: with fewer, another one could have too few to show.
const ENOUGH_ROWS: f64 = 120.0;

/// What a function reads from a state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Reader {
    Quantile,
    Share,
    Mean,
    Groups,
    Bins,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct OfState {
    reader: Reader,
    signature: Signature,
}

fn group_fields() -> Fields {
    ["low", "high", "mean", "stddev", "share"].into_iter().map(|n| Field::new(n, DataType::Float64, false)).collect()
}

fn bin_fields() -> Fields {
    ["low", "high", "share"].into_iter().map(|n| Field::new(n, DataType::Float64, false)).collect()
}

/// A list of structs of doubles for each row, null for `None`.
fn double_structs<const N: usize>(fields: Fields, rows: &[Option<Vec<[f64; N]>>]) -> ArrayRef {
    let each = || rows.iter().flatten().flatten();
    let column = |i: usize| Arc::new(Float64Array::from_iter_values(each().map(|item| item[i]))) as ArrayRef;
    let lengths = rows.iter().map(|row| row.as_ref().map_or(0, Vec::len));
    let mut nulls = NullBufferBuilder::new(rows.len());
    for row in rows {
        nulls.append(row.is_some());
    }
    let (field, offsets, values, _) = list_of_structs(fields, (0..N).map(column).collect(), lengths).into_parts();
    Arc::new(ListArray::new(field, offsets, values, nulls.finish()))
}

impl ScalarUDFImpl for OfState {
    fn name(&self) -> &'static str {
        match self.reader {
            Reader::Quantile => "distribution_quantile",
            Reader::Share => "distribution_share",
            Reader::Mean => "distribution_mean",
            Reader::Groups => "distribution_groups",
            Reader::Bins => "distribution_bins",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, given: &[DataType]) -> DfResult<Vec<DataType>> {
        let number = |t: &DataType| t.is_numeric() || t.is_null();
        let (usage, numbers): (&str, &[usize]) = match self.reader {
            Reader::Quantile => ("(state, q)", &[1]),
            Reader::Share => ("(state, low, high)", &[2]),
            Reader::Mean => ("(state), or (state, low, high)", &[0, 2]),
            Reader::Groups => ("(state), or (state, rows)", &[0, 1]),
            Reader::Bins => ("(state)", &[0]),
        };
        match given {
            [state, rest @ ..] if is_state(state) && numbers.contains(&rest.len()) && rest.iter().all(number) => {
                Ok([state.clone()].into_iter().chain(rest.iter().map(|_| DataType::Float64)).collect())
            }
            _ => plan_err!("{} takes {usage}, with the state of a distribution", self.name()),
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(match self.reader {
            Reader::Quantile | Reader::Share | Reader::Mean => DataType::Float64,
            Reader::Groups => list_type(group_fields()),
            Reader::Bins => list_type(bin_fields()),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let columns = ColumnarValue::values_to_arrays(&args.args)?;
        let Some((states, numbers)) = columns.split_first() else { return exec_err!("expected a state") };
        let numbers: Vec<&Float64Array> = numbers.iter().map(|n| as_float64_array(n)).collect::<DfResult<_>>()?;
        let number = |i: usize, row: usize| numbers.get(i).filter(|n| n.is_valid(row)).map(|n| n.value(row));
        let mut shapes = of_states(states)?.map(|state| state.map(|state| state.shape())).enumerate();
        // An open end is null.
        let range = |row: usize| (number(0, row).unwrap_or(f64::NEG_INFINITY), number(1, row).unwrap_or(f64::INFINITY));
        let doubles = |of: &dyn Fn(usize, &Shape) -> Option<f64>,
                       shapes: &mut dyn Iterator<Item = (usize, Option<Shape>)>| {
            Arc::new(shapes.map(|(row, shape)| of(row, &shape?)).collect::<Float64Array>()) as ArrayRef
        };
        Ok(ColumnarValue::Array(match self.reader {
            Reader::Quantile => doubles(&|row, shape| shape.quantile(number(0, row)?), &mut shapes),
            Reader::Share => doubles(
                &|row, shape| {
                    let (low, high) = range(row);
                    shape.share(low, high)
                },
                &mut shapes,
            ),
            Reader::Mean => doubles(
                &|row, shape| {
                    let (low, high) = range(row);
                    Some(shape.range(low, high)?.mean)
                },
                &mut shapes,
            ),
            Reader::Groups => {
                let fields = |g: Group| [g.low, g.high, g.mean, g.stddev, g.share];
                let rows: Vec<_> = shapes
                    .map(|(row, shape)| {
                        let enough = number(0, row).unwrap_or(ENOUGH_ROWS);
                        Some(shape?.groups(enough)?.into_iter().map(fields).collect())
                    })
                    .collect();
                double_structs(group_fields(), &rows)
            }
            Reader::Bins => {
                let rows: Vec<_> = shapes.map(|(_, shape)| Some(shape?.bins())).collect();
                double_structs(bin_fields(), &rows)
            }
        }))
    }
}

#[cfg(test)]
mod tests;
