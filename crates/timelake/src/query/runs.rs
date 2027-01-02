//! Aggregates over each group's readings in time order, computed as runs: a run summarizes
//! readings that follow each other in time, so that runs that follow each other join exactly and
//! partial results from different partitions, and a rollup's buckets, merge into the result over
//! all readings. Runs that overlap in time don't join (their readings would have to be
//! interleaved): the result is an error, and scans under these aggregates read each series in time
//! order to avoid it ([`super::series_order`]).
//!
//! The signal aggregates ([`super::signal`]), the gap aggregates ([`super::gaps`]) and the
//! flatline aggregates ([`super::flatline`]) are run aggregates; each gives its run, how it reads
//! its input, and how it writes its state and result.

use std::any::Any;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DFSchema, exec_err};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ExprSchemable, GroupsAccumulator, Signature, Volatility,
};
use datafusion::prelude::Expr;

use super::groups::{Fold, GroupState};
use super::rollup::unalias;

/// Why runs can't be joined.
pub(super) const OVERLAP: &str = "a group's readings came in runs that overlap in time: group by the series key (each \
                                  series is one signal). With timelake.series_order = 'segments', files that overlap do \
                                  this too";

/// A summary of readings in time order, from its first reading's time to its last's.
pub(super) trait Run: Copy + Debug + Send + Sync + 'static {
    /// One reading.
    type Reading: Copy;
    /// What the aggregate was given besides the readings, which joining needs (the signal's
    /// method, the gap threshold).
    type How: Copy + Debug + Send + Sync + 'static;

    fn new(reading: Self::Reading) -> Self;
    fn time(reading: &Self::Reading) -> i64;
    fn first_time(&self) -> i64;
    fn last_time(&self) -> i64;
    /// Adds `reading`, at or after the last.
    fn push(&mut self, reading: Self::Reading, how: Self::How);
    /// `self` followed by `next`, which starts at or after `self`'s last reading.
    #[must_use]
    fn join(self, next: Self, how: Self::How) -> Self;
}

/// A group's runs so far, in arrival order: the run being extended is the last. (Keeping that run
/// in place of the vector's pointer made the groups twice as large, and hourly means 40% slower.)
#[derive(Clone, Debug)]
pub(super) struct Runs<R>(pub(super) Vec<R>);

impl<R> Default for Runs<R> {
    fn default() -> Self {
        Self(vec![])
    }
}

/// One row's input: a reading, or a run from a state.
#[derive(Clone, Copy)]
pub(super) enum Input<R: Run> {
    Reading(R::Reading),
    Run(R),
}

impl<R: Run> Runs<R> {
    fn take(&mut self, input: Input<R>, how: R::How) {
        match input {
            Input::Reading(p) => match self.0.last_mut() {
                Some(run) if R::time(&p) >= run.last_time() => run.push(p, how),
                _ => self.0.push(R::new(p)),
            },
            Input::Run(r) => self.0.push(r),
        }
    }

    /// All runs joined in time order, or an error if two overlap.
    pub(super) fn joined(&self, how: R::How) -> DfResult<Option<R>> {
        let mut runs = self.0.clone();
        runs.sort_by(|a, b| a.first_time().cmp(&b.first_time()).then(a.last_time().cmp(&b.last_time())));
        let mut out: Option<R> = None;
        for run in runs {
            out = Some(match out {
                None => run,
                Some(prev) if run.first_time() < prev.last_time() => {
                    return exec_err!("{OVERLAP}");
                }
                Some(prev) => prev.join(run, how),
            });
        }
        Ok(out)
    }
}

/// A run aggregate: its run, how it reads its input columns and writes its state and result.
pub(super) trait RunAggregate: Debug + Send + Sync + 'static {
    type Run: Run;

    fn how(&self) -> <Self::Run as Run>::How;
    /// Calls `add(row, input)` for each row's reading or each run of a row's state.
    fn inputs(&self, columns: &[ArrayRef], add: impl FnMut(usize, Input<Self::Run>)) -> DfResult<()>;
    /// The groups' runs as a state column, each group's runs as they came (joining them here
    /// could hide a run of another partition between them).
    fn states<'a>(&self, groups: impl Iterator<Item = &'a Runs<Self::Run>>) -> ArrayRef;
    /// The result column for `groups`.
    fn results<'a>(&self, groups: impl Iterator<Item = &'a Runs<Self::Run>>) -> DfResult<ArrayRef>;
}

impl<R: Run> GroupState for Runs<R> {
    fn heap_size(&self) -> usize {
        self.0.capacity() * size_of::<R>()
    }
}

/// A run aggregate folds each group's readings and states into its runs.
impl<A: RunAggregate> Fold for A {
    type Group = Runs<A::Run>;
    type Item = Input<A::Run>;

    fn items(&self, columns: &[ArrayRef], add: impl FnMut(usize, Input<A::Run>)) -> DfResult<()> {
        self.inputs(columns, add)
    }

    fn fold(&self, runs: &mut Runs<A::Run>, input: Input<A::Run>) {
        runs.take(input, self.how());
    }

    fn states<'a>(&self, groups: impl Iterator<Item = &'a Runs<A::Run>>) -> ArrayRef {
        RunAggregate::states(self, groups)
    }

    fn results<'a>(&self, groups: impl Iterator<Item = &'a Runs<A::Run>>) -> DfResult<ArrayRef> {
        RunAggregate::results(self, groups)
    }
}

/// A SQL function over runs: it takes `(time, …)` readings, or states and what joining them needs.
pub(super) trait RunFunction: Debug + Send + Sync + 'static {
    /// The types it takes the arguments `given` as.
    fn coerce_types(&self, given: &[DataType]) -> DfResult<Vec<DataType>>;
    fn return_type(&self) -> DataType;
    /// The type of a group's runs in a column.
    fn state_type(&self) -> DataType;
    /// The accumulator of one group for the call `args`.
    fn one_group(&self, args: &AccumulatorArgs<'_>) -> DfResult<Box<dyn Accumulator>>;
    /// The accumulator of all groups for the call `args`.
    fn all_groups(&self, args: &AccumulatorArgs<'_>) -> DfResult<Box<dyn GroupsAccumulator>>;
}

/// The SQL function `name`, whose readings the planner brings into the order of their time ([`over_readings`]).
pub(super) fn udaf(name: &'static str, function: impl RunFunction) -> AggregateUDF {
    let signature = Signature::user_defined(Volatility::Immutable);
    AggregateUDF::from(RunUdaf { name, function: Box::new(function), signature })
}

/// The aggregate of any [`RunFunction`]. A function made as this type is one that needs its readings in the order of
/// their time: the type is the mark.
#[derive(Debug)]
struct RunUdaf {
    name: &'static str,
    function: Box<dyn RunFunction>,
    signature: Signature,
}

impl PartialEq for RunUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for RunUdaf {}

impl Hash for RunUdaf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl AggregateUDFImpl for RunUdaf {
    fn name(&self) -> &'static str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DfResult<Vec<DataType>> {
        self.function.coerce_types(arg_types)
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(self.function.return_type())
    }

    fn state_fields(&self, args: StateFieldsArgs<'_>) -> DfResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(format_state_name(args.name, "runs"), self.function.state_type(), true))])
    }

    fn accumulator(&self, args: AccumulatorArgs<'_>) -> DfResult<Box<dyn Accumulator>> {
        self.function.one_group(&args)
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs<'_>) -> bool {
        true
    }

    fn create_groups_accumulator(&self, args: AccumulatorArgs<'_>) -> DfResult<Box<dyn GroupsAccumulator>> {
        self.function.all_groups(&args)
    }
}

/// Whether `function` is one over runs.
pub(super) fn is_over_runs(function: &AggregateUDF) -> bool {
    (function.inner().as_ref() as &dyn Any).is::<RunUdaf>()
}

/// The time argument of `e` if it is a run aggregate over readings, which needs them in the order of that time; not
/// over states, whose runs say where they are in time. `schema` is that of the plan's input.
pub(super) fn over_readings<'a>(e: &'a Expr, schema: &DFSchema) -> Option<&'a Expr> {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = unalias(e) else { return None };
    let time = params.args.first().filter(|_| is_over_runs(func))?;
    matches!(time.get_type(schema), Ok(DataType::Timestamp(..))).then_some(time)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use datafusion::functions_aggregate::all_default_aggregate_functions;

    use super::*;
    use crate::Session;
    use crate::testing::{T0, answer, batch, faulty_lake, memory_table};

    /// A call of each aggregate function that Timelake adds, by the function's name.
    const CALLS: [(&str, &str); 22] = [
        ("counter_diff", "counter_diff(time, value)"),
        ("counter_rate", "counter_rate(time, value)"),
        ("distribution", "distribution(value)"),
        ("first", "first(time, value)"),
        ("flatline_count", "flatline_count(time, value, INTERVAL '1 second')"),
        ("flatline_seconds", "flatline_seconds(time, value, INTERVAL '1 second')"),
        ("gap_count", "gap_count(time, INTERVAL '1 second')"),
        ("gap_seconds", "gap_seconds(time, INTERVAL '1 second')"),
        ("gap_state", "gap_state(time, INTERVAL '1 second')"),
        ("histogram", "histogram(value, 0, 10, 5)"),
        ("integral", "integral(time, value)"),
        ("kurtosis", "round(kurtosis(value), 9)"),
        ("last", "last(time, value)"),
        ("lttb", "lttb(time, value, 10)"),
        ("m4", "m4(time, value)"),
        ("ohlc", "ohlc(time, value)"),
        ("quantile", "quantile(value, 0.3)"),
        ("skewness", "round(skewness(value), 9)"),
        ("time_weighted_distribution", "time_weighted_distribution(time, value)"),
        ("time_weighted_mean", "time_weighted_mean(time, value)"),
        ("time_weighted_state", "time_weighted_state(time, value)"),
        ("value_at", "value_at(time, value, TIMESTAMP '2026-01-01T00:01:00Z')"),
    ];

    /// A function whose result depends on the order of the rows is one over runs: the planner sorts for those only, and
    /// needlessly for others. A new function belongs into [`CALLS`].
    #[tokio::test]
    async fn functions_that_need_an_order_are_marked() {
        let s = Session::new(faulty_lake().0);
        let theirs: BTreeSet<String> = all_default_aggregate_functions().iter().map(|f| f.name().to_string()).collect();
        let ours: BTreeMap<String, bool> = s
            .context()
            .state()
            .aggregate_functions()
            .values()
            .filter(|f| !theirs.contains(f.name()))
            .map(|f| (f.name().to_string(), is_over_runs(f)))
            .collect();
        assert_eq!(ours.keys().map(String::as_str).collect::<Vec<_>>(), CALLS.map(|(name, _)| name));

        // One partition, and no sort: the functions get the rows as the table has them.
        s.sql("SET datafusion.execution.target_partitions = 1").await.unwrap();
        s.sql("SET timelake.series_order = 'segments'").await.unwrap();
        let row = |i: i64| (T0 + i * 3_000_000, 1, ((i / 4) % 7) as f64);
        memory_table(&s, "in_order", batch(&(0..60).map(row).collect::<Vec<_>>()));
        memory_table(&s, "in_no_order", batch(&(0..60).map(|i| row(i * 7 % 60)).collect::<Vec<_>>()));
        for (name, call) in CALLS {
            let of = async |table| answer(&s, &format!("SELECT {call} AS result FROM memory.t.{table}")).await;
            let in_order = of("in_order").await.unwrap_or_else(|e| panic!("{name}: {e}"));
            let same = of("in_no_order").await.is_ok_and(|result| result == in_order);
            assert_eq!(same, !ours[name], "{name} {}", if same { "needs no order" } else { "needs an order" });
        }
    }
}
