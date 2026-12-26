//! A function with what it remembers: the same for the rows that arrive and for those of the past.

use std::fmt::Display;
use std::sync::Arc;

use timelake::arrow::array::{AsArray, RecordBatch};
use timelake::arrow::compute::concat_batches;
use timelake::datafusion::common::ScalarValue;
use timelake::datafusion::logical_expr::Expr;
use timelake::datafusion::prelude::{DataFrame, ident, lit};
use timelake::{Lake, Session, Table};

use super::groups::{Arranged, Groups, Missing};
use super::journal::Stored;
use super::outputs::{Made, Results};
use super::python::Program;
use super::shape::{Kind, Order, Shape};
use crate::config::FunctionConfig;

/// How many groups are named in a query for their rows. For more, it reads those of all.
const MOST_NAMED: usize = 1_000;

#[derive(Debug)]
pub(super) struct Engine {
    pub shape: Arc<Shape>,
    pub groups: Groups,
    program: Program,
    config: FunctionConfig,
    /// The number of the next event.
    pub next: i64,
    /// The time that the program has taken.
    pub seconds: f64,
    pub calls: usize,
}

/// The text of an error.
pub(super) fn text(e: impl Display) -> String {
    e.to_string()
}

impl Engine {
    /// Starts the program. The function comes to know every row of the table that arrives after `since` (µs).
    pub(super) async fn start(
        config: &FunctionConfig,
        table: &Table,
        order: Order,
        since: Option<i64>,
    ) -> Result<Self, String> {
        let (program, told) = Program::start(&config.python, &config.program).await?;
        let names: Vec<_> = told.iter().map(|told| told.name.clone()).collect();
        let Some(told) = told.into_iter().find(|told| told.name == config.name) else {
            return Err(format!("{} has no function {:?}, but {names:?}", config.program.display(), config.name));
        };
        let shape = Arc::new(Shape::new(told, table, order)?);
        let keep = i64::try_from(config.keep.as_micros()).unwrap_or(i64::MAX);
        let groups = Groups::new(shape.clone(), keep, since).map_err(text)?;
        Ok(Self { shape, groups, program, config: config.clone(), next: 0, seconds: 0.0, calls: 0 })
    }

    /// Goes on from what was stored.
    pub(super) fn restore(&mut self, stored: &Stored) -> Result<(), String> {
        self.next = stored.next;
        let (names, states) = self.shape.stored();
        let (columns, schema) = (stored.states.columns(), stored.states.schema());
        let expected = names.iter().chain(states.fields());
        let is_same = expected.clone().count() == columns.len()
            && expected.zip(schema.fields()).all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
        if !is_same {
            let given: Vec<_> = schema.fields().iter().map(|f| format!("{}: {}", f.name(), f.data_type())).collect();
            return Err(format!(
                "what it remembers has other columns now than what is stored ({}): give it another name, or begin anew \
                 with a replay",
                given.join(", ")
            ));
        }
        let (names, columns) = columns.split_at(names.len());
        let states = RecordBatch::try_new(states, columns.to_vec()).map_err(text)?;
        self.groups.restore(names, states).map_err(text)
    }

    /// What is remembered of all groups, as it is stored.
    pub(super) fn states(&self) -> Result<RecordBatch, String> {
        let schema = self.shape.stored_schema();
        if self.shape.told.kind == Kind::Metric {
            return Ok(RecordBatch::new_empty(schema));
        }
        let all = || self.groups.with_state();
        let mut columns = self.groups.names(all()).map_err(text)?;
        columns.extend(self.groups.states(all()).map_err(text)?.columns().iter().cloned());
        RecordBatch::try_new(schema, columns).map_err(text)
    }

    /// Rows of the table in the order for the function.
    pub(super) fn arrange(&mut self, rows: &[RecordBatch]) -> Result<Arranged, String> {
        let taken = rows.iter().map(|rows| self.shape.take(rows)).collect::<Result<Vec<_>, _>>().map_err(text)?;
        let taken = concat_batches(&self.shape.rows, &taken).map_err(text)?;
        self.groups.arrange(taken).map_err(text)
    }

    /// Reads the rows that the function needs beside `arranged` and that aren't in memory: those that arrived until
    /// `clock` (µs).
    pub(super) async fn look_back(&mut self, lake: &Lake, arranged: &Arranged, clock: i64) -> Result<usize, String> {
        let missing = self.groups.missing(arranged);
        if missing.is_empty() {
            return Ok(0);
        }
        let history = History::new(lake, &self.shape).await?;
        let rows = history.rows(history.of(&self.groups, &missing, clock)?).await?;
        let rows = concat_batches(&self.shape.rows, &rows).map_err(text)?;
        let count = rows.num_rows();
        self.groups.fill(rows, &missing, arranged).map_err(text)?;
        Ok(count)
    }

    /// Calls the function for `arranged`, and for the groups that it wants to be called for until `until` (µs), except
    /// for `open`: more rows of that one follow.
    pub(super) async fn call(
        &mut self,
        arranged: Arranged,
        until: i64,
        open: Option<usize>,
        (results, made): (&Results, &mut Made),
    ) -> Result<(), String> {
        let answers = self.shape.answers();
        let calls = self.groups.enter(arranged, until, open, self.config.max_rows);
        for entries in &calls {
            let [groups, rows] = self.groups.call(entries).map_err(text)?;
            let answer = self.program.call(&self.config.name, [&groups, &rows], &answers, self.config.timeout).await?;
            (self.seconds, self.calls) = (self.seconds + answer.seconds, self.calls + 1);
            results.add(made, &self.groups, (entries, &answer), &mut self.next).map_err(text)?;
            if self.shape.told.kind == Kind::Function {
                self.groups.remember(entries, answer.state);
            }
        }
        self.groups.forget(calls.iter().flatten()).map_err(text)
    }
}

/// The rows of the table, for a function.
pub(super) struct History<'s> {
    shape: &'s Shape,
    all: DataFrame,
}

impl<'s> History<'s> {
    pub(super) async fn new(lake: &Lake, shape: &'s Shape) -> Result<Self, String> {
        let quoted = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        // The time can be there twice.
        let columns: std::collections::BTreeSet<_> = shape.columns().iter().map(|name| quoted(name)).collect();
        let columns: Vec<_> = columns.into_iter().collect();
        let (table, columns) = (&shape.table, columns.join(", "));
        let sql = format!("SELECT {columns} FROM {}.{}", quoted(table.namespace()), quoted(table.name()));
        Ok(Self { shape, all: Session::new(lake.clone()).sql(&sql).await.map_err(text)? })
    }

    fn at(&self, name: &str, at: i64) -> Result<Expr, String> {
        let kind = self.all.schema().field_with_unqualified_name(name).map_err(text)?.data_type().clone();
        Ok(lit(ScalarValue::TimestampMicrosecond(Some(at), None).cast_to(&kind).map_err(text)?))
    }

    /// Those that arrived after `after` and until `until` (µs), in the order for [`Engine::arrange`].
    pub(super) fn in_order(&self, after: Option<i64>, until: Option<i64>) -> Result<DataFrame, String> {
        let columns = self.shape.columns();
        let mut all = self.all.clone();
        if let Some(after) = after {
            all = all.filter(ident(&columns[0]).gt(self.at(&columns[0], after)?)).map_err(text)?;
        }
        if let Some(until) = until {
            all = all.filter(ident(&columns[0]).lt_eq(self.at(&columns[0], until)?)).map_err(text)?;
        }
        let first = if self.shape.told.kind == Kind::Metric { &columns[1] } else { &columns[0] };
        let order = columns[self.shape.per()].iter().chain([first]);
        all.sort(order.map(|name| ident(name).sort(true, true)).collect()).map_err(text)
    }

    /// Those of the groups `missing`, and maybe others.
    fn of(&self, groups: &Groups, missing: &[Missing], clock: i64) -> Result<DataFrame, String> {
        let columns = self.shape.columns();
        let (after, until) = missing
            .iter()
            .fold((i64::MAX, i64::MIN), |(after, until), one| (after.min(one.after), until.max(one.until)));
        let mut wanted = ident(&columns[0]).lt_eq(self.at(&columns[0], clock)?);
        wanted = wanted.and(ident(&columns[1]).gt(self.at(&columns[1], after)?));
        if until < i64::MAX {
            wanted = wanted.and(ident(&columns[1]).lt_eq(self.at(&columns[1], until)?));
        }
        // By one column: the engine leaves out files by that.
        if missing.len() <= MOST_NAMED {
            let names = groups.names(missing.iter().map(|one| one.group)).map_err(text)?;
            for (name, values) in columns[self.shape.per()].iter().zip(names) {
                if values.null_count() == 0 {
                    let values = (0..values.len()).map(|row| ScalarValue::try_from_array(&values, row).map(lit));
                    wanted = wanted.and(ident(name).in_list(values.collect::<Result<_, _>>().map_err(text)?, false));
                }
            }
        }
        self.all.clone().filter(wanted).map_err(text)
    }

    async fn rows(&self, frame: DataFrame) -> Result<Vec<RecordBatch>, String> {
        let rows = frame.collect().await.map_err(text)?;
        rows.iter().map(|rows| self.shape.take(rows)).collect::<Result<_, _>>().map_err(text)
    }
}

/// Where the last rows begin that arrived together in the last group of `rows`, which are in the order for the
/// function: more of them can follow.
pub(super) fn last_arrival(shape: &Shape, rows: &RecordBatch) -> Result<usize, String> {
    use timelake::arrow::compute::partition;
    use timelake::arrow::datatypes::Int64Type;
    let count = rows.num_rows();
    if count == 0 {
        return Ok(0);
    }
    let mut columns = rows.columns()[shape.per()].to_vec();
    columns.push(rows.column(usize::from(shape.told.kind == Kind::Metric)).clone());
    debug_assert!(rows.column(0).as_primitive_opt::<Int64Type>().is_some());
    Ok(partition(&columns).map_err(text)?.ranges().last().map_or(0, |range| range.start))
}
