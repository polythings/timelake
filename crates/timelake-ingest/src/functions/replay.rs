//! A function on the rows that a table has already: with those that arrived, it does what it would have done then.

use futures::StreamExt;
use timelake::arrow::array::RecordBatch;
use timelake::arrow::compute::concat_batches;
use timelake::{Lake, Table, TableName};
use uuid::Uuid;

use super::engine::{Engine, History, last_arrival, text};
use super::outputs::{Made, Results, Tables};
use super::shape::Order;
use crate::config::{Config, FunctionConfig};
use crate::error::{Error, Result};
use crate::stats::Counters;

/// What to replay, and where the results go.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Replay {
    /// By which time the function sees the rows.
    pub order: Order,
    /// Only rows that arrived until then (µs since the epoch), and calls that it asked for until then. The default is
    /// the arrival of the last one.
    pub until: Option<i64>,
    /// The tables for its rows and its events. Without them, the results are only returned.
    pub into: Option<(TableName, TableName)>,
}

/// What a replay came to.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Replayed {
    /// The rows that the function saw.
    pub seen: usize,
    /// Those that were older than its `max_age` when they arrived.
    pub late: usize,
    /// The rows that it returned, if they went to no table.
    pub rows: RecordBatch,
    /// Its events, if they went to no table. No request among them was sent to anyone.
    pub events: RecordBatch,
    /// How many rows and events there are.
    pub results: (usize, usize),
}

impl Replay {
    /// Calls `function` of the pipeline `config` with the rows of its table, from the first one on, and with nothing
    /// remembered. The running function isn't touched.
    pub async fn run(&self, config: &Config, function: &str) -> Result<Replayed> {
        self.run_in(&config.lake()?, config, function).await
    }

    /// As [`run`](Self::run), in a lake that is open already.
    pub async fn run_in(&self, lake: &Lake, config: &Config, function: &str) -> Result<Replayed> {
        let Some(named) = config.functions.iter().find(|one| one.name == function) else {
            return Err(Error::config(format!("functions: there is none named {function:?}")));
        };
        let table = lake.table(&config.outputs.table.name).await?;
        self.of(lake, config, named, &table).await.map_err(|why| Error::config(format!("function {function:?}: {why}")))
    }

    async fn of(
        &self,
        lake: &Lake,
        config: &Config,
        function: &FunctionConfig,
        table: &Table,
    ) -> Result<Replayed, String> {
        let mut engine = Engine::start(function, table, self.order, Some(i64::MIN)).await?;
        let counters = Counters::new(&config.name, config.limits.max_commits_behind);
        let tables = match &self.into {
            Some((rows, events)) => Tables { rows: rows.clone(), events: events.clone() },
            None => Tables::of(config, function).map_err(text)?,
        };
        let results = Results::new(lake, tables, &counters, &engine.shape, table).map_err(text)?;
        if self.into.is_some() {
            results.create_tables().await.map_err(text)?;
        }
        let mut done = Done { made: Made::default(), counts: (0, 0), into: self.into.is_some(), results };
        engine.next = 1;
        let shape = engine.shape.clone();
        let history = History::new(lake, &shape).await?;
        let mut stream = history.in_order(None, self.until)?.execute_stream().await.map_err(text)?;
        let (mut held, mut seen, mut late, mut newest): (Vec<RecordBatch>, _, _, _) = (vec![], 0, 0, i64::MIN);
        while let Some(rows) = stream.next().await {
            held.push(shape.take(&rows.map_err(text)?).map_err(text)?);
            if held.iter().map(RecordBatch::num_rows).sum::<usize>() < function.max_rows {
                continue;
            }
            let rows = concat_batches(&shape.rows, &held).map_err(text)?;
            let end = last_arrival(&shape, &rows)?;
            held = vec![rows.slice(end, rows.num_rows() - end)];
            if end == 0 {
                continue;
            }
            let arranged = engine.groups.arrange(rows.slice(0, end)).map_err(text)?;
            (seen, late, newest) = (seen + end, late + arranged.late, newest.max(arranged.newest));
            let open = arranged.last_group();
            // The others have had their last row.
            let until = self.until.unwrap_or(i64::MIN);
            engine.call(arranged, until, open, (&done.results, &mut done.made)).await?;
            done.write().await?;
        }
        let rows = concat_batches(&shape.rows, &held).map_err(text)?;
        seen += rows.num_rows();
        let arranged = engine.groups.arrange(rows).map_err(text)?;
        (late, newest) = (late + arranged.late, newest.max(arranged.newest));
        engine.call(arranged, self.until.unwrap_or(newest), None, (&done.results, &mut done.made)).await?;
        done.write().await?;
        let [rows, events] = done.results.joined(&done.made).map_err(text)?;
        Ok(Replayed { seen, late, rows, events, results: done.counts })
    }
}

struct Done {
    made: Made,
    counts: (usize, usize),
    into: bool,
    results: Results,
}

impl Done {
    /// Writes what there is to the tables, if there are any.
    async fn write(&mut self) -> Result<(), String> {
        let count = |batches: &[RecordBatch]| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let now = (count(&self.made.rows), count(&self.made.events));
        if !self.into {
            self.counts = now;
            return Ok(());
        }
        let [rows, events] = self.results.joined(&std::mem::take(&mut self.made)).map_err(text)?;
        self.counts = (self.counts.0 + now.0, self.counts.1 + now.1);
        self.results.append(Uuid::new_v4(), &rows, &events).await
    }
}
