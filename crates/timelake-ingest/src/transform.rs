//! SQL processors: each replaces a batch's rows with the result of a query over them.
//!
//! Of two rows for one reading the later one counts, so the rows a query makes have to come out in
//! the order of the records they are made of. SQL promises no order, and a hash join gives the rows
//! in that of the other table. So a number is carried along with each record ([`numbered`]).

use std::collections::HashSet;
use std::sync::Arc;

use timelake::arrow::array::{AsArray, Int64Array, RecordBatch};
use timelake::arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList, MemorySchemaProvider,
};
use timelake::datafusion::common::JoinType;
use timelake::datafusion::common::tree_node::TreeNodeRecursion;
use timelake::datafusion::datasource::{MemTable, provider_as_source};
use timelake::datafusion::error::DataFusionError;
use timelake::datafusion::execution::context::SQLOptions;
use timelake::datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use timelake::datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Sort, SortExpr, TableSource, Union};
use timelake::datafusion::prelude::{DataFrame, SessionContext, ident};
use timelake::{Error, Lake, Session};

use crate::config::ProcessorConfig;

/// The table a query reads, and its catalog and schema, so that it is found by its bare name.
const BATCH: &str = "batch";
const CATALOG: &str = "pipeline";
const SCHEMA: &str = "public";
/// The lake's tables, as `timelake.<namespace>.<table>`.
const LAKE: &str = "timelake";
/// The column with the number of the record a row is made of. No query sees it.
const RECORD: &str = "_timelake_record";

/// Why the processors gave no result.
#[derive(Debug)]
pub(crate) enum Failure {
    /// A value of the rows, such as a cast that isn't possible, or a query that can't run on their
    /// columns.
    Rows(String),
    /// Reading a lake table, so not the rows' fault: try again.
    Table(Box<DataFusionError>),
}

/// Rows, with the time (µs) that each was inserted if they don't have one in common.
#[derive(Clone, Debug)]
pub(crate) struct Rows {
    pub rows: Vec<RecordBatch>,
    pub inserted: Option<Vec<i64>>,
}

/// The pipeline's processors.
pub(crate) struct Transform {
    state: SessionState,
    lake: Option<Arc<dyn CatalogProvider>>,
    queries: Vec<String>,
}

impl std::fmt::Debug for Transform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transform").field("queries", &self.queries).finish_non_exhaustive()
    }
}

impl Transform {
    pub(crate) fn new(lake: &Lake, processors: &[ProcessorConfig]) -> Self {
        let queries = processors.iter().map(|ProcessorConfig::Sql(q)| q.clone()).collect();
        // The lake's own session, for its tables and Timelake's functions.
        let session = Session::new(lake.clone());
        // A batch is small, and the thread it is decoded on should do the work.
        let config = session
            .context()
            .copied_config()
            .with_target_partitions(1)
            .with_default_catalog_and_schema(CATALOG, SCHEMA)
            .with_create_default_catalog_and_schema(false);
        let state = SessionStateBuilder::new_from_existing(session.context().state()).with_config(config).build();
        Self { state, lake: session.context().catalog(LAKE), queries }
    }

    /// The schema `input` rows have after every processor, and whether the processors make rows of
    /// each record by itself. Or which one can't run on them.
    pub(crate) async fn output(&self, input: SchemaRef) -> Result<(SchemaRef, bool), Failure> {
        let (mut schema, mut by_record) = (input, true);
        for (i, query) in self.queries.iter().enumerate() {
            let none = vec![RecordBatch::new_empty(schema)];
            // Planning reads the metadata of lake tables.
            let Planned { written, frame, .. } = match self.plan(none, query, false).await {
                Ok(planned) => planned,
                Err(e) if is_storage_error(&e) => return Err(Failure::Table(Box::new(e))),
                Err(e) => return Err(Failure::Rows(failed(i, &e))),
            };
            by_record &= keeps_records_apart(&written).map_err(|e| Failure::Rows(failed(i, &e)))?;
            schema = Arc::new(frame.schema().as_arrow().clone());
            let mut names = HashSet::new();
            // `a.value, b.value` of a join: only one of them could be stored.
            if let Some(twice) = schema.fields().iter().find(|f| !names.insert(f.name().as_str())) {
                let why = format!("processor {}: column {:?} is given twice", i + 1, twice.name());
                return Err(Failure::Rows(why));
            }
        }
        Ok((schema, by_record))
    }

    /// Runs every processor over `rows`, at least one batch, all of them together. A row that is made of one
    /// record was inserted when that was, and any other when the last of them was.
    pub(crate) async fn apply(&self, mut rows: Rows) -> Result<Rows, Failure> {
        for (i, query) in self.queries.iter().enumerate() {
            rows = match self.run(rows, query).await {
                Ok(rows) => rows,
                Err(e) if is_data_error(&e) => return Err(Failure::Rows(failed(i, &e))),
                Err(e) => return Err(Failure::Table(Box::new(e))),
            };
        }
        Ok(rows)
    }

    async fn run(&self, Rows { rows, inserted }: Rows, query: &str) -> Result<Rows, DataFusionError> {
        let Planned { frame, numbered, .. } = self.plan(rows, query, inserted.is_some()).await?;
        let schema = Arc::new(frame.schema().as_arrow().clone());
        let mut rows = frame.collect().await?;
        if rows.is_empty() {
            // The next query needs the columns also when there are no rows.
            rows.push(RecordBatch::new_empty(schema));
        }
        let Some(before) = inserted else { return Ok(Rows { rows, inserted }) };
        let mut inserted = vec![];
        for batch in &mut rows {
            if numbered {
                let numbers = batch.remove_column(batch.num_columns() - 1);
                let time = |number: &i64| usize::try_from(*number).ok().and_then(|n| before.get(n)).copied();
                inserted.extend(numbers.as_primitive::<Int64Type>().values().iter().filter_map(time));
            } else {
                let last = before.iter().max().copied().unwrap_or(0);
                inserted.extend(std::iter::repeat_n(last, batch.num_rows()));
            }
        }
        Ok(Rows { rows, inserted: Some(inserted) })
    }

    /// Plans `query` in a context of its own, whose `batch` is these rows. With `numbers`, its result has
    /// the number of the record that each row is made of as the last column, if there is one.
    async fn plan(&self, rows: Vec<RecordBatch>, query: &str, numbers: bool) -> Result<Planned, DataFusionError> {
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        let own = Arc::new(MemoryCatalogProvider::new());
        own.register_schema(SCHEMA, Arc::new(MemorySchemaProvider::new()))?;
        catalogs.register_catalog(CATALOG.into(), own);
        if let Some(lake) = &self.lake {
            catalogs.register_catalog(LAKE.into(), lake.clone());
        }
        let state = SessionStateBuilder::new_from_existing(self.state.clone()).with_catalog_list(catalogs).build();
        let context = SessionContext::new_with_state(state);
        let with_numbers = with_record_numbers(&rows)?;
        context.register_table(BATCH, Arc::new(MemTable::try_new(rows[0].schema(), vec![rows])?))?;
        let only_queries = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        let state = context.state();
        let written = timelake::plan_query(&state, query).await.map_err(|e| match e {
            // Not an error of the lake, which would go away.
            Error::LimitExceeded(why) => DataFusionError::Plan(why),
            e => e.into(),
        })?;
        only_queries.verify_plan(&written)?;
        let ordered = timelake::with_stack_for(&written, || in_order_of_records(&written, &with_numbers, numbers))??;
        let (plan, numbered) = ordered;
        Ok(Planned { written, frame: DataFrame::new(state, plan), numbered })
    }
}

/// A processor's query.
struct Planned {
    /// As it is written.
    written: LogicalPlan,
    /// Ready to run.
    frame: DataFrame,
    /// Whether the last column of its result is [`RECORD`].
    numbered: bool,
}

/// `rows` with the column [`RECORD`], in whose order they are.
fn with_record_numbers(rows: &[RecordBatch]) -> Result<Arc<dyn TableSource>, DataFusionError> {
    let number = Arc::new(Field::new(RECORD, DataType::Int64, false));
    let fields: Vec<_> = rows[0].schema().fields().iter().cloned().chain([number]).collect();
    let schema = Arc::new(Schema::new(fields));
    let mut numbers = 0..;
    let rows = rows.iter().map(|batch| {
        let numbers = Int64Array::from_iter_values(numbers.by_ref().take(batch.num_rows()));
        let columns = batch.columns().iter().cloned().chain([Arc::new(numbers) as _]);
        RecordBatch::try_new(schema.clone(), columns.collect())
    });
    let rows = rows.collect::<Result<_, _>>()?;
    let table = MemTable::try_new(schema.clone(), vec![rows])?.with_sort_order(vec![vec![ascending(ident(RECORD))]]);
    Ok(provider_as_source(Arc::new(table)))
}

fn ascending(column: Expr) -> SortExpr {
    column.sort(true, true)
}

/// `written` with its rows in the order of the records they are made of. A query that ends with an
/// `ORDER BY` keeps that order, and only rows that are equal in it follow their records. One whose
/// rows aren't made of one record each stays as it is. With `keep`, the numbers stay as the last column.
/// Also returns whether they do.
fn in_order_of_records(
    written: &LogicalPlan,
    batch: &Arc<dyn TableSource>,
    keep: bool,
) -> Result<(LogicalPlan, bool), DataFusionError> {
    let Some(plan) = numbered(written, batch)? else { return Ok((written.clone(), false)) };
    let mut ordered = LogicalPlanBuilder::from(plan);
    if !ends_with_order_by(written) {
        let number = record_number(ordered.plan())?;
        ordered = ordered.sort([ascending(number)])?;
    }
    let number = if keep { Some(record_number(ordered.plan())?) } else { None };
    let columns = written.schema().columns().into_iter().map(Expr::Column).chain(number);
    Ok((ordered.project(columns)?.build()?, keep))
}

/// `plan` with the column [`RECORD`] after its own, which it reads from `batch`. `None` if a row
/// can be made of several records, as by an aggregate or `DISTINCT`, or of none.
fn numbered(plan: &LogicalPlan, batch: &Arc<dyn TableSource>) -> Result<Option<LogicalPlan>, DataFusionError> {
    let inputs = match plan {
        LogicalPlan::TableScan(scan) if is_batch(plan) => {
            return LogicalPlanBuilder::scan(scan.table_name.clone(), batch.clone(), None)?.build().map(Some);
        }
        LogicalPlan::Projection(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Unnest(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Union(_) => {
            plan.inputs().into_iter().map(|input| numbered(input, batch)).collect::<Result<Option<Vec<_>>, _>>()?
        }
        LogicalPlan::Join(join) => {
            let (left, right) = passed_on(join.join_type);
            let left = if left { numbered(&join.left, batch)? } else { None };
            let right = if right { numbered(&join.right, batch)? } else { None };
            match (left, right) {
                (Some(left), None) => Some(vec![left, join.right.as_ref().clone()]),
                (None, Some(right)) => Some(vec![join.left.as_ref().clone(), right]),
                // Both sides are the batch: a row is made of two records.
                _ => None,
            }
        }
        _ => None,
    };
    let Some(mut inputs) = inputs else { return Ok(None) };
    let mut expressions = plan.expressions();
    match plan {
        LogicalPlan::Projection(_) => expressions.push(record_number(&inputs[0])?),
        LogicalPlan::Sort(sort) => {
            let number = ascending(record_number(&inputs[0])?);
            let expr = sort.expr.iter().cloned().chain([number]).collect();
            return Ok(Some(LogicalPlan::Sort(Sort { expr, input: Arc::new(inputs.remove(0)), fetch: sort.fetch })));
        }
        // With new expressions, its columns would get the name of the first input's table, as they never
        // have it.
        LogicalPlan::Union(_) => {
            let inputs = inputs.into_iter().map(Arc::new).collect();
            return Union::try_new_with_loose_types(inputs).map(|union| Some(LogicalPlan::Union(union)));
        }
        _ => {}
    }
    plan.with_new_exprs(expressions, inputs).map(Some)
}

/// The column [`RECORD`] of what `plan` returns.
fn record_number(plan: &LogicalPlan) -> Result<Expr, DataFusionError> {
    Ok(Expr::Column(plan.schema().qualified_field_with_unqualified_name(RECORD)?.into()))
}

fn ends_with_order_by(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(_) => true,
        // `ORDER BY` a column that isn't selected, and `LIMIT`.
        LogicalPlan::Projection(_) | LogicalPlan::Limit(_) => plan.inputs().into_iter().all(ends_with_order_by),
        _ => false,
    }
}

fn failed(processor: usize, e: &DataFusionError) -> String {
    format!("processor {}: {e}", processor + 1)
}

/// Whether the values of the rows made a query fail (a cast, a division by zero), rather than
/// reading a table it joins.
fn is_data_error(e: &DataFusionError) -> bool {
    match e.find_root() {
        DataFusionError::Execution(_) => true,
        DataFusionError::ArrowError(e, _) => matches!(
            **e,
            ArrowError::CastError(_)
                | ArrowError::ParseError(_)
                | ArrowError::ComputeError(_)
                | ArrowError::DivideByZero
                | ArrowError::ArithmeticOverflow(_)
                | ArrowError::InvalidArgumentError(_)
                | ArrowError::OffsetOverflowError(_)
        ),
        _ => false,
    }
}

/// Whether reading the lake failed, which may work the next time.
fn is_storage_error(e: &DataFusionError) -> bool {
    use DataFusionError as E;
    matches!(e.find_root(), E::ObjectStore(_) | E::IoError(_) | E::External(_) | E::ParquetError(_))
}

/// Whether a query makes rows of each record by itself, so that half a batch gives that half of the
/// result. It does if it reads `batch` once and nothing on the way combines rows.
fn keeps_records_apart(plan: &LogicalPlan) -> Result<bool, DataFusionError> {
    let mut reads = 0;
    plan.apply_with_subqueries(|node| {
        reads += usize::from(is_batch(node));
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(reads == 1 && passes_records(plan))
}

/// Whether rows of `batch` reach the result of `plan` one by one. What isn't known here, such as an
/// aggregate, a window, a limit or a sort, doesn't pass them.
fn passes_records(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(_) => is_batch(plan),
        LogicalPlan::Projection(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Unnest(_) => plan.inputs().into_iter().any(passes_records),
        LogicalPlan::Join(join) => {
            let (left, right) = passed_on(join.join_type);
            (left && passes_records(&join.left)) || (right && passes_records(&join.right))
        }
        _ => false,
    }
}

/// Whether each row of a join is made of one on its left side, and of one on its right side. Rows of
/// the other side without a match would come once for each half of a batch, and belong to no record.
fn passed_on(join: JoinType) -> (bool, bool) {
    match join {
        JoinType::Inner => (true, true),
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (true, false),
        JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (false, true),
        JoinType::Full => (false, false),
    }
}

fn is_batch(plan: &LogicalPlan) -> bool {
    let LogicalPlan::TableScan(scan) = plan else { return false };
    let table = scan.table_name.clone().resolve(CATALOG, SCHEMA);
    (&*table.catalog, &*table.schema, &*table.table) == (CATALOG, SCHEMA, BATCH)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;
    use timelake::arrow::array::{ArrayRef, AsArray, Float64Array};
    use timelake::arrow::compute::concat_batches;
    use timelake::arrow::datatypes::Float64Type;
    use timelake::{AppendOptions, TableOptions};

    use super::*;

    /// Only a query whose result for a batch is that of its halves put together may be run on halves.
    #[tokio::test]
    async fn knows_which_queries_keep_records_apart() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), std::collections::HashMap::new()).unwrap();
        let schema = timelake::parse_schema("device:string, value:double").unwrap();
        for name in ["iot.site", "iot.batch"] {
            lake.create_table(name, &schema, TableOptions::default()).await.unwrap();
        }
        let apart = [
            "SELECT device, value * 2 AS v FROM batch b WHERE value > 0 AND device <> 'x'",
            "WITH good AS (SELECT * FROM batch WHERE value > 0) SELECT upper(device) AS d FROM good",
            "SELECT b.device, s.value FROM batch b JOIN timelake.iot.site s ON s.device = b.device",
            "SELECT b.device, s.value FROM batch b LEFT JOIN timelake.iot.site s USING (device)",
            "SELECT b.device FROM timelake.iot.site s RIGHT JOIN batch b ON s.device = b.device",
            "SELECT device FROM batch WHERE device IN (SELECT device FROM timelake.iot.site)",
            "SELECT device, (SELECT max(value) FROM timelake.iot.site) AS top FROM batch",
            "SELECT b.device, s.n FROM batch b JOIN (SELECT device, count(*) AS n FROM timelake.iot.batch GROUP BY device) \
             s ON s.device = b.device",
        ];
        let together = [
            "SELECT device, sum(value) AS v FROM batch GROUP BY device",
            "SELECT count(*) AS n FROM batch",
            "SELECT DISTINCT device FROM batch",
            "SELECT * FROM batch LIMIT 1",
            "SELECT * FROM batch ORDER BY value",
            "SELECT device, value - lag(value) OVER (PARTITION BY device ORDER BY value) AS step FROM batch",
            "SELECT a.device FROM batch a JOIN batch b ON a.value = b.value",
            "SELECT device FROM batch WHERE value = (SELECT max(value) FROM batch)",
            "SELECT device FROM batch UNION ALL SELECT device FROM batch",
            "SELECT s.device, b.value FROM timelake.iot.site s LEFT JOIN batch b ON s.device = b.device",
            "SELECT s.device, b.value FROM timelake.iot.site s FULL JOIN batch b ON s.device = b.device",
            "SELECT device FROM timelake.iot.site WHERE device IN (SELECT device FROM batch)",
            "SELECT device FROM timelake.iot.batch",
            "SELECT 1 AS one",
        ];
        for (queries, expected) in [(&apart[..], true), (&together[..], false)] {
            for query in queries {
                let transform = Transform::new(&lake, &[ProcessorConfig::Sql((*query).into())]);
                assert_eq!(transform.output(schema.clone()).await.unwrap().1, expected, "{query}");
            }
        }
    }

    /// Not one that ends the process, nor one that comes again with each batch.
    #[tokio::test]
    async fn a_query_that_is_too_deep_is_refused_when_the_pipeline_opens() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), std::collections::HashMap::new()).unwrap();
        let schema = timelake::parse_schema("device:string, value:double").unwrap();
        let sums = |n| format!("SELECT device, value{} AS value FROM batch", " + 1".repeat(n));
        let unions = |n| vec!["SELECT * FROM batch"; n].join(" UNION ALL ");
        for (fits, too_deep) in [(sums(50), sums(5_000)), (unions(200), unions(5_000))] {
            let transform = Transform::new(&lake, &[ProcessorConfig::Sql(fits)]);
            transform.output(schema.clone()).await.unwrap();
            let transform = Transform::new(&lake, &[ProcessorConfig::Sql(too_deep)]);
            let Err(Failure::Rows(why)) = transform.output(schema.clone()).await else { panic!("not refused") };
            assert!(why.contains("more than timelake.max_query_depth"), "{why}");
        }
    }

    /// Rows with a `site` each, and their own number, from 1 on, as `n`.
    fn records(sites: &[i64]) -> RecordBatch {
        let n = (1..=sites.len()).map(|n| f64::from(u32::try_from(n).unwrap()));
        let schema = timelake::parse_schema("site:long, n:double").unwrap();
        let columns: Vec<ArrayRef> =
            vec![Arc::new(Int64Array::from(sites.to_vec())), Arc::new(Float64Array::from_iter_values(n))];
        RecordBatch::try_new(schema, columns).unwrap()
    }

    /// The later of two rows for one reading counts, so rows follow their records also where a plan
    /// would give them in the order of another table, or in none.
    #[tokio::test]
    async fn rows_follow_the_records_they_are_made_of() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), std::collections::HashMap::new()).unwrap();
        let sites = records(&(0..200).collect::<Vec<_>>());
        for (name, copies) in [("iot.site", 1), ("iot.twice", 2)] {
            let table = lake.create_table(name, &sites.schema(), TableOptions::default()).await.unwrap();
            table.append(&vec![sites.clone(); copies], AppendOptions::default()).await.unwrap();
        }
        // Whether the batch or the table is larger decides on the plan of a join. The site of each
        // record is lower than that of the one before, or as high.
        let few = records(&[150, 90, 90, 90, 20, 3]);
        let many = records(&(0..3_000).rev().map(|i| i / 20).collect::<Vec<_>>());
        let queries = [
            ("SELECT n FROM batch", 1),
            ("SELECT b.n FROM batch b JOIN timelake.iot.site s ON s.site = b.site", 1),
            ("SELECT b.n FROM timelake.iot.site s JOIN batch b ON s.site = b.site", 1),
            ("SELECT b.n FROM batch b LEFT JOIN timelake.iot.site s USING (site)", 1),
            ("SELECT b.n FROM timelake.iot.site s RIGHT JOIN batch b ON s.site = b.site", 1),
            ("SELECT b.n FROM batch b LEFT JOIN timelake.iot.site s ON s.site = b.site AND s.site > 1000", 1),
            ("SELECT b.n FROM batch b JOIN timelake.iot.twice s ON s.site = b.site", 2),
            ("SELECT n FROM batch WHERE site IN (SELECT site FROM timelake.iot.site)", 1),
            ("SELECT n FROM batch WHERE site NOT IN (SELECT -1 - site FROM timelake.iot.site)", 1),
            (
                "WITH b AS (SELECT site, n FROM batch WHERE n > 0) SELECT b.n FROM b JOIN timelake.iot.site s \
                 ON s.site = b.site JOIN timelake.iot.site t ON t.site = s.site",
                1,
            ),
            ("SELECT b.n FROM batch b JOIN (SELECT site, max(n) AS top FROM batch GROUP BY site) t USING (site)", 1),
            ("SELECT n, sum(n) OVER (PARTITION BY site ORDER BY n DESC) AS total FROM batch", 1),
            ("SELECT n, site FROM batch UNION ALL SELECT n, 0.5 FROM batch", 2),
            ("SELECT unnest([n, n]) AS n FROM batch", 2),
            // Equal rows of an `ORDER BY` follow their records too.
            ("SELECT n FROM batch ORDER BY n > 0", 1),
            ("SELECT n FROM batch ORDER BY n * 0 LIMIT 100000", 1),
        ];
        for (query, copies) in queries {
            for records in [&few, &many] {
                let half = records.num_rows() / 2;
                let batches = vec![records.slice(0, half), records.slice(half, half)];
                let transform = Transform::new(&lake, &[ProcessorConfig::Sql(query.into())]);
                let rows = transform.apply(Rows { rows: batches, inserted: None }).await.unwrap().rows;
                let rows = concat_batches(&rows[0].schema(), &rows).unwrap();
                let found = rows.column_by_name("n").unwrap().as_primitive::<Float64Type>().values().to_vec();
                assert_eq!(found.len(), copies * records.num_rows(), "{query}");
                assert!(found.is_sorted(), "{query}: {found:?}");
            }
        }

        // What the query asks for comes first.
        let own = "SELECT n FROM batch ORDER BY site, n > 100";
        let few = Rows { rows: vec![few], inserted: None };
        let rows = Transform::new(&lake, &[ProcessorConfig::Sql(own.into())]).apply(few).await.unwrap().rows;
        let found: Vec<f64> =
            rows.iter().flat_map(|r| r.column(0).as_primitive::<Float64Type>().values().to_vec()).collect();
        assert_eq!(found, [6.0, 5.0, 2.0, 3.0, 4.0, 1.0]);
    }

    /// The number of a record is nobody's column.
    #[tokio::test]
    async fn a_query_doesnt_see_the_number_of_a_record() {
        let dir = TempDir::new().unwrap();
        let lake = Lake::open(&dir.path().display().to_string(), std::collections::HashMap::new()).unwrap();
        let transform = |query: &str| Transform::new(&lake, &[ProcessorConfig::Sql(query.into())]);
        let schema = records(&[]).schema();
        let (all, _) = transform("SELECT * FROM (SELECT * FROM batch) b").output(schema.clone()).await.unwrap();
        assert_eq!(all.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(), ["site", "n"]);
        let named = transform("SELECT _timelake_record FROM batch").output(schema).await;
        assert!(matches!(named, Err(Failure::Rows(_))), "{named:?}");
    }
}
