//! SQL processors: each replaces a batch's rows with the result of a query over them.

use std::collections::HashSet;
use std::sync::Arc;

use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::SchemaRef;
use timelake::arrow::error::ArrowError;
use timelake::datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList, MemorySchemaProvider,
};
use timelake::datafusion::common::JoinType;
use timelake::datafusion::common::tree_node::TreeNodeRecursion;
use timelake::datafusion::datasource::MemTable;
use timelake::datafusion::error::DataFusionError;
use timelake::datafusion::execution::context::SQLOptions;
use timelake::datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use timelake::datafusion::logical_expr::LogicalPlan;
use timelake::datafusion::prelude::{DataFrame, SessionContext};
use timelake::{Lake, Session};

use crate::config::ProcessorConfig;

/// The table a query reads, and its catalog and schema, so that it is found by its bare name.
const BATCH: &str = "batch";
const CATALOG: &str = "pipeline";
const SCHEMA: &str = "public";
/// The lake's tables, as `timelake.<namespace>.<table>`.
const LAKE: &str = "timelake";

/// Why the processors gave no result.
#[derive(Debug)]
pub(crate) enum Failure {
    /// A value of the rows, such as a cast that isn't possible, or a query that can't run on their
    /// columns.
    Rows(String),
    /// Reading a lake table, so not the rows' fault: try again.
    Table(Box<DataFusionError>),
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
            let frame = match self.plan(none, query).await {
                Ok(frame) => frame,
                Err(e) if is_storage_error(&e) => return Err(Failure::Table(Box::new(e))),
                Err(e) => return Err(Failure::Rows(failed(i, &e))),
            };
            by_record &= keeps_records_apart(frame.logical_plan()).map_err(|e| Failure::Rows(failed(i, &e)))?;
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

    /// Runs every processor over `rows`, at least one batch, all of them together.
    pub(crate) async fn apply(&self, mut rows: Vec<RecordBatch>) -> Result<Vec<RecordBatch>, Failure> {
        for (i, query) in self.queries.iter().enumerate() {
            rows = match self.run(rows, query).await {
                Ok(rows) => rows,
                Err(e) if is_data_error(&e) => return Err(Failure::Rows(failed(i, &e))),
                Err(e) => return Err(Failure::Table(Box::new(e))),
            };
        }
        Ok(rows)
    }

    async fn run(&self, rows: Vec<RecordBatch>, query: &str) -> Result<Vec<RecordBatch>, DataFusionError> {
        let frame = self.plan(rows, query).await?;
        let schema = Arc::new(frame.schema().as_arrow().clone());
        let mut rows = frame.collect().await?;
        if rows.is_empty() {
            // The next query needs the columns also when there are no rows.
            rows.push(RecordBatch::new_empty(schema));
        }
        Ok(rows)
    }

    /// Plans `query` in a context of its own, whose `batch` is these rows.
    async fn plan(&self, rows: Vec<RecordBatch>, query: &str) -> Result<DataFrame, DataFusionError> {
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        let own = Arc::new(MemoryCatalogProvider::new());
        own.register_schema(SCHEMA, Arc::new(MemorySchemaProvider::new()))?;
        catalogs.register_catalog(CATALOG.into(), own);
        if let Some(lake) = &self.lake {
            catalogs.register_catalog(LAKE.into(), lake.clone());
        }
        let state = SessionStateBuilder::new_from_existing(self.state.clone()).with_catalog_list(catalogs).build();
        let context = SessionContext::new_with_state(state);
        context.register_table(BATCH, Arc::new(MemTable::try_new(rows[0].schema(), vec![rows])?))?;
        let only_queries = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        context.sql_with_options(query, only_queries).await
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
        // The other side is a lake table, and its rows without a match would come once per half.
        LogicalPlan::Join(join) => match join.join_type {
            JoinType::Inner => passes_records(&join.left) || passes_records(&join.right),
            JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => passes_records(&join.left),
            JoinType::Right | JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                passes_records(&join.right)
            }
            JoinType::Full => false,
        },
        _ => false,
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
    use timelake::TableOptions;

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
}
