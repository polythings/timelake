//! SQL processors: each replaces a batch's rows with the result of a query over them.

use std::sync::Arc;

use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::SchemaRef;
use timelake::datafusion::catalog::{
    CatalogProvider, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList, MemorySchemaProvider,
};
use timelake::datafusion::datasource::MemTable;
use timelake::datafusion::error::DataFusionError;
use timelake::datafusion::execution::context::SQLOptions;
use timelake::datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use timelake::datafusion::prelude::SessionContext;
use timelake::{Lake, Session};

use crate::config::ProcessorConfig;
use crate::decode::{Decoded, Rejected, json_lines};

/// The catalog and schema of the table `batch`, so that it is found by its bare name.
const CATALOG: &str = "pipeline";
const SCHEMA: &str = "public";
/// The lake's tables, as `timelake.<namespace>.<table>`.
const LAKE: &str = "timelake";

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

    /// The schema `input` rows have after every processor, or which one can't run on them.
    pub(crate) async fn output(&self, input: SchemaRef) -> Result<SchemaRef, String> {
        let mut schema = input;
        for (i, query) in self.queries.iter().enumerate() {
            let empty = RecordBatch::new_empty(schema);
            let frame = self.plan(&empty, query).await.map_err(|e| failed(i, &e))?;
            schema = Arc::new(frame.schema().as_arrow().clone());
        }
        Ok(schema)
    }

    /// Runs every processor over `rows`. Rows a query fails on are rejected. An error is one of
    /// reading a lake table, so not the rows' fault: try again.
    pub(crate) async fn apply(&self, mut decoded: Decoded) -> Result<Decoded, DataFusionError> {
        for (i, query) in self.queries.iter().enumerate() {
            // As in `decode::split`: rows that fail together are halved until the ones at fault
            // are alone. The stack holds the later half below, so results stay in order.
            let mut left: Vec<RecordBatch> = decoded.rows.drain(..).rev().filter(|b| b.num_rows() > 0).collect();
            while let Some(batch) = left.pop() {
                match self.run(&batch, query).await {
                    Ok(rows) => decoded.rows.extend(rows),
                    Err(e) if !is_data_error(&e) => return Err(e),
                    Err(e) if batch.num_rows() == 1 => decoded.rejected.push(Rejected {
                        record: None,
                        records: 1,
                        reason: failed(i, &e),
                        payload: json_lines(&batch),
                    }),
                    Err(_) => {
                        let half = batch.num_rows() / 2;
                        left.push(batch.slice(half, batch.num_rows() - half));
                        left.push(batch.slice(0, half));
                    }
                }
            }
        }
        Ok(decoded)
    }

    async fn run(&self, batch: &RecordBatch, query: &str) -> Result<Vec<RecordBatch>, DataFusionError> {
        self.plan(batch, query).await?.collect().await
    }

    /// Plans `query` in a context of its own, whose `batch` is these rows.
    async fn plan(
        &self,
        batch: &RecordBatch,
        query: &str,
    ) -> Result<timelake::datafusion::prelude::DataFrame, DataFusionError> {
        let catalogs = Arc::new(MemoryCatalogProviderList::new());
        let own = Arc::new(MemoryCatalogProvider::new());
        own.register_schema(SCHEMA, Arc::new(MemorySchemaProvider::new()))?;
        catalogs.register_catalog(CATALOG.into(), own);
        if let Some(lake) = &self.lake {
            catalogs.register_catalog(LAKE.into(), lake.clone());
        }
        let state = SessionStateBuilder::new_from_existing(self.state.clone()).with_catalog_list(catalogs).build();
        let context = SessionContext::new_with_state(state);
        context.register_table("batch", Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch.clone()]])?))?;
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
    matches!(e.find_root(), DataFusionError::ArrowError(..) | DataFusionError::Execution(_))
}
