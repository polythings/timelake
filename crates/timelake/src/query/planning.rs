//! Which data files a query of another engine has to read: what a catalog plans for it.

use datafusion::common::DFSchema;
use datafusion::error::Result as DfResult;
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_expr::create_physical_expr;
use iceberg::spec::SnapshotRef;

use super::stats::can_match;
use crate::error::Result;
use crate::table::{LiveEntry, Table};

impl Table {
    /// The data files of `snapshot`, one of this table, that can have rows for which `filter` is true, each with the id
    /// of its partition spec. `filter` is about the columns of [`Self::schema`], and compares each with values of its
    /// own type.
    ///
    /// Files are left out by the bounds and null counts of their columns, as in Timelake's own queries. Others may have
    /// no such rows either. With `dedup`, they have versions of a row that a later one replaces.
    ///
    /// An error if the table has delete files, which say that rows of the data files are gone.
    pub async fn files_for(&self, snapshot: &SnapshotRef, filter: Option<&Expr>) -> Result<Vec<(i32, LiveEntry)>> {
        let mut files = self.files_with_specs(snapshot).await?;
        if let Some(filter) = filter {
            let entries: Vec<_> = files.iter().map(|(_, file)| file.clone()).collect();
            let mut keep = self.can_match(&entries, filter)?.into_iter();
            files.retain(|_| keep.next().unwrap_or(true));
        }
        Ok(files)
    }

    fn can_match(&self, files: &[LiveEntry], filter: &Expr) -> DfResult<Vec<bool>> {
        let schema = self.schema();
        let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
        let (props, context) = (ExecutionProps::new(), PhysicalPlanningContext::default());
        can_match(&schema, files, create_physical_expr(filter, &df_schema, &props, &context)?)
    }
}
