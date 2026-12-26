//! A table that the pipeline writes beside the output table: the dead letters, and the rules'
//! events. One that is there already has to have its columns.

use std::sync::Arc;

use timelake::arrow::array::RecordBatch;
use timelake::arrow::datatypes::{DataType, SchemaRef};
use timelake::{AppendOptions, Lake, Table, TableName, TableOptions, widens};
use tokio::sync::Mutex;

use crate::destination::AppendError;
use crate::error::{Error, Result};
use crate::maintenance::{Maintenance, Newest};

#[derive(Debug)]
pub(crate) struct SideTable {
    lake: Lake,
    name: TableName,
    needs: Needs,
    /// `None` before the first append, and after one that failed. Locked for the whole of an append: a look for missing
    /// data writes events beside the commits, and two appends that each open the table would count its commits apart.
    table: Mutex<Option<Arc<Newest>>>,
    maintenance: Arc<Maintenance>,
}

/// What a side table is like.
#[derive(Debug)]
pub(crate) struct Needs {
    /// Where the configuration names the table, for errors.
    pub key: &'static str,
    /// The columns its rows have.
    pub schema: SchemaRef,
    /// Those of them that a row may have no value for.
    pub optional: Vec<String>,
    /// How the table is created. `dedup` and the series key matter for one that is there too.
    pub options: TableOptions,
    /// Whether a column that is there with a narrower type gets that of `schema`. The rows are made of those of
    /// another table then, in which a program can give a column a wider type.
    pub follows: bool,
    /// What goes wrong if `dedup` is the other way round.
    pub dedup: &'static str,
}

impl SideTable {
    pub(crate) fn new(lake: Lake, name: TableName, needs: Needs, maintenance: Arc<Maintenance>) -> Self {
        Self { lake, name, needs, table: Mutex::default(), maintenance }
    }

    /// Errs if the table exists and wouldn't keep every row: nobody looks at it before something has
    /// happened. If it doesn't, it is created with the first rows.
    pub(crate) async fn check(&self) -> Result<()> {
        match self.lake.table(&self.name).await {
            Err(timelake::Error::NotFound(_)) => Ok(()),
            found => self.needs.met_by(&found?).map_err(Error::Config),
        }
    }

    /// Creates the table if it isn't there. Errs if that isn't possible, or if it wouldn't keep every row.
    pub(crate) async fn create_now(&self) -> Result<()> {
        use timelake::Error::{Config, Format, Iceberg, Invalid, NotFound};
        let table = match self.lake.table(&self.name).await {
            Err(NotFound(_)) => self.create().await.map_err(|e| match e {
                Invalid(_) | Config(_) | Format(_) | Iceberg(_) => {
                    Error::config(format!("{}: {} can't be created: {e}", self.needs.key, self.name))
                }
                // Storage that doesn't answer, for example.
                e => e.into(),
            })?,
            found => found?,
        };
        self.needs.met_by(&self.widened(table).await?).map_err(Error::Config)
    }

    /// Appends `rows` as one commit. The same `id` again writes nothing, and returns `false`.
    pub(crate) async fn append(&self, id: &str, rows: &[RecordBatch]) -> Result<bool, AppendError> {
        // Put back once it has worked. After a failure the table is looked up again: it may have
        // been changed or dropped.
        let mut known = self.table.lock().await;
        let table = match known.take() {
            Some(table) => table,
            None => Arc::new(Newest::new(self.open().await?)),
        };
        self.maintenance.keeps_up(&table).await;
        // The pipeline has decided what goes in here: nothing is left to refuse.
        let options = AppendOptions {
            batch_id: Some(id.into()),
            maintain_later: true,
            times_checked: true,
            ..AppendOptions::default()
        };
        let (newest, result) = table.get().append(rows, options).await?;
        table.set(newest);
        self.maintenance.after(&table, result.appended);
        *known = Some(table);
        Ok(!result.commit.duplicate)
    }

    async fn open(&self) -> Result<Table, AppendError> {
        let table = match self.lake.table(&self.name).await {
            Err(timelake::Error::NotFound(_)) => self.create().await?,
            found => found?,
        };
        let table = self.widened(table).await?;
        self.needs.met_by(&table).map_err(AppendError::Never)?;
        Ok(table)
    }

    async fn widened(&self, table: Table) -> timelake::Result<Table> {
        if !self.needs.follows {
            return Ok(table);
        }
        let schema = table.schema();
        let narrower = self.needs.schema.fields().iter().filter(|wanted| {
            schema.field_with_name(wanted.name()).is_ok_and(|now| widens(now.data_type(), wanted.data_type()))
        });
        let wanted: Vec<_> = narrower.map(|field| (field.name().as_str(), field.data_type().clone())).collect();
        if wanted.is_empty() {
            return Ok(table);
        }
        match table.widen_columns(&wanted).await {
            // Another pipeline can have made one of them wider still, and `met_by` says if it isn't that.
            Err(timelake::Error::Invalid(_)) => self.lake.table(&self.name).await,
            widened => widened,
        }
    }

    async fn create(&self) -> timelake::Result<Table> {
        match self.lake.create_table(&self.name, &self.needs.schema, self.needs.options.clone()).await {
            // Another instance of the pipeline created it first.
            Err(timelake::Error::AlreadyExists(_)) => self.lake.table(&self.name).await,
            created => created,
        }
    }
}

impl Needs {
    /// Errs if `table` wouldn't keep every row.
    fn met_by(&self, table: &Table) -> Result<(), String> {
        let refuse = |why: String| Err(format!("{}: {} {why}", self.key, table.name()));
        let (schema, contract) = (table.schema(), table.contract());
        let wanted = self.options.dedup != Some(false);
        if contract.dedup != wanted {
            let has = if wanted { "off" } else { "on" };
            return refuse(format!("has dedup {has}, so {}; name another table", self.dedup));
        }
        for column in self.schema.fields() {
            // A wider column takes the rows, too: another pipeline can have needed it.
            let takes = |has: &DataType| has == column.data_type() || self.follows && widens(column.data_type(), has);
            if !schema.field_with_name(column.name()).is_ok_and(|f| takes(f.data_type())) {
                return refuse(format!("has no column {:?} of type {}", column.name(), column.data_type()));
            }
        }
        if wanted && let Some(missing) = self.options.series_key.iter().find(|key| !contract.series_key.contains(key)) {
            return refuse(format!(
                "doesn't have {missing:?} in its series key, so {}; name another table",
                self.dedup
            ));
        }
        if let Some(name) = self.optional.iter().find(|n| schema.field_with_name(n).is_ok_and(|f| !f.is_nullable())) {
            return refuse(format!("needs a value for its column {name:?}, which not every row has"));
        }
        let known = |name: &String| {
            self.schema.field_with_name(name).is_ok() || Some(name) == contract.ingest_time_column.as_ref()
        };
        match schema.fields().iter().find(|f| !f.is_nullable() && !known(f.name())) {
            Some(extra) => {
                refuse(format!("needs a value for its column {:?}, which the pipeline doesn't have", extra.name()))
            }
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tempfile::TempDir;
    use timelake::arrow::array::Int64Array;

    use super::*;

    /// The events of a commit, and those of missing data that is found meanwhile.
    #[tokio::test]
    async fn two_appends_at_once_are_counted_together() {
        let dir = TempDir::new().unwrap();
        let (key, schema) = ("outputs.events.table", timelake::parse_schema("v:long").unwrap());
        let rows = [RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap()];
        let options = TableOptions { dedup: Some(false), ..TableOptions::default() };
        let needs =
            Needs { key, schema, optional: vec!["v".into()], options, follows: false, dedup: "rows are missing" };
        let lake = Lake::open(&dir.path().display().to_string(), HashMap::new()).unwrap();
        let maintenance = Arc::new(Maintenance::default());
        let table = SideTable::new(lake, "a.events".parse().unwrap(), needs, maintenance.clone());
        let (one, other) = tokio::join!(table.append("1", &rows), table.append("2", &rows));
        assert!(one.unwrap() && other.unwrap());
        assert_eq!(maintenance.commits_behind(), 2);
    }
}
