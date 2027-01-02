//! `CREATE EXTERNAL TABLE … STORED AS PARQUET`: files of any writer, which are no table of the lake.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider, TableProviderFactory};
use datafusion::datasource::listing_table_factory::ListingTableFactory;
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::CreateExternalTable;

/// DataFusion's table of Parquet files, without what the files say about their order.
///
/// DataFusion believes a footer that names sorting columns, and leaves out a sort. If a writer names them for rows that
/// aren't sorted so, the query has wrong rows and no error. An order only counts if the statement has it (`WITH ORDER`).
#[derive(Debug)]
pub(super) struct ParquetFiles;

#[async_trait]
impl TableProviderFactory for ParquetFiles {
    async fn create(&self, state: &dyn Session, statement: &CreateExternalTable) -> DfResult<Arc<dyn TableProvider>> {
        let mut statement = statement.clone();
        if statement.order_exprs.is_empty() {
            // One order with no columns: DataFusion looks for one in the files only if there is none.
            statement.order_exprs.push(vec![]);
        }
        ListingTableFactory::new().create(state, &statement).await
    }
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::sync::Arc;

    use arrow::array::{Int64Array, RecordBatch};
    use arrow::util::display::array_value_to_string;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::SortingColumn;
    use parquet::file::properties::WriterProperties;

    use crate::Session;
    use crate::testing::faulty_lake;

    /// Another writer names a column that its rows aren't sorted by.
    #[tokio::test]
    async fn a_false_order_in_a_footer_changes_no_rows() {
        let folder = tempfile::tempdir().unwrap();
        for (name, pumps) in [("a", vec![3, 1, 2, 3, 1]), ("b", vec![2, 3, 1, 1, 2])] {
            let rows = RecordBatch::try_from_iter([("pump", Arc::new(Int64Array::from(pumps)) as _)]).unwrap();
            let sorted = SortingColumn { column_idx: 0, descending: false, nulls_first: false };
            let properties = WriterProperties::builder().set_sorting_columns(Some(vec![sorted])).build();
            let file = File::create(folder.path().join(format!("{name}.parquet"))).unwrap();
            let mut writer = ArrowWriter::try_new(file, rows.schema(), Some(properties)).unwrap();
            writer.write(&rows).unwrap();
            writer.close().unwrap();
        }
        let create = format!(
            "CREATE EXTERNAL TABLE files.of.readings STORED AS PARQUET LOCATION '{}/'",
            folder.path().display()
        );
        for partitions in [1, 4] {
            let session = Session::new(faulty_lake().0);
            session.sql(&format!("SET datafusion.execution.target_partitions = {partitions}")).await.unwrap();
            for statement in ["CREATE DATABASE files", "CREATE SCHEMA files.of", &create] {
                session.sql(statement).await.unwrap().collect().await.unwrap();
            }
            for (sql, right) in [
                ("SELECT pump FROM files.of.readings ORDER BY pump NULLS LAST", "1 1 1 1 2 2 2 3 3 3"),
                ("SELECT count(*) AS n FROM files.of.readings GROUP BY pump ORDER BY pump NULLS LAST", "4 3 3"),
                ("SELECT pump FROM files.of.readings ORDER BY pump NULLS LAST LIMIT 4", "1 1 1 1"),
                (
                    "SELECT row_number() OVER (PARTITION BY pump) AS n FROM files.of.readings ORDER BY n DESC LIMIT 1",
                    "4",
                ),
            ] {
                let rows = session.sql(sql).await.unwrap().collect().await.unwrap();
                let found: Vec<String> = rows
                    .iter()
                    .flat_map(|rows| (0..rows.num_rows()).map(|i| array_value_to_string(rows.column(0), i).unwrap()))
                    .collect();
                assert_eq!(found.join(" "), right, "{partitions} partitions: {sql}");
            }
        }
    }
}
