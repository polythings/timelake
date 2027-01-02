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
    use crate::testing::{T0, answer, append_by_sort_order, batch, faulty_lake, no_maintenance, opts, schema};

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

    /// The same in a table of the lake, whose manifest says so, too: only what Timelake wrote counts as sorted.
    #[tokio::test]
    async fn a_false_order_in_a_table_changes_no_rows() {
        // Every 7th of 1,000 readings of 5 machines in turns, over and over.
        let rows = (0..1000).map(|i| i * 7 % 1000).map(|i| (T0 + i64::from(i) * 60_000_000, i % 5, f64::from(i % 13)));
        let rows = batch(&rows.collect::<Vec<_>>());
        let day = i32::try_from(T0 / 86_400_000_000).unwrap();
        let [by_us, by_another] = [(); 2].map(|()| faulty_lake().0);
        for (lake, ours) in [(&by_us, true), (&by_another, false)] {
            let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            for half in [rows.slice(0, 480), rows.slice(480, 520)] {
                let table = lake.table(&table.name().to_string()).await.unwrap();
                if ours {
                    table.append(&[half], no_maintenance()).await.unwrap();
                } else {
                    append_by_sort_order(&table, Some(day), half).await;
                }
            }
        }
        for partitions in [1, 4] {
            for dedup in [true, false] {
                let sessions = [&by_us, &by_another].map(|lake| Session::new(lake.clone()));
                for session in &sessions {
                    session.sql(&format!("SET datafusion.execution.target_partitions = {partitions}")).await.unwrap();
                    session.sql(&format!("SET timelake.read_dedup = {dedup}")).await.unwrap();
                }
                for sql in [
                    "SELECT device, time, value FROM iot.r ORDER BY device, time",
                    "SELECT device, time, value FROM iot.r ORDER BY time DESC LIMIT 20",
                    "SELECT device, count(*), sum(value) FROM iot.r GROUP BY device ORDER BY device",
                    "SELECT device, time_bucket(INTERVAL '1 hour', time) AS hour, count(*), max(value) FROM iot.r
                     GROUP BY 1, 2 ORDER BY 1, 2",
                    "SELECT count(*) FROM (SELECT DISTINCT device, value FROM iot.r)",
                    "SELECT count(*) FROM (SELECT device, time FROM iot.r GROUP BY device, time)",
                    "SELECT time, lag(value) OVER (PARTITION BY device ORDER BY time) AS v FROM iot.r ORDER BY time",
                    "SELECT count(*), sum(a.value) FROM iot.r a JOIN iot.r b ON a.device = b.device AND a.time = b.time",
                ] {
                    let right = answer(&sessions[0], sql).await.unwrap();
                    let found = answer(&sessions[1], sql).await.unwrap();
                    assert_eq!(found, right, "{partitions} partitions, dedup {dedup}: {sql}");
                }
            }
        }
    }
}
