//! A wider type for a column. The rest of schema evolution isn't here yet.

use arrow::datatypes::DataType;
use iceberg::arrow::arrow_type_to_type;
use iceberg::spec::{NestedField, Schema};

use crate::commit::{Next, publish_retrying};
use crate::error::{Error, Result};
use crate::table::Table;

/// Whether a column of the type `from` can get the type `to` while its files stay as they are: the changes that Iceberg
/// allows, except for those that need format version 3.
#[doc(hidden)]
pub fn widens(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Int32, DataType::Int64) | (DataType::Float32, DataType::Float64) => true,
        (DataType::Decimal128(digits, scale), DataType::Decimal128(more, same)) => more > digits && same == scale,
        _ => false,
    }
}

impl Table {
    /// Gives columns a wider type, in one commit of new metadata: `int` becomes `long`, `float` becomes `double`, and a
    /// decimal gets more digits. Any other change is an error, and so is a column that isn't there. One that has the
    /// type already stays as it is.
    ///
    /// Hidden: `timelake-ingest` needs it for its events table, whose columns follow those of another table. For
    /// everybody else it comes with the rest of schema evolution, which can change how it looks.
    #[doc(hidden)]
    pub async fn widen_columns(&self, columns: &[(&str, DataType)]) -> Result<Table> {
        let published = publish_retrying(self, |base| {
            let next = widened(base, columns);
            Box::pin(async move { next })
        });
        Ok(published.await?.0)
    }
}

/// The next version of `table` with these types, or `None` if it has them.
fn widened(table: &Table, columns: &[(&str, DataType)]) -> Result<Option<Next<()>>> {
    let (now, schema) = (table.schema(), table.metadata().current_schema());
    let mut fields = schema.as_struct().fields().to_vec();
    let mut any = false;
    for (name, wider) in columns {
        let refuse = |why: String| Error::invalid(format!("{}: column {name:?} {why}", table.name()));
        let Some((field, now)) = fields.iter_mut().find(|f| f.name == *name).zip(now.field_with_name(name).ok()) else {
            return Err(refuse("isn't there".into()));
        };
        if now.data_type() == wider {
            continue;
        }
        if !widens(now.data_type(), wider) {
            return Err(refuse(format!("has the type {}, which can't become {wider}", now.data_type())));
        }
        if field.initial_default.is_some() || field.write_default.is_some() {
            return Err(refuse("has a default value, which would need the wider type as well".into()));
        }
        let field_type = Box::new(arrow_type_to_type(wider)?);
        *field = NestedField { field_type, ..NestedField::clone(field) }.into();
        any = true;
    }
    if !any {
        return Ok(None);
    }
    let schema = Schema::builder().with_fields(fields).with_identifier_field_ids(schema.identifier_field_ids());
    let next = table.next_metadata().add_current_schema(schema.build()?)?.build()?;
    Ok(Some((next.metadata, table.known_files().cloned(), ())))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
    use timelake_format::layout::metadata_uri;

    use super::*;
    use crate::testing::{FaultyStore, Op, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen};
    use crate::{Lake, MaintainOptions, Session, TableOptions, parse_schema};

    const HOUR: i64 = 3_600_000_000;
    /// Whether a filter keeps the rows of a device.
    type Keeps = fn(i64) -> bool;

    /// A device that the narrower type has no number for.
    const LARGE: i64 = 3_000_000_000;

    fn compact_only() -> MaintainOptions {
        MaintainOptions { expire: false, retention: false, ..MaintainOptions::default() }
    }

    /// [`batch`] with the wider type for the device.
    fn wide(rows: &[(i64, i64, f64)]) -> RecordBatch {
        let narrow = batch(&rows.iter().map(|(time, _, value)| (*time, 0, *value)).collect::<Vec<_>>());
        let devices: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|(_, device, _)| *device)));
        let columns = [("time", narrow.column(0).clone()), ("device", devices), ("value", narrow.column(2).clone())];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    async fn widen(store: &Arc<FaultyStore>) -> Table {
        // Another process, as far as those that are under way can tell.
        let table = reopen(store).table("iot.r").await.unwrap();
        table.widen_columns(&[("device", DataType::Int64)]).await.unwrap()
    }

    /// The cells of an answer, line by line.
    async fn cells(lake: &Lake, sql: &str) -> Vec<String> {
        let text = answer(&Session::new(lake.clone()), sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let cells = |line: &str| line.split('|').map(str::trim).collect::<Vec<_>>().join(" ").trim().to_string();
        text.lines().filter(|line| line.starts_with('|')).skip(1).map(cells).collect()
    }

    /// Checks everything that reads `iot.r`, for a process that had it open before and for a new one, against its rows,
    /// ordered by device and hour.
    async fn assert_has(lake: &Lake, store: &Arc<FaultyStore>, rows: &[(i64, i64, f64)], what: &str) {
        let line = |(hour, device, value): &(i64, i64, f64)| format!("{device} {hour} {value:?}");
        let new = reopen(store);
        for lake in [lake, &new] {
            let table = lake.table("iot.r").await.unwrap();
            assert_eq!(table.schema().field(1).data_type(), &DataType::Int64, "{what}");
            let select = "SELECT device, CAST(date_part('hour', time) AS int) AS hour, value FROM iot.r";
            let filters: [(&str, Keeps); 5] = [
                ("device IS NOT NULL", |_| true),
                ("device = 1", |device| device == 1),
                ("device > 1", |device| device > 1),
                ("device IN (2, 3000000000)", |device| device == 2 || device == LARGE),
                ("device < 3", |device| device < 3),
            ];
            for (filter, keeps) in filters {
                let expected: Vec<_> = rows.iter().filter(|(_, device, _)| keeps(*device)).map(line).collect();
                let sql = format!("{select} WHERE {filter} ORDER BY device, hour");
                assert_eq!(cells(lake, &sql).await, expected, "{what}: {filter}");
            }
            let latest = Session::new(lake.clone()).latest("iot.r").await.unwrap().collect().await.unwrap();
            let mut found = vec![];
            for rows in &latest {
                let devices = rows["device"].as_primitive::<arrow::datatypes::Int64Type>();
                let values = rows["value"].as_primitive::<arrow::datatypes::Float64Type>();
                found.extend(devices.values().iter().copied().zip(values.values().iter().map(|value| value.to_bits())));
            }
            found.sort_unstable();
            let mut newest = std::collections::BTreeMap::new();
            newest.extend(rows.iter().map(|(_, device, value)| (*device, value.to_bits())));
            assert_eq!(found, newest.into_iter().collect::<Vec<_>>(), "{what}: the latest rows");
        }
    }

    /// Adds a row that only the wider type has, merges everything, and checks the table after each.
    async fn assert_goes_on(lake: &Lake, store: &Arc<FaultyStore>, mut rows: Vec<(i64, i64, f64)>, what: &str) {
        crate::flush().await;
        assert_has(lake, store, &rows, what).await;
        let table = reopen(store).table("iot.r").await.unwrap();
        let more = wide(&[(T0 + 9 * HOUR, 1, 90.0), (T0 + 9 * HOUR, LARGE, 91.0)]);
        let table = table.append(&[more], no_maintenance()).await.unwrap().0;
        let after = rows.iter().rposition(|(_, device, _)| *device == 1).map_or(0, |last| last + 1);
        rows.insert(after, (9, 1, 90.0));
        rows.push((9, LARGE, 91.0));
        crate::flush().await;
        assert_has(lake, store, &rows, &format!("{what}, and an append")).await;
        table.maintain(compact_only()).await.unwrap();
        crate::flush().await;
        assert_has(lake, store, &rows, &format!("{what}, and a compaction")).await;
    }

    /// An append is under way with the narrower type: its files are being written, or its version is.
    #[tokio::test]
    async fn an_append_that_began_before_counts() {
        for version in [false, true] {
            let (lake, store) = faulty_lake();
            let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
            let t = t.append(&[batch(&[(T0, 1, 1.0), (T0, 2, 2.0)])], no_maintenance()).await.unwrap().0;
            let next = if version { metadata_uri("", t.version() + 1) } else { "/data/".into() };
            let mut held = store.hold(Op::Put, &next);
            let rows = [batch(&[(T0 + HOUR, 1, 3.0), (T0 + HOUR, 3, 4.0)])];
            let append = tokio::spawn(async move { t.append(&rows, no_maintenance()).await });
            held.arrived().await;
            widen(&store).await;
            held.release();
            append.await.unwrap().unwrap();
            let rows = vec![(0, 1, 1.0), (1, 1, 3.0), (0, 2, 2.0), (1, 3, 4.0)];
            assert_goes_on(&lake, &store, rows, &format!("held at its version: {version}")).await;
        }
    }

    /// The same for a compaction. The files it replaces are still there, so it doesn't have to begin anew.
    #[tokio::test]
    async fn a_compaction_that_began_before_counts() {
        for version in [false, true] {
            let (lake, store) = faulty_lake();
            let mut t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
            for hour in 0..3 {
                let device = i32::try_from(hour).unwrap() + 1;
                let rows = [batch(&[(T0 + hour * HOUR, device, 1.0)])];
                t = t.append(&rows, no_maintenance()).await.unwrap().0;
            }
            let next = if version { metadata_uri("", t.version() + 1) } else { "/data/".into() };
            let mut held = store.hold(Op::Put, &next);
            let run = tokio::spawn(async move { t.maintain(compact_only()).await });
            held.arrived().await;
            widen(&store).await;
            held.release();
            assert_eq!(run.await.unwrap().unwrap().1.files_rewritten, 3);
            let rows = vec![(0, 1, 1.0), (1, 2, 1.0), (2, 3, 1.0)];
            assert_goes_on(&lake, &store, rows, &format!("held at its version: {version}")).await;
        }
    }

    /// The other way round: rows and a compaction come in while the wider type is on its way.
    #[tokio::test]
    async fn a_wider_type_goes_on_what_came_first() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
        let t = t.append(&[batch(&[(T0, 1, 1.0)])], no_maintenance()).await.unwrap().0;
        let mut held = store.hold(Op::Put, &metadata_uri("", t.version() + 1));
        let widening = tokio::spawn({
            let store = store.clone();
            async move { widen(&store).await }
        });
        held.arrived().await;
        let t = t.append(&[batch(&[(T0 + HOUR, 2, 2.0)])], no_maintenance()).await.unwrap().0;
        let t = t.maintain(compact_only()).await.unwrap().0;
        held.release();
        assert_eq!(widening.await.unwrap().version(), t.version() + 1);
        assert_goes_on(&lake, &store, vec![(0, 1, 1.0), (1, 2, 2.0)], "after an append and a compaction").await;
    }

    /// The column is one of a rollup's groups, which gets the wider type with the next refresh.
    #[tokio::test]
    async fn a_rollup_reads_right_afterwards() {
        let (lake, store) = faulty_lake();
        let t = lake.create_table("iot.r", &crate::testing::schema(), opts()).await.unwrap();
        let session = Session::new(lake.clone());
        let create = "CREATE MATERIALIZED ROLLUP iot.r_hour AS SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, \
                      device, sum(value) AS total, count(*) AS n FROM iot.r GROUP BY 1, device";
        answer(&session, create).await.unwrap();
        let t = t.append(&[batch(&[(T0, 1, 1.0), (T0 + 1, 1, 2.0), (T0, 2, 4.0)])], no_maintenance()).await.unwrap().0;
        answer(&session, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
        drop(t);
        let t = widen(&store).await;
        crate::flush().await;
        let read = "SELECT device, total, n FROM iot.r_hour ORDER BY device";
        let grouped = "SELECT device, sum(value) AS total, count(*) AS n FROM iot.r \
                       GROUP BY time_bucket(INTERVAL '1 hour', time), device ORDER BY device";
        for lake in [&lake, &reopen(&store)] {
            for sql in [read, grouped] {
                assert_eq!(cells(lake, sql).await, ["1 3.0 2", "2 4.0 1"], "{sql}");
            }
        }
        t.append(&[wide(&[(T0 + 2, 1, 8.0), (T0, LARGE, 16.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        for lake in [&lake, &reopen(&store)] {
            answer(&Session::new(lake.clone()), "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
            for sql in [read, grouped] {
                assert_eq!(cells(lake, sql).await, ["1 11.0 3", "2 4.0 1", "3000000000 16.0 1"], "{sql}");
            }
        }
    }

    /// A rollup's maximum is stored with the column's type, and 0.7 is another number as a float.
    #[tokio::test]
    async fn a_rollup_stores_values_of_the_wider_type() {
        let (lake, store) = faulty_lake();
        let schema = parse_schema("time:timestamptz, device:int, ratio:float").unwrap();
        let t = lake.create_table("iot.r", &schema, opts()).await.unwrap();
        let session = Session::new(lake.clone());
        let select = "SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, device, max(ratio) AS highest FROM iot.r \
                      GROUP BY 1, device";
        answer(&session, &format!("CREATE MATERIALIZED ROLLUP iot.r_hour AS {select}")).await.unwrap();
        let row = |ratio: f64| {
            let rows = batch(&[(T0, 1, ratio)]);
            let columns = [("time", 0), ("device", 1), ("ratio", 2)];
            RecordBatch::try_from_iter(columns.map(|(name, i)| (name, rows.column(i).clone()))).unwrap()
        };
        let t = t.append(&[row(0.5)], no_maintenance()).await.unwrap().0;
        answer(&session, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
        let t = t.widen_columns(&[("ratio", DataType::Float64)]).await.unwrap();
        let grouped = format!("SELECT device, highest FROM ({select})");
        for (append, highest) in [(None, "1 0.5"), (Some(0.7), "1 0.7")] {
            if let Some(ratio) = append {
                t.append(&[row(ratio)], no_maintenance()).await.unwrap();
                answer(&session, "REFRESH MATERIALIZED ROLLUP iot.r_hour").await.unwrap();
            }
            crate::flush().await;
            for lake in [&lake, &reopen(&store)] {
                assert_eq!(cells(lake, "SELECT device, highest FROM iot.r_hour").await, [highest]);
                assert_eq!(cells(lake, &grouped).await, [highest]);
            }
        }
    }

    /// Files keep the bounds of the narrower type: 4 bytes where the column has 8 by then, and other lengths for
    /// decimals. Filters go by them, before and after a compaction that takes some of the files over as they are.
    #[tokio::test]
    async fn older_files_are_skipped_by_their_narrower_bounds() {
        let (lake, store) = faulty_lake();
        let columns = "time:timestamptz, device:int, unit:int, ratio:float, price:decimal(4,1)";
        let schema = parse_schema(columns).unwrap();
        let mut t = lake.create_table("iot.r", &schema, opts()).await.unwrap();
        // One file for each day and value. The last ones have no number in the narrower type.
        let values = [-300.5, -2.5, 0.5, 200.5, 12_345_678_901.5];
        let row = |day: usize, value: f64| {
            let time =
                arrow::array::TimestampMicrosecondArray::from(vec![T0 + i64::try_from(day).unwrap() * 24 * HOUR]);
            let number = |to: DataType| {
                let value: ArrayRef = Arc::new(arrow::array::Float64Array::from(vec![value]));
                arrow::compute::cast(&value, &to).unwrap()
            };
            let columns: [(&str, ArrayRef); 5] = [
                ("time", Arc::new(time.with_timezone("UTC"))),
                ("device", Arc::new(Int64Array::from(vec![1]))),
                ("unit", number(DataType::Int64)),
                ("ratio", number(DataType::Float64)),
                ("price", number(DataType::Decimal128(20, 1))),
            ];
            RecordBatch::try_from_iter(columns).unwrap()
        };
        for (day, value) in values[..4].iter().enumerate() {
            t = t.append(&[row(day, *value)], no_maintenance()).await.unwrap().0;
        }
        let wider = [("unit", DataType::Int64), ("ratio", DataType::Float64), ("price", DataType::Decimal128(20, 1))];
        t = t.widen_columns(&wider).await.unwrap();
        t = t.append(&[row(4, values[4])], no_maintenance()).await.unwrap().0;
        // A second file for the first day, so that only this one is compacted.
        t = t.append(&[row(0, values[0])], no_maintenance()).await.unwrap().0;
        for compacted in [false, true] {
            if compacted {
                let (compacted, report) = t.maintain(compact_only()).await.unwrap();
                assert_eq!(report.files_rewritten, 2);
                t = compacted;
            }
            crate::flush().await;
            for (lake, column) in
                [&lake, &reopen(&store)].into_iter().flat_map(|l| ["unit", "ratio", "price"].map(|c| (l, c)))
            {
                for limit in values {
                    for (operator, keeps) in
                        [("=", f64::eq as fn(&f64, &f64) -> bool), ("<", f64::lt), (">=", f64::ge), (">", f64::gt)]
                    {
                        let of = |value: f64| if column == "unit" { value.trunc() } else { value };
                        let expected = values.iter().filter(|value| keeps(&of(**value), &of(limit))).count();
                        // A bare number is a double, which has no exact value for most decimals.
                        let limit = match column {
                            "price" => format!("CAST('{limit}' AS decimal(20, 1))"),
                            _ => of(limit).to_string(),
                        };
                        let sql = format!("SELECT count(*) FROM iot.r WHERE {column} {operator} {limit}");
                        assert_eq!(cells(lake, &sql).await, [expected.to_string()], "{sql}, compacted: {compacted}");
                    }
                }
                let sql = format!("SELECT CAST(min({column}) AS double), CAST(max({column}) AS double) FROM iot.r");
                let ends = if column == "unit" { "-300.0 12345678901.0" } else { "-300.5 12345678901.5" };
                assert_eq!(cells(lake, &sql).await, [ends], "{sql}, compacted: {compacted}");
            }
        }
    }

    #[tokio::test]
    async fn only_wider_types_are_taken() {
        let (lake, _store) = faulty_lake();
        let schema = parse_schema("time:timestamptz, unit:int, ratio:float, price:decimal(4,1), note:string").unwrap();
        let options = TableOptions { series_key: vec!["unit".into()], ..opts() };
        let t = lake.create_table("iot.r", &schema, options).await.unwrap();
        for (column, to, why) in [
            ("unit", DataType::Utf8, "has the type Int32, which can't become Utf8"),
            ("unit", DataType::Float64, "can't become Float64"),
            ("unit", DataType::Int16, "can't become Int16"),
            ("ratio", DataType::Int64, "can't become Int64"),
            ("price", DataType::Decimal128(20, 2), "can't become"),
            ("price", DataType::Decimal128(3, 1), "can't become"),
            ("time", DataType::Int64, "can't become Int64"),
            ("other", DataType::Int64, "column \"other\" isn't there"),
        ] {
            // None of the changes is made if one can't be.
            let changes = [("ratio", DataType::Float64), (column, to)];
            let error = t.widen_columns(&changes).await.unwrap_err();
            assert!(matches!(&error, Error::Invalid(m) if m.contains(why)), "{column}: {error}");
        }
        assert_eq!(lake.table("iot.r").await.unwrap().version(), t.version());
        assert_eq!(t.earlier_schemas().unwrap(), []);

        let changes = [("unit", DataType::Int64), ("ratio", DataType::Float64), ("price", DataType::Decimal128(20, 1))];
        let wide = t.widen_columns(&changes).await.unwrap();
        assert_eq!(wide.version(), t.version() + 1);
        let types: Vec<_> = wide.schema().fields().iter().map(|f| f.data_type().clone()).collect();
        assert_eq!(types[1..4], changes.clone().map(|(_, to)| to));
        assert_eq!(wide.earlier_schemas().unwrap(), [t.schema()]);
        // Again, also by a process that knows the version before.
        for table in [&wide, &t] {
            assert_eq!(table.widen_columns(&changes).await.unwrap().version(), wide.version());
        }
        assert!(wide.widen_columns(&[("unit", DataType::Int32)]).await.is_err());
    }
}
