//! Tables that another program partitioned in another way than their settings say, and that it wrote rows to, some of
//! them newer versions of rows that are there. Two versions of a row are then in partitions that have nothing to do with
//! each other. Every query must answer as it does for the same rows in a table that only Timelake wrote.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int32Array, RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::Schema;
use iceberg::spec::{DataFile, Literal, ManifestListWriter, ManifestWriterBuilder, Struct};
use serde_json::json;
use timelake_format::layout::{manifest_list_uri, manifest_uri};
use timelake_format::rows::{align_batch, with_ingest_time};

use crate::storage::Uploads;
use crate::testing::{
    FaultyStore, T0, answer, batch, builder_of, change_fields, change_metadata, faulty_lake, no_maintenance, opts,
    reopen, schema, write_properties,
};
use crate::write::{write_partition, writer_properties};
use crate::{Session, Table, property};

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

/// How another program partitions the table.
#[derive(Clone, Copy)]
struct By {
    what: &'static str,
    /// The source column's id, the name, and the transform of each partition field.
    fields: &'static [(i32, &'static str, &'static str)],
    /// The partition of a row with this time and device.
    partition: fn(i64, i32) -> Vec<i32>,
    /// Whether its manifests have the lowest and highest values of the columns, which are optional.
    bounds: bool,
}

/// The first is the table's own partitioning.
const PARTITIONINGS: [By; 10] = [
    By { what: "day", fields: &[(1, "time_day", "day")], partition: |time, _| vec![number(time, DAY)], bounds: true },
    BY_MONTH,
    By {
        what: "hour",
        fields: &[(1, "time_hour", "hour")],
        partition: |time, _| vec![number(time, HOUR)],
        bounds: true,
    },
    By { what: "device", fields: &[(2, "device", "identity")], partition: |_, device| vec![device], bounds: true },
    By { what: "nothing", fields: &[], partition: |_, _| vec![], bounds: true },
    By {
        what: "day and device",
        fields: &[(1, "time_day", "day"), (2, "device", "identity")],
        partition: |time, device| vec![number(time, DAY), device],
        bounds: true,
    },
    BY_DEVICE_AND_DAY,
    By {
        what: "day, without bounds",
        fields: &[(1, "time_day", "day")],
        partition: |time, _| vec![number(time, DAY)],
        bounds: false,
    },
    By { what: "month, without bounds", bounds: false, ..BY_MONTH },
    By { what: "device and day, without bounds", bounds: false, ..BY_DEVICE_AND_DAY },
];

/// All rows are of January 2026.
const BY_MONTH: By =
    By { what: "month", fields: &[(1, "time_month", "month")], partition: |_, _| vec![56 * 12], bounds: true };

const BY_DEVICE_AND_DAY: By = By {
    what: "device and day",
    fields: &[(2, "device", "identity"), (1, "time_day", "day")],
    partition: |time, device| vec![device, number(time, DAY)],
    bounds: true,
};

const fn number(time: i64, width: i64) -> i32 {
    #[expect(clippy::cast_possible_truncation, reason = "the times are of 2026")]
    let number = time.div_euclid(width) as i32;
    number
}

type Rows = Vec<(i64, i32, f64)>;

/// Three rows of each of `devices` on `day`. No two have the same time. A later version has higher values.
fn readings(day: i64, devices: &[i32], version: i32) -> Rows {
    let of = |device: i32| {
        [0, 1, 23].map(|hour| {
            let time = T0 + day * DAY + hour * HOUR + i64::from(device) * 1_000_000;
            #[expect(clippy::cast_precision_loss, reason = "small numbers")]
            let reading = (day * 100 + hour) as f64;
            (time, device, reading + f64::from(device * 10 + version * 1000))
        })
    };
    devices.iter().copied().flat_map(of).collect()
}

/// What Timelake wrote, commit by commit, and what the other program wrote after it: newer versions of rows, among them
/// the newest of device 2, versions that are newer still, and rows of another day.
fn commits() -> ([Rows; 2], [Rows; 2]) {
    let all = |day| readings(day, &[1, 2, 3], 0);
    let by_timelake = [[all(0), all(1), all(2), all(3)].concat(), readings(1, &[1, 2, 3], 1)];
    let by_another = [
        [readings(1, &[2, 3], 2), readings(3, &[2], 2), readings(4, &[3], 0)].concat(),
        [readings(1, &[2], 3), readings(3, &[1], 3)].concat(),
    ];
    (by_timelake, by_another)
}

/// Makes `by` the table's partitioning, as another program does.
async fn partition(table: &Table, by: By) {
    change_metadata(table, |metadata| {
        let fields = by.fields.iter().zip(1001..).map(|((source, name, transform), id)| {
            json!({"source-id": source, "field-id": id, "name": name, "transform": transform})
        });
        let spec = json!({"spec-id": 1, "fields": fields.collect::<Vec<_>>()});
        metadata["partition-specs"].as_array_mut().unwrap().push(spec);
        metadata["default-spec-id"] = json!(1);
        metadata["last-partition-id"] = json!(1010);
    })
    .await;
}

/// Commits `rows` as another program does: a file for each partition that they are in, listed in a manifest of the
/// table's current partitioning, and nothing of Timelake's in the snapshot. An "append", or an "overwrite" of the table.
async fn commit_by_another(store: &Arc<FaultyStore>, by: By, operation: &str, rows: &[(i64, i32, f64)]) {
    let table = reopen(store).table("iot.r").await.unwrap();
    let mut partitions: BTreeMap<_, Rows> = BTreeMap::new();
    for row in rows {
        partitions.entry((by.partition)(row.0, row.1)).or_default().push(*row);
    }
    let mut files = vec![];
    for (partition, rows) in partitions {
        files.extend(write(&table, by, partition, batch(&rows)).await);
    }
    commit(&table, operation, files).await;
}

/// Data files with `rows`, just inserted, in this `partition` of the table's current partitioning.
async fn write(table: &Table, by: By, partition: Vec<i32>, rows: RecordBatch) -> Vec<DataFile> {
    let now = chrono::Utc::now().timestamp_micros();
    let rows = with_ingest_time(&rows, table.contract().ingest_time_column.as_ref().unwrap(), now).unwrap();
    let rows = align_batch(&rows, &table.schema()).unwrap();
    let uploads = Uploads::default();
    let files = write_partition(table, None, [rows], &writer_properties(table).unwrap(), &uploads).await.unwrap();
    uploads.send().await.unwrap();
    let partition = Struct::from_iter(partition.into_iter().map(|value| Some(Literal::int(value))));
    let of_the_other = |file: &DataFile| {
        let mut entry = builder_of(file);
        if !by.bounds {
            entry.lower_bounds(HashMap::new()).upper_bounds(HashMap::new());
        }
        let spec = table.metadata().default_partition_spec_id();
        entry.partition(partition.clone()).partition_spec_id(spec).build().unwrap()
    };
    files.iter().map(of_the_other).collect()
}

async fn commit(table: &Table, operation: &str, files: Vec<DataFile>) {
    let (metadata, storage) = (table.metadata(), table.lake().storage());
    let sequence = metadata.last_sequence_number() + 1;
    let id = 1_000 + sequence;
    let output = storage.output_file(&manifest_uri(table.location(), uuid::Uuid::new_v4(), "another"));
    let spec = metadata.default_partition_spec().as_ref().clone();
    let mut manifest =
        ManifestWriterBuilder::new(output, Some(id), metadata.current_schema().clone(), spec).build_v2_data();
    for file in files {
        manifest.add_file(file, sequence).unwrap();
    }
    let mut manifests = if operation == "append" { table.manifests().await.unwrap().to_vec() } else { vec![] };
    manifests.push(manifest.write_manifest_file().await.unwrap());
    let uri = manifest_list_uri(table.location(), id, uuid::Uuid::new_v4());
    let output = storage.output_file(&uri).writer().await.unwrap();
    let mut list = ManifestListWriter::v2(output, id, metadata.current_snapshot_id(), sequence);
    list.add_manifests(manifests.into_iter()).unwrap();
    list.close().await.unwrap();
    change_metadata(table, |metadata| {
        let now = json!(chrono::Utc::now().timestamp_millis());
        let snapshot = json!({
            "snapshot-id": id, "parent-snapshot-id": metadata["current-snapshot-id"], "sequence-number": sequence,
            "timestamp-ms": now, "manifest-list": uri, "summary": {"operation": operation}, "schema-id": 0,
        });
        metadata["snapshots"].as_array_mut().unwrap().push(snapshot);
        metadata["snapshot-log"].as_array_mut().unwrap().push(json!({"snapshot-id": id, "timestamp-ms": now}));
        metadata["refs"]["main"]["snapshot-id"] = json!(id);
        metadata["current-snapshot-id"] = json!(id);
        metadata["last-sequence-number"] = json!(sequence);
        metadata["last-updated-ms"] = now;
    })
    .await;
}

const ROLLUP: &str = "SELECT time_bucket(INTERVAL '1 day', time) AS bucket, device, sum(value) AS total, count(*) AS n
                      FROM iot.r GROUP BY 1, device";

/// Table `iot.r` as Timelake wrote it, with a rollup of its days.
async fn table() -> Arc<FaultyStore> {
    let (lake, store) = faulty_lake();
    let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    for rows in commits().0 {
        table = table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
    }
    let session = Session::new(lake);
    answer(&session, &format!("CREATE MATERIALIZED ROLLUP iot.before AS {ROLLUP}")).await.unwrap();
    crate::flush().await;
    store
}

/// The table after the other program wrote to it, partitioned `by` something else.
async fn repartitioned(by: By) -> Arc<FaultyStore> {
    let store = table().await;
    partition(&reopen(&store).table("iot.r").await.unwrap(), by).await;
    for rows in commits().1 {
        commit_by_another(&store, by, "append", &rows).await;
    }
    store
}

/// The same rows in a table that only Timelake wrote.
async fn reference() -> Arc<FaultyStore> {
    let store = table().await;
    let mut table = reopen(&store).table("iot.r").await.unwrap();
    for rows in commits().1 {
        table = table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
    }
    crate::flush().await;
    store
}

/// Queries of every kind that is planned in a way of its own.
fn queries() -> Vec<String> {
    let mut queries: Vec<String> = [
        "SELECT time, device, value FROM iot.r ORDER BY device, time",
        "SELECT count(*), sum(value), min(value), max(value), min(time), max(time) FROM iot.r",
        "SELECT time, value FROM iot.r WHERE device = 2 ORDER BY time",
        "SELECT value FROM iot.r WHERE device IN (1, 3) ORDER BY value",
        // Older versions have lower values.
        "SELECT time, device, value FROM iot.r WHERE value < 1000 ORDER BY device, time",
        "SELECT count(*) FROM iot.r WHERE value BETWEEN 1000 AND 2999",
        "SELECT time_bucket(INTERVAL '1 day', time) AS day, sum(value) FROM iot.r GROUP BY 1 ORDER BY 1",
        "SELECT device, last_value(value ORDER BY time), max(time) FROM iot.r GROUP BY device ORDER BY device",
        "SELECT DISTINCT device FROM iot.r ORDER BY device",
        "SELECT DISTINCT ON (device) device, time, value FROM iot.r ORDER BY device, time DESC",
        "SELECT device, integral(time, value), counter_diff(time, value) FROM iot.r GROUP BY device ORDER BY device",
        "SELECT device, time, lead(value) OVER (PARTITION BY device ORDER BY time) FROM iot.r ORDER BY device, time",
        "SELECT a.time, a.value, b.value FROM iot.r a ASOF JOIN iot.r b MATCH_CONDITION (a.time >= b.time)
         ON a.device = b.device ORDER BY a.device, a.time",
    ]
    .map(str::to_string)
    .into();
    for filter in ["", "WHERE device = 2", "WHERE value < 1000", "WHERE time < '2026-01-04T12:00:00Z'"] {
        for (order, limit) in [("DESC", 1), ("DESC", 4), ("DESC", 20), ("ASC", 5)] {
            queries.push(format!("SELECT time, device, value FROM iot.r {filter} ORDER BY time {order} LIMIT {limit}"));
        }
    }
    queries.push(format!("SELECT * FROM ({ROLLUP}) ORDER BY bucket, device"));
    queries
}

/// The answers to all queries, and `latest`, with each way to remove older versions.
async fn answers(store: &Arc<FaultyStore>) -> Vec<(String, String)> {
    let mut answers = vec![];
    for (strategy, partitions) in [("merge", 1), ("merge", 4), ("keys-first", 4)] {
        let session = Session::new(reopen(store));
        for setting in [
            format!("timelake.read_dedup_strategy = '{strategy}'"),
            format!("datafusion.execution.target_partitions = {partitions}"),
        ] {
            answer(&session, &format!("SET {setting}")).await.unwrap();
        }
        for query in queries() {
            answers.push((format!("{strategy}, {partitions}: {query}"), answer(&session, &query).await.unwrap()));
        }
        let latest = session.latest("iot.r").await.unwrap().select_columns(&["device", "time", "value"]).unwrap();
        let latest = latest.sort_by(vec![datafusion::prelude::col("device")]).unwrap().to_string().await.unwrap();
        answers.push((format!("{strategy}, {partitions}: latest"), latest));
    }
    answers
}

/// The answers, what the rollups have, and the answers once these are up to date and may give them.
async fn all_answers(store: &Arc<FaultyStore>) -> Vec<(String, String)> {
    let mut all = answers(store).await;
    all.extend(rollups(store).await);
    all.extend(answers(store).await.into_iter().map(|(query, answer)| (format!("refreshed, {query}"), answer)));
    all
}

/// What the rollup has once it is refreshed, and one that is created now.
async fn rollups(store: &Arc<FaultyStore>) -> Vec<(String, String)> {
    let session = Session::new(reopen(store));
    answer(&session, "REFRESH MATERIALIZED ROLLUP iot.before").await.unwrap();
    answer(&session, &format!("CREATE MATERIALIZED ROLLUP iot.after AS {ROLLUP}")).await.unwrap();
    crate::flush().await;
    let mut all = vec![];
    for name in ["before", "after"] {
        let sql = format!("SELECT bucket, device, total, n FROM iot.{name} ORDER BY 1, 2");
        all.push((format!("rollup {name}"), answer(&Session::new(reopen(store)), &sql).await.unwrap()));
    }
    all
}

fn assert_same(answers: &[(String, String)], expected: &[(String, String)], what: &str) {
    assert_eq!(answers.len(), expected.len());
    let wrong = answers.iter().zip(expected).filter(|(answer, expected)| answer != expected);
    let wrong: Vec<_> = wrong.map(|((query, answer), (_, right))| format!("{query}\n{answer}\nnot\n{right}")).collect();
    assert!(wrong.is_empty(), "by {what}, {} of {} are wrong:\n{}", wrong.len(), answers.len(), wrong.join("\n\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn newer_versions_of_rows_count_in_any_partitioning() {
    let expected = tokio::spawn(async { all_answers(&reference().await).await });
    let answers = PARTITIONINGS.map(|by| tokio::spawn(async move { all_answers(&repartitioned(by).await).await }));
    let expected = expected.await.unwrap();
    for (by, answers) in PARTITIONINGS.iter().zip(answers) {
        assert_same(&answers.await.unwrap(), &expected, by.what);
    }
}

/// Timelake 0.7.0 kept no record of what retention dropped. So a refresh looks for that: a time that the rollup has and
/// that no file is in the partition of. Another program that wrote the table anew, in partitions of its own, dropped
/// nothing, and rows that it writes later count.
#[tokio::test]
async fn a_table_written_anew_in_any_partitioning_has_dropped_nothing() {
    for by in PARTITIONINGS {
        let store = table().await;
        let load = async || reopen(&store).table("iot.r").await.unwrap();
        partition(&load().await, by).await;
        let rows = [0, 1, 2, 3].map(|day| readings(day, &[1, 2, 3], 1)).concat();
        commit_by_another(&store, by, "overwrite", &rows).await;
        let refresh = "REFRESH MATERIALIZED ROLLUP iot.before";
        answer(&Session::new(reopen(&store)), refresh).await.unwrap();
        let retention = [(property::RETENTION.into(), "30d".into())];
        write_properties(&load().await, &retention, &[property::DROPPED_BEFORE.into()]).await.unwrap();
        commit_by_another(&store, by, "append", &readings(1, &[2], 2)).await;
        let rollups = rollups(&store).await;
        assert_eq!(rollups[0].1, rollups[1].1, "by {}", by.what);
        assert_eq!(rollups[0].1.matches(" | 3 |").count(), 12, "by {}:\n{}", by.what, rollups[0].1);
    }
}

/// `timelake info` lists files of the table's own partitions under these, and the others under none.
#[tokio::test]
async fn info_lists_files_by_the_partitions_of_the_table() {
    for (by, days, others) in [("day", 5, 0), ("month", 4, 2), ("device", 4, 4), ("day and device", 5, 0)] {
        let by = *PARTITIONINGS.iter().find(|p| p.what == by).unwrap();
        let info = reopen(&repartitioned(by).await).table("iot.r").await.unwrap().info().await.unwrap();
        let (none, own): (Vec<_>, Vec<_>) = info.partitions.iter().partition(|p| p.label == "-");
        assert_eq!((own.len(), none.iter().map(|p| p.files).sum::<usize>()), (days, others), "{}", by.what);
        assert_eq!(info.partitions.iter().map(|p| p.rows).sum::<u64>(), 63, "{}", by.what);
    }
}

/// A time range leaves out files by their bounds, whatever partition they are in. A file without bounds is always read.
#[tokio::test]
async fn a_time_range_opens_the_files_that_may_have_it() {
    let opened = [("day", 1), ("month", 3), ("hour", 1), ("device", 3), ("day, without bounds", 6)];
    for (by, files) in opened {
        let by = *PARTITIONINGS.iter().find(|p| p.what == by).unwrap();
        let sql = "SELECT count(*) FROM iot.r WHERE time >= '2026-01-03T00:00:00Z' AND time < '2026-01-04T00:00:00Z'";
        let result = Session::new(reopen(&repartitioned(by).await)).sql_with_stats(sql).await.unwrap();
        assert_eq!(result.stats.scan.files_opened, files, "by {}", by.what);
    }
}

/// A row without a time can be in any file of a table without partitions, and the bounds of the file don't tell.
#[tokio::test]
async fn older_versions_without_a_time_go() {
    let (lake, store) = faulty_lake();
    let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
    table.append(&[batch(&[(T0, 1, 0.0)])], no_maintenance()).await.unwrap();
    crate::flush().await;
    let load = async || reopen(&store).table("iot.r").await.unwrap();
    change_fields(&load().await, |fields| fields[0]["required"] = json!(false)).await;
    let by = *PARTITIONINGS.iter().find(|p| p.what == "nothing").unwrap();
    partition(&load().await, by).await;
    for (day, value) in [(1, 1.0), (3, 2.0)] {
        let table = load().await;
        let fields = schema().fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect::<Vec<_>>();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(vec![None, Some(T0 + day * DAY + 1)]).with_timezone("UTC")),
            Arc::new(Int32Array::from(vec![1; 2])),
            Arc::new(Float64Array::from(vec![value; 2])),
        ];
        let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        commit(&table, "append", write(&table, by, vec![], rows).await).await;
    }
    for strategy in ["merge", "keys-first"] {
        let session = Session::new(reopen(&store));
        answer(&session, &format!("SET timelake.read_dedup_strategy = '{strategy}'")).await.unwrap();
        for query in [
            "SELECT count(*) AS n, sum(value) AS total FROM iot.r WHERE time IS NULL",
            // The newest rows first, and these are the first of them.
            "SELECT count(*) AS n, sum(value) AS total FROM (SELECT * FROM iot.r ORDER BY time DESC LIMIT 2) WHERE time IS NULL",
        ] {
            let found = answer(&session, query).await.unwrap();
            assert!(found.contains("| 1 | 2.0   |"), "{strategy}, {query}:\n{found}");
        }
    }
}
