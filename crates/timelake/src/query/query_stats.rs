//! What a query read, and what it could skip (spec 21).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::{MetricValue, MetricsSet};
use serde::Serialize;

use super::scan_files::FILES_OPENED;
use crate::cache::MetadataCacheStats;
use crate::lake::Lake;
use crate::storage::{CacheStats, RequestStats};

/// A query's result with what it took to get it (see [`Session::execute_with_stats`](super::Session::execute_with_stats)).
#[derive(Clone, Debug)]
pub struct QueryResult {
    /// The result's schema.
    pub schema: SchemaRef,
    /// The result's rows.
    pub batches: Vec<RecordBatch>,
    /// What the query read.
    pub stats: QueryStats,
}

/// What a query read, and what it could skip.
///
/// `scan` is the query's own. The caches and the store are shared by everything that uses the lake, so the other
/// counts are what they did while the query ran: with queries running at the same time, each includes the others'.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct QueryStats {
    /// Data files, row groups, and bytes of them.
    pub scan: ScanStats,
    /// Lookups of table metadata in the process's caches.
    pub metadata_cache: MetadataCacheStats,
    /// Blocks and bytes of the block cache; `None` with the cache off.
    pub block_cache: Option<CacheStats>,
    /// Requests sent to the object store.
    pub requests: RequestStats,
}

/// The data files a query considered and what it read of them. A query that scans a table twice counts it twice. The
/// `keys-first` strategy of `read-dedup-strategy` reads the files that may share keys in two passes, so it counts
/// their row groups and bytes twice, and the files once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct ScanStats {
    /// Live data files of the tables scanned.
    pub files: u64,
    /// Files skipped by the column bounds in the table's metadata: of time, and any other filtered column.
    pub files_pruned: u64,
    /// Files opened: the query looked at their footer, which can still rule out all their row groups. The rest were
    /// pruned, or the query didn't need them any more when it came to them, as with `ORDER BY time DESC LIMIT`.
    pub files_opened: u64,
    /// Row groups skipped by their footer's statistics, of the row group or of its pages.
    pub row_groups_pruned_statistics: u64,
    /// Row groups skipped by a bloom filter.
    pub row_groups_pruned_bloom_filter: u64,
    /// Row groups left to read after that. Page statistics, a limit, or a filter that a join or a sort finds while it
    /// runs can still skip parts of them, or all of one.
    pub row_groups_read: u64,
    /// Bytes of data files read, from the block cache or the store.
    pub bytes_read: u64,
}

/// What planning a scan considers and skips; as an extension of a query's session configuration, what all its scans do.
#[derive(Debug, Default)]
pub(super) struct PlanCounters {
    files: AtomicU64,
    files_pruned: AtomicU64,
    row_groups_pruned: AtomicU64,
}

impl PlanCounters {
    pub(super) fn add_files(&self, considered: usize, read: usize) {
        self.files.fetch_add(considered as u64, Ordering::Relaxed);
        self.files_pruned.fetch_add(considered.saturating_sub(read) as u64, Ordering::Relaxed);
    }

    pub(super) fn add_pruned_row_groups(&self, n: usize) {
        self.row_groups_pruned.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// Adds what `scan` counted.
    pub(super) fn add(&self, scan: &Self) {
        for (sum, n) in [
            (&self.files, &scan.files),
            (&self.files_pruned, &scan.files_pruned),
            (&self.row_groups_pruned, &scan.row_groups_pruned),
        ] {
            sum.fetch_add(n.load(Ordering::Relaxed), Ordering::Relaxed);
        }
    }
}

impl ScanStats {
    /// The counts of `planned`, and those the scans of `plan` made while it ran.
    pub(super) fn of(planned: &PlanCounters, plan: &Arc<dyn ExecutionPlan>) -> Self {
        let mut stats = Self {
            files: planned.files.load(Ordering::Relaxed),
            files_pruned: planned.files_pruned.load(Ordering::Relaxed),
            row_groups_pruned_statistics: planned.row_groups_pruned.load(Ordering::Relaxed),
            ..Self::default()
        };
        stats.add_plan(plan);
        // Bloom filters are looked at after the statistics.
        stats.row_groups_read = stats.row_groups_read.saturating_sub(stats.row_groups_pruned_bloom_filter);
        stats
    }

    fn add_plan(&mut self, plan: &Arc<dyn ExecutionPlan>) {
        for metric in plan.metrics().iter().flat_map(MetricsSet::iter) {
            match metric.value() {
                MetricValue::Count { name, count } if name == "bytes_scanned" => {
                    self.bytes_read += count.value() as u64;
                }
                MetricValue::Count { name, count } if name == FILES_OPENED => self.files_opened += count.value() as u64,
                MetricValue::PruningMetrics { name, pruning_metrics } => match name.as_ref() {
                    "row_groups_pruned_statistics" => {
                        self.row_groups_pruned_statistics += pruning_metrics.pruned() as u64;
                        self.row_groups_read += pruning_metrics.matched() as u64;
                    }
                    "row_groups_pruned_bloom_filter" => {
                        self.row_groups_pruned_bloom_filter += pruning_metrics.pruned() as u64;
                    }
                    _ => {}
                },
                _ => {}
            }
        }
        for child in plan.children() {
            self.add_plan(child);
        }
    }
}

/// The counters a lake's queries share, at one moment.
pub(super) struct Shared {
    metadata_cache: MetadataCacheStats,
    block_cache: Option<CacheStats>,
    requests: RequestStats,
}

impl Shared {
    pub(super) fn now(lake: &Lake) -> Self {
        Self {
            metadata_cache: lake.metadata_cache_stats(),
            block_cache: lake.storage().cache_stats(),
            requests: lake.storage().request_stats(),
        }
    }

    /// The query's stats: `scan`, and what was counted since `self` was taken.
    pub(super) fn until_now(&self, lake: &Lake, scan: ScanStats) -> QueryStats {
        let now = Self::now(lake);
        QueryStats {
            scan,
            metadata_cache: now.metadata_cache.since(&self.metadata_cache),
            block_cache: now.block_cache.map(|b| b.since(&self.block_cache.unwrap_or_default())),
            requests: now.requests.since(&self.requests),
        }
    }
}

impl fmt::Display for QueryStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { scan, metadata_cache, block_cache, requests } = self;
        writeln!(f, "files: {} considered, {} pruned, {} opened", scan.files, scan.files_pruned, scan.files_opened)?;
        writeln!(
            f,
            "row groups: {} read, {} pruned by statistics, {} by bloom filters",
            scan.row_groups_read, scan.row_groups_pruned_statistics, scan.row_groups_pruned_bloom_filter
        )?;
        writeln!(f, "data read: {} bytes", scan.bytes_read)?;
        writeln!(f, "metadata cache: {} hits, {} misses", metadata_cache.hits, metadata_cache.misses)?;
        match block_cache {
            Some(b) => writeln!(
                f,
                "block cache: {} blocks from memory, {} from disk, {} fetched ({} bytes)",
                b.memory_hits, b.disk_hits, b.misses, b.bytes_fetched
            )?,
            None => writeln!(f, "block cache: off")?,
        }
        write!(
            f,
            "requests: {} ({} GET, {} HEAD, {} LIST, {} PUT, {} DELETE), {} throttled, {} bytes received",
            requests.total(),
            requests.get,
            requests.head,
            requests.list,
            requests.put,
            requests.delete,
            requests.throttled,
            requests.bytes_read
        )
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader, ParquetMetaDataWriter};
    use timelake_format::rows::sort_and_split;

    use super::*;
    use crate::cache::MetadataFile;
    use crate::testing::{
        FaultyStore, Op, T0, answer, append_rewritten, batch, faulty_lake, no_maintenance, opts, reopen,
        reopen_hint_lookup, schema,
    };
    use crate::{Session, property};

    const DAY: i64 = 86_400_000_000;

    /// `iot.r` with three days of two devices, a file each; without a head, if not `head`.
    async fn three_days(head: bool) -> Arc<FaultyStore> {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        if !head {
            o.properties.insert(property::HEAD_FORMAT.into(), "none".into());
        }
        let mut table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for day in 0..3 {
            let rows = [(T0 + day * DAY, 1, 1.0), (T0 + day * DAY, 2, 2.0)];
            table = table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        store
    }

    async fn scan(session: &Session, sql: &str) -> ScanStats {
        session.sql_with_stats(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).stats.scan
    }

    /// Three days, a file each: a filter on time prunes two of them, one on another column none.
    #[tokio::test]
    async fn a_query_counts_the_files_it_considers_and_prunes() {
        let store = three_days(false).await;
        let session = Session::new(reopen(&store));
        let day_two = format!("SELECT count(*) FROM iot.r WHERE time >= to_timestamp_micros({})", T0 + 2 * DAY);
        let first = session.sql_with_stats(&day_two).await.unwrap();
        assert_eq!(first.batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!((first.stats.scan.files, first.stats.scan.files_pruned), (3, 2), "{}", first.stats);
        assert!(first.stats.metadata_cache.misses > 0, "{}", first.stats);

        let again = session.sql_with_stats(&day_two).await.unwrap().stats;
        assert_eq!(again.metadata_cache.misses, 0, "{again}");
        assert!(again.metadata_cache.hits > 0, "{again}");

        let all = session.sql_with_stats("SELECT * FROM iot.r").await.unwrap().stats.scan;
        assert_eq!((all.files, all.files_pruned, all.files_opened, all.row_groups_read), (3, 0, 3, 3));
        assert!(all.bytes_read > 0);
        // No file's bounds admit the filter.
        let none = session.sql_with_stats("SELECT * FROM iot.r WHERE value > 1e9").await.unwrap().stats.scan;
        assert_eq!((none.files - none.files_pruned, none.files_opened, none.bytes_read), (0, 0, 0), "{none:?}");
    }

    /// The newest rows are in the newest file, so a query for them opens no other, though all are considered.
    #[tokio::test]
    async fn a_newest_first_query_counts_the_files_it_opens() {
        let session = Session::new(reopen(&three_days(true).await));
        for (limit, opened) in [("LIMIT 2", 1), ("", 3)] {
            let stats = scan(&session, &format!("SELECT value FROM iot.r ORDER BY time DESC {limit}")).await;
            let files = (stats.files, stats.files_pruned, stats.files_opened, stats.row_groups_read);
            assert_eq!(files, (3, 0, opened, opened), "{limit}");
        }
    }

    /// A sort with a limit rules out all files left once it has a null, which comes first. They aren't counted as opened.
    /// All days but one have only nulls, so whichever file is read first, the first or the second has one.
    #[tokio::test]
    async fn files_ruled_out_while_a_query_runs_are_not_opened() {
        const DAYS: i64 = 8;
        let mut opened = vec![];
        for with_value in [0, DAYS - 1] {
            let (lake, _store) = faulty_lake();
            let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
            for day in 0..DAYS {
                let rows = batch(&[(T0 + day * DAY, 1, 1.0)]);
                let rows = if day == with_value { rows } else { rows.project(&[0, 1]).unwrap() };
                table = table.append(&[rows], no_maintenance()).await.unwrap().0;
            }
            let session = Session::new(lake);
            session.sql("SET datafusion.execution.target_partitions = 1").await.unwrap();
            let stats = scan(&session, "SELECT * FROM iot.r ORDER BY value DESC LIMIT 1").await;
            assert_eq!((stats.files, stats.files_pruned), (8, 0));
            opened.push(stats.files_opened);
        }
        assert!(opened.iter().all(|n| (1..=2).contains(n)), "{opened:?}");
    }

    /// A file that several partitions read parts of, or that is read twice to deduplicate it, is opened once.
    #[tokio::test]
    async fn a_file_is_counted_as_opened_once() {
        let (lake, _store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(property::READ_DEDUP_STRATEGY.into(), "keys-first".into());
        let mut table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for value in [1.0, 2.0] {
            let rows: Vec<_> = (0..1000).map(|i| (T0 + i, 1, value)).collect();
            table = table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
        }
        let session = Session::new(lake);
        session.sql("SET datafusion.optimizer.repartition_file_min_size = 1").await.unwrap();
        for dedup in ["true", "false"] {
            session.sql(&format!("SET timelake.read_dedup = {dedup}")).await.unwrap();
            let stats = scan(&session, "SELECT sum(value) FROM iot.r").await;
            assert_eq!((stats.files, stats.files_opened), (2, 2), "read_dedup = {dedup}");
        }
    }

    /// Every scan of a query counts: both sides of a join and of a union, and a subquery's.
    #[tokio::test]
    async fn a_query_with_several_scans_counts_each() {
        let session = Session::new(reopen(&three_days(true).await));
        let day_two = format!("time >= to_timestamp_micros({})", T0 + 2 * DAY);
        for (sql, pruned) in [
            (format!("SELECT count(*) FROM iot.r a JOIN iot.r b USING (device) WHERE a.{day_two}"), 2),
            (
                format!(
                    "SELECT value FROM iot.r WHERE {day_two} UNION ALL SELECT value FROM iot.r WHERE NOT {day_two}"
                ),
                3,
            ),
            (format!("SELECT count(*) FROM iot.r WHERE value > (SELECT avg(value) FROM iot.r WHERE {day_two})"), 2),
            (
                format!(
                    "SELECT count(*) FROM iot.r WHERE device IN (SELECT device FROM iot.r WHERE value > 0 AND {day_two})"
                ),
                2,
            ),
        ] {
            let stats = scan(&session, &sql).await;
            assert_eq!((stats.files, stats.files_pruned, stats.row_groups_read), (6, pruned, 6 - pruned), "{sql}");
            assert!(stats.bytes_read > 0, "{sql}");
        }
    }

    /// A query that finds a newer version while it is planned counts that version's files only: with a version it
    /// loaded earlier, and with a head that lags behind.
    #[tokio::test]
    async fn an_outdated_version_is_not_counted() {
        const SUM: &str = "SELECT sum(value) FROM iot.r";
        let store = three_days(true).await;
        let outdated = Session::new(reopen(&store));
        outdated.sql("SET timelake.version_check_interval = '0s'").await.unwrap();
        assert_eq!(scan(&outdated, SUM).await.files, 3);

        store.fail(Op::Put, "timelake-head");
        store.fail(Op::Put, "version-hint");
        let table = reopen(&store).table("iot.r").await.unwrap();
        table.append(&[batch(&[(T0 + 3 * DAY, 1, 1.0)])], no_maintenance()).await.unwrap();
        crate::flush().await;
        let lagging = Session::new(reopen_hint_lookup(&store));
        for session in [outdated, lagging] {
            let stats = scan(&session, SUM).await;
            assert_eq!((stats.files, stats.files_pruned, stats.row_groups_read), (4, 0, 4));
        }
    }

    /// Row groups that a long `IN` list rules out count as pruned, though the scan never sees them.
    #[tokio::test]
    async fn row_groups_pruned_by_a_long_list_are_counted() {
        let (lake, _store) = faulty_lake();
        let mut o = opts();
        o.properties.insert(property::ROW_GROUP_ROWS.into(), "1000".into());
        let table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        // 100 devices of 20 rows, sorted by device: 50 in each of two row groups.
        let rows: Vec<_> = (0..100).flat_map(|d| (0..20).map(move |i| (T0 + i, d, 1.0))).collect();
        table.append(&[batch(&rows)], no_maintenance()).await.unwrap();
        let devices = (0..25).map(|d| d.to_string()).collect::<Vec<_>>().join(", ");
        let sql = format!("SELECT sum(value) FROM iot.r WHERE device IN ({devices})");
        for (pruning, expected) in [("true", (1, 1)), ("false", (0, 2))] {
            let session = Session::new(lake.clone());
            session.sql(&format!("SET timelake.in_list_pruning = {pruning}")).await.unwrap();
            let stats = scan(&session, &sql).await;
            let groups = (stats.row_groups_pruned_statistics, stats.row_groups_read);
            assert_eq!((stats.files, groups), (1, expected), "in_list_pruning = {pruning}");
        }
    }

    /// Footers the first session read are there for the next one of the same lake, in memory.
    #[tokio::test]
    async fn another_session_finds_the_footers() {
        const SUM: &str = "SELECT sum(value) FROM iot.r";
        let store = three_days(false).await;
        let lake = reopen(&store);
        let first = Session::new(lake.clone()).sql_with_stats(SUM).await.unwrap();
        assert!(first.stats.metadata_cache.misses >= 3, "{}", first.stats);
        let next = Session::new(lake.clone()).sql_with_stats(SUM).await.unwrap();
        assert_eq!(next.stats.metadata_cache.misses, 0, "{}", next.stats);
        assert!(next.stats.metadata_cache.hits >= 3, "{}", next.stats);

        // A footer that can't be decoded is read from the file again.
        let table = lake.table("iot.r").await.unwrap();
        for file in table.files().await.unwrap().iter() {
            let footer = MetadataFile::EncodedFooter("not a footer".into());
            lake.caches().metadata.insert(file.data_file.file_path().to_string(), footer);
        }
        let session = Session::new(lake.clone());
        assert!(answer(&session, SUM).await.unwrap().contains("| 9.0 "));
        assert_eq!(session.sql_with_stats(SUM).await.unwrap().stats.metadata_cache.misses, 0);
    }

    /// `file` with an offset index for all but its last column, as another engine may write it.
    fn without_last_offset_index(file: &Bytes) -> Bytes {
        let reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Skip);
        let mut footer = reader.parse_and_finish(file).unwrap().into_builder();
        let mut row_groups = footer.take_row_groups();
        for row_group in &mut row_groups {
            let last = row_group.columns_mut().last_mut().unwrap();
            let builder = last.clone().into_builder().set_offset_index_offset(None).set_offset_index_length(None);
            *last = builder.build().unwrap();
        }
        let mut file = file.to_vec();
        ParquetMetaDataWriter::new(&mut file, &footer.set_row_groups(row_groups).build()).finish().unwrap();
        file.into()
    }

    /// Such a file is read with its footer from the file, from the cache, and from the head.
    #[tokio::test]
    async fn files_with_a_partial_offset_index_are_read() {
        const SUM: &str = "SELECT sum(value) FROM iot.r WHERE device = 1";
        let (lake, store) = faulty_lake();
        let table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        let rows = batch(&[(T0, 1, 1.0), (T0 + 1, 1, 2.0), (T0, 2, 4.0)]);
        let day = sort_and_split(&table.schema(), table.contract(), std::slice::from_ref(&rows), 0).unwrap()[0].0;
        append_rewritten(&table, day, rows, without_last_offset_index).await;
        let writer = Session::new(lake);
        assert!(answer(&writer, SUM).await.unwrap().contains("| 3.0 "), "from the file");
        crate::flush().await;
        assert!(answer(&Session::new(writer.lake().clone()), SUM).await.unwrap().contains("| 3.0 "), "from the cache");
        let cold = Session::new(reopen(&store));
        assert!(answer(&cold, SUM).await.unwrap().contains("| 3.0 "), "from the head");
        assert_eq!(cold.sql_with_stats(SUM).await.unwrap().stats.metadata_cache.misses, 0, "the head had it");
    }
}
