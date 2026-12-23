//! What a query read, and what it could skip (spec 21).

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::{MetricValue, MetricsSet};
use serde::Serialize;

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

/// The data files a query considered and what it read of them. A query that scans a table twice counts it twice.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct ScanStats {
    /// Live data files of the tables scanned.
    pub files: u64,
    /// Files skipped by the column bounds in the table's metadata: of time, and any other filtered column.
    pub files_pruned: u64,
    /// Row groups skipped by their footer's statistics.
    pub row_groups_pruned_statistics: u64,
    /// Row groups skipped by a bloom filter.
    pub row_groups_pruned_bloom_filter: u64,
    /// Row groups left to read. Page statistics and limits can still skip parts of them.
    pub row_groups_read: u64,
    /// Bytes of data files read, from the block cache or the store.
    pub bytes_read: u64,
}

/// Counts the files of one query's scans while they are planned, as an extension of its session configuration.
#[derive(Debug, Default)]
pub(super) struct FileCounters {
    files: AtomicU64,
    pruned: AtomicU64,
}

impl FileCounters {
    pub(super) fn add(&self, files: usize, read: usize) {
        self.files.fetch_add(files as u64, Ordering::Relaxed);
        self.pruned.fetch_add(files.saturating_sub(read) as u64, Ordering::Relaxed);
    }
}

impl ScanStats {
    /// The counts of `files`, and those the scans of `plan` made while it ran.
    pub(super) fn of(files: &FileCounters, plan: &Arc<dyn ExecutionPlan>) -> Self {
        let mut stats = Self {
            files: files.files.load(Ordering::Relaxed),
            files_pruned: files.pruned.load(Ordering::Relaxed),
            ..Self::default()
        };
        stats.add_plan(plan);
        stats
    }

    fn add_plan(&mut self, plan: &Arc<dyn ExecutionPlan>) {
        for metric in plan.metrics().iter().flat_map(MetricsSet::iter) {
            match metric.value() {
                MetricValue::Count { name, count } if name == "bytes_scanned" => {
                    self.bytes_read += count.value() as u64;
                }
                MetricValue::PruningMetrics { name, pruning_metrics } => match name.as_ref() {
                    "row_groups_pruned_statistics" => {
                        self.row_groups_pruned_statistics += pruning_metrics.pruned() as u64;
                    }
                    // Applied after the statistics, so what passes it is read.
                    "row_groups_pruned_bloom_filter" => {
                        self.row_groups_pruned_bloom_filter += pruning_metrics.pruned() as u64;
                        self.row_groups_read += pruning_metrics.matched() as u64;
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
        writeln!(f, "files: {} considered, {} pruned", scan.files, scan.files_pruned)?;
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
    use super::*;
    use crate::Session;
    use crate::testing::{T0, batch, faulty_lake, no_maintenance, opts, reopen, schema};

    const DAY: i64 = 86_400_000_000;

    /// Three days, a file each: a filter on time prunes two of them, one on another column none.
    #[tokio::test]
    async fn a_query_counts_the_files_it_considers_and_prunes() {
        let (lake, store) = faulty_lake();
        let mut table = lake.create_table("iot.r", &schema(), opts()).await.unwrap();
        for day in 0..3 {
            table = table
                .append(&[batch(&[(T0 + day * DAY, 1, 1.0), (T0 + day * DAY, 2, 2.0)])], no_maintenance())
                .await
                .unwrap()
                .0;
        }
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
        assert_eq!((all.files, all.files_pruned, all.row_groups_read), (3, 0, 3));
        assert!(all.bytes_read > 0);
        // No file's bounds admit the filter.
        let none = session.sql_with_stats("SELECT * FROM iot.r WHERE value > 1e9").await.unwrap().stats.scan;
        assert_eq!((none.files - none.files_pruned, none.bytes_read), (0, 0), "{none:?}");
    }
}
