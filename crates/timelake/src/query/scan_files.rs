//! The data files of one scan as `DataFusion` opens them: with their footers in hand.
//!
//! `DataFusion` has a cache of footers itself, one per session. A lake's files don't use it: their footers are in the
//! lake's metadata cache (`footer.rs`), which all sessions share, which heads fill, and which one budget bounds.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::ObjectStore;
use object_store::path::Path;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::ParquetMetaData;

use crate::error::{Error, Result};
use crate::footer;
use crate::table::{LiveEntry, Table};

/// The metric of a scan's plan that counts the files it opened, each once: the partitions that share a file each open
/// it, as does a second pass over the files. Files that a filter found while the scan runs rules out aren't opened.
pub(super) const FILES_OPENED: &str = "data_files_opened";

/// Opens a scan's files. It keeps their footers for as long as the scan's plan exists, so a scan reads each once
/// even when the lake's cache drops it or keeps none.
#[derive(Debug)]
pub(super) struct ScanFiles {
    files: DefaultParquetFileReaderFactory,
    store: Arc<dyn ObjectStore>,
    /// The columns that the scan uses, by name.
    used: HashSet<String>,
    footers: Mutex<HashMap<Path, Arc<ParquetMetaData>>>,
    opened: Arc<Mutex<HashSet<Path>>>,
}

impl ScanFiles {
    /// For a scan that uses the columns `used`, those of its filters and of the table's key included.
    pub(super) fn new(store: Arc<dyn ObjectStore>, used: HashSet<String>) -> Self {
        let files = DefaultParquetFileReaderFactory::new(store.clone());
        Self { files, store, used, footers: Mutex::default(), opened: Arc::default() }
    }

    /// Gets the footers of `files`, data files of `table`, as many at once as the lake allows: before planning, which prunes with them, and
    /// before the scan's partitions, which would each read the footers of the files they share. `prefetch` is how
    /// many bytes of a file's end are read first. Those it has already aren't read again. An error if a file doesn't tell
    /// which of its columns is one that the scan uses.
    pub(super) async fn read_footers(
        &self,
        table: &Table,
        files: impl Iterator<Item = &LiveEntry>,
        prefetch: Option<usize>,
    ) -> Result<()> {
        let paths = files.map(|file| Ok((table.lake().storage().path(file.data_file.file_path())?, file)));
        let mut missing = paths.collect::<Result<Vec<_>>>()?;
        missing.retain(|(path, _)| self.footer(path).is_none());
        let at_once = table.lake().storage().footer_reads();
        let reads = missing.into_iter().map(|(path, file)| async move {
            let _permit = at_once.acquire().await;
            let footer = footer::read(table, file, prefetch, Some(self.store.clone())).await?;
            footer.check_known(&self.used, file.data_file.file_path())?;
            Ok::<_, Error>((path, Arc::clone(footer.metadata())))
        });
        let read = futures::future::try_join_all(reads).await?;
        self.footers().extend(read);
        Ok(())
    }

    /// The footer of the file at `path`, once [`Self::read_footers`] has read it.
    pub(super) fn footer(&self, path: &Path) -> Option<Arc<ParquetMetaData>> {
        self.footers().get(path).cloned()
    }

    fn footers(&self) -> MutexGuard<'_, HashMap<Path, Arc<ParquetMetaData>>> {
        self.footers.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ParquetFileReaderFactory for ScanFiles {
    fn create_reader(
        &self,
        partition: usize,
        file: PartitionedFile,
        prefetch: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> DfResult<Box<dyn AsyncFileReader + Send>> {
        let path = file.object_meta.location.clone();
        // Without it, the file would be read by the names of its own footer.
        let footer = self.footer(&path);
        let footer = footer.ok_or_else(|| DataFusionError::Internal(format!("the footer of {path} wasn't read")))?;
        let file = self.files.create_reader(partition, file, prefetch, metrics)?;
        let (opened, metrics) = (Arc::clone(&self.opened), metrics.clone());
        Ok(Box::new(OpenFile { file, footer, path, partition, opened, metrics }))
    }
}

/// A file whose footer is already read.
struct OpenFile {
    file: Box<dyn AsyncFileReader + Send>,
    footer: Arc<ParquetMetaData>,
    path: Path,
    partition: usize,
    /// The files the scan opened so far.
    opened: Arc<Mutex<HashSet<Path>>>,
    metrics: ExecutionPlanMetricsSet,
}

impl AsyncFileReader for OpenFile {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.file.get_bytes(range)
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.file.get_byte_ranges(ranges)
    }

    /// The first thing `DataFusion` asks for, once it knows that it needs the file.
    fn get_metadata<'a>(
        &'a mut self,
        _: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        if self.opened.lock().unwrap_or_else(PoisonError::into_inner).insert(self.path.clone()) {
            MetricBuilder::new(&self.metrics).counter(FILES_OPENED, self.partition).add(1);
        }
        futures::future::ready(Ok(self.footer.clone())).boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::cache::MetadataFile;
    use crate::testing::{
        FaultyStore, T0, answer, batch, faulty_lake, no_maintenance, opts, reopen, reopen_caching_metadata, schema,
    };
    use crate::{Session, property};

    const DAY: i64 = 86_400_000_000;
    const DAYS: usize = 3;

    /// A table of three days, a file each, with its footers in the head or without a head.
    async fn three_files(head: bool) -> Arc<FaultyStore> {
        let (lake, store) = faulty_lake();
        let mut o = opts();
        if !head {
            o.properties.insert(property::HEAD_FORMAT.into(), "none".into());
        }
        let mut table = lake.create_table("iot.r", &schema(), o).await.unwrap();
        for day in (0..DAYS).map(|day| T0 + i64::try_from(day).unwrap() * DAY) {
            let rows: Vec<_> = (0..100).map(|i| (day + i64::from(i), i, f64::from(i))).collect();
            table = table.append(&[batch(&rows)], no_maintenance()).await.unwrap().0;
        }
        crate::flush().await;
        store
    }

    /// The answer to a query that reads every file and prunes with a long `IN` list, and how many reads of data files
    /// it took.
    async fn ask(session: &Session, store: &FaultyStore) -> (String, usize) {
        let devices = (0..40).map(|i| (i * 2).to_string()).collect::<Vec<_>>().join(", ");
        let before = store.gets();
        let sql = format!("SELECT count(*), sum(value) FROM iot.r WHERE device IN ({devices})");
        let answer = answer(session, &sql).await.unwrap();
        (answer, store.read()[before..].iter().filter(|path| path.contains("/data/")).count())
    }

    /// With no budget for metadata, each query reads the footers again, but each footer once, however many of the
    /// scan's steps and partitions need it. The answers are those with the cache.
    #[tokio::test]
    async fn a_scan_reads_each_footer_once_without_a_cache() {
        let store = three_files(false).await;
        let caching = Session::new(reopen(&store));
        let forgetting = Session::new(reopen_caching_metadata(&store, 0));
        let (expected, first) = ask(&caching, &store).await;
        assert_eq!(ask(&caching, &store).await, (expected.clone(), first - DAYS), "footers come from the cache");
        for _ in 0..2 {
            assert_eq!(ask(&forgetting, &store).await, (expected.clone(), first), "one read of each footer");
        }
    }

    /// The metadata kept takes no more than its budget, with footers as heads carry them or as scans read them, and the
    /// answers are those without a limit.
    #[tokio::test]
    async fn the_metadata_kept_stays_within_its_budget() {
        for head in [true, false] {
            let store = three_files(head).await;
            let roomy = reopen(&store);
            let expected = ask(&Session::new(roomy.clone()), &store).await.0;
            let all = roomy.caches().metadata.weigh();
            for budget in [all / 2, all / 4] {
                let lake = reopen_caching_metadata(&store, budget);
                for _ in 0..3 {
                    assert_eq!(ask(&Session::new(lake.clone()), &store).await.0, expected);
                    let kept = lake.caches().metadata.weigh();
                    assert!((1..=budget).contains(&kept), "{kept} of {budget} bytes, all {all}, head {head}");
                }
            }
        }
    }

    /// The queries of a lake share the permits for reading footers.
    #[tokio::test]
    async fn footers_wait_for_a_permit() {
        let store = three_files(false).await;
        let lake = reopen(&store);
        let permits = lake.storage().footer_reads();
        let all = u32::try_from(permits.available_permits()).unwrap();
        let others = permits.acquire_many(all).await.unwrap();
        let session = Session::new(lake.clone());
        let mut query = Box::pin(ask(&session, &store));
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut query).await.is_err(), "it waits");
        let reads = store.gets();
        drop(others);
        query.await;
        assert!(store.gets() >= reads + DAYS, "it read no footer without a permit");
        assert_eq!(permits.available_permits(), all as usize, "each one is given back");
    }

    /// Sessions of one lake share the footers.
    #[tokio::test]
    async fn another_session_does_not_read_footers_again() {
        let store = three_files(false).await;
        let lake = reopen(&store);
        let first = Session::new(lake.clone());
        ask(&first, &store).await;
        let repeated = ask(&first, &store).await;
        assert_eq!(ask(&Session::new(lake), &store).await, repeated);
    }

    /// The cache holds a footer once: as the head carried it until a scan reads the file, decoded from then on. A new
    /// head gets the same bytes either way.
    #[tokio::test]
    async fn a_footer_from_the_head_is_decoded_for_the_scan_that_needs_it() {
        let store = three_files(true).await;
        let lake = reopen(&store);
        let table = lake.table("iot.r").await.unwrap();
        let files = table.files().await.unwrap();
        let encoded = async |i: usize| {
            let file = &files[i].data_file;
            footer::encoded(&lake, file.file_path(), file.file_size_in_bytes()).await.unwrap()
        };
        let is_decoded = || {
            files.iter().map(|f| match lake.caches().metadata.peek(f.data_file.file_path()) {
                Some(MetadataFile::Footer(_)) => true,
                Some(MetadataFile::EncodedFooter(_)) => false,
                other => panic!("no footer: {other:?}"),
            })
        };
        assert!(is_decoded().all(|decoded| !decoded));
        let carried = encoded(0).await;

        let session = Session::new(lake.clone());
        let newest = format!("SELECT count(*) FROM iot.r WHERE time >= to_timestamp_micros({})", T0 + 2 * DAY);
        let reads = store.gets();
        answer(&session, &newest).await.unwrap();
        assert_eq!(is_decoded().filter(|decoded| *decoded).count(), 1, "only the file read");
        ask(&session, &store).await;
        assert!(is_decoded().all(|decoded| decoded));
        assert!(store.gets() > reads);
        let again = encoded(0).await;
        assert_eq!(again, carried);
        assert_eq!(Vec::from(again).capacity(), carried.len(), "no spare capacity");
    }
}
