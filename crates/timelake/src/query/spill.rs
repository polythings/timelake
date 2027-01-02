//! The temporary files of queries under a memory limit (spec 21). DataFusion's own stay open from their first byte
//! until they are deleted, and a query can have thousands of them, with a writer and a reader for each: a process that
//! may have 1,024 open files then fails. These are open for one read or write at a time, and closed in between.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use datafusion::common::runtime::SpawnedTask;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::disk_manager::DEFAULT_MAX_TEMP_DIRECTORY_SIZE;
use datafusion::execution::spill_file::{SpillFile, SpillWriter, TempFileFactory};
use futures::{Stream, StreamExt, TryStreamExt};
use tempfile::{Builder, TempDir, TempPath};
use tokio::sync::Semaphore;

/// How much is read or written at once, about: enough that opening the file each time doesn't count.
const BLOCK: usize = 128 << 10;

/// One permit for each read on its way, of all queries of the process, since a merge begins to read all its files at once.
/// Writes need none: a thread does one at a time.
static READS: Semaphore = Semaphore::const_new(64);

/// Makes the files, in one directory that goes with the last of them.
pub(super) struct SpillFiles {
    directory: OnceLock<Arc<TempDir>>,
    /// How many bytes all files have.
    used: Arc<AtomicU64>,
    reads: &'static Semaphore,
}

/// A file, which goes with the last that writes, reads, or has it. Then its directory can go.
struct Place {
    path: TempPath,
    _directory: Arc<TempDir>,
}

struct Spill {
    place: Arc<Place>,
    size: Arc<AtomicU64>,
    used: Arc<AtomicU64>,
    reads: &'static Semaphore,
}

struct Writer {
    place: Arc<Place>,
    /// What isn't in the file yet.
    block: Vec<u8>,
    size: Arc<AtomicU64>,
    used: Arc<AtomicU64>,
}

impl Default for SpillFiles {
    fn default() -> Self {
        Self::with_reads(&READS)
    }
}

impl SpillFiles {
    fn with_reads(reads: &'static Semaphore) -> Self {
        Self { directory: OnceLock::new(), used: Arc::default(), reads }
    }

    fn directory(&self) -> io::Result<Arc<TempDir>> {
        if let Some(directory) = self.directory.get() {
            return Ok(directory.clone());
        }
        // Two threads may each make one. The one that isn't taken is empty, and goes.
        let made = Arc::new(Builder::new().prefix("timelake-").tempdir()?);
        Ok(self.directory.get_or_init(|| made).clone())
    }
}

impl TempFileFactory for SpillFiles {
    fn create_temp_file(&self, _: &str) -> DfResult<Arc<dyn SpillFile>> {
        let directory = self.directory()?;
        let path = Builder::new().tempfile_in(directory.path())?.into_temp_path();
        let place = Arc::new(Place { path, _directory: directory });
        Ok(Arc::new(Spill { place, size: Arc::default(), used: self.used.clone(), reads: self.reads }))
    }
}

impl SpillFile for Spill {
    fn path(&self) -> Option<&Path> {
        Some(&self.place.path)
    }

    fn size(&self) -> Option<u64> {
        Some(self.size.load(Ordering::Relaxed))
    }

    fn read_stream(&self) -> DfResult<Pin<Box<dyn Stream<Item = DfResult<Bytes>> + Send>>> {
        let (place, size, reads) = (self.place.clone(), self.size.clone(), self.reads);
        // Up to what is there now: a file can be read while it grows.
        let blocks = futures::stream::try_unfold(0, move |from| {
            let (place, left) = (place.clone(), size.load(Ordering::Acquire).saturating_sub(from));
            async move {
                let long = usize::try_from(left).unwrap_or(BLOCK).min(BLOCK);
                if long == 0 {
                    return Ok(None);
                }
                // A task of its own: a merge can leave this stream alone for as long as it waits for another one, which
                // would wait for the permit that this one has. Dropping the stream ends the task.
                let read = SpawnedTask::spawn(async move {
                    let permit = reads.acquire().await.map_err(io::Error::other)?;
                    let read = tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        read_block(&place.path, from, long)
                    });
                    read.await?
                });
                Ok(Some((read.await??, from + long as u64)))
            }
        });
        Ok(blocks.map_err(DataFusionError::IoError).boxed())
    }

    fn open_writer(&self) -> DfResult<Box<dyn SpillWriter>> {
        let Self { place, size, used, .. } = self;
        Ok(Box::new(Writer { place: place.clone(), block: vec![], size: size.clone(), used: used.clone() }))
    }
}

fn read_block(path: &Path, from: u64, long: usize) -> io::Result<Bytes> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(from))?;
    let mut block = vec![0; long];
    file.read_exact(&mut block)?;
    Ok(block.into())
}

impl Drop for Spill {
    fn drop(&mut self) {
        self.used.fetch_sub(self.size.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

impl Writer {
    fn append(&self, bytes: &[u8]) -> io::Result<()> {
        let n = bytes.len() as u64;
        if self.used.fetch_add(n, Ordering::Relaxed) + n > DEFAULT_MAX_TEMP_DIRECTORY_SIZE {
            self.used.fetch_sub(n, Ordering::Relaxed);
            return Err(io::Error::other("the temporary files of the session's queries have more than 100 GB"));
        }
        let written = File::options().append(true).open(&self.place.path).and_then(|mut file| file.write_all(bytes));
        if written.is_err() {
            self.used.fetch_sub(n, Ordering::Relaxed);
        } else {
            // What a reader then finds is in the file.
            self.size.fetch_add(n, Ordering::Release);
        }
        written
    }
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.block.len() + bytes.len() > BLOCK {
            self.flush()?;
        }
        if bytes.len() < BLOCK {
            self.block.extend_from_slice(bytes);
        } else {
            self.append(bytes)?;
        }
        Ok(bytes.len())
    }

    /// Also gives the memory back: a writer can wait for long until it has more.
    fn flush(&mut self) -> io::Result<()> {
        let block = std::mem::take(&mut self.block);
        if block.is_empty() { Ok(()) } else { self.append(&block) }
    }
}

impl SpillWriter for Writer {
    fn finish(&mut self) -> DfResult<()> {
        Ok(self.flush()?)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion::common::resources_err;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::TaskContext;
    use datafusion::execution::disk_manager::DiskManagerBuilder;
    use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use futures::future::try_join_all;
    use futures::poll;

    use super::*;

    /// Files that can only be read one at a time.
    fn with_one_read() -> SpillFiles {
        SpillFiles::with_reads(Box::leak(Box::new(Semaphore::new(1))))
    }

    /// A reader has no permit that others wait for, whether its next block is never asked for again, or it is dropped.
    #[tokio::test]
    async fn a_reader_that_waits_holds_up_no_other() {
        let made = with_one_read();
        let file = made.create_temp_file("").unwrap();
        let mut writer = file.open_writer().unwrap();
        writer.write_all(&vec![7; 3 * BLOCK]).unwrap();
        writer.finish().unwrap();
        let [mut left_alone, mut dropped, mut halfway, mut read] = [(); 4].map(|()| file.read_stream().unwrap());
        halfway.next().await.unwrap().unwrap();
        let only = made.reads.acquire().await.unwrap();
        for reader in [&mut left_alone, &mut dropped, &mut halfway, &mut read] {
            assert!(poll!(reader.next()).is_pending());
        }
        drop((dropped, only));
        let blocks: Vec<Bytes> = read.try_collect().await.unwrap();
        assert_eq!(blocks.concat(), vec![7; 3 * BLOCK]);
        drop(left_alone);
        assert_eq!(halfway.try_collect::<Vec<_>>().await.unwrap().concat(), vec![7; 2 * BLOCK]);
    }

    /// Memory that is used up by others where rows wait to be read, so all of them are written to files.
    #[derive(Debug)]
    struct OnlyMerges;

    impl std::fmt::Display for OnlyMerges {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.name())
        }
    }

    impl MemoryPool for OnlyMerges {
        fn name(&self) -> &'static str {
            "only merges"
        }

        fn grow(&self, _: &MemoryReservation, _: usize) {}

        fn shrink(&self, _: &MemoryReservation, _: usize) {}

        fn try_grow(&self, of: &MemoryReservation, _: usize) -> DfResult<()> {
            if of.consumer().name().contains("Merge") { Ok(()) } else { resources_err!("none left") }
        }

        fn reserved(&self) -> usize {
            0
        }
    }

    /// Tables of sorted numbers are merged into partitions, as the files of a scan that overlap are, and the partitions
    /// are read one after the other. So the rows of the others wait in files, one for each pair of table and partition
    /// that is written and read at the same time.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_of_many_tables_needs_few_open_files() {
        const OPEN: usize = 128;
        if crate::testing::has_few_open_files(OPEN, "query::spill::tests::a_scan_of_many_tables_needs_few_open_files") {
            let files = partitions_one_by_one(SpillFiles::default()).await.unwrap();
            assert!(files > OPEN, "{files} files");
        }
    }

    /// Several queries at once, each of which reads many more files than there are permits for all of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn queries_need_one_read_at_a_time() {
        let reads: &'static Semaphore = Box::leak(Box::new(Semaphore::new(1)));
        let queries = (0..4).map(|_| partitions_one_by_one(SpillFiles::with_reads(reads)));
        let files = try_join_all(queries).await.unwrap();
        assert!(files.iter().all(|files| *files > 64), "{files:?}");
    }

    /// Checks the rows, and returns how many files they were in.
    async fn partitions_one_by_one(made: SpillFiles) -> DfResult<usize> {
        const TABLES: i64 = 100;
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let table = |table| {
            let rows =
                |batch: i64| Int64Array::from_iter_values((0..100).map(|row| (batch * 100 + row) * TABLES + table));
            (0..20).map(|batch| RecordBatch::try_new(schema.clone(), vec![Arc::new(rows(batch))]).unwrap()).collect()
        };
        let tables: Vec<Vec<RecordBatch>> = (0..TABLES).map(table).collect();
        let n = col("n", &schema)?;
        let order = LexOrdering::new([PhysicalSortExpr::new_default(n.clone())]).unwrap();
        let tables = MemorySourceConfig::try_new(&tables, schema, None)?.try_with_sort_information(vec![order])?;
        let tables = DataSourceExec::from_data_source(tables);
        let merged = RepartitionExec::try_new(tables, Partitioning::Hash(vec![n], 4))?.with_preserve_order();
        let disk = DiskManagerBuilder::default().with_temp_file_factory(Arc::new(made));
        let limited = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(OnlyMerges))
            .with_disk_manager_builder(disk)
            .build_arc()?;
        let context = Arc::new(TaskContext::default().with_runtime(limited));
        // All begin to read at once, as in a plan.
        let partitions: Vec<_> = (0..4).map(|n| merged.execute(n, context.clone())).collect::<DfResult<_>>()?;
        let mut rows = 0;
        for partition in partitions {
            let batches: Vec<RecordBatch> = partition.try_collect().await?;
            let of: Vec<i64> =
                batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect();
            assert!(of.is_sorted());
            rows += of.len();
        }
        assert_eq!(rows, 200_000);
        Ok(merged.metrics().and_then(|metrics| metrics.spill_count()).unwrap_or(0))
    }

    /// Each file has a writer and a reader at the same time, many more than the process may have open.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn files_are_read_while_they_grow() {
        const FILES: u8 = 200;
        // A test in a process of its own has some open files, and the permits are for 64 reads.
        if !crate::testing::has_few_open_files(128, "query::spill::tests::files_are_read_while_they_grow") {
            return;
        }
        let made = SpillFiles::default();
        let files: Vec<_> = (0..FILES).map(|_| made.create_temp_file("").unwrap()).collect();
        let mut writers: Vec<_> = files.iter().map(|file| file.open_writer().unwrap()).collect();
        let mut readers: Vec<_> = files.iter().map(|file| file.read_stream().unwrap()).collect();
        for long in [10, BLOCK / 2 + 1, BLOCK, 2 * BLOCK + 3] {
            for (writer, n) in writers.iter_mut().zip(0..) {
                // In two writes, as the parts of a batch are.
                writer.write_all(&vec![n; long / 2]).unwrap();
                writer.write_all(&vec![n; long - long / 2]).unwrap();
                writer.flush().unwrap();
            }
            let read = readers.iter_mut().map(async |reader| {
                let mut read = vec![];
                while read.len() < long {
                    read.extend(reader.next().await.expect("the file has more")?);
                }
                Ok::<_, DataFusionError>(read)
            });
            for (read, n) in try_join_all(read).await.unwrap().into_iter().zip(0..) {
                assert!(read == vec![n; long], "file {n}, {} bytes of {long}", read.len());
            }
        }
        for writer in &mut writers {
            writer.write_all(b"end").unwrap();
            writer.finish().unwrap();
        }
        let ends = try_join_all(readers.iter_mut().map(|reader| reader.try_next())).await.unwrap();
        assert!(ends.iter().all(|end| end.as_deref() == Some(b"end")));
        assert!(
            try_join_all(readers.iter_mut().map(|reader| reader.try_next())).await.unwrap().iter().all(Option::is_none)
        );
        let directory = files[0].path().unwrap().parent().unwrap().to_path_buf();
        let used = files[0].size().unwrap() * u64::from(FILES);
        assert_eq!(made.used.load(Ordering::Relaxed), used);
        drop((files, writers, readers, made));
        assert!(!directory.exists());
    }
}
