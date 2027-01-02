//! The temporary files of queries under a memory limit (spec 21). DataFusion's own stay open from their first byte
//! until they are deleted, so a query that writes a thousand of them fails where a process may have 1,024 open files.
//! These are only open while they are written or read.

use std::fs::File;
use std::io::{self, Write};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::{Bytes, BytesMut};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::disk_manager::DEFAULT_MAX_TEMP_DIRECTORY_SIZE;
use datafusion::execution::spill_file::{SpillFile, SpillWriter, TempFileFactory};
use futures::{Stream, StreamExt, TryStreamExt};
use tempfile::{Builder, TempDir, TempPath};
use tokio::io::AsyncReadExt;

/// How much is read at once. With the 8 KB that are usual, a large file takes many more steps.
const READ: usize = 128 << 10;

/// Makes the files, in one directory that goes with the last of them.
#[derive(Default)]
pub(super) struct SpillFiles {
    directory: OnceLock<Arc<TempDir>>,
    /// How many bytes all files have.
    used: Arc<AtomicU64>,
}

struct Spill {
    path: TempPath,
    size: Arc<AtomicU64>,
    used: Arc<AtomicU64>,
    _directory: Arc<TempDir>,
}

struct Writer {
    file: File,
    size: Arc<AtomicU64>,
    used: Arc<AtomicU64>,
}

impl SpillFiles {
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
        Ok(Arc::new(Spill { path, size: Arc::default(), used: self.used.clone(), _directory: directory }))
    }
}

impl SpillFile for Spill {
    fn path(&self) -> Option<&Path> {
        Some(&self.path)
    }

    fn size(&self) -> Option<u64> {
        Some(self.size.load(Ordering::Relaxed))
    }

    fn read_stream(&self) -> DfResult<Pin<Box<dyn Stream<Item = DfResult<Bytes>> + Send>>> {
        let path = self.path.to_path_buf();
        // Opened when the first bytes are asked for, and closed with the stream.
        let blocks = futures::stream::try_unfold(None, move |file| {
            let path = path.clone();
            async move {
                let mut file = match file {
                    Some(file) => file,
                    None => tokio::fs::File::open(path).await?,
                };
                let mut block = BytesMut::with_capacity(READ);
                let n = file.read_buf(&mut block).await?;
                Ok((n > 0).then(|| (block.freeze(), Some(file))))
            }
        });
        Ok(blocks.map_err(DataFusionError::IoError).boxed())
    }

    fn open_writer(&self) -> DfResult<Box<dyn SpillWriter>> {
        let file = File::options().append(true).open(&self.path)?;
        Ok(Box::new(Writer { file, size: self.size.clone(), used: self.used.clone() }))
    }
}

impl Drop for Spill {
    fn drop(&mut self) {
        self.used.fetch_sub(self.size.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.file.write(bytes)?;
        self.size.fetch_add(n as u64, Ordering::Relaxed);
        if self.used.fetch_add(n as u64, Ordering::Relaxed) + n as u64 > DEFAULT_MAX_TEMP_DIRECTORY_SIZE {
            return Err(io::Error::other("the temporary files of the session's queries have more than 100 GB"));
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl SpillWriter for Writer {
    fn finish(&mut self) -> DfResult<()> {
        Ok(())
    }
}
