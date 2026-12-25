//! Converting the batches of a file beside each other, while it is read from start to end by one reader.

use std::collections::VecDeque;
use std::sync::Arc;

use anyhow::Result;
use futures::StreamExt;
use futures::stream::BoxStream;
use timelake::arrow::array::RecordBatch;
use tokio::task::JoinHandle;

/// How far reading may be ahead of what was handed over.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// The most batches, of 8,192 rows each.
    pub(crate) batches: usize,
    /// No further batch is read once those in memory have this many bytes. One batch can be larger.
    pub(crate) bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self { batches: 16, bytes: 64 << 20 }
    }
}

/// Converts a batch, given how many rows of the file came before it.
type Convert<T> = dyn Fn(usize, RecordBatch) -> Result<T> + Send + Sync;

/// A file's batches, each converted in a task of its own and handed over in the order of the file. An error comes in its
/// place, too: after what the batches before it became, and before any error behind it.
pub(crate) struct Ahead<T> {
    batches: BoxStream<'static, Result<RecordBatch>>,
    convert: Arc<Convert<T>>,
    limits: Limits,
    /// What was read and not handed over yet, the oldest first, each with its size.
    waiting: VecDeque<(usize, JoinHandle<Result<T>>)>,
    waiting_bytes: usize,
    rows_read: usize,
    ended: bool,
}

impl<T: Send + 'static> Ahead<T> {
    pub(crate) fn new(
        batches: BoxStream<'static, Result<RecordBatch>>,
        limits: Limits,
        convert: impl Fn(usize, RecordBatch) -> Result<T> + Send + Sync + 'static,
    ) -> Self {
        Self {
            batches,
            convert: Arc::new(convert),
            limits,
            waiting: VecDeque::new(),
            waiting_bytes: 0,
            rows_read: 0,
            ended: false,
        }
    }

    /// The next batch of the file, converted. None at its end.
    pub(crate) async fn next(&mut self) -> Result<Option<T>> {
        while !self.ended && self.waiting.len() < self.limits.batches && self.waiting_bytes < self.limits.bytes {
            match self.batches.next().await {
                Some(Ok(batch)) => self.start(batch),
                Some(Err(e)) => {
                    self.waiting.push_back((0, tokio::spawn(async { Err(e) })));
                    self.ended = true;
                }
                None => self.ended = true,
            }
        }
        let Some((bytes, converted)) = self.waiting.pop_front() else { return Ok(None) };
        self.waiting_bytes -= bytes;
        Ok(Some(converted.await??))
    }

    fn start(&mut self, batch: RecordBatch) {
        let (convert, rows_before, bytes) = (Arc::clone(&self.convert), self.rows_read, batch.get_array_memory_size());
        self.rows_read += batch.num_rows();
        self.waiting_bytes += bytes;
        self.waiting.push_back((bytes, tokio::spawn(async move { convert(rows_before, batch) })));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::channel;
    use std::time::Duration;

    use anyhow::{anyhow, bail};
    use futures::stream::iter;
    use timelake::arrow::array::Int64Array;

    use super::*;

    const LIMITS: Limits = Limits { batches: 4, bytes: 1 << 20 };

    /// A batch of ten rows.
    fn ten_rows() -> RecordBatch {
        RecordBatch::try_from_iter([("i", Arc::new(Int64Array::from_iter_values(0..10)) as _)]).unwrap()
    }

    /// `convert`, but the first batch is done only after the third one.
    fn third_before_first<T>(
        convert: impl Fn(usize) -> Result<T> + Send + Sync,
    ) -> impl Fn(usize, RecordBatch) -> Result<T> + Send + Sync {
        let (third_is_done, wait) = channel();
        let wait = Mutex::new(wait);
        move |rows_before, _| {
            if rows_before == 0 {
                wait.lock().unwrap().recv_timeout(Duration::from_secs(60)).expect("the third batch isn't converted");
            }
            let converted = convert(rows_before);
            if rows_before == 20 {
                third_is_done.send(()).unwrap();
            }
            converted
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn batches_keep_their_order_when_a_later_one_is_done_first() {
        let batches = iter((0..6).map(|_| Ok(ten_rows()))).boxed();
        let mut ahead = Ahead::new(batches, LIMITS, third_before_first(Ok));
        let mut rows_before = vec![];
        while let Some(rows) = ahead.next().await.unwrap() {
            rows_before.push(rows);
        }
        assert_eq!(rows_before, [0, 10, 20, 30, 40, 50]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_first_error_of_the_file_comes_first() {
        // The third batch fails before the first one does, and the file can't be read after it.
        let batches = vec![Ok(ten_rows()), Ok(ten_rows()), Ok(ten_rows()), Err(anyhow!("can't be read"))];
        let fails = |rows| if rows == 10 { Ok(rows) } else { Err(anyhow!("after {rows} rows")) };
        let mut ahead = Ahead::new(iter(batches).boxed(), LIMITS, third_before_first(fails));
        assert_eq!(ahead.next().await.unwrap_err().to_string(), "after 0 rows");
    }

    /// What comes before an error is handed over, and so appended, as if nothing had been read ahead.
    #[tokio::test]
    async fn an_error_comes_in_its_place() {
        let cannot_read = || Err(anyhow!("can't be read"));
        for (batches, error) in [
            (vec![Ok(ten_rows()), Ok(ten_rows()), Ok(ten_rows()), cannot_read()], "after 20 rows"),
            (vec![Ok(ten_rows()), Ok(ten_rows()), cannot_read()], "can't be read"),
        ] {
            let mut ahead = Ahead::new(iter(batches).boxed(), LIMITS, |rows, _| match rows {
                20 => bail!("after 20 rows"),
                _ => Ok(rows),
            });
            assert_eq!(ahead.next().await.unwrap(), Some(0));
            assert_eq!(ahead.next().await.unwrap(), Some(10));
            assert_eq!(ahead.next().await.unwrap_err().to_string(), error);
        }
    }

    #[tokio::test]
    async fn reading_stops_at_either_limit() {
        let bytes = ten_rows().get_array_memory_size();
        for (limits, expected) in [
            (Limits { batches: 3, bytes: usize::MAX }, 3),
            (Limits { batches: 100, bytes: 2 * bytes }, 2),
            (Limits { batches: 100, bytes: 2 * bytes + 1 }, 3),
            // A batch that is larger than the limit still goes, alone.
            (Limits { batches: 100, bytes: 1 }, 1),
        ] {
            let read = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&read);
            let batches = iter(0..10).map(move |_| {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(ten_rows())
            });
            let mut ahead = Ahead::new(batches.boxed(), limits, |rows, _| Ok(rows));
            for handed_over in 0..10 {
                assert_eq!(ahead.next().await.unwrap(), Some(handed_over * 10));
                assert_eq!(read.load(Ordering::SeqCst), (handed_over + expected).min(10), "{limits:?}");
            }
            assert_eq!(ahead.next().await.unwrap(), None);
        }
    }
}
