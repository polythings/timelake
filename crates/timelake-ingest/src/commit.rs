//! Committing a flush: dead letters first, then the rows, then the acknowledgements. A crash
//! between any two of these leaves batches unacknowledged, never acknowledged and missing.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use timelake::arrow::array::RecordBatch;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::dead_letter::{DeadLetters, Letter};
use crate::decode::Rejected;
use crate::destination::{Appended, Destination, Part};
use crate::gauge::Share;
use crate::receipt::{Committed, Rejection, Reply};
use crate::stats::{Counters, add};

/// How many reasons an acknowledgement carries; the dead-letter table has all of them.
const REJECTIONS_LISTED: usize = 20;

/// The wait before the first retry of a failed write; it doubles up to the longest.
const FIRST_RETRY: Duration = Duration::from_millis(200);
const LONGEST_RETRY: Duration = Duration::from_secs(30);

/// A batch that is decoded and fits the table. Its rows stay apart from other batches' until they
/// are committed, so that a batch found to be in the table already can be left out.
#[derive(Debug)]
pub(crate) struct Ready {
    pub id: Option<String>,
    pub input: Arc<str>,
    pub received_at: i64,
    pub rows: Vec<RecordBatch>,
    pub rejected: Vec<Rejected>,
    pub share: Share,
    pub reply: Reply,
}

impl Ready {
    pub(crate) fn row_count(&self) -> usize {
        self.rows.iter().map(RecordBatch::num_rows).sum()
    }

    fn rejected_count(&self) -> usize {
        self.rejected.iter().map(|r| r.records).sum()
    }

    /// Acknowledges the batch and gives its memory back.
    fn settle(self, duplicate: bool) {
        let rows = if duplicate { 0 } else { self.row_count() };
        let rejected = self.rejected_count();
        let rejections = self.rejected.into_iter().take(REJECTIONS_LISTED);
        let rejections = rejections.map(|r| Rejection { record: r.record, reason: r.reason }).collect();
        // First, so that a sender told its batch is committed finds room for the next one.
        drop(self.share);
        self.reply.send(Committed { rows, rejected, rejections, duplicate });
    }
}

/// Writes flushes, one at a time.
#[derive(Debug)]
pub(crate) struct Committer {
    pub pipeline: String,
    /// `buffer.commit_per_batch_id`.
    pub commit_per_batch_id: bool,
    pub destination: Arc<dyn Destination>,
    pub dead_letters: Arc<DeadLetters>,
    pub counters: Arc<Counters>,
}

impl Committer {
    /// Commits `batches` and acknowledges each. Writes that fail are tried again until they work:
    /// nothing is given up, and meanwhile the pipeline fills and refuses new batches.
    pub(crate) async fn commit(&self, batches: Vec<Ready>) {
        let flush = format!("{}/flush/{}", self.pipeline, uuid::Uuid::new_v4());
        self.write_dead_letters(&flush, &batches).await;

        let (with_rows, without): (Vec<_>, Vec<_>) = batches.into_iter().partition(|b| b.row_count() > 0);
        for batch in without {
            batch.settle(false);
        }
        let (named, unnamed): (Vec<_>, Vec<_>) =
            with_rows.into_iter().partition(|b| self.commit_per_batch_id && b.id.is_some());
        let mut groups: Vec<Group> = named.into_iter().map(|b| Group::named(&self.pipeline, b)).collect();
        if !unnamed.is_empty() {
            groups.push(Group::new(flush, unnamed));
        }
        while !groups.is_empty() {
            let rest = groups.split_off(groups.len().min(self.destination.parts_per_append()));
            self.append(groups).await;
            groups = rest;
        }
    }

    /// Appends `groups` in one commit, leaving out those already in the table.
    async fn append(&self, mut groups: Vec<Group>) {
        while !groups.is_empty() {
            let parts: Arc<[Part]> = groups.iter().map(|g| g.part.clone()).collect();
            let appended = self.persist("append rows", || {
                let (destination, parts) = (self.destination.clone(), parts.clone());
                async move { destination.append(&parts).await }
            });
            match appended.await {
                (Appended::Written(_), _) => {
                    add(&self.counters.commits, 1);
                    groups.drain(..).for_each(|g| self.settle(g, false));
                }
                // An earlier attempt of ours whose outcome wasn't known had landed.
                (Appended::AllKnown(_), true) => {
                    add(&self.counters.commits, 1);
                    groups.drain(..).for_each(|g| self.settle(g, false));
                }
                (Appended::AllKnown(_), false) => groups.drain(..).for_each(|g| self.settle(g, true)),
                (Appended::SomeKnown(ids), _) => {
                    let (known, new): (Vec<_>, Vec<_>) = groups.into_iter().partition(|g| ids.contains(&g.part.id));
                    assert!(!known.is_empty(), "the table knows {ids:?}, none of which were in the append");
                    for group in known {
                        self.settle(group, true);
                    }
                    groups = new;
                }
            }
        }
    }

    fn settle(&self, group: Group, duplicate: bool) {
        for batch in group.batches {
            if duplicate {
                add(&self.counters.duplicates, 1);
            } else {
                add(&self.counters.rows, batch.row_count());
            }
            batch.settle(duplicate);
        }
    }

    async fn write_dead_letters(&self, flush: &str, batches: &[Ready]) {
        let letters: Arc<[Letter]> = batches
            .iter()
            .flat_map(|b| {
                b.rejected.iter().map(|r| Letter {
                    received_at: b.received_at,
                    input: b.input.clone(),
                    batch_id: b.id.clone(),
                    rejected: r.clone(),
                })
            })
            .collect();
        if letters.is_empty() {
            return;
        }
        self.persist("write dead letters", || {
            let (table, letters, id) = (self.dead_letters.clone(), letters.clone(), flush.to_string());
            async move { table.write(&id, &letters).await }
        })
        .await;
        add(&self.counters.rejected, letters.iter().map(|l| l.rejected.records).sum());
    }

    /// Runs `attempt` until it works. Also returns whether an attempt before that one ended
    /// without its outcome being known.
    async fn persist<T, F>(&self, what: &str, attempt: impl Fn() -> F) -> (T, bool)
    where
        T: Send + 'static,
        F: Future<Output = timelake::Result<T>> + Send + 'static,
    {
        let (mut wait, mut uncertain) = (FIRST_RETRY, false);
        loop {
            match on_blocking_thread(attempt()).await {
                Some(Ok(done)) => {
                    self.counters.set_failing(None);
                    return (done, uncertain);
                }
                Some(Err(e)) => {
                    uncertain |= matches!(e, timelake::Error::CommitUnknown(_));
                    self.failed(what, &e, wait);
                }
                None => {
                    uncertain = true;
                    self.failed(what, &"it panicked", wait);
                }
            }
            tokio::time::sleep(wait.mul_f64(rand::random_range(0.5..1.0))).await;
            wait = (wait * 2).min(LONGEST_RETRY);
        }
    }

    fn failed(&self, what: &str, error: &impl fmt::Display, wait: Duration) {
        tracing::error!(pipeline = %self.pipeline, %error, "can't {what}; trying again within {wait:?}");
        add(&self.counters.failures, 1);
        self.counters.set_failing(Some(format!("can't {what}: {error}")));
    }
}

/// The batches appended under one id.
#[derive(Debug)]
struct Group {
    part: Part,
    batches: Vec<Ready>,
}

impl Group {
    fn new(id: String, batches: Vec<Ready>) -> Self {
        let rows = batches.iter().flat_map(|b| b.rows.iter().cloned()).collect();
        Self { part: Part { id, rows }, batches }
    }

    /// A batch the client named. Its id is the pipeline's, so two pipelines can use the same one.
    fn named(pipeline: &str, batch: Ready) -> Self {
        let id = format!("{pipeline}/batch/{}", batch.id.as_deref().unwrap_or_default());
        Self::new(id, vec![batch])
    }
}

/// Starts `work` on a thread that may block: decoding, sorting and encoding take whole
/// milliseconds of a CPU, which would hold up every other task of an async thread. `None` if it
/// panicked. Dropping the future stops the work where it next waits, as a crash would: otherwise a
/// commit that hangs would keep the process from ending.
pub(crate) fn on_blocking_thread<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> impl Future<Output = Option<T>> + Send {
    let runtime = Handle::current();
    let (waiting, dropped) = oneshot::channel::<()>();
    let thread = tokio::task::spawn_blocking(move || {
        runtime.block_on(async {
            tokio::select! {
                biased;
                _ = dropped => None,
                done = work => Some(done),
            }
        })
    });
    async move {
        let done = thread.await.ok().flatten();
        drop(waiting);
        done
    }
}
