//! Committing a flush: dead letters first, then the rows, then what the rules find in them, then the
//! acknowledgements. A crash between any two of these leaves batches unacknowledged, never
//! acknowledged and missing.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use timelake::arrow::array::RecordBatch;
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::dead_letter::{DeadLetters, Letter, parts};
use crate::destination::{AppendError, Appended, Destination, Part};
use crate::gauge::Share;
use crate::prepare::Steps;
use crate::receipt::{Committed, Rejection, Reply};
use crate::rules::{Rules, WHOLE};
use crate::stats::{Counters, add};

/// How many reasons an acknowledgement carries; the dead-letter table has all of them.
const REJECTIONS_LISTED: usize = 20;

/// About how many bytes of dead letters go into one append.
const LETTERS_PER_APPEND: usize = 512 << 20;

/// Where a batch came from.
#[derive(Clone, Debug)]
pub(crate) struct Origin {
    pub input: Arc<str>,
    pub id: Option<String>,
    /// The part of the source, if it has parts.
    pub partition: Option<String>,
    /// When it arrived (µs).
    pub received_at: i64,
    pub claim: Option<Arc<dyn Claim>>,
}

/// Says whether a batch is still to be written. Its input can have lost it to another process, which
/// writes it then.
#[async_trait]
pub(crate) trait Claim: fmt::Debug + Send + Sync {
    async fn holds(&self) -> object_store::Result<bool>;
}

/// A batch that is decoded and fits the table. Its rows stay apart from other batches' until they
/// are committed, so that a batch found to be in the table already can be left out.
#[derive(Debug)]
pub(crate) struct Ready {
    origin: Arc<Origin>,
    rows: Vec<RecordBatch>,
    /// Empty once they are written.
    letters: Vec<Letter>,
    /// What the sender is told once the batch is committed.
    outcome: Committed,
    pub share: Share,
    reply: Reply,
}

impl Ready {
    pub(crate) fn new(
        origin: Arc<Origin>,
        rows: Vec<RecordBatch>,
        letters: Vec<Letter>,
        ignored: usize,
        share: Share,
        reply: Reply,
    ) -> Self {
        let rejections = letters.iter().take(REJECTIONS_LISTED).map(|Letter { rejected, .. }| Rejection {
            message: rejected.message,
            record: rejected.record,
            reason: rejected.reason.clone(),
        });
        let outcome = Committed {
            rows: rows.iter().map(RecordBatch::num_rows).sum(),
            rejected: letters.iter().map(|l| l.rejected.records).sum(),
            rejections: rejections.collect(),
            ignored,
            duplicate: false,
            bytes: share.bytes(),
        };
        Self { origin, rows, letters, outcome, share, reply }
    }

    /// Rows and rejected records.
    pub(crate) fn records(&self) -> usize {
        self.outcome.rows + self.outcome.rejected
    }

    /// Says in the log that another process writes the batch. It isn't acknowledged. Always true.
    fn is_lost(&self) -> bool {
        let Origin { input, id, .. } = &*self.origin;
        tracing::info!(%input, id, "a batch is left to the process that has taken over its input");
        true
    }

    /// Acknowledges the batch and gives its memory back.
    fn settle(self, duplicate: bool) {
        let rows = if duplicate { 0 } else { self.outcome.rows };
        // First, so that a sender told its batch is committed finds room for the next one.
        drop(self.share);
        self.reply.send(Committed { rows, duplicate, ..self.outcome });
    }
}

/// A batch whose rows are in the table, and whose sender waits for the rules.
struct InTable {
    batch: Ready,
    duplicate: bool,
    /// Its id, if the table had it already. The rows it has are those of the time before.
    known_as: Option<String>,
}

/// Writes flushes, one at a time.
#[derive(Debug)]
pub(crate) struct Committer {
    pub pipeline: String,
    /// `buffer.commit_per_batch_id`.
    pub commit_per_batch_id: bool,
    pub destination: Arc<dyn Destination>,
    pub dead_letters: Arc<DeadLetters>,
    pub steps: Arc<Steps>,
    pub counters: Arc<Counters>,
}

impl Committer {
    /// Commits `batches`, in order of arrival, and acknowledges each. Writes that fail are tried
    /// again until they work: nothing is given up, and meanwhile the pipeline fills and refuses new
    /// batches. Errs with the reason if they never can; the batches left aren't acknowledged.
    pub(crate) async fn commit(&self, mut batches: Vec<Ready>) -> Result<(), String> {
        let flush = format!("{}/flush/{}", self.pipeline, uuid::Uuid::new_v4());
        let claims = batches.iter().enumerate().filter_map(|(i, b)| Some((i, b.origin.claim.clone()?))).collect();
        let lost = self.lost(claims).await?;
        let mut position = 0..;
        batches.retain(|batch| !position.next().is_some_and(|i| lost.contains(&i)) || !batch.is_lost());
        self.write_dead_letters(&flush, &mut batches).await?;
        add(&self.counters.ignored, batches.iter().map(|b| b.outcome.ignored).sum());

        let (with_rows, without): (Vec<_>, Vec<_>) = batches.into_iter().partition(|b| b.outcome.rows > 0);
        for batch in without {
            batch.settle(false);
        }
        let mut committed = vec![];
        let appended = self.append_all(self.groups(&flush, with_rows), &mut committed).await;
        // What is in the table is looked at and acknowledged, also if nothing can follow it.
        self.watch(committed).await?;
        appended
    }

    /// Appends `groups`. Adds the batches to `committed` that are in the table then and have to wait
    /// for the rules; the others are acknowledged.
    async fn append_all(&self, mut groups: Vec<Group>, committed: &mut Vec<InTable>) -> Result<(), String> {
        while !groups.is_empty() {
            let rest = groups.split_off(groups.len().min(self.destination.parts_per_append()));
            self.append(groups, committed).await?;
            groups = rest;
        }
        Ok(())
    }

    /// Looks for what the rules are about in `committed`, and then acknowledges it. That includes
    /// batches that were in the table already: the process that committed them may have ended before
    /// it got to this.
    async fn watch(&self, mut committed: Vec<InTable>) -> Result<(), String> {
        let rules = self.steps.current().rules.clone();
        if let Some(rules) = rules.filter(|_| !committed.is_empty()) {
            committed.sort_by_key(|one| one.batch.origin.received_at);
            let mut parts: BTreeMap<&str, Vec<&InTable>> = BTreeMap::new();
            for one in &committed {
                parts.entry(one.batch.origin.partition.as_deref().unwrap_or(WHOLE)).or_default().push(one);
            }
            for (part, committed) in parts {
                let part = Arc::<str>::from(part);
                let rows = Arc::<[RecordBatch]>::from(self.as_stored(&rules, &part, &committed).await?);
                let watched = self.persist("store what the rules found", || {
                    let (rules, part, rows) = (rules.clone(), part.clone(), rows.clone());
                    async move { rules.watch(&part, &rows).await }
                });
                let (has_events, _) = watched.await?;
                if has_events {
                    self.persist("write events", || {
                        let (rules, part) = (rules.clone(), part.clone());
                        async move { rules.publish(&part).await }
                    })
                    .await?;
                }
            }
        }
        for InTable { batch, duplicate, .. } in committed {
            batch.settle(duplicate);
        }
        Ok(())
    }

    /// The rows of `committed`, all from `part`, as they are in the table. Those of a batch that it had already are
    /// read there, but only if the rules haven't seen them: that takes some requests for each batch, and most batches
    /// that are sent again got as far as the rules the first time.
    async fn as_stored(
        &self,
        rules: &Arc<Rules>,
        part: &Arc<str>,
        committed: &[&InTable],
    ) -> Result<Vec<RecordBatch>, String> {
        let mut rows: Vec<Arc<[RecordBatch]>> = committed.iter().map(|one| one.batch.rows.clone().into()).collect();
        let known: Vec<usize> = (0..committed.len()).filter(|i| committed[*i].known_as.is_some()).collect();
        if rules.look_at_rows() && !known.is_empty() {
            let sent: Arc<[_]> = known.iter().map(|i| rows[*i].clone()).collect();
            let are_new = self.persist("read the rules' state", || {
                let (rules, part, sent) = (rules.clone(), part.clone(), sent.clone());
                async move { rules.are_new(&part, &sent).await }
            });
            let (are_new, _) = are_new.await?;
            for i in known.into_iter().zip(are_new).filter_map(|(i, is_new)| is_new.then_some(i)) {
                let Some(id) = committed[i].known_as.as_deref().map(Arc::<str>::from) else { continue };
                let received_at = committed[i].batch.origin.received_at;
                let read = self.persist("read a batch that was committed before", || {
                    let (table, rules, id, sent) =
                        (self.destination.clone(), rules.clone(), id.clone(), rows[i].clone());
                    async move {
                        let stored = table.rows(&id).await?;
                        Ok(rules.as_stored(&sent, stored.as_deref(), received_at))
                    }
                });
                rows[i] = read.await?.0.into();
            }
        }
        Ok(rows.iter().flat_map(|rows| rows.iter().cloned()).collect())
    }

    /// `batches` by the id they are appended under: each batch the client named under its own, and
    /// neighbours without one together. They stay in the order of arrival. Where no insertion time
    /// says which copy of a row is the last, or records brought the same one, the last commit does.
    fn groups(&self, flush: &str, batches: Vec<Ready>) -> Vec<Group> {
        let (mut groups, mut together) = (vec![], vec![]);
        for batch in batches {
            if let Some(id) = batch.origin.id.as_deref().filter(|_| self.commit_per_batch_id) {
                let key = batch_key(&self.pipeline, &batch.origin.input, id);
                if !together.is_empty() {
                    groups.push(Group::new(format!("{flush}/{}", groups.len()), std::mem::take(&mut together)));
                }
                groups.push(Group { has_id: true, ..Group::new(key, vec![batch]) });
            } else {
                together.push(batch);
            }
        }
        if !together.is_empty() {
            groups.push(Group::new(format!("{flush}/{}", groups.len()), together));
        }
        groups
    }

    /// Appends `groups` in one commit, leaving out those already in the table.
    async fn append(&self, mut groups: Vec<Group>, committed: &mut Vec<InTable>) -> Result<(), String> {
        while !groups.is_empty() {
            let parts: Arc<[Part]> = groups.iter().map(|g| g.part.clone()).collect();
            let claims: Arc<[_]> = groups.iter().enumerate().filter_map(|(i, g)| Some((i, g.claim()?))).collect();
            let appended = self.persist("append rows", || {
                let (destination, steps) = (self.destination.clone(), self.steps.clone());
                let (parts, claims) = (parts.clone(), claims.clone());
                async move {
                    // Right before, since what is found here is only true for as long as nothing stands still.
                    let lost = lost(&claims).await?;
                    if lost.is_empty() { append_to(&*destination, &steps, &parts).await.map(Ok) } else { Ok(Err(lost)) }
                }
            });
            let appended = match appended.await? {
                (Ok(appended), uncertain) => (appended, uncertain),
                (Err(lost), _) => {
                    let mut position = 0..;
                    groups.retain(|group| {
                        let lost = position.next().is_some_and(|i| lost.contains(&i));
                        !(lost && group.batches.iter().all(Ready::is_lost))
                    });
                    continue;
                }
            };
            // Before anyone is told: a sender may go on with records for the table's new columns.
            // What is committed is acknowledged also if nothing can follow it.
            let followed = follow(&*self.destination, &self.steps).await.map_err(|why| self.stop(why));
            match appended {
                (Appended::Written(_), _) => {
                    add(&self.counters.commits, 1);
                    groups.drain(..).for_each(|g| self.is_in(g, In::Written, committed));
                }
                // An earlier attempt of ours whose outcome wasn't known had landed.
                (Appended::AllKnown(_), true) => {
                    add(&self.counters.commits, 1);
                    groups.drain(..).for_each(|g| self.is_in(g, In::Landed, committed));
                }
                (Appended::AllKnown(_), false) => groups.drain(..).for_each(|g| self.is_in(g, In::Before, committed)),
                (Appended::SomeKnown(ids), _) => {
                    let (known, new): (Vec<_>, Vec<_>) = groups.into_iter().partition(|g| ids.contains(&g.part.id));
                    if known.is_empty() {
                        return Err(self.stop(format!("the table knows {ids:?}, none of which were in the append")));
                    }
                    for group in known {
                        self.is_in(group, In::Before, committed);
                    }
                    groups = new;
                }
            }
            followed?;
        }
        Ok(())
    }

    /// Which of `claims` don't hold any more.
    async fn lost(&self, claims: Vec<(usize, Arc<dyn Claim>)>) -> Result<Vec<usize>, String> {
        let claims: Arc<[_]> = claims.into();
        let lost = self.persist("find out whether a batch is still this process's", || {
            let claims = claims.clone();
            async move { lost(&claims).await }
        });
        Ok(lost.await?.0)
    }

    /// `group` is in the table. Without rules, that is all its senders wait for.
    fn is_in(&self, group: Group, how: In, committed: &mut Vec<InTable>) {
        let has_rules = self.steps.current().rules.is_some();
        let duplicate = how == In::Before;
        // It may have been another process whose attempt landed.
        let known_as = (group.has_id && how != In::Written).then_some(group.part.id);
        for batch in group.batches {
            if duplicate {
                add(&self.counters.duplicates, 1);
            } else {
                add(&self.counters.rows, batch.outcome.rows);
            }
            if has_rules {
                committed.push(InTable { batch, duplicate, known_as: known_as.clone() });
            } else {
                batch.settle(duplicate);
            }
        }
    }

    async fn write_dead_letters(&self, flush: &str, batches: &mut [Ready]) -> Result<(), String> {
        let letters = batches.iter_mut().flat_map(|b| std::mem::take(&mut b.letters)).collect();
        for (i, letters) in parts(letters, LETTERS_PER_APPEND).into_iter().enumerate() {
            let (id, letters) = (format!("{flush}/{i}"), Arc::<[Letter]>::from(letters));
            self.persist("write dead letters", || {
                let (table, letters, id) = (self.dead_letters.clone(), letters.clone(), id.clone());
                async move { table.write(&id, &letters).await }
            })
            .await?;
            add(&self.counters.rejected, letters.iter().map(|l| l.rejected.records).sum());
        }
        Ok(())
    }

    /// The pipeline ends with `why`: known before the senders of its batches learn that it ended.
    fn stop(&self, why: String) -> String {
        self.counters.stop(&why);
        why
    }

    /// Runs `attempt` until it works, or errs if it never will. Also returns whether an attempt
    /// before that one ended without its outcome being known.
    async fn persist<T, F>(&self, what: &str, attempt: impl Fn() -> F) -> Result<(T, bool), String>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, AppendError>> + Send + 'static,
    {
        let (mut retry, mut uncertain) = (self.counters.retry(what), false);
        loop {
            match on_blocking_thread(attempt()).await {
                Some(Ok(done)) => return Ok((done, uncertain)),
                Some(Err(AppendError::Never(why))) => {
                    self.counters.failed();
                    return Err(self.stop(format!("can't {what}: {why}")));
                }
                Some(Err(AppendError::Retry(e))) => {
                    uncertain |= matches!(e, timelake::Error::CommitUnknown(_));
                    retry.after(e).await;
                }
                None => {
                    uncertain = true;
                    retry.after("it panicked").await;
                }
            }
        }
    }
}

/// What the table remembers the batch `id` by: the pipeline's and the input's own, so another one can
/// use the same id. Their names have no `/`, so two batches never share a key, and none has that of a
/// flush. A key of another form has to begin with a character that names can't have.
fn batch_key(pipeline: &str, input: &str, id: &str) -> String {
    format!("{pipeline}/{input}/batch/{id}")
}

/// The positions of the claims that don't hold any more.
async fn lost(claims: &[(usize, Arc<dyn Claim>)]) -> Result<Vec<usize>, AppendError> {
    let mut lost = vec![];
    for (position, claim) in claims {
        if !claim.holds().await.map_err(timelake::Error::from)? {
            lost.push(*position);
        }
    }
    Ok(lost)
}

/// Appends `parts`. Another attempt may find another table than this one did, so whether the
/// configuration works with that one is checked first.
async fn append_to(destination: &dyn Destination, steps: &Steps, parts: &[Part]) -> Result<Appended, AppendError> {
    let appended = destination.append(parts).await;
    if matches!(appended, Err(AppendError::Retry(_))) {
        follow(destination, steps).await.map_err(AppendError::Never)?;
    }
    appended
}

/// Reads batches into the schema that the table has now, from the next one on.
async fn follow(destination: &dyn Destination, steps: &Steps) -> Result<(), String> {
    match destination.table() {
        Some(table) => steps.follow(&table).await,
        None => Ok(()),
    }
}

/// How the rows of a batch came into the table.
#[derive(Clone, Copy, PartialEq, Eq)]
enum In {
    /// With this append.
    Written,
    /// With an attempt whose outcome wasn't known.
    Landed,
    /// With an earlier delivery.
    Before,
}

/// The batches appended under one id.
#[derive(Debug)]
struct Group {
    part: Part,
    /// Whether the id is that of its only batch, so that another process can have appended it.
    has_id: bool,
    batches: Vec<Ready>,
}

impl Group {
    fn new(id: String, batches: Vec<Ready>) -> Self {
        let rows = batches.iter().flat_map(|b| b.rows.iter().cloned()).collect();
        Self { part: Part { id, rows }, has_id: false, batches }
    }

    /// The claim on it. A batch that has one has an id too, and is alone.
    fn claim(&self) -> Option<Arc<dyn Claim>> {
        self.batches.iter().find_map(|batch| batch.origin.claim.clone())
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

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// Two batches with one key would be one batch to the table, and the second would be lost.
    #[test]
    fn different_batches_have_different_keys() {
        let names = ["p", "a", "flush", "batch", "p.a", "-"];
        let ids = ["1", "/", "", "batch/1", "a/batch/1", "flush/1", "a/batch/batch/1"];
        let mut keys = HashSet::new();
        for (pipeline, input) in names.iter().flat_map(|p| names.iter().map(move |i| (p, i))) {
            for id in ids {
                let key = batch_key(pipeline, input, id);
                // A flush has a random id here, which is never this word.
                let (_, rest) = key.split_once('/').unwrap();
                assert!(rest.strip_prefix("flush/").is_none_or(|rest| rest.starts_with("batch/")), "{key}");
                assert!(keys.insert(key), "{pipeline} {input} {id}");
            }
        }
    }
}
