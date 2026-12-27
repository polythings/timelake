//! Committing a flush: dead letters first, then the rows, then what the rules find in them, then the
//! acknowledgements. A crash between any two of these leaves batches unacknowledged, never
//! acknowledged and missing.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use timelake::arrow::array::RecordBatch;
use timelake::{BatchId, BatchNumber};
use tokio::runtime::Handle;
use tokio::sync::oneshot;

use crate::dead_letter::{DeadLetters, Letter, parts};
use crate::destination::{AppendError, Appended, Destination, Part};
use crate::gauge::Share;
use crate::prepare::Steps;
use crate::receipt::{Committed, Rejection, Reply};
use crate::rules::{Rules, WHOLE};
use crate::stats::{Counters, Timer, add};
use crate::target::Target;

/// How many reasons an acknowledgement carries; the dead-letter table has all of them.
const REJECTIONS_LISTED: usize = 20;

/// About how many bytes of dead letters go into one append.
const LETTERS_PER_APPEND: usize = 512 << 20;

/// How many batches are read from the table at the same time.
const READS: usize = 8;

/// How many ids this process keeps of batches that it has shown to the rules.
const SEEN: usize = 10_000;

/// Where a batch came from.
#[derive(Clone, Debug, Default)]
pub(crate) struct Origin {
    pub input: Arc<str>,
    pub id: Option<String>,
    /// The part of the source, if it has parts.
    pub partition: Option<String>,
    /// Which one of its input's batches it is, if that numbers them.
    pub number: Option<u64>,
    /// When the source got its first record and its last one, if that is known.
    pub arrived: Option<(DateTime<Utc>, DateTime<Utc>)>,
    /// When it arrived (µs).
    pub received_at: i64,
    pub claim: Option<Arc<dyn Claim>>,
}

impl Origin {
    /// Why the rules don't look at anything of the batch: the table has rows of it, and no rows are left here.
    fn unseen(&self, is_too_large: bool) -> String {
        let Self { input, id, arrived, .. } = self;
        let why = if is_too_large {
            "it takes more memory by now than a batch may (limits.max_held_bytes)"
        } else {
            "no rows are made of it any more"
        };
        let arrived = arrived.map(|(first, last)| format!(", whose records arrived from {first:?} to {last:?}"));
        format!(
            "the rules don't look at batch {:?} of input {input:?}{}: it was sent again, {why}, and nobody can tell \
             which rows of the table are its own: its commit had other batches, too, or isn't in the table's history \
             any more. If the rules hadn't seen it the first time, events are missing",
            id.as_deref().unwrap_or_default(),
            arrived.unwrap_or_default()
        )
    }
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
    /// Set if nothing was read, since the batch is too large and can come in parts: see [`Batch`](crate::Batch).
    pub unread: Option<Arc<AtomicBool>>,
    /// What its rows fit.
    read_into: Arc<Target>,
}

impl Ready {
    pub(crate) fn new(
        origin: Arc<Origin>,
        rows: Vec<RecordBatch>,
        letters: Vec<Letter>,
        ignored: usize,
        share: Share,
        reply: Reply,
        read_into: Arc<Target>,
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
        Self { origin, rows, letters, outcome, share, reply, unread: None, read_into }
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

    /// Has its sender send the batch again, to be read into the table's new schema.
    fn give_back(self) {
        drop(self.share);
        self.reply.give_back();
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
    /// The id that its rows were appended under.
    id: Arc<str>,
    /// Whether that is the id it came with, and of this batch only.
    has_id: bool,
    how: In,
}

/// The ids of the batches that this process has shown to the rules last. A source sends a batch again if it had no
/// answer, and that is mostly soon.
#[derive(Debug, Default)]
pub(crate) struct Seen(Mutex<Ids>);

/// Ids, and the order in which they came.
type Ids = (HashSet<Arc<str>>, VecDeque<Arc<str>>);

impl Seen {
    fn has(&self, id: &str) -> bool {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).0.contains(id)
    }

    fn add(&self, id: &Arc<str>) {
        let (ids, order) = &mut *self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if ids.insert(id.clone()) {
            order.push_back(id.clone());
        }
        if let Some(oldest) = order.pop_front_if(|_| ids.len() > SEEN) {
            ids.remove(&oldest);
        }
    }
}

/// Writes flushes, one at a time.
#[derive(Debug)]
pub(crate) struct Committer {
    pub pipeline: String,
    pub destination: Arc<dyn Destination>,
    pub dead_letters: Arc<DeadLetters>,
    pub steps: Arc<Steps>,
    pub counters: Arc<Counters>,
    pub seen: Seen,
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
        let newest = with_rows.iter().map(|batch| batch.origin.received_at).max();
        self.prepare(&with_rows).await?;
        let mut committed = self.with_rows_before(without).await?;
        let appended = self.append_all(self.groups(&flush, with_rows), &mut committed).await;
        if let Some(newest) = newest.filter(|_| appended.is_ok()) {
            // Batches are committed in the order in which they arrived.
            self.counters.committed_until.fetch_max(newest, Ordering::Release);
        }
        // What is in the table is looked at and acknowledged, also if nothing can follow it.
        self.watch(committed).await?;
        appended
    }

    /// Lets the rules store what was before the rows of `batches`, if nobody has yet.
    async fn prepare(&self, batches: &[Ready]) -> Result<(), String> {
        let Some(rules) = self.steps.current().rules.clone() else { return Ok(()) };
        let parts: BTreeSet<Arc<str>> =
            batches.iter().map(|batch| batch.origin.partition.as_deref().unwrap_or(WHOLE).into()).collect();
        for part in parts.into_iter().filter(|part| rules.is_unprepared(part)) {
            self.persist_for_rules("store what the rules know before the first rows", || {
                let (rules, part) = (rules.clone(), part.clone());
                async move { rules.prepare(&part).await }
            })
            .await?;
        }
        Ok(())
    }

    /// Acknowledges `batches`, of which no rows are left, unless they are too large to be read. Returns those that the
    /// table has rows of: the processors left them in when the batch came the first time, and the rules may not have
    /// seen them.
    async fn with_rows_before(&self, batches: Vec<Ready>) -> Result<Vec<InTable>, String> {
        let rules = self.steps.current().rules.clone();
        let look = rules.is_some_and(|rules| rules.look_at_rows());
        // One that is too large now was not when it came the first time, if the table has it.
        let asks = |batch: &Ready, id: &str| (look && !self.seen.has(id)) || batch.unread.is_some();
        let ids = batches.iter().map(|batch| self.key(batch).filter(|id| asks(batch, id)));
        let ids: Vec<_> = ids.collect();
        let named = batches.iter().zip(&ids).filter_map(|(batch, id)| Some(self.batch_id(batch, id.as_ref()?)));
        let asked: Arc<[BatchId]> = named.collect();
        let took = &self.counters.judging;
        let mut known = if asked.is_empty() { vec![] } else { self.known(asked, Some(took)).await? }.into_iter();
        let mut there = vec![];
        for (batch, id) in batches.into_iter().zip(ids) {
            let seen = look && self.key(&batch).is_some_and(|id| self.seen.has(&id));
            let found = id.is_some() && known.next() == Some(true);
            if seen || found {
                add(&self.counters.duplicates, 1);
            }
            if let Some(id) = id.filter(|_| found) {
                there.push(InTable { batch, id, has_id: true, how: In::Before });
            } else if let Some(too_large) = batch.unread.as_ref().filter(|_| !seen) {
                // Its sender sees this before it learns that there is no answer.
                too_large.store(true, Ordering::Release);
            } else {
                batch.settle(seen);
            }
        }
        Ok(there)
    }

    /// Which of the batches the table has. The time counts for `step`, if it is about one.
    async fn known(&self, batches: Arc<[BatchId]>, step: Option<&Timer>) -> Result<Vec<bool>, String> {
        let found = self.persist_timed("look for batches that were committed before", || {
            let (table, batches) = (self.destination.clone(), batches.clone());
            async move { table.known(&batches).await }
        });
        let (found, _, took) = found.await?;
        if let Some(step) = step {
            step.add(took);
        }
        Ok(found)
    }

    /// Appends `groups`. Adds the batches to `committed` that are in the table then and have to wait
    /// for the rules; the others are acknowledged.
    async fn append_all(&self, mut groups: Vec<Group>, committed: &mut Vec<InTable>) -> Result<(), String> {
        while !groups.is_empty() {
            // Rules can need the rows of one batch again, as the table has them ([`Self::as_stored`]), and the table
            // doesn't tell the batches of one append apart.
            let has_rules = self.steps.current().rules.as_ref().is_some_and(|rules| rules.look_at_rows());
            let at_once = if has_rules { 1 } else { self.destination.parts_per_append() };
            let rest = groups.split_off(groups.len().min(at_once));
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
            // As they arrived. Until here, batches that the table had rows of are in front of those just written.
            committed.sort_by_key(|one| one.batch.origin.received_at);
            let mut parts: BTreeMap<&str, Vec<&InTable>> = BTreeMap::new();
            for one in &committed {
                parts.entry(one.batch.origin.partition.as_deref().unwrap_or(WHOLE)).or_default().push(one);
            }
            for (part, committed) in parts {
                let part = Arc::<str>::from(part);
                let rows = self.as_stored(&rules, &committed).await?;
                // One that the rules have seen already has no rows here. If a rule fails now, that isn't about it.
                let with_rows = committed.iter().zip(&rows).filter(|(_, rows)| rows.iter().any(|b| b.num_rows() > 0));
                let mut ids: Vec<_> = with_rows.map(|(one, _)| one.id.clone()).collect();
                ids.sort_unstable();
                ids.dedup();
                let ids = Arc::<[_]>::from(ids);
                let rows: Arc<[RecordBatch]> = rows.into_iter().flatten().collect();
                let watched = self.persist_for_rules("store what the rules found", || {
                    let (rules, part, rows, ids) = (rules.clone(), part.clone(), rows.clone(), ids.clone());
                    async move { rules.watch(&part, &rows, &ids).await }
                });
                let (has_events, _) = watched.await?;
                if has_events {
                    self.persist_for_rules("write events", || {
                        let (rules, part) = (rules.clone(), part.clone());
                        async move { rules.publish(&part).await }
                    })
                    .await?;
                }
                // Also if a rule failed on it: its state remembers that, and keeps the rows.
                committed.iter().filter(|one| one.has_id).for_each(|one| self.seen.add(&one.id));
            }
        }
        for InTable { batch, how, .. } in committed {
            batch.settle(how == In::Before);
        }
        Ok(())
    }

    /// The rows of each of `committed` as they are in the table. Those of a batch that it had already are read there:
    /// what the processors make of the batch now can be something else, so only the table can tell whether the rules
    /// have seen them. That takes some requests for each batch, but not for those that this process has shown to the
    /// rules.
    async fn as_stored(&self, rules: &Arc<Rules>, committed: &[&InTable]) -> Result<Vec<Vec<RecordBatch>>, String> {
        // The futures are created up front so the returned future stays `Send`.
        let rows: Vec<_> = committed.iter().map(|one| self.rows_of(rules, one)).collect();
        stream::iter(rows).buffered(READS).try_collect().await
    }

    async fn rows_of(&self, rules: &Arc<Rules>, one: &InTable) -> Result<Vec<RecordBatch>, String> {
        // It may have been another process whose attempt landed.
        if !one.has_id || one.how == In::Written {
            return Ok(one.batch.rows.clone());
        }
        if self.seen.has(&one.id) {
            return Ok(vec![]);
        }
        let (sent, received_at) = (Arc::<[_]>::from(one.batch.rows.clone()), one.batch.origin.received_at);
        let read = self.persist_for_rules("read a batch that was committed before", || {
            let (table, rules, id, sent) = (self.destination.clone(), rules.clone(), one.id.clone(), sent.clone());
            async move {
                let stored = table.rows(&id).await?;
                Ok((stored.is_some(), rules.as_stored(&sent, stored.as_deref(), received_at)))
            }
        });
        let (is_known, rows) = read.await?.0;
        if !is_known && one.batch.outcome.rows == 0 {
            tracing::warn!(pipeline = %self.pipeline, "{}", one.batch.origin.unseen(one.batch.unread.is_some()));
            add(&self.counters.rule_unknown_batches, 1);
        }
        Ok(rows)
    }

    /// What the table knows `batch` by, if it came with an id.
    fn key(&self, batch: &Ready) -> Option<Arc<str>> {
        let Origin { input, id, .. } = &*batch.origin;
        id.as_deref().map(|id| batch_key(&self.pipeline, input, id).into())
    }

    /// What the table is told of `batch`, whose [key](Self::key) this is.
    fn batch_id(&self, batch: &Ready, key: &str) -> BatchId {
        let Origin { input, number, .. } = &*batch.origin;
        let number = number.map(|number| BatchNumber { of: numbered(&self.pipeline, input), number });
        BatchId { id: key.into(), number }
    }

    /// `batches` by the id they are appended under: each batch the client named under its own, and
    /// neighbours without one together. They stay in the order of arrival. Where no insertion time
    /// says which copy of a row is the last, or records brought the same one, the last in this order does.
    fn groups(&self, flush: &str, batches: Vec<Ready>) -> Vec<Group> {
        let (mut groups, mut together) = (vec![], vec![]);
        for batch in batches {
            if let Some(key) = self.key(&batch) {
                if !together.is_empty() {
                    let id = format!("{flush}/{}", groups.len());
                    groups.push(Group::new(id.into(), std::mem::take(&mut together)));
                }
                groups.push(Group { has_id: true, ..Group::new(self.batch_id(&batch, &key), vec![batch]) });
            } else {
                together.push(batch);
            }
        }
        if !together.is_empty() {
            groups.push(Group::new(format!("{flush}/{}", groups.len()).into(), together));
        }
        groups
    }

    /// Appends `groups` in one commit, leaving out those already in the table.
    async fn append(&self, mut groups: Vec<Group>, committed: &mut Vec<InTable>) -> Result<(), String> {
        // Whether an attempt may have landed whose outcome isn't known. It had all of these groups, and those besides
        // that are left to another process since.
        let mut uncertain = false;
        let mut refused = None;
        // Before the claims are looked at: this can take as long as a merge.
        self.destination.keeps_up().await;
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
            let (appended, not_known) = appended.await?;
            uncertain |= not_known;
            let appended = match appended {
                Ok(appended) => appended,
                Err(lost) => {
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
                Appended::Written(_) => {
                    add(&self.counters.commits, 1);
                    groups.drain(..).for_each(|g| self.is_in(g, In::Written, committed));
                }
                // An earlier attempt of ours whose outcome wasn't known had landed.
                Appended::AllKnown(_) if uncertain => {
                    add(&self.counters.commits, 1);
                    groups.drain(..).for_each(|g| self.is_in(g, In::Landed, committed));
                }
                Appended::AllKnown(_) => groups.drain(..).for_each(|g| self.is_in(g, In::Before, committed)),
                Appended::SomeKnown(ids) => {
                    let (known, new): (Vec<_>, Vec<_>) = groups.into_iter().partition(|g| ids.contains(&g.part.id.id));
                    if known.is_empty() {
                        return Err(self.stop(format!("the table knows {ids:?}, none of which were in the append")));
                    }
                    for group in known {
                        self.is_in(group, In::Before, committed);
                    }
                    groups = new;
                }
                Appended::Unfit => {
                    // Before anyone sends them again.
                    followed.clone()?;
                    let batches = |groups: &[Group]| groups.iter().map(|group| group.batches.len()).sum::<usize>();
                    let before = batches(&groups);
                    groups = self.give_back(groups, uncertain, committed).await?;
                    if batches(&groups) == before {
                        let refused = refused.get_or_insert_with(|| self.counters.retry("append rows"));
                        refused.after("the table's schema was another one for a moment").await;
                    }
                }
            }
            followed?;
        }
        Ok(())
    }

    /// Has those batches of `groups` sent again whose rows don't fit the table's new schema, and returns the others. Read
    /// into that schema, a record is judged like every other. Nothing is kept here that it could be read from. A group
    /// that is in the table isn't sent again: an attempt whose outcome isn't known may have landed before the change.
    async fn give_back(
        &self,
        groups: Vec<Group>,
        uncertain: bool,
        committed: &mut Vec<InTable>,
    ) -> Result<Vec<Group>, String> {
        let known = self.known(groups.iter().map(|group| group.part.id.clone()).collect(), None).await?;
        let target = self.steps.current().target.clone();
        let batches = groups.iter().flat_map(|group| &group.batches);
        // What was read into this schema fits it. So a batch comes again only after another change.
        let before =
            batches.map(|batch| if Arc::ptr_eq(&batch.read_into, &target) { vec![] } else { batch.rows.clone() });
        let before: Arc<[Vec<RecordBatch>]> = before.collect();
        let taken = self.persist("look which rows fit the table's new schema", || {
            let (target, before) = (target.clone(), before.clone());
            async move {
                Ok(before.iter().map(|rows| rows.iter().try_for_each(|rows| target.takes(rows))).collect::<Vec<_>>())
            }
        });
        let mut taken = taken.await?.0.into_iter();
        let (mut fit, mut returned, mut reason) = (vec![], vec![], None);
        for (mut group, is_known) in groups.into_iter().zip(known) {
            let taken: Vec<_> = taken.by_ref().take(group.batches.len()).collect();
            if is_known {
                self.is_in(group, if uncertain { In::Landed } else { In::Before }, committed);
                continue;
            }
            let mut batches = vec![];
            for (batch, taken) in std::mem::take(&mut group.batches).into_iter().zip(taken) {
                if let Err(why) = taken {
                    reason.get_or_insert(why);
                    returned.push(batch);
                } else {
                    batches.push(batch);
                }
            }
            if !batches.is_empty() {
                fit.push(Group { has_id: group.has_id, ..Group::new(group.part.id, batches) });
            }
        }
        if let Some(why) = reason {
            tracing::warn!(
                pipeline = %self.pipeline, batches = returned.len(),
                "the table's schema has changed, and batches that were read before don't fit it: {why}. They have to be \
                 sent again"
            );
            add(&self.counters.returned, returned.len());
            returned.into_iter().for_each(Ready::give_back);
        }
        Ok(fit)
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
        let id = Arc::<str>::from(group.part.id.id);
        for batch in group.batches {
            if how == In::Before {
                add(&self.counters.duplicates, 1);
            } else {
                add(&self.counters.rows, batch.outcome.rows);
            }
            if has_rules {
                committed.push(InTable { batch, id: id.clone(), has_id: group.has_id, how });
            } else {
                batch.settle(how == In::Before);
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
        let (done, uncertain, _) = self.persist_timed(what, attempt).await?;
        Ok((done, uncertain))
    }

    /// The same for work of the rules on a batch. Its time is [`Spent::judging`](crate::Spent::judging).
    async fn persist_for_rules<T, F>(&self, what: &str, attempt: impl Fn() -> F) -> Result<(T, bool), String>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, AppendError>> + Send + 'static,
    {
        let (done, uncertain, took) = self.persist_timed(what, attempt).await?;
        self.counters.judging.add(took);
        Ok((done, uncertain))
    }

    /// Like [`Self::persist`]. Also returns how long the attempt took that worked.
    async fn persist_timed<T, F>(&self, what: &str, attempt: impl Fn() -> F) -> Result<(T, bool, Duration), String>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, AppendError>> + Send + 'static,
    {
        let (mut retry, mut uncertain) = (self.counters.retry(what), false);
        loop {
            match on_blocking_thread(attempt()).await {
                Some(Ok(done)) => return Ok((done, uncertain, retry.took())),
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
                    retry.after("it panicked".to_string()).await;
                }
            }
        }
    }
}

/// What the table remembers the batch `id` by: the pipeline's and the input's own, so another one can
/// use the same id. Their names have no `/`, so two batches never share a key, and none has that of a
/// flush. A key of another form has to begin with a character that names can't have.
pub(crate) fn batch_key(pipeline: &str, input: &str, id: &str) -> String {
    format!("{pipeline}/{input}/batch/{id}")
}

/// Whose batches the table counts: those of an input of a pipeline. Neither name has a `/`.
pub(crate) fn numbered(pipeline: &str, input: &str) -> String {
    format!("{pipeline}/{input}")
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
    fn new(id: BatchId, batches: Vec<Ready>) -> Self {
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

    #[test]
    fn a_batch_that_the_rules_can_not_look_at_is_named() {
        let batch = Origin { input: "events".into(), id: Some("7".into()), ..Origin::default() };
        let why = batch.unseen(false);
        assert!(why.starts_with(r#"the rules don't look at batch "7" of input "events": it was sent again, no rows"#));
        let times = DateTime::from_timestamp_millis(0).zip(DateTime::from_timestamp_millis(1_500));
        let why = Origin { arrived: times, ..batch }.unseen(true);
        let arrived = "whose records arrived from 1970-01-01T00:00:00Z to 1970-01-01T00:00:01.500Z: it was sent again";
        assert!(why.contains(arrived) && why.contains("limits.max_held_bytes"), "{why}");
    }

    #[test]
    fn the_last_ids_are_kept() {
        let seen = Seen::default();
        let ids: Vec<Arc<str>> = (0..SEEN + 2).map(|n| n.to_string().into()).collect();
        for id in &ids[..SEEN] {
            seen.add(id);
        }
        // One that comes again takes no place of another.
        seen.add(&ids[1]);
        assert!(ids[..SEEN].iter().all(|id| seen.has(id)));
        for (forgotten, id) in ids[SEEN..].iter().enumerate() {
            seen.add(id);
            assert!(!seen.has(&ids[forgotten]) && ids[forgotten + 1..=SEEN + forgotten].iter().all(|id| seen.has(id)));
        }
    }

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
