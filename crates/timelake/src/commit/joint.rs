//! Appends that wait in the queue go into the table in one commit (spec 2).
//!
//! However fast the appends come, a table gets only so many commits a second, as each has to see the one before it. So an
//! append whose turn it is commits those that wait right behind it, too, up to the first one that doesn't fit
//! ([`Group::takes`]). Each keeps its own data files and gets an answer of its own. If the commit fails for a reason that
//! isn't about all of them, each goes on alone, at the place that it had in the queue: before those that came after it.
//!
//! The commit runs in a task of its own, as it has to go on if the caller of the append that began it gives up. That task is
//! on that append's runtime, and stops without notice if the runtime ends, or if nobody drives it any more. So the others
//! watch whether it moves ([`Seat::answer`]). If it doesn't, they leave and go on without it. They can as long as the
//! metadata of the new version isn't on its way: right before it sends that, the task looks who has left, and begins
//! again without them ([`Joint::send`]). After that, nobody can tell whether they are committed.
//!
//! All of them keep their places in the queue until they are committed, so those that go on alone still do that in their
//! order, and before the appends that came after them.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow::array::RecordBatch;
use iceberg::spec::DataFile;
use timelake_format::AutoMaintainBy;
use timelake_format::batch_ids::{BatchId, Named};
use timelake_format::maintain::Maintains;
use timelake_format::rows::merge_latest;
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep};

use super::queue::{Call, Place, STUCK_AFTER, Taken, Turn, Wait, take};
use super::{
    Attempt, Attempts, Change, CommitInfo, Outcome, Ready, SnapshotWriter, batch_ids, before_attempt, commit_with,
};
use crate::error::{Error, Result};
use crate::storage::{CommitQueue, Uploads};
use crate::table::Table;

#[cfg(test)]
mod tests;

/// The summary's property with the number of appends in a commit, if they are several.
pub(crate) const APPENDS: &str = "timelake.appends";

/// The summary's property that tells these appends apart ([`Size`]), such as `2/1,1/1x3`: the first one has the commit's
/// first two data files and its first batch, and each of the next three has one file and one batch. If a commit of several
/// appends doesn't have it, nobody can tell.
pub(crate) const APPEND_SIZES: &str = "timelake.append-sizes";

/// How many batch ids go into one commit at most: as many as one append of an ingestion has.
const MAX_BATCHES: usize = 1_000;

/// How many data files go into one commit at most. Each is an entry in the manifest that every attempt writes, and a commit
/// that takes long loses its races against other processes.
const MAX_FILES: usize = 1_000;

/// How often the task of a commit shows that it runs.
const BEAT: Duration = Duration::from_secs(1);

/// For how many times [`STUCK_AFTER`] an append whose metadata is on its way waits for a task that doesn't move.
const GIVE_UP_AFTER: u32 = 6;

/// An append whose data files are written. They may still have to be uploaded.
#[derive(Clone, Debug, Default)]
pub(crate) struct Append {
    /// The files, at least one.
    pub files: Vec<DataFile>,
    /// The newest row of each series in them, for the last-value index.
    pub latest: Option<RecordBatch>,
    /// The newest time in the rows (µs since the epoch).
    pub newest: Option<i64>,
    /// The insertion times of the rows (µs since the epoch). `None` if the table has none, or if they are many.
    pub inserted: Option<HashSet<i64>>,
    /// The time partitions that they are in.
    pub partitions: HashSet<Option<i32>>,
    /// The batches that the rows are, each once.
    pub batch_ids: Vec<BatchId>,
    /// The caller's properties for the snapshot's summary.
    pub properties: HashMap<String, String>,
    /// Whether it does the maintenance that is due.
    pub maintains: bool,
}

/// How many of a commit's data files and batches are of one append. They are in the order of the appends, in the manifest
/// and in the file with the ids.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Size {
    pub files: usize,
    pub batches: usize,
}

impl Size {
    fn of(append: &Append) -> Self {
        Self { files: append.files.len(), batches: append.batch_ids.len() }
    }

    /// The value of [`APPEND_SIZES`]: every commit writes the summaries of all snapshots anew, so it is short.
    fn write(all: &[Self]) -> String {
        let runs = all.chunk_by(|a, b| a == b).map(|run| {
            let Self { files, batches } = run[0];
            if run.len() == 1 { format!("{files}/{batches}") } else { format!("{files}/{batches}x{}", run.len()) }
        });
        runs.collect::<Vec<_>>().join(",")
    }

    /// Reads the value of [`APPEND_SIZES`], each size with the number of appends in a row that have it. `None` if it isn't
    /// one.
    pub(crate) fn read(value: &str) -> Option<Vec<(Self, usize)>> {
        let run = |run: &str| {
            let (size, appends) = run.split_once('x').unwrap_or((run, "1"));
            let (files, batches) = size.split_once('/')?;
            Some((Self { files: files.parse().ok()?, batches: batches.parse().ok()? }, appends.parse().ok()?))
        };
        value.split(',').map(run).collect()
    }
}

/// An append that is in the table, or was before.
#[derive(Debug)]
pub(crate) struct Appended {
    pub table: Table,
    pub info: CommitInfo,
    /// The time partitions whose maintenance is up to this append: those that its commit wrote to. `None` if it does none,
    /// or if another append in the same commit does it.
    pub maintains: Option<HashSet<Option<i32>>>,
}

/// Commits `append`, whose data files `data` uploads, alone or together with others that wait for their turn.
pub(crate) async fn append(table: &Table, append: Append, data: &Uploads) -> Result<Appended> {
    let mut attempts = Attempts::new(table);
    let offer = Arc::new(Offer::new(table, append, attempts.started.checked_add(attempts.limit)));
    let bytes = offer.append.files.iter().map(DataFile::file_size_in_bytes).sum();
    let mut together = table.lake().storage().commit_queue() == CommitQueue::On;
    let mut kept = None;
    loop {
        let wait = match kept.take() {
            Some(place) => Wait::At(place),
            None if together => Wait::TurnOr(&offer),
            None => Wait::Turn,
        };
        let (call, base) = take(table, bytes, data, &mut attempts, wait).await?;
        let seat = match call {
            Some(Call::Joined(seat)) => Ok(seat),
            Some(Call::Turn(turn)) if together => Joint::start(&base, turn, &offer).map_err(Some),
            Some(Call::Turn(turn)) => Err(Some(turn)),
            None => Err(None),
        };
        let mut seat = match seat {
            Ok(seat) => seat,
            Err(turn) => return Box::pin(alone(base, turn, attempts, &offer.append, data)).await,
        };
        match seat.answer().await {
            Answer::Committed(committed) => {
                let Committed { table, snapshot_id, attempts: made, index_deleted, maintains } = *committed;
                let (version, duration) = (table.version(), attempts.started.elapsed());
                let info =
                    CommitInfo { snapshot_id, version, attempts: made, duration, duplicate: false, index_deleted };
                return Ok(Appended { table, info, maintains });
            }
            Answer::Unknown(why) => return Err(Error::CommitUnknown(why)),
            Answer::Late => return Err(attempts.gave_up(table.name())),
            Answer::Alone => {
                attempts.before += seat.joint.attempts.load(Ordering::Relaxed);
                (together, kept) = (false, seat.place.take());
            }
        }
    }
}

/// Commits `append` on `base` or a later version, with nothing else.
async fn alone(
    base: Table,
    _turn: Option<Turn>,
    attempts: Attempts,
    append: &Append,
    data: &Uploads,
) -> Result<Appended> {
    let lake = base.lake().clone();
    let new = NewSnapshot::of(&base, append, &[Size::of(append)], data)?;
    let result = commit_with(base, attempts, &new.change, &new.properties, data).await.and_then(Outcome::committed);
    let nothing = !matches!(&result, Ok((_, info)) if !info.duplicate);
    if nothing && !matches!(result, Err(Error::CommitUnknown(_))) {
        // No snapshot names the file: left behind, it would only take space.
        let _ = lake.storage().delete_many(new.batch_ids.into_iter().collect()).await;
    }
    let (table, info) = result?;
    let maintains = (append.maintains && !info.duplicate).then(|| append.partitions.clone());
    Ok(Appended { table, info, maintains })
}

/// What a commit of one or several appends writes besides their data files.
struct NewSnapshot {
    change: Change,
    properties: HashMap<String, String>,
    /// The file with the ids of the batches, if they are several.
    batch_ids: Option<String>,
}

impl NewSnapshot {
    /// For a commit on `base` with `append`, which stands for several if there are several `sizes`. `data` uploads what is to be written
    /// before the commit's own files.
    fn of(base: &Table, append: &Append, sizes: &[Size], data: &Uploads) -> Result<Self> {
        let Append { files, latest, batch_ids, .. } = append.clone();
        let named = Named::new(&batch_ids, base.location(), uuid::Uuid::new_v4())?;
        let mut properties = append.properties.clone();
        properties.extend(named.properties);
        let file = match named.file {
            Some((uri, bytes)) => {
                data.put(base.lake().storage(), &uri, bytes.into())?;
                batch_ids::remember(base, &uri, &batch_ids);
                Some(uri)
            }
            None => None,
        };
        if append.maintains && base.contract().auto_maintain_by == AutoMaintainBy::OneAppend {
            properties.extend(Maintains::All.summary(append.newest));
        }
        if sizes.len() > 1 {
            properties.insert(APPENDS.into(), sizes.len().to_string());
            properties.insert(APPEND_SIZES.into(), Size::write(sizes));
        }
        Ok(Self { change: Change::Append { files, latest, batch_ids }, properties, batch_ids: file })
    }
}

/// An append as others see it that could commit it.
#[derive(Debug)]
pub(super) struct Offer {
    append: Append,
    /// The table's schema when the files were written.
    schema: i32,
    /// When its time for attempts is up. `None` if that is further away than the clock goes.
    until: Option<Instant>,
    /// Whether its data files are uploaded.
    uploaded: AtomicBool,
}

impl Offer {
    fn new(table: &Table, append: Append, until: Option<Instant>) -> Self {
        Self { append, schema: table.metadata().current_schema_id(), until, uploaded: AtomicBool::new(false) }
    }

    /// Its data files are uploaded.
    pub(super) fn set_uploaded(&self) {
        self.uploaded.store(true, Ordering::Release);
    }

    pub(super) fn uploaded(&self) -> bool {
        self.uploaded.load(Ordering::Acquire)
    }
}

/// Appends that go into one commit.
struct Group {
    /// The table's schema when their files were written.
    schema: i32,
    files: usize,
    /// The insertion times of their rows. `None` if those of one aren't known.
    inserted: Option<HashSet<i64>>,
    /// The time partitions that they are in.
    partitions: HashSet<Option<i32>>,
    batches: HashSet<String>,
    /// The inputs that number their batches.
    inputs: HashSet<String>,
    properties: HashMap<String, String>,
}

impl Group {
    fn new(first: &Arc<Offer>) -> Self {
        let mut new = Self {
            schema: first.schema,
            files: 0,
            inserted: Some(HashSet::new()),
            partitions: HashSet::new(),
            batches: HashSet::new(),
            inputs: HashSet::new(),
            properties: HashMap::new(),
        };
        new.push(&first.append);
        new
    }

    /// Takes the append in if it fits: its data files are uploaded, it was written for the same schema, its rows can't be
    /// taken for later or earlier versions of those of the others, it is no batch of the others again nor another one of the
    /// same input, it says nothing else in the summary under the same name, and the commit doesn't get too large.
    fn takes(&mut self, next: &Arc<Offer>) -> bool {
        let append = &next.append;
        let inputs = || append.batch_ids.iter().filter_map(|batch| batch.number.as_ref());
        let fits = next.uploaded()
            && self.files + append.files.len() <= MAX_FILES
            && self.batches.len() + append.batch_ids.len() <= MAX_BATCHES
            && append.batch_ids.iter().all(|batch| !self.batches.contains(&batch.id))
            && inputs().all(|number| !self.inputs.contains(&number.of))
            && append.properties.iter().all(|(name, value)| self.properties.get(name).is_none_or(|v| v == value))
            && next.schema == self.schema
            && self.is_apart_from(append);
        if fits {
            self.push(append);
        }
        fits
    }

    /// Whether nothing depends on which append is the later one, `append` or those in the group, as files of one commit
    /// don't say.
    ///
    /// Of two rows with the same series and time, the one with the later insertion time counts. If two appends can have
    /// rows whose insertion times are the same, too, or that have none, they need a commit each, unless they wrote to
    /// different time partitions, or the table has no time column.
    fn is_apart_from(&self, append: &Append) -> bool {
        let differ =
            self.inserted.as_ref().zip(append.inserted.as_ref()).is_some_and(|(all, own)| all.is_disjoint(own));
        differ || append.latest.is_none() || self.partitions.is_disjoint(&append.partitions)
    }

    fn push(&mut self, append: &Append) {
        match (&mut self.inserted, &append.inserted) {
            (Some(all), Some(own)) => all.extend(own),
            (all, _) => *all = None,
        }
        self.partitions.extend(&append.partitions);
        self.files += append.files.len();
        self.batches.extend(append.batch_ids.iter().map(|batch| batch.id.clone()));
        self.inputs.extend(append.batch_ids.iter().filter_map(|batch| Some(batch.number.as_ref()?.of.clone())));
        self.properties.extend(append.properties.clone());
    }
}

/// These appends as one, for a commit on `base`.
fn join(base: &Table, offers: &[&Offer]) -> Result<Append> {
    let latest: Vec<_> = offers.iter().filter_map(|offer| offer.append.latest.clone()).collect();
    let mut all = Append { latest: merge_latest(&base.schema(), base.contract(), &latest)?, ..Append::default() };
    for Append { files, newest, partitions, batch_ids, properties, maintains, .. } in offers.iter().map(|o| &o.append) {
        all.files.extend(files.iter().cloned());
        all.newest = all.newest.max(*newest);
        all.partitions.extend(partitions);
        all.batch_ids.extend(batch_ids.iter().cloned());
        all.properties.extend(properties.clone());
        all.maintains |= maintains;
    }
    Ok(all)
}

/// What an append hears from the commit that it was to be a part of.
#[derive(Debug)]
enum Answer {
    Committed(Box<Committed>),
    /// Nothing of it was committed: it has to do that itself. That is also how it finds out what is wrong with it, or that
    /// the table has it already.
    Alone,
    /// The same, but its time is up.
    Late,
    /// It may be committed or not.
    Unknown(String),
}

/// A commit that is in the table.
#[derive(Debug)]
struct Committed {
    table: Table,
    snapshot_id: i64,
    attempts: usize,
    /// See [`CommitInfo::index_deleted`].
    index_deleted: bool,
    /// See [`Appended::maintains`].
    maintains: Option<HashSet<Option<i32>>>,
}

/// An append's place in a commit with others.
#[derive(Debug)]
pub(super) struct Seat {
    joint: Arc<Joint>,
    number: usize,
    answer: oneshot::Receiver<Answer>,
    /// Its place in the queue, for when it has to go on alone. `None` if it has lost that.
    place: Option<Place>,
}

impl Seat {
    /// Waits for the answer. If the task that commits the append ends without one, or doesn't move, the append leaves: it
    /// goes on alone, or can't know its outcome any more.
    async fn answer(&mut self) -> Answer {
        let (mut beats, mut quiet) = (self.joint.beats(), 0);
        loop {
            tokio::select! {
                biased;
                answer = &mut self.answer => match answer {
                    Ok(answer) => return answer,
                    // The task panicked, or its runtime has ended.
                    Err(_) if self.joint.leave(self.number) => return Answer::Alone,
                    Err(_) => break,
                },
                stands_still = has_lost_its_turn(&mut self.place, &self.joint) => {
                    if stands_still && self.joint.leave(self.number) {
                        return Answer::Alone;
                    }
                    // The turn, if it is here, goes to those behind.
                    self.place = None;
                    continue;
                }
                () = sleep(STUCK_AFTER) => {}
            }
            if let Some(place) = &self.place {
                place.is_kept();
            }
            if std::mem::replace(&mut beats, self.joint.beats()) != beats {
                quiet = 0;
                continue;
            }
            quiet += 1;
            if self.joint.leave(self.number) {
                return Answer::Alone;
            }
            if quiet >= GIVE_UP_AFTER {
                break;
            }
        }
        Answer::Unknown(format!(
            "{}: another append of this process, which was committing this one with its own, has stopped",
            self.joint.table
        ))
    }
}

/// Ends when the turn comes to the `place` of an append in the commit `joint`, or if the place is gone. Those behind have
/// taken the turn from that commit then. Returns whether it stands still. Otherwise it is only slow, and the turn is for
/// those behind: the first append that finds that says so to the others, or each would hold the turn for as long.
async fn has_lost_its_turn(place: &mut Option<Place>, joint: &Joint) -> bool {
    let Some(place) = place else { return std::future::pending().await };
    if !place.has_turn().await {
        return false;
    }
    let beats = joint.beats();
    if joint.is_slow.load(Ordering::Relaxed) {
        return false;
    }
    sleep(2 * BEAT).await;
    let moves = beats != joint.beats();
    joint.is_slow.fetch_or(moves, Ordering::Relaxed);
    !moves
}

impl Drop for Seat {
    /// An append whose caller doesn't wait for it any more isn't committed, if that can still be stopped. If the metadata
    /// is on its way, it isn't part of the attempts after this one: [`Joint::begin`] finds that nobody waits. So the end of
    /// the waiting comes first.
    fn drop(&mut self) {
        self.answer.close();
        self.joint.leave(self.number);
    }
}

/// A commit of several appends, as its task and those appends see it.
#[derive(Debug, Default)]
struct Joint {
    /// The table's name.
    table: String,
    /// Goes up as long as the task runs.
    beats: AtomicU64,
    /// Whether it has lost its turn and goes on.
    is_slow: AtomicBool,
    /// How many attempts it has made.
    attempts: AtomicUsize,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The appends that aren't part of the commit any more.
    left: HashSet<usize>,
    /// Whether the metadata with the others may be in the table, or may get there.
    sent: bool,
}

/// An append in the task that commits it.
struct Member {
    offer: Arc<Offer>,
    answer: Option<oneshot::Sender<Answer>>,
    /// The number of its place in the queue.
    place: u64,
}

impl Member {
    /// Whether somebody waits for the answer.
    fn waits(&self) -> bool {
        self.answer.as_ref().is_some_and(|answer| !answer.is_closed())
    }

    /// Gives the append its answer. Returns it if nobody waits for it any more.
    fn tell(&mut self, answer: Answer) -> Option<Answer> {
        self.answer.take()?.send(answer).err()
    }
}

/// A commit that is done, with the appends in it.
struct Done {
    table: Table,
    snapshot_id: i64,
    attempts: usize,
    index_deleted: bool,
    members: Vec<usize>,
}

impl Joint {
    /// Begins to commit the append in `first`, whose `turn` it is, together with those behind it, on `base` or a later
    /// version. Returns the turn if there is none that fits.
    fn start(base: &Table, turn: Turn, first: &Arc<Offer>) -> Result<Seat, Turn> {
        if !first.uploaded() {
            return Err(turn);
        }
        let mut group = Group::new(first);
        let behind = turn.those_behind(|next| group.takes(next));
        if behind.is_empty() {
            return Err(turn);
        }
        let joint = Arc::new(Self { table: base.name().to_string(), ..Self::default() });
        let member = |number, offer, place: Place| {
            let (answer, answered) = oneshot::channel();
            let member = Member { offer, answer: Some(answer), place: place.number() };
            (Seat { joint: joint.clone(), number, answer: answered, place: Some(place) }, member)
        };
        let (own, first) = member(0, first.clone(), turn.next_place());
        let mut members = vec![first];
        for Taken { offer, call, place } in behind {
            let (seat, member) = member(members.len(), offer, place);
            // If its caller has left just now, the seat is dropped, and the append isn't part of the commit.
            let _ = call.send(Call::Joined(seat));
            members.push(member);
        }
        tokio::spawn(joint.clone().run(base.clone(), turn, members));
        Ok(own)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn beats(&self) -> u64 {
        self.beats.load(Ordering::Relaxed)
    }

    /// Takes the append with this `number` out of the commit. Returns whether nothing of it is committed then.
    fn leave(&self, number: usize) -> bool {
        let mut state = self.state();
        if !state.sent {
            state.left.insert(number);
        }
        !state.sent
    }

    /// The appends that are part of the next attempt: those that haven't left, and whose caller still waits. One that gave
    /// up while the metadata was on its way couldn't leave. Whatever was sent before isn't in the table.
    fn begin(&self, members: &[Member]) -> Vec<usize> {
        let mut state = self.state();
        state.sent = false;
        (0..members.len()).filter(|number| !state.left.contains(number) && members[*number].waits()).collect()
    }

    /// Whether the metadata with these `members` can be sent: none of them has left. From then on, none can.
    fn send(&self, members: &[usize]) -> bool {
        let mut state = self.state();
        state.sent = members.iter().all(|number| !state.left.contains(number));
        state.sent
    }

    /// Commits the `members`, and tells each how that went.
    async fn run(self: Arc<Self>, base: Table, turn: Turn, mut members: Vec<Member>) {
        let beat = async {
            loop {
                sleep(BEAT).await;
                self.beats.fetch_add(1, Ordering::Relaxed);
            }
        };
        let storage = base.lake().storage().clone();
        let mut batch_ids = None;
        let done = tokio::select! {
            done = self.commit(base, &mut members, &mut batch_ids) => done,
            () = beat => return,
        };
        let unused = match done {
            Ok(Some(done)) => {
                // They don't go on alone, so nobody has to wait for them at their places.
                turn.give_up(&done.members.iter().map(|&number| members[number].place).collect::<Vec<_>>());
                done.tell(&mut members);
                None
            }
            Err(Error::CommitUnknown(why)) => {
                for member in &mut members {
                    member.tell(Answer::Unknown(why.clone()));
                }
                None
            }
            Ok(None) | Err(_) => {
                for member in &mut members {
                    member.tell(Answer::Alone);
                }
                batch_ids
            }
        };
        drop(turn);
        if let Some(uri) = unused {
            let _ = storage.delete_many(vec![uri]).await;
        }
    }

    /// Commits those `members` that stay and that the table doesn't have. `None` if there are none. The others have their
    /// answer then. If this fails, nothing is committed, except if the outcome is unknown. `batch_ids` gets the name of the
    /// file that the last attempt has its batch ids in.
    async fn commit(
        &self,
        mut base: Table,
        members: &mut [Member],
        batch_ids: &mut Option<String>,
    ) -> Result<Option<Done>> {
        let mut attempts = Attempts { limit: Duration::MAX, ..Attempts::new(&base) };
        let mut prepared = None::<(Vec<usize>, NewSnapshot, Uploads)>;
        loop {
            let there = self.begin(members);
            if there.is_empty() {
                return Ok(None);
            }
            let known = known(&base, members, &there).await?;
            if !known.is_empty() {
                // Alone, they look at the newest version, too.
                self.dismiss(members, &known, || Answer::Alone);
                continue;
            }
            if prepared.as_ref().is_none_or(|(of, ..)| *of != there) {
                let offers: Vec<&Offer> = there.iter().map(|&number| members[number].offer.as_ref()).collect();
                let sizes: Vec<_> = offers.iter().map(|offer| Size::of(&offer.append)).collect();
                let data = Uploads::default();
                let new = NewSnapshot::of(&base, &join(&base, &offers)?, &sizes, &data)?;
                if let Some(before) = std::mem::replace(batch_ids, new.batch_ids.clone()) {
                    let _ = base.lake().storage().delete_many(vec![before]).await;
                }
                prepared = Some((there, new, data));
            }
            let Some((there, new, data)) = &prepared else { continue };
            self.attempts.store(attempts.made, Ordering::Relaxed);
            let writer = SnapshotWriter::new(&base, &new.change);
            let attempt = match writer.ready(&new.properties, data).await {
                Ok(Ready::Lost(newest)) => Ok(Attempt::Lost(newest)),
                Ok(Ready::Yes(e_tag, prepared)) if self.send(there) => writer.publish(&e_tag, *prepared).await,
                Ok(Ready::Yes(..)) => {
                    writer.discard().await;
                    continue;
                }
                Err(e) => Err(e),
            };
            match attempt {
                Ok(Attempt::Committed(table)) => {
                    let (snapshot_id, attempts, members) = (writer.snapshot_id, attempts.made, there.clone());
                    let (before, after) = (base.last_value_index(), table.last_value_index());
                    let index_deleted = new.change.lost_index(before.as_deref(), after.as_deref());
                    return Ok(Some(Done { table: *table, snapshot_id, attempts, index_deleted, members }));
                }
                Ok(Attempt::Lost(newest)) => {
                    let there = self.begin(members);
                    writer.discard().await;
                    let late =
                        |&number: &usize| members[number].offer.until.is_some_and(|until| until <= Instant::now());
                    let late: Vec<_> = there.into_iter().filter(late).collect();
                    self.dismiss(members, &late, || Answer::Late);
                    base = attempts.lost(&base, newest).await?;
                }
                Err(e @ Error::CommitUnknown(_)) => return Err(e),
                Err(e) => {
                    self.begin(members);
                    writer.discard().await;
                    return Err(e);
                }
            }
        }
    }

    /// Takes some of the `members` out of the commit, with this answer.
    fn dismiss(&self, members: &mut [Member], some: &[usize], answer: impl Fn() -> Answer) {
        self.state().left.extend(some);
        for &number in some {
            members[number].tell(answer());
        }
    }
}

/// Which of the `members` that are `there` have batches that the table has, all of them or some. An error if the table
/// can't be written.
async fn known(table: &Table, members: &[Member], there: &[usize]) -> Result<Vec<usize>> {
    let batches = |number: usize| &members[number].offer.append.batch_ids;
    let all: Vec<BatchId> = there.iter().flat_map(|&number| batches(number)).cloned().collect();
    let mut known = vec![];
    if before_attempt(table, &all).await?.any() {
        for &number in there {
            if batch_ids::known(table, batches(number)).await?.any() {
                known.push(number);
            }
        }
    }
    Ok(known)
}

impl Done {
    /// Tells the `members` that are in the commit. Of those that do maintenance, one does it, for the partitions of all, and
    /// only that one: the last one whose caller is still there, since it has waited the least.
    fn tell(self, members: &mut [Member]) {
        let Self { table, snapshot_id, attempts, index_deleted, members: there } = self;
        let mut partitions = Some(there.iter().flat_map(|&n| members[n].offer.append.partitions.clone()).collect());
        for number in there.into_iter().rev() {
            let member = &mut members[number];
            let maintains = partitions.take_if(|_| member.offer.append.maintains);
            let committed = Committed { table: table.clone(), snapshot_id, attempts, index_deleted, maintains };
            if let Some(Answer::Committed(committed)) = member.tell(Answer::Committed(Box::new(committed))) {
                partitions = partitions.or(committed.maintains);
            }
        }
    }
}
