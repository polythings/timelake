//! Since when a stream has its records.
//!
//! How long it keeps them can be changed, and what it has deleted by then stays deleted. So what it says
//! today doesn't tell what it had deleted yesterday. That is known from the looks at it, which add up and are
//! stored with the positions. Where they leave it open, the stream is asked for a record that was read before: if
//! that is still there, all that came after it is, too, in every shard. If nothing tells, all that it can have deleted
//! counts as deleted, so that no loss is without a report.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::positions::{Clock, From};
use super::stream::{Description, Problem, Stream, millis};

/// How far the clock of a machine can be from the stream's. Records that the stream deletes this soon
/// count as deleted, and how far a shard was read is known only up to this if the clock says it.
pub(super) const CLOCKS_DIFFER: Duration = Duration::from_secs(10);
/// How far two looks can be apart so that nobody can have told the stream to keep its records for a shorter time and
/// for a longer one again in between: each of these takes it a while.
const UNSEEN: Duration = Duration::from_secs(60);

/// What a stream says of itself.
#[derive(Clone, Debug)]
pub(super) struct Described {
    pub stream: Description,
    /// When it was asked, and when the answer was there (ms).
    pub between: (i64, i64),
}

impl Described {
    pub(super) async fn by(stream: &impl Stream, clock: &Clock) -> Result<Self, Problem> {
        let asked_at = clock.now();
        let stream = stream.describe().await?;
        Ok(Self { stream, between: (asked_at, clock.now()) })
    }
}

/// What is known of the records that a stream has deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Kept {
    /// What arrived before this time (ms) is deleted.
    pub since: i64,
    /// What arrived from `since` until this time (ms) can be deleted, too: the stream can have kept its records for a
    /// shorter time while nobody looked.
    pub perhaps_since: i64,
    /// How long it kept its records (ms) when somebody looked last.
    pub retention: i64,
    /// When that was (ms).
    pub looked_at: i64,
}

/// Records that the stream has deleted, if there were any.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Lost {
    /// They arrived between these times (ms).
    pub times: (i64, i64),
    /// Whether it has deleted all of these for certain.
    pub certain: bool,
}

impl Kept {
    /// What the first look at a stream says. Nobody has asked for what it had deleted before.
    pub(super) fn first(look: &Described) -> Self {
        let retention = millis(look.stream.retention);
        let since = look.between.0.saturating_sub(retention);
        Self { since, perhaps_since: since, retention, looked_at: look.between.0 }
    }

    /// What the first look says at a stream that comes after another one. All of its records count, and nobody has seen
    /// what it was told since it was made.
    pub(super) fn of_the_next(look: &Described) -> Self {
        Self { looked_at: look.stream.created_at, ..Self::first(look) }
    }

    /// What is known after one more look.
    pub(super) fn after(self, look: &Described) -> Self {
        let retention = millis(look.stream.retention);
        let since = self.since.max(look.between.0.saturating_sub(retention));
        // Until it was told to keep its records for longer, it went on deleting them after the shorter time. That can
        // have been a moment ago.
        let was_seen = look.between.0 - self.looked_at <= millis(UNSEEN);
        let shortest = if was_seen { self.retention } else { millis(look.stream.shortest_retention) };
        let perhaps_since = if retention > shortest { look.between.1 - shortest } else { since };
        let perhaps_since = self.perhaps_since.max(perhaps_since);
        Self { since, perhaps_since, retention, looked_at: look.between.0 }
    }

    /// What is known once the stream has a record that arrived at `time` (ms). It deletes by age, whatever the shard
    /// is.
    fn has(self, time: i64) -> Self {
        let perhaps_since = self.perhaps_since.min(time - millis(CLOCKS_DIFFER)).max(self.since);
        Self { perhaps_since, ..self }
    }

    /// What is deleted of a shard that was read until `time` (ms).
    pub(super) fn lost_after(&self, time: i64) -> Vec<Lost> {
        let [since, perhaps_since] =
            [self.since, self.perhaps_since].map(|since| since.saturating_add(millis(CLOCKS_DIFFER)));
        let certain = Lost { times: (time, since), certain: true };
        let perhaps = Lost { times: (time.max(since), perhaps_since), certain: false };
        [certain, perhaps].into_iter().filter(|lost| lost.times.0 < lost.times.1).collect()
    }
}

/// What the last look at a stream has shown.
#[derive(Clone, Debug)]
pub(super) struct Known {
    pub stream: Description,
    pub kept: Kept,
}

impl Known {
    /// Whether the stream can have deleted what arrived after `time` (ms), whatever it was told.
    pub(super) fn can_have_deleted(&self, time: i64, now: i64) -> bool {
        time < self.latest_deleted(now)
    }

    fn latest_deleted(&self, now: i64) -> i64 {
        now.saturating_sub(millis(self.stream.shortest_retention)).saturating_add(millis(CLOCKS_DIFFER))
    }

    /// What is lost of a shard that the stream has deleted as a whole, and that was read until `time` (ms). It can have
    /// been closed before that: only what the stream doesn't keep for certain is lost for certain.
    pub(super) fn whole_after(&self, time: i64, now: i64) -> Lost {
        let lost = self.kept.lost_after(time);
        let latest = lost.last().map_or_else(|| self.latest_deleted(now), |lost| lost.times.1);
        Lost { times: (time, latest.max(time)), certain: lost.first().is_some_and(|lost| lost.certain) }
    }
}

/// Where a shard is to be read on.
#[derive(Clone, Debug)]
pub(super) struct Place {
    pub from: From,
    /// Until when (ms) it was read.
    pub read_until: i64,
    /// When the last record that was read had arrived (ms), if there was one.
    pub last_at: i64,
    /// The last record that was read of another shard, and arrived before `read_until`.
    pub other: Option<LastRead>,
}

/// The last record that was read of a shard.
#[derive(Clone, Debug)]
pub(super) struct LastRead {
    pub shard: String,
    pub sequence_number: String,
    /// When it had arrived (ms).
    pub at: i64,
}

/// Looks at a stream for all who have to know what it has deleted. An account has only some calls for that
/// per second, so those who wait for one share it.
#[derive(Debug)]
pub(super) struct Looks<S> {
    stream: Arc<S>,
    /// The id of the stream that somebody reads.
    of: String,
    clock: Clock,
    known: Mutex<Known>,
    /// When the last look began. Locked while there is one.
    began: tokio::sync::Mutex<Option<Instant>>,
}

impl<S: Stream> Looks<S> {
    pub(super) fn new(stream: Arc<S>, clock: Clock, known: Known) -> Self {
        let of = known.stream.id.clone();
        Self { stream, of, clock, known: Mutex::new(known), began: tokio::sync::Mutex::default() }
    }

    fn lock(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What is known by now.
    pub(super) fn known(&self) -> Known {
        self.lock().clone()
    }

    /// Whether there is another stream under the name by now.
    pub(super) fn is_replaced(&self) -> bool {
        self.lock().stream.id != self.of
    }

    /// A pointer to a place in a shard. Another stream refuses a sequence number of this one, but has a place for any
    /// time. Whoever read on from there would take its records for ones of this stream.
    pub(super) async fn pointer(&self, shard: &str, from: &From) -> Result<String, Problem> {
        let pointer = self.stream.pointer(shard, from).await?;
        self.now().await?;
        if self.is_replaced() { Err(Problem::NoShard) } else { Ok(pointer) }
    }

    /// What a look says that began after this call did.
    pub(super) async fn now(&self) -> Result<Known, Problem> {
        let called = Instant::now();
        let mut last = self.began.lock().await;
        if last.is_none_or(|began| began < called) {
            let began = Instant::now();
            let look = Described::by(&*self.stream, &self.clock).await?;
            let mut known = self.lock();
            // Another stream of the same name has nothing to do with what was known.
            let same = look.stream.id == known.stream.id;
            let kept = if same { known.kept.after(&look) } else { Kept::first(&look) };
            *known = Known { stream: look.stream, kept };
            *last = Some(began);
        }
        Ok(self.known())
    }

    /// What the stream had deleted of `shard` behind `place` by the time that an answer came with the records from
    /// there on. It is only looked for after that, or it could be deleted in between.
    pub(super) async fn lost(&self, shard: &str, place: &Place) -> Result<Vec<Lost>, Problem> {
        if !self.known().can_have_deleted(place.read_until, self.clock.now()) {
            return Ok(vec![]);
        }
        let last = if let From::After(last) = &place.from { Some(last) } else { None };
        if let Some(last) = last
            && self.stream.has(shard, last).await?
        {
            let mut known = self.lock();
            known.kept = known.kept.has(place.last_at);
            return Ok(vec![]);
        }
        let known = self.now().await?;
        if self.is_replaced() {
            return Err(Problem::NoShard);
        }
        let mut lost = known.kept.lost_after(place.read_until);
        let deleted = known.kept.perhaps_since.saturating_add(millis(CLOCKS_DIFFER));
        if lost.is_empty() && last.is_some() && place.last_at >= deleted {
            // By all that was seen, it would still be there. So the stream kept its records for a shorter time
            // meanwhile.
            let latest = known.latest_deleted(self.clock.now());
            lost.push(Lost { times: (place.read_until, latest.max(place.read_until)), certain: false });
        }
        if let Some(LastRead { shard, sequence_number, at }) = place.other.as_ref().filter(|_| !lost.is_empty()) {
            match self.stream.has(shard, sequence_number).await {
                Ok(true) => {
                    let mut known = self.lock();
                    known.kept = known.kept.has(*at);
                    lost.clear();
                }
                Ok(false) | Err(Problem::NoShard) => {}
                Err(problem) => return Err(problem),
            }
        }
        Ok(lost)
    }

    /// Whether the stream has deleted `shard` as a whole. Only for one that can be old enough: a list can miss
    /// one that is new.
    pub(super) async fn is_gone(&self, shard: &str, from: &From) -> Result<bool, Problem> {
        match self.stream.pointer(shard, from).await {
            Ok(_) => Ok(false),
            Err(Problem::NoShard) => Ok(true),
            Err(problem) => Err(problem),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: i64 = 3_600_000;

    fn look(at: i64, hours: u64) -> Described {
        let stream = Description {
            id: "s".into(),
            created_at: 0,
            retention: Duration::from_hours(hours),
            shortest_retention: Duration::from_hours(24),
        };
        Described { stream, between: (at * HOUR, at * HOUR + 1_000) }
    }

    /// The hours from which on, and until which, records are lost for certain and perhaps.
    fn lost(kept: Kept, after: i64) -> Vec<(i64, i64, bool)> {
        let hours = |lost: Lost| (lost.times.0 / HOUR, lost.times.1 / HOUR, lost.certain);
        kept.lost_after(after * HOUR).into_iter().map(hours).collect()
    }

    #[test]
    fn what_was_deleted_stays_deleted() {
        let first = Kept::first(&look(1_000, 24));
        assert_eq!((lost(first, 970), lost(first, 977)), (vec![(970, 976, true)], vec![]));
        // Nothing has changed for two days.
        let later = first.after(&look(1_048, 24));
        assert_eq!((lost(later, 1_000), later.has(1_000 * HOUR)), (vec![(1_000, 1_024, true)], later));
        // It was raised at some time in these two days: at once, or only now.
        let raised = first.after(&look(1_048, 168));
        assert_eq!(lost(raised, 970), [(970, 976, true), (976, 1_024, false)]);
        assert_eq!((lost(raised, 1_000), lost(raised, 1_025)), (vec![(1_000, 1_024, false)], vec![]));
        // A record that is still there says that it was raised before this one was old enough.
        assert_eq!((lost(raised.has(990 * HOUR), 1_000), lost(raised.has(0), 977)), (vec![], vec![]));
        assert_eq!(lost(raised.has(990 * HOUR), 980), [(980, 990, false)]);
        // Somebody looks at once, and sees that nothing more was deleted.
        assert_eq!(lost(raised.after(&look(1_048, 168)), 1_000), [(1_000, 1_024, false)]);
        // Nobody looks for days. It can have been lowered and raised again.
        assert_eq!(lost(raised.after(&look(1_100, 168)), 1_000), [(1_000, 1_076, false)]);
        assert_eq!(lost(raised.after(&look(1_200, 168)), 1_000), [(1_000, 1_032, true), (1_032, 1_176, false)]);
        // It is lowered, which applies at once, and raised again.
        let lowered = raised.after(&look(1_048, 48));
        assert_eq!(lost(lowered, 990), [(990, 1_000, true), (1_000, 1_024, false)]);
        let lowered = lowered.after(&look(1_048, 24));
        assert_eq!(lost(lowered.after(&look(1_048, 168)), 1_000), [(1_000, 1_024, true), (1_024, 1_024, false)]);
    }

    #[test]
    fn of_a_shard_that_is_deleted_everything_is_lost() {
        let known = |kept| Known { stream: look(0, 24).stream, kept };
        let raised = Kept::first(&look(1_000, 24)).after(&look(1_048, 168));
        let hours = |after: i64| {
            let Lost { times, certain } = known(raised).whole_after(after * HOUR, 1_048 * HOUR);
            (times.0 / HOUR, times.1 / HOUR, certain)
        };
        assert_eq!([hours(970), hours(975)], [(970, 1_024, true), (975, 1_024, true)]);
        // The stream may have kept what came after that, and nobody knows whether the shard had anything then.
        assert_eq!([hours(1_000), hours(1_030)], [(1_000, 1_024, false), (1_030, 1_030, false)]);
    }
}
