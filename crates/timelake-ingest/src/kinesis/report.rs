//! What a process that reads a stream says of it: how far the table is, in the metrics, and in the log what
//! somebody has to look at.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::follow::Settings;
use super::positions::{Clock, State};
use super::reading::{Reading, time};
use super::stream::Stream;
use crate::stats::StreamStatus;

/// How often the log says something again that lasts.
const SAY_AGAIN: Duration = Duration::from_secs(600);
/// How long something has to last before the log says it: a call can fail now and then, and a process that
/// begins finds old records.
const SAY_FIRST: Duration = Duration::from_secs(60);
/// For how long nothing of a shard may come into the table, besides the time that is set for a batch and for
/// a read. A shard without records counts as read as soon as it has said so.
const STALLED: Duration = Duration::from_secs(600);
/// How often it is looked how far the table is. With many shards, an answer comes far more often.
const EVERY: Duration = Duration::from_secs(1);

/// When the log may say something again.
#[derive(Debug)]
struct Say(Instant);

impl Say {
    fn now(&mut self) -> bool {
        let now = Instant::now();
        let due = self.0 <= now;
        if due {
            self.0 = now + SAY_AGAIN;
        }
        due
    }
}

/// Reports how far one stream is, for as long as this process reads it.
#[derive(Debug)]
pub(super) struct Reporter {
    settings: Settings,
    clock: Clock,
    status: Arc<StreamStatus>,
    /// For each shard, until when (ms) the table has it, and since when that is so.
    since: BTreeMap<String, (i64, Instant)>,
    /// Why this process couldn't read any shard before. That holds until one answers.
    cut_off: Option<String>,
    next: Instant,
    late: Say,
    failing: Say,
    stalled: Say,
}

impl Reporter {
    pub(super) fn new(settings: Settings, clock: Clock, status: Arc<StreamStatus>, cut_off: Option<String>) -> Self {
        let now = Instant::now();
        let [late, failing, stalled] = [now + SAY_FIRST, now, now].map(Say);
        Self { settings, clock, status, since: BTreeMap::new(), cut_off, next: now, late, failing, stalled }
    }

    /// Waits until it is time for the next report.
    pub(super) fn due(&self) -> impl Future<Output = ()> + use<> {
        tokio::time::sleep_until(self.next)
    }

    /// Shows how far the table is, if it is time for that. What was read of a shard is there, unless `is_open` says
    /// that some of it is still on its way.
    pub(super) fn report<S: Stream>(&mut self, reading: &Reading<S>, state: &State, is_open: impl Fn(&str) -> bool) {
        let now = Instant::now();
        if now < self.next {
            return;
        }
        self.next = now + EVERY;
        let positions: BTreeMap<_, _> = reading
            .positions()
            .filter_map(|(id, position, more)| {
                Some((&**id, if more || is_open(id) { state.shards.get(id)? } else { position }))
            })
            .collect();
        let until = |(id, position): (&&str, &&_)| {
            // Of one that has to wait for others nothing is missing, until all of those are in the table.
            let position: &super::positions::Position = position;
            let before = || reading.came_from(id).into_iter().filter_map(|before| positions.get(before));
            let waits = position.waits && before().any(|before| !before.ended);
            let before = before().map(|before| before.complete_until).max().filter(|_| position.waits);
            (!position.ended && !waits).then(|| ((*id).to_string(), position.complete_until.max(before.unwrap_or(0))))
        };
        let complete_until: BTreeMap<_, _> = positions.iter().filter_map(until).collect();

        self.warn_if_late(&complete_until, reading.known().kept.retention);
        let failing = reading.failing().filter(|(.., time)| *time >= SAY_FIRST);
        if let Some((what, problem, time)) = failing
            && self.failing.now()
        {
            let time = Duration::from_secs(time.as_secs());
            tracing::error!(input = %self.settings.name, "can't read {what} for {time:?} now: {problem}; trying again");
        }
        let stalled = self.stalled(&complete_until);
        if let Some(shard) = stalled.first()
            && self.stalled.now()
        {
            let why = if is_open(shard) { "its records are on their way".into() } else { reading.why(shard) };
            tracing::error!(
                input = %self.settings.name,
                "nothing of {} shards gets into the table, such as {shard}, which it has until {}: {why}",
                stalled.len(),
                time(complete_until[*shard]),
            );
        }
        if reading.has_read() {
            self.cut_off = None;
        }
        let stalled = stalled.len();
        let mut now = self.status.lock();
        (now.connected, now.stalled, now.complete_until) = (reading.is_connected(), stalled, complete_until);
        let failing = failing.map(|(what, problem, _)| format!("can't read {what}: {problem}"));
        now.failing = failing.or_else(|| self.cut_off.clone());
    }

    /// Says so when the table is so far behind that records may be lost soon.
    fn warn_if_late(&mut self, complete_until: &BTreeMap<String, i64>, retention: i64) {
        let last = complete_until.iter().min_by_key(|(_, until)| **until);
        match last.filter(|(_, until)| **until < self.clock.now().saturating_sub(retention / 2)) {
            Some((shard, until)) if self.late.now() => tracing::error!(
                input = %self.settings.name,
                "the table has records of {shard} only until {}, and the stream deletes them after {:?}: more than \
                 half of that has passed",
                time(*until),
                Duration::from_millis(retention.unsigned_abs()),
            ),
            Some(_) => {}
            None => self.late.0 = self.late.0.min(Instant::now() + SAY_FIRST),
        }
    }

    /// The shards of which nothing has come into the table for too long, whatever the reason is.
    fn stalled<'c>(&mut self, complete_until: &'c BTreeMap<String, i64>) -> Vec<&'c str> {
        let now = Instant::now();
        let limit = STALLED + self.settings.max_age + self.settings.pace.every;
        self.since.retain(|shard, _| complete_until.contains_key(shard));
        let mut stalled = vec![];
        for (shard, until) in complete_until {
            let since = self.since.entry(shard.clone()).or_insert((*until, now));
            if since.0 != *until {
                *since = (*until, now);
            } else if since.1.elapsed() >= limit {
                stalled.push(&**shard);
            }
        }
        stalled
    }
}
