//! In which order the rollups of a table are refreshed, and what each may take of a limit (spec 27).

use std::time::{Duration, Instant};

use timelake_format::maintain::MaintainOptions;

use super::{
    Creation, Definition, Limits, ROWS_AT_ONCE, Reflects, Refresh, RefreshOf, Refreshed, RollupRefresh, Share, Table,
    TableName, begin_record, due, lacks_from, listed, names, property, refreshed_at, search_for, unsure,
    update_properties,
};
use crate::changes::Search;
use crate::error::Error;
use crate::table::LiveEntry;

/// The rollups that come before the one that has waited longest get one part of this many of a limit.
const PARTS_OF_LIMIT: u32 = 2;

/// Refreshes the rollups of `raw` (`opts` picks which), all that can be. A listed name that is no rollup of `raw` any
/// more is skipped. With [`RollupRefresh::Due`], a rollup that lacks rows of `expired`, the files that retention is
/// about to drop, is due as well, unless it is only refreshed on request.
///
/// `opts.max_values` and `opts.max_refresh_time` are limits for all of them together. Only a single bucket that has more
/// is computed nevertheless, once its rollup has waited longest, and what [`super::to_write`] can't leave for later.
pub(crate) async fn refresh_all(raw: &Table, opts: &MaintainOptions, expired: &[LiveEntry]) -> Refreshed {
    if opts.rollups == RollupRefresh::Never {
        return Refreshed::default();
    }
    let rollups = to_refresh(raw, opts, expired).await;
    if rollups.is_empty() {
        return Refreshed::default();
    }
    // Once for all, before a refresh can replace the buckets that show what an earlier release dropped.
    let looked = if rollups.iter().any(|r| r.unsure) { begin_record(raw).await } else { Ok(None) };
    let has_record = looked.is_ok();
    let done = Refreshed { recorded: looked.unwrap_or_default(), ..Refreshed::default() };
    let raw = done.recorded.as_ref().map_or(raw, |r| &r.table).clone();
    let search = search_for(&raw, rollups.iter().filter_map(|r| r.def.as_ref()));
    let has_limit = opts.max_values.is_some() || opts.max_refresh_time.is_some();
    let begun_at = chrono::Utc::now().timestamp_millis();
    let (begun, each) = (Instant::now(), rollups.iter().map(|_| Refresh::default()).collect());
    let run =
        Run { raw, has_record, search, has_limit, begun, begun_at, left: opts.max_values, spent: false, each, done };
    run.refresh(&rollups, opts.max_refresh_time).await
}

/// A rollup for [`refresh_all`] to refresh.
struct Outdated {
    /// `None` if it can't be read.
    def: Option<Definition>,
    /// When this process last saw a refresh of it that wrote buckets, or one that didn't get that far (ms since the epoch).
    last: i64,
    /// It has no buckets since two refreshes of it in a row failed, were killed, or are at it.
    failed: bool,
    name: TableName,
    mode: RollupRefresh,
    /// Its refresh has to know what the raw table dropped, which isn't recorded.
    unsure: bool,
}

/// The rollups of `raw` that [`refresh_all`] refreshes, narrowest buckets first: a wider rollup is then computed from
/// an up-to-date narrower one. Those that failed twice in a row come last, so that they take nothing that others need, and the one that
/// was tried last is the last of them: if it kills the process each time, the others still have their turns.
async fn to_refresh(raw: &Table, opts: &MaintainOptions, expired: &[LiveEntry]) -> Vec<Outdated> {
    let rollups = names(raw).map(|name| async move {
        let (def, last_chance, unsure) = match listed(raw, raw.lake().table(&name).await) {
            Ok(rollup) => {
                let (t, def) = rollup?;
                let last_chance =
                    t.contract().rollup_refresh_interval.is_some() && lacks_from(raw, (&t, &def), expired).is_some();
                let unsure = unsure(raw, &t, def.width).await.unwrap_or(true);
                (Some(def), last_chance, unsure)
            }
            // The refresh finds out what is wrong with it.
            Err(_) => (None, !expired.is_empty(), false),
        };
        let mode = if last_chance { RollupRefresh::Always } else { opts.rollups };
        let now = mode != RollupRefresh::Due || due(raw, &name, opts.turns.as_ref());
        let known = raw.lake().known(&name).map(|(_, rollup)| rollup);
        let tried = known.as_ref().map(Tried::of).unwrap_or_default();
        let last = known.as_ref().map_or(0, refreshed_at).max(tried.at);
        now.then_some(Outdated { def, last, failed: tried.times > 1, name, mode, unsure })
    });
    let mut rollups: Vec<_> = futures::future::join_all(rollups).await.into_iter().flatten().collect();
    let width = |r: &Outdated| r.def.as_ref().map_or(i64::MAX, |def| def.width);
    let tried = |r: &Outdated| r.failed.then_some(r.last);
    rollups.sort_by(|a, b| (tried(a), width(a), &a.name).cmp(&(tried(b), width(b), &b.name)));
    rollups
}

/// What a rollup says about refreshes that began a long step, or failed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Tried {
    /// When the last one did (ms since the epoch), or 0.
    pub(super) at: i64,
    /// How many did in a row, without buckets in between.
    pub(super) times: u32,
}

impl Tried {
    pub(super) fn of(rollup: &Table) -> Self {
        let noted = |key| rollup.metadata().properties().get(key);
        let at = noted(property::ROLLUP_TRIED_AT).and_then(|at| at.parse().ok()).unwrap_or(0);
        // Not by the time of its snapshot: merging its files makes a newer one without newer buckets.
        let counts = noted(property::ROLLUP_TRIED_WITH).is_some_and(|with| *with == reflects(rollup));
        let times = noted(property::ROLLUP_TRIES).filter(|_| counts).and_then(|times| times.parse().ok());
        Self { at, times: times.unwrap_or(0) }
    }
}

/// What the snapshot of `rollup` says about its last refresh.
fn reflects(rollup: &Table) -> String {
    Reflects::KEYS.map(|key| rollup.summary_value(key).unwrap_or("none")).join(" ")
}

/// The properties of `rollup` that say that a refresh of it begins now, or failed, and how many did in a row. Any buckets
/// that come later make them void.
pub(super) fn tried_now(rollup: &Table) -> Vec<(String, String)> {
    let times = Tried::of(rollup).times.saturating_add(1);
    vec![
        (property::ROLLUP_TRIED_AT.into(), chrono::Utc::now().timestamp_millis().to_string()),
        (property::ROLLUP_TRIES.into(), times.to_string()),
        (property::ROLLUP_TRIED_WITH.into(), reflects(rollup)),
    ]
}

/// A run of [`refresh_all`].
struct Run {
    /// All of them are computed from this version, so that a wider one finds its rows in a narrower one.
    raw: Table,
    /// Whether what an earlier release dropped is recorded, or nothing has to be.
    has_record: bool,
    search: Search,
    has_limit: bool,
    begun: Instant,
    /// The same in ms since the epoch.
    begun_at: i64,
    /// What is left of the limit of values.
    left: Option<u64>,
    /// Whether any rollup has read something.
    spent: bool,
    /// What was done for each rollup.
    each: Vec<Refresh>,
    done: Refreshed,
}

impl Run {
    /// Refreshes `rollups` within `time`, in their order. A narrow one that takes the whole limit each time would keep the
    /// others from ever getting any. So the one that has waited longest has its turn after those that it is computed
    /// from had a part of the limit. It takes a step at least, and they get what it leaves.
    async fn refresh(mut self, rollups: &[Outdated], time: Option<Duration>) -> Refreshed {
        let until = time.and_then(|time| self.begun.checked_add(time));
        let readable = (0..rollups.len()).filter(|i| self.has_limit && rollups[*i].def.is_some());
        let waiting = readable.min_by_key(|i| rollups[*i].last).filter(|i| *i > 0);
        let mut next = 0;
        if let Some(waiting) = waiting {
            let whole = until;
            let until = time.and_then(|time| self.begun.checked_add(time / PARTS_OF_LIMIT));
            let kept = self.left.map(|left| left - left / u64::from(PARTS_OF_LIMIT));
            while next < waiting && (next == 0 || !self.is_over(until, kept)) {
                let values = self.left.zip(kept).map(|(left, kept)| left.saturating_sub(kept));
                self.one(rollups, next, (values, until), false).await;
                // What is computed from this one would read the raw table where this one lacks rows.
                if self.each[next].more {
                    break;
                }
                next += 1;
            }
            self.one(rollups, waiting, (self.left, whole), true).await;
        }
        for i in (next..rollups.len()).filter(|i| Some(*i) != waiting) {
            if (i > 0 || waiting.is_some()) && self.is_over(until, None) {
                self.done.more = true;
                break;
            }
            // It is also the turn of one that comes after others with nothing to do. Otherwise, a bucket above the limit
            // would never be computed.
            self.one(rollups, i, (self.left, until), !self.spent).await;
            if self.each[i].more {
                break;
            }
        }
        self.ended()
    }

    /// Whether the limit is used up, except for the values that are `kept`. Without a step yet, the time went into finding
    /// that there is nothing to do.
    fn is_over(&self, until: Option<Instant>, kept: Option<u64>) -> bool {
        self.left.is_some_and(|left| left <= kept.unwrap_or(0))
            || self.spent && until.is_some_and(|until| Instant::now() >= until)
    }

    /// Refreshes the rollup number `i` within a limit of values and of time, or by one step if it takes
    /// `one_at_least`.
    async fn one(
        &mut self,
        rollups: &[Outdated],
        i: usize,
        (values, until): (Option<u64>, Option<Instant>),
        one_at_least: bool,
    ) {
        let Outdated { name, mode, unsure, .. } = &rollups[i];
        let share = values.map(|values| Share { values, one_at_least });
        let of = RefreshOf {
            lake: self.raw.lake(),
            name,
            mode: *mode,
            search: (rollups.len() > 1).then_some(&self.search),
            limits: Limits { share, until, memory: None },
            rows_at_once: ROWS_AT_ONCE,
            creation: Creation::Others,
        };
        // One that needs to know looks again if that failed: its error says why it can't be refreshed.
        let given = (self.has_record || !unsure).then_some(&self.raw);
        let mut of_it = Refresh::default();
        let ended = of.run(given, &mut of_it).await;
        // Also the steps before one that failed.
        self.left = self.left.map(|left| left.saturating_sub(of_it.values));
        self.spent |= of_it.values > 0;
        if let Some(newer) = of_it.recorded.take() {
            self.raw = newer.table.clone();
            self.done.recorded = Some(newer.after(self.done.recorded.take()));
        }
        self.each[i] = std::mem::take(&mut self.each[i]).then(of_it);
        match ended {
            Ok(()) => {}
            // Dropped meanwhile.
            Err(Error::NotFound(_)) if matches!(listed(&self.raw, self.raw.lake().load(name).await), Ok(None)) => {}
            Err(e) => {
                self.failed(&rollups[i], &e).await;
                self.done.failed.push((name.clone(), e));
            }
        }
    }

    /// Writes down that a refresh of `rollup` failed, if it didn't when it began. After two in a row, it comes after the
    /// others in the next runs, which another process can do. If that fails, too, it goes on as before.
    async fn failed(&self, rollup: &Outdated, e: &Error) {
        // If others came first, one of them has refreshed it.
        if self.each.len() == 1 || rollup.def.is_none() || matches!(e, Error::Conflict(_)) {
            return;
        }
        if let Ok(newest) = self.raw.lake().load(&rollup.name).await
            && Tried::of(&newest).at < self.begun_at
        {
            let _ = update_properties(&newest, |newest| Ok((tried_now(newest), vec![]))).await;
        }
    }

    fn ended(self) -> Refreshed {
        let mut done = self.done;
        for Refresh { rows, by_series, skipped, lost, more, replaced, .. } in self.each {
            done.rollups += usize::from(rows > 0 || replaced);
            done.rows += rows;
            done.by_series += by_series;
            done.skipped += skipped;
            done.lost += lost;
            done.more |= more;
        }
        done
    }
}
