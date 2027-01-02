//! The steps of a refresh (spec 27): each computes the buckets of a time and commits them, with a note of how far it has
//! come ([`Progress`]). So one that was stopped goes on after its last step, and queries use what is done. A step takes
//! several queries if it has much to read, so its memory doesn't depend on how much is new.
//!
//! The newest buckets come first: most queries ask for those.

use std::ops::Range;

use timelake_format::progress::{Goal, Progress};

use super::Reflects;
use super::limit::{Costs, Share};
use super::plan::{Buckets, Part, parts, work};
use super::series::Queries;
use crate::changes::Changes;
use crate::error::Result;
use crate::ranges::{FAR, Ranges, both, one};

/// Whether the steps go from the newest bucket to the oldest.
const NEWEST_FIRST: bool = true;

/// The buckets that a rollup lacks.
pub(super) enum Due {
    /// Any, since nothing tells the times of the files: all in this time are computed with one query.
    Any(Option<Range<i64>>),
    /// All series of the buckets in these times.
    Times(Ranges),
    /// Those of a table with about this many series that changed. With `true`, however many did.
    Series(Changes, usize, bool),
}

impl Due {
    /// The times, oldest first, each with the part of the work for whole buckets that it is, about.
    fn pieces(&self) -> Vec<(Range<i64>, f64)> {
        match self {
            Self::Any(_) => vec![],
            Self::Times(times) => times.iter().map(|times| (times.clone(), 1.0)).collect(),
            Self::Series(changes, series, _) => work(changes, *series),
        }
    }

    /// Whether nothing is.
    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::Any(_) => false,
            Self::Times(times) => times.is_empty(),
            Self::Series(changes, ..) => changes.is_empty(),
        }
    }
}

/// What a refresh has to do.
pub(super) struct Todo {
    /// The buckets that rows can be gone from.
    pub outdated: Ranges,
    pub due: Due,
    /// Series can be gone from other buckets, too.
    pub gone: bool,
    pub width: i64,
    /// What the times that aren't done reflect.
    pub before: Reflects,
    /// Where the refresh goes, and what is done of it.
    pub goal: Goal,
    /// The sequence number of the version that buckets are computed from.
    pub newest: i64,
}

/// How large a step may be.
#[derive(Clone, Copy, Debug)]
pub(super) struct Size {
    /// About how many values it reads, but one bucket at least. `None` for any number.
    pub values: Option<u64>,
    /// How many it may read to end between two files, if what one of them has is more than `values`.
    pub longer: u64,
    /// What is left of the caller's limit.
    pub share: Option<Share>,
}

/// The steps that are left of a refresh.
pub(super) struct Steps {
    todo: Todo,
    /// The times of what is due with the part of the work that they are, the next one last.
    pieces: Vec<(Range<i64>, f64)>,
    /// Whether there was the last.
    ended: bool,
}

/// One of them.
pub(super) struct Step {
    pub buckets: Buckets,
    /// About how many values it reads.
    pub values: u64,
    /// Whether the rollup has all rows up to the goal then.
    pub is_last: bool,
}

/// Where a refresh begins that goes to the commit `id` with this `sequence` number.
pub(super) fn start(id: i64, sequence: i64) -> Goal {
    let end = if NEWEST_FIRST { FAR } else { -FAR };
    Goal { id, sequence, from: end, until: end, first: None }
}

/// Whether steps can go on from `goal`: another version can have gone the other way.
pub(super) fn goes_on(goal: &Goal) -> bool {
    if NEWEST_FIRST { goal.until == FAR } else { goal.from == -FAR }
}

/// The times that aren't done.
pub(super) fn rest(goal: &Goal) -> Range<i64> {
    if NEWEST_FIRST { -FAR..goal.from } else { goal.until..FAR }
}

impl Steps {
    pub(super) fn of(todo: Todo) -> Self {
        let mut pieces = todo.due.pieces();
        if !NEWEST_FIRST {
            pieces.reverse();
        }
        Self { todo, pieces, ended: false }
    }

    /// The times of what is left, if anything is, and about how many values that is by `costs`.
    pub(super) fn left(&self, costs: &Costs) -> Option<(Range<i64>, u64)> {
        let start = self.pieces.iter().map(|(times, _)| times.start).min()?;
        let end = self.pieces.iter().map(|(times, _)| times.end).max()?;
        let values = self.pieces.iter().map(|(times, part)| costs.values(times, *part));
        Some((start..end, values.fold(0, u64::saturating_add)))
    }

    /// The next step. `None` if there is none, or if the caller's limit is too low for it.
    pub(super) fn next(&mut self, costs: &Costs, size: Size, queries: &Queries) -> Result<Option<Step>> {
        if self.ended {
            return Ok(None);
        }
        let Some((times, values)) = self.take(costs, size) else { return Ok(None) };
        self.ended = self.pieces.is_empty();
        let Todo { outdated, due, gone, width, before, goal, newest } = &mut self.todo;
        (goal.from, goal.until) = (goal.from.min(times.start), goal.until.max(times.end));
        let within = one(times);
        let of = |ranges: &[Range<i64>]| costs.queries(ranges, *width, queries);
        let computed = match due {
            Due::Any(range) => vec![Part::whole(range.clone())],
            Due::Times(due) => of(&both(due, &within)),
            Due::Series(changes, series, always) => parts(&changes.within(&within)?, *series, *always, of)?,
        };
        let (reflects, progress) = if self.ended {
            let newest = (goal.sequence < *newest).then_some(*newest);
            (Reflects::Snapshot { id: goal.id, sequence: goal.sequence }, Progress { goal: None, newest })
        } else {
            (*before, Progress { goal: Some(*goal), newest: Some(*newest) })
        };
        let buckets = Buckets { outdated: both(outdated, &within), computed, gone: *gone, reflects, progress };
        Ok(Some(Step { buckets, values, is_last: self.ended }))
    }

    /// Takes the times of a step from the pieces, and says about how many values they have. The last one has all the times
    /// that are left, so that buckets go that nothing is due in.
    fn take(&mut self, costs: &Costs, size: Size) -> Option<(Range<i64>, u64)> {
        let first = self.pieces.last().map(|(piece, _)| piece.clone());
        let reached = match first {
            Some(first) => {
                let end = self.reach(costs, size)?;
                Some(self.between_files(costs, size, &first, end))
            }
            None => None,
        };
        let values = reached.map_or(0, |end| self.take_to(costs, end));
        let rest = rest(&self.todo.goal);
        if self.pieces.is_empty() {
            return Some((rest, values));
        }
        let end = reached?;
        Some((if NEWEST_FIRST { end..rest.end } else { rest.start..end }, values))
    }

    /// Up to where a step of this `size` goes, whatever the files have. `None` if the caller's limit is too low for one.
    fn reach(&self, costs: &Costs, size: Size) -> Option<i64> {
        let most = size.values.unwrap_or(u64::MAX).min(size.share.map_or(u64::MAX, |share| share.values));
        let width = self.todo.width;
        let (mut reached, mut values) = (None, 0u64);
        for (piece, part) in self.pieces.iter().rev() {
            // One bucket alone can have had more.
            let mut n = costs.buckets(piece, *part, (width, NEWEST_FIRST), most.saturating_sub(values));
            if n == 0 && reached.is_none() {
                let first = costs.values(&end_of(piece, width), *part);
                n = i64::from(size.share.is_none_or(|share| share.one_at_least || first <= share.values));
            }
            if n == 0 {
                break;
            }
            let of_it = end_of(piece, n.saturating_mul(width));
            values = values.saturating_add(costs.values(&of_it, *part));
            reached = Some(if NEWEST_FIRST { of_it.start } else { of_it.end });
            if of_it != *piece {
                break;
            }
        }
        reached
    }

    /// Where a step that begins with the piece `first` and would go to `end` ends best: the next one would read a file
    /// with rows on both sides of that again. So it ends before the file, or after it if it begins in it and that isn't
    /// too much.
    fn between_files(&self, costs: &Costs, size: Size, first: &Range<i64>, end: i64) -> i64 {
        let width = self.todo.width;
        let last = self.pieces.first().map_or(end, |(piece, _)| if NEWEST_FIRST { piece.start } else { piece.end });
        if end == last {
            return end;
        }
        // With the end itself, and without the other one.
        let (taken, left) =
            if NEWEST_FIRST { (end - 1..first.end, last..end) } else { (first.start..end + 1, end..last) };
        if let Some(before) = costs.free_cut(&taken, width, !NEWEST_FIRST) {
            return before;
        }
        let after = costs.free_cut(&left, width, NEWEST_FIRST).unwrap_or(last);
        let values = self.pieces.iter().filter_map(|(piece, part)| {
            let taken = split(piece, after).0?;
            Some(costs.values(&taken, *part))
        });
        if values.fold(0, u64::saturating_add) <= size.longer { after } else { end }
    }

    /// Takes what comes before `end`, and says about how many values that is.
    fn take_to(&mut self, costs: &Costs, end: i64) -> u64 {
        let mut values = 0u64;
        while let Some((piece, part)) = self.pieces.pop() {
            let (taken, left) = split(&piece, end);
            values = values.saturating_add(taken.map_or(0, |taken| costs.values(&taken, part)));
            if let Some(left) = left {
                self.pieces.push((left, part));
                break;
            }
        }
        values
    }
}

/// The parts of `piece` that come before `at` and after it.
fn split(piece: &Range<i64>, at: i64) -> (Option<Range<i64>>, Option<Range<i64>>) {
    let at = at.clamp(piece.start, piece.end);
    let (older, newer) = (piece.start..at, at..piece.end);
    let (first, second) = if NEWEST_FIRST { (newer, older) } else { (older, newer) };
    (Some(first).filter(|r| !r.is_empty()), Some(second).filter(|r| !r.is_empty()))
}

/// The end of `piece` that comes first, `long` at most.
fn end_of(piece: &Range<i64>, long: i64) -> Range<i64> {
    if NEWEST_FIRST {
        piece.end.saturating_sub(long).max(piece.start)..piece.end
    } else {
        piece.start..piece.start.saturating_add(long).min(piece.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn steps(due: &[Range<i64>], width: i64) -> Steps {
        let due = Due::Times(due.to_vec());
        Steps::of(Todo {
            outdated: vec![0..50; 1],
            due,
            gone: false,
            width,
            before: Reflects::Nothing,
            goal: start(70, 7),
            newest: 7,
        })
    }

    /// What each step computes, and up to where it is done then, with 100 rows in each ten. All are in one file.
    fn all(steps: Steps, values: u64, share: Option<Share>) -> Vec<(Ranges, i64)> {
        let size = Size { values: Some(values), longer: 0, share };
        each(steps, &Costs::of_rows([(0..1000, 10_000)].into_iter()), size)
    }

    fn each(mut steps: Steps, costs: &Costs, size: Size) -> Vec<(Ranges, i64)> {
        let mut out = vec![];
        while let Some(step) = steps.next(costs, size, &Queries::of(u64::MAX, None)).unwrap() {
            let computed = step.buckets.computed.into_iter().filter_map(|part| part.range).collect();
            assert_eq!(step.is_last, step.buckets.progress.goal.is_none());
            out.push((computed, step.buckets.progress.goal.map_or(-FAR, |goal| goal.from)));
        }
        out
    }

    #[test]
    fn the_newest_buckets_come_first() {
        let due = [0..10, 50..60];
        assert_eq!(all(steps(&due, 1), 200, None), [(due.to_vec(), -FAR)]);
        assert_eq!(all(steps(&due, 1), 150, None), [(vec![5..10, 50..60], 5), (vec![0..5; 1], -FAR)]);
        assert_eq!(all(steps(&due, 1), 100, None), [(vec![50..60; 1], 50), (vec![0..10; 1], -FAR)]);
        // A step ends with a bucket.
        assert_eq!(all(steps(&due, 5), 170, None), [(vec![5..10, 50..60], 5), (vec![0..5; 1], -FAR)]);
        // Nothing to compute is a step too: something is to be written down.
        assert_eq!(all(steps(&[], 1), 100, None), [(vec![], -FAR)]);
    }

    #[test]
    fn a_step_ends_between_files() {
        let costs = Costs::of_rows((0..10).map(|i| (i * 20..i * 20 + 20, 200)));
        let size = |values, longer| Size { values: Some(values), longer, share: None };
        let [newest, others, rest] = [(vec![40..60; 1], 40), (vec![20..40; 1], 20), (vec![0..20; 1], -FAR)];
        // It has less than it may if it would end in a file.
        assert_eq!(each(steps(&[0..60; 1], 5), &costs, size(350, 0)), [newest.clone(), others.clone(), rest.clone()]);
        assert_eq!(each(steps(&[0..60; 1], 5), &costs, size(450, 0)), [(vec![20..60; 1], 20), rest.clone()]);
        // And more if it would begin and end in the same one, up to a point.
        assert_eq!(each(steps(&[0..60; 1], 5), &costs, size(50, 200)), [newest, others, rest]);
        let ends: Vec<_> = each(steps(&[0..60; 1], 5), &costs, size(50, 199)).iter().map(|(_, end)| *end).collect();
        assert_eq!(ends, [55, 40, 35, 20, 15, -FAR]);
        // No bucket begins where the files do.
        let of_60 = [(vec![60..120; 1], 60), (vec![0..60; 1], -FAR)];
        assert_eq!(each(steps(&[0..120; 1], 60), &costs, size(700, 0)), of_60);
    }

    #[test]
    fn a_step_has_one_bucket_at_least() {
        let each = [(vec![20..30; 1], 20), (vec![10..20; 1], 10), (vec![0..10; 1], -FAR)];
        assert_eq!(all(steps(&[0..30; 1], 10), 1, None), each);
        // Also if it is all that is due around it.
        let apart = [(vec![50..60; 1], 50), (vec![0..10; 1], -FAR)];
        assert_eq!(all(steps(&[0..10, 50..60], 10), 1, None), apart);
    }

    #[test]
    fn a_step_has_several_queries_if_one_would_read_too_much() {
        let costs = Costs::of_rows((0..100).map(|i| (i * 10..i * 10 + 10, 100)));
        let size = Size { values: Some(400), longer: 0, share: None };
        let step = steps(&[0..50; 1], 10).next(&costs, size, &Queries::of(200, None)).unwrap().unwrap();
        let queries: Ranges = step.buckets.computed.into_iter().filter_map(|part| part.range).collect();
        assert_eq!((queries, step.is_last), (vec![10..30, 30..50], false));
    }

    #[test]
    fn a_bucket_above_the_limit_of_the_caller_is_only_computed_if_it_has_to_be() {
        let share = |values, one_at_least| Some(Share { values, one_at_least });
        assert_eq!(all(steps(&[0..10; 1], 10), 1, share(99, false)), []);
        assert_eq!(all(steps(&[0..10; 1], 10), 1, share(100, false)), [(vec![0..10; 1], -FAR)]);
        assert_eq!(all(steps(&[0..10; 1], 10), 1, share(99, true)), [(vec![0..10; 1], -FAR)]);
    }

    #[test]
    fn outdated_buckets_go_with_the_step_of_their_time() {
        let costs = Costs::of_rows((0..100).map(|i| (i * 10..i * 10 + 10, 100)));
        let mut steps = steps(&[20..40; 1], 10);
        let size = Size { values: Some(100), longer: 0, share: None };
        let mut outdated = vec![];
        while let Some(step) = steps.next(&costs, size, &Queries::of(u64::MAX, None)).unwrap() {
            outdated.push(step.buckets.outdated);
        }
        assert_eq!(outdated, [vec![30..50; 1], vec![0..30; 1]]);
    }
}
