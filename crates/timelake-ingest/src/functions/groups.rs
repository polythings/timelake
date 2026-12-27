//! What a function remembers, group by group, and the rows that each group still needs.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use timelake::arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, new_null_array};
use timelake::arrow::compute::interleave_record_batch;
use timelake::arrow::datatypes::{FieldRef, Int64Type, SchemaRef, TimestampMicrosecondType};
use timelake::arrow::error::ArrowError;
use timelake::arrow::row::{RowConverter, SortField};

use super::shape::{Kind, OPEN, Shape, WAKE};

/// Rows out of several batches: which batch, and which of its rows.
type Place = (usize, usize);

/// The state of a new group.
const NOTHING: Place = (0, 0);

/// Batches of which only some rows are needed any more.
#[derive(Debug, Default)]
struct Batches {
    all: Vec<RecordBatch>,
    /// How many rows of each are needed.
    needed: Vec<usize>,
}

impl Batches {
    fn add(&mut self, batch: RecordBatch) -> usize {
        self.needed.push(0);
        self.all.push(batch);
        self.all.len() - 1
    }

    fn take(&self, places: &[Place], schema: &SchemaRef) -> Result<RecordBatch, ArrowError> {
        if places.is_empty() {
            return Ok(RecordBatch::new_empty(schema.clone()));
        }
        interleave_record_batch(&self.all.iter().collect::<Vec<_>>(), places)
    }

    /// Whether most of the rows in memory aren't needed.
    fn is_wasteful(&self) -> bool {
        let held: usize = self.all.iter().map(RecordBatch::num_rows).sum();
        self.all.len() > 64 || held > 10_000 && held / 2 > self.needed.iter().sum()
    }
}

/// A row that a group still needs.
#[derive(Clone, Copy, Debug)]
struct Kept {
    clock: i64,
    time: i64,
    /// Its series, for a group of several.
    series: u32,
    place: Place,
}

#[derive(Debug, Default)]
struct Group {
    /// A function's in the order in which they came, and a metric's in the order of their times.
    kept: Vec<Kept>,
    /// All rows of the table after this time are in `kept`. `None` if nobody has looked.
    complete_after: Option<i64>,
    /// When to call the function, or `i64::MAX`.
    wake: i64,
    state: Place,
}

/// A part of a call: a group with rows that the function has seen before, and those that it is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub group: usize,
    pub first: usize,
    pub new: usize,
    pub last: usize,
    /// Up to when the function is called if it has asked for that. `None` if more rows of the group follow.
    pub until: Option<i64>,
}

/// The rows of a group that are missing in memory: those after the first time, up to the second one (µs).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Missing {
    pub group: usize,
    pub after: i64,
    pub until: i64,
}

/// New rows of the groups, in the order in which a function gets them.
#[derive(Debug)]
pub(super) struct Arranged {
    /// The groups with new rows, and which rows of the batch these are.
    groups: Vec<(usize, Vec<Kept>)>,
    /// Rows that were too old when they arrived.
    pub late: usize,
    /// When the last one arrived (µs).
    pub newest: i64,
}

impl Arranged {
    /// The group with the last rows of the batch.
    pub(super) fn last_group(&self) -> Option<usize> {
        let place = |(_, rows): &&(usize, Vec<Kept>)| rows.iter().map(|row| row.place).max();
        self.groups.iter().max_by_key(place).map(|(group, _)| *group)
    }
}

#[derive(Debug)]
pub(super) struct Groups {
    shape: Arc<Shape>,
    per: Names,
    series: Names,
    all: Vec<Group>,
    states: Batches,
    rows: Batches,
    /// How much longer rows are kept than the newest one of their group needs them (µs), so that a late one finds them.
    slack: i64,
    /// From when on every row of a group comes here. `None` if the table has rows from before.
    since: Option<i64>,
}

/// The values of some columns, with a number for each of them.
#[derive(Debug)]
struct Names {
    converter: RowConverter,
    known: Vec<Box<[u8]>>,
    numbers: HashMap<Box<[u8]>, usize>,
}

impl Names {
    fn new(fields: &[FieldRef]) -> Result<Self, ArrowError> {
        let fields = fields.iter().map(|field| SortField::new(field.data_type().clone())).collect();
        Ok(Self { converter: RowConverter::new(fields)?, known: vec![], numbers: HashMap::new() })
    }

    /// The number of each of the `count` rows of `columns`. Without columns, all rows have the same one.
    fn numbers(&mut self, columns: &[ArrayRef], count: usize) -> Result<Vec<usize>, ArrowError> {
        if columns.is_empty() {
            self.known.resize(1, Box::default());
            return Ok(vec![0; count]);
        }
        let rows = self.converter.convert_columns(columns)?;
        let number = |row: timelake::arrow::row::Row<'_>| {
            if let Some(number) = self.numbers.get(row.as_ref()) {
                return *number;
            }
            let name = Box::<[u8]>::from(row.as_ref());
            self.known.push(name.clone());
            self.numbers.insert(name, self.known.len() - 1);
            self.known.len() - 1
        };
        Ok(rows.iter().map(number).collect())
    }

    fn columns(&self, numbers: impl IntoIterator<Item = usize>) -> Result<Vec<ArrayRef>, ArrowError> {
        let parser = self.converter.parser();
        self.converter.convert_rows(numbers.into_iter().map(|number| parser.parse(&self.known[number])))
    }
}

impl Groups {
    pub(super) fn new(shape: Arc<Shape>, slack: i64, since: Option<i64>) -> Result<Self, ArrowError> {
        let (per, all) = (shape.per(), shape.rows.fields());
        let (per, rest) = (&all[per.clone()], &all[per.end..]);
        let nothing = shape.state.fields().iter().map(|field| new_null_array(field.data_type(), 1)).collect();
        let mut states = Batches::default();
        // The first one is what a new group remembers.
        states.add(RecordBatch::try_new(shape.state.clone(), nothing)?);
        Ok(Self {
            per: Names::new(per)?,
            series: Names::new(rest)?,
            all: vec![],
            states,
            rows: Batches::default(),
            slack,
            since,
            shape,
        })
    }

    /// Goes on from what was stored: `names` are the columns that name each group.
    pub(super) fn restore(&mut self, names: &[ArrayRef], states: RecordBatch) -> Result<(), ArrowError> {
        let numbers = self.per.numbers(names, states.num_rows())?;
        let wakes = wakes(&states);
        let batch = self.states.add(states);
        for (row, number) in numbers.into_iter().enumerate() {
            let group = self.group(number);
            (group.state, group.wake) = ((batch, row), wakes[row]);
            self.states.needed[batch] += 1;
        }
        Ok(())
    }

    fn group(&mut self, number: usize) -> &mut Group {
        if self.all.len() <= number {
            let complete_after = self.since;
            self.all.resize_with(number + 1, || Group { wake: i64::MAX, complete_after, ..Group::default() });
        }
        &mut self.all[number]
    }

    pub(super) fn len(&self) -> usize {
        self.all.len()
    }

    /// The groups of which something is remembered.
    pub(super) fn with_state(&self) -> impl Iterator<Item = usize> {
        self.all.iter().enumerate().filter(|(_, group)| group.state != NOTHING).map(|(group, _)| group)
    }

    /// The columns whose values name a group.
    pub(super) fn per(&self) -> impl Iterator<Item = &str> {
        self.shape.told.per.iter().map(String::as_str)
    }

    /// The columns that name `groups`.
    pub(super) fn names(&self, groups: impl IntoIterator<Item = usize>) -> Result<Vec<ArrayRef>, ArrowError> {
        self.per.columns(groups)
    }

    /// What is remembered of `groups`.
    pub(super) fn states(&self, groups: impl IntoIterator<Item = usize>) -> Result<RecordBatch, ArrowError> {
        let places: Vec<_> = groups.into_iter().map(|group| self.all[group].state).collect();
        self.states.take(&places, &self.shape.state)
    }

    /// Takes over `rows` as the table has them, and puts them in order. Of two copies of a row, the last one counts
    /// for a metric, and for a function if both arrived together.
    pub(super) fn arrange(&mut self, rows: RecordBatch) -> Result<Arranged, ArrowError> {
        let per = self.shape.per();
        let groups = self.per.numbers(&rows.columns()[per.clone()], rows.num_rows())?;
        let series = self.series.numbers(&rows.columns()[per.end..], rows.num_rows())?;
        let clock = rows.column(0).as_primitive::<Int64Type>().values().clone();
        let times = rows.column(1).as_primitive::<TimestampMicrosecondType>().values().clone();
        let batch = self.rows.add(rows);
        let is_metric = self.shape.told.kind == Kind::Metric;
        let oldest = self.shape.told.max_age.filter(|_| !is_metric);
        let mut order: Vec<_> = (0..groups.len()).collect();
        let is_late = |row: &usize| oldest.is_some_and(|age| clock[*row].saturating_sub(times[*row]) > age);
        order.retain(|row| !is_late(row));
        let late = groups.len() - order.len();
        let names = &self.series.known;
        let name = |row: usize| names.get(series[row]);
        let when = |row: usize| if is_metric { (times[row], 0) } else { (clock[row], times[row]) };
        let is_copy = |a: usize, b: usize| (groups[a], when(a), series[a]) == (groups[b], when(b), series[b]);
        order.sort_by(|a, b| {
            (groups[*a], when(*a))
                .cmp(&(groups[*b], when(*b)))
                .then_with(|| name(*a).cmp(&name(*b)))
                .then_with(|| (clock[*a], a).cmp(&(clock[*b], b)))
        });
        let newest = clock.iter().copied().max().unwrap_or(i64::MIN);
        let mut arranged = Arranged { groups: vec![], late, newest };
        for (i, row) in order.iter().enumerate() {
            if order.get(i + 1).is_some_and(|next| is_copy(*row, *next)) {
                continue;
            }
            let series = u32::try_from(series[*row]).unwrap_or(u32::MAX);
            let kept = Kept { clock: clock[*row], time: times[*row], series, place: (batch, *row) };
            match arranged.groups.last_mut().filter(|(group, _)| *group == groups[*row]) {
                Some((_, rows)) => rows.push(kept),
                None => arranged.groups.push((groups[*row], vec![kept])),
            }
        }
        Ok(arranged)
    }

    /// What has to be read from the table before [`Self::enter`]: how far the function looks back from `arranged`, as
    /// far as that isn't in memory.
    pub(super) fn missing(&mut self, arranged: &Arranged) -> Vec<Missing> {
        let Some(back) = self.shape.told.recent else { return vec![] };
        let is_metric = self.shape.told.kind == Kind::Metric;
        let mut missing = vec![];
        for (number, rows) in &arranged.groups {
            let Some(first) = rows.first() else { continue };
            let group = self.group(*number);
            let from = if is_metric {
                first.time
            } else {
                // The rows that arrived first look back the furthest: those after them have a row that is as new.
                let first = rows.iter().take_while(|row| row.clock == first.clock);
                first.chain(&group.kept).map(|row| row.time).max().unwrap_or(i64::MIN)
            };
            let after = from.saturating_sub(back);
            // Nobody knows yet how new the newest row of the table is.
            let until = group.complete_after.unwrap_or(i64::MAX);
            if after < until {
                missing.push(Missing { group: *number, after, until });
            }
        }
        missing
    }

    /// Takes over rows that were read from the table, which has them already, for the groups of `missing`. Those that
    /// are `new` come with their own call.
    pub(super) fn fill(&mut self, rows: RecordBatch, missing: &[Missing], new: &Arranged) -> Result<(), ArrowError> {
        let spans: HashMap<_, _> = missing.iter().map(|one| (one.group, one)).collect();
        let new = new.groups.iter().filter(|(group, _)| spans.contains_key(group));
        let new: HashSet<_> =
            new.flat_map(|(group, rows)| rows.iter().map(|row| (*group, row.series, row.time))).collect();
        for (group, rows) in self.arrange(rows)?.groups {
            let Some(span) = spans.get(&group) else { continue };
            let is_old = |row: &Kept| !new.contains(&(group, row.series, row.time));
            let rows = rows.into_iter().filter(|row| span.after < row.time && row.time <= span.until && is_old(row));
            self.merge(group, rows.collect());
        }
        for Missing { group, after, .. } in missing {
            self.group(*group).complete_after = Some(*after);
        }
        Ok(())
    }

    /// Adds `rows` to those of a group, in their places. Returns the times of those that weren't there in the same form.
    fn merge(&mut self, group: usize, rows: Vec<Kept>) -> Vec<i64> {
        let is_metric = self.shape.told.kind == Kind::Metric;
        self.group(group);
        let names = &self.series.known;
        let place = |row: &Kept| {
            let when = if is_metric { (row.time, 0) } else { (row.clock, row.time) };
            (when, names.get(row.series as usize).map_or_default(AsRef::as_ref))
        };
        let kept = &mut self.all[group].kept;
        let mut changed = vec![];
        for row in rows {
            let at = match kept.last() {
                Some(last) if place(last) >= place(&row) => {
                    kept.binary_search_by(|other| place(other).cmp(&place(&row)))
                }
                _ => Err(kept.len()),
            };
            match at {
                // A copy that arrived earlier than the one that is here.
                Ok(at) if kept[at].clock > row.clock => continue,
                Ok(at) => {
                    self.rows.needed[kept[at].place.0] -= 1;
                    kept[at] = row;
                }
                Err(at) => kept.insert(at, row),
            }
            self.rows.needed[row.place.0] += 1;
            changed.push(row.time);
        }
        changed
    }

    /// Adds the new rows to their groups. Returns what the function is called with, of about `most` rows each time, and
    /// with the groups that it wants to be called for until `until`. More rows of the group `open` follow later.
    pub(super) fn enter(
        &mut self,
        arranged: Arranged,
        until: i64,
        open: Option<usize>,
        most: usize,
    ) -> Vec<Vec<Entry>> {
        let is_metric = self.shape.told.kind == Kind::Metric;
        let back = self.shape.told.recent.unwrap_or(0);
        let mut entries = vec![];
        for (group, rows) in arranged.groups {
            if is_metric {
                let changed = self.merge(group, rows);
                let spans = affected(&self.all[group].kept, &changed, back);
                entries.extend(spans.map(|(first, new, last)| Entry { group, first, new, last, until: None }));
                continue;
            }
            // Behind all others, also if the clock of another writer is behind.
            for row in &rows {
                self.rows.needed[row.place.0] += 1;
            }
            let kept = &mut self.group(group).kept;
            let new = kept.len();
            kept.extend(rows);
            let until = (open != Some(group)).then_some(until);
            entries.push(Entry { group, first: 0, new, last: kept.len(), until });
        }
        if !is_metric {
            let known: HashSet<_> = entries.iter().map(|entry| entry.group).chain(open).collect();
            let due = self.all.iter().enumerate();
            let due = due.filter(|(group, one)| one.wake <= until && !known.contains(group)).map(|(group, one)| {
                let last = one.kept.len();
                Entry { group, first: 0, new: last, last, until: Some(until) }
            });
            entries.extend(due.collect::<Vec<_>>());
        }
        self.cut(entries, most)
    }

    /// `entries` in calls of about `most` rows. A group with more goes on in the next one.
    fn cut(&self, entries: Vec<Entry>, most: usize) -> Vec<Vec<Entry>> {
        let (mut calls, mut call, mut size) = (vec![], vec![], 0);
        for mut entry in entries {
            loop {
                let end = self.end(&entry, most);
                let rows = end - entry.first;
                if !call.is_empty() && size + rows > most {
                    calls.push(std::mem::take(&mut call));
                    size = 0;
                }
                size += rows;
                call.push(Entry { last: end, until: entry.until.filter(|_| end == entry.last), ..entry });
                if end == entry.last {
                    break;
                }
                entry.first = self.first(&entry, end);
                entry.new = end;
                // It goes on with what is remembered after this one.
                calls.push(std::mem::take(&mut call));
                size = 0;
            }
        }
        if !call.is_empty() {
            calls.push(call);
        }
        calls
    }

    /// Where a call with `entry` ends that has about `most` new rows. Rows that arrived together stay together.
    fn end(&self, entry: &Entry, most: usize) -> usize {
        let mut end = entry.last.min(entry.new.saturating_add(most.max(1)));
        let kept = &self.all[entry.group].kept;
        while self.shape.told.kind == Kind::Function && end < entry.last && kept[end].clock == kept[end - 1].clock {
            end += 1;
        }
        end
    }

    /// The first row that is needed when the function goes on with `entry` from `new`.
    fn first(&self, entry: &Entry, new: usize) -> usize {
        let Some(back) = self.shape.told.recent else { return new };
        let kept = &self.all[entry.group].kept;
        let newest = match self.shape.told.kind {
            Kind::Metric => kept[new].time,
            Kind::Function => kept[entry.first..new].iter().map(|row| row.time).max().unwrap_or(i64::MIN),
        };
        let is_old = |row: &&Kept| row.time <= newest.saturating_sub(back);
        entry.first + kept[entry.first..new].iter().take_while(is_old).count()
    }

    /// The two batches of a call: the groups with what is remembered of them, and the rows.
    pub(super) fn call(&self, entries: &[Entry]) -> Result<[RecordBatch; 2], ArrowError> {
        let shown: Vec<_> = (0..self.shape.shown()).collect();
        let places = entries.iter().flat_map(|e| self.all[e.group].kept[e.first..e.last].iter().map(|row| row.place));
        let rows = self.rows.take(&places.collect::<Vec<_>>(), &self.shape.rows)?.project(&shown)?;
        let mut begin = 0;
        let mut bounds = [vec![], vec![], vec![]];
        for entry in entries {
            for (bounds, at) in bounds.iter_mut().zip([entry.first, entry.new, entry.last]) {
                bounds.push(i64::try_from(begin + at - entry.first).unwrap_or(i64::MAX));
            }
            begin += entry.last - entry.first;
        }
        let groups = || entries.iter().map(|entry| entry.group);
        let per = self.shape.rows.fields()[self.shape.per()].iter().map(|field| field.name().clone());
        let mut columns: Vec<(String, ArrayRef)> = per.zip(self.names(groups())?).collect();
        let states = self.states(groups())?;
        columns.extend(states.schema().fields().iter().map(|f| f.name().clone()).zip(states.columns().iter().cloned()));
        for (name, bounds) in ["_first", "_new", "_last"].into_iter().zip(bounds) {
            columns.push((name.into(), Arc::new(Int64Array::from(bounds))));
        }
        let until: Int64Array = entries.iter().map(|entry| entry.until).collect();
        columns.push(("_until".into(), Arc::new(until)));
        Ok([
            RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, column)| (name, column, true)))?,
            rows,
        ])
    }

    /// Remembers `states` of the groups of `entries`.
    pub(super) fn remember(&mut self, entries: &[Entry], states: RecordBatch) {
        let wakes = wakes(&states);
        let batch = self.states.add(states);
        for (row, entry) in entries.iter().enumerate() {
            let group = &mut self.all[entry.group];
            self.states.needed[group.state.0] = self.states.needed[group.state.0].saturating_sub(1);
            (group.state, group.wake) = ((batch, row), wakes[row]);
            self.states.needed[batch] += 1;
        }
    }

    /// Gives back the memory of what no later call needs, for the groups of `entries`.
    pub(super) fn forget<'e>(&mut self, entries: impl Iterator<Item = &'e Entry>) -> Result<(), ArrowError> {
        for entry in entries {
            let group = &mut self.all[entry.group];
            let newest = group.kept.iter().map(|row| row.time).max().unwrap_or(i64::MIN);
            let before = match self.shape.told.recent {
                Some(back) => newest.saturating_sub(back).saturating_sub(self.slack),
                None => i64::MAX,
            };
            group.complete_after = group.complete_after.map(|after| after.max(before));
            for row in group.kept.extract_if(.., |row| row.time <= before) {
                self.rows.needed[row.place.0] -= 1;
            }
        }
        if self.rows.is_wasteful() {
            let places: Vec<_> = self.all.iter().flat_map(|group| group.kept.iter().map(|row| row.place)).collect();
            let rows = self.rows.take(&places, &self.shape.rows)?;
            self.rows = Batches { needed: vec![rows.num_rows()], all: vec![rows] };
            for (row, kept) in self.all.iter_mut().flat_map(|group| &mut group.kept).enumerate() {
                kept.place = (0, row);
            }
        }
        if self.states.is_wasteful() {
            let nothing = self.states.all[0].slice(0, 1);
            let known: Vec<_> = self.with_state().collect();
            let states = self.states(known.iter().copied())?;
            self.states = Batches::default();
            self.states.add(nothing);
            let batch = self.states.add(states);
            self.states.needed[batch] = known.len();
            for (row, group) in known.into_iter().enumerate() {
                self.all[group].state = (batch, row);
            }
        }
        Ok(())
    }

    /// The first time at which the function wants to be called.
    pub(super) fn wakes_at(&self) -> Option<i64> {
        self.all.iter().map(|group| group.wake).min().filter(|wake| *wake < i64::MAX)
    }
}

fn wakes(states: &RecordBatch) -> Vec<i64> {
    debug_assert!(states.schema().field_with_name(OPEN).is_ok());
    let wakes = states.column_by_name(WAKE).and_then(|column| column.as_primitive_opt::<Int64Type>());
    let wake = |row| wakes.filter(|wakes| wakes.is_valid(row)).map_or(i64::MAX, |wakes| wakes.value(row));
    (0..states.num_rows()).map(wake).collect()
}

/// Which results change with rows of the times `changed`, if each depends on the rows of the last `back` µs. As the
/// places of the first row that is needed, of the first result, and behind the last one.
fn affected(kept: &[Kept], changed: &[i64], back: i64) -> impl Iterator<Item = (usize, usize, usize)> {
    let mut times = changed.to_vec();
    times.sort_unstable();
    let mut spans: Vec<(usize, usize)> = vec![];
    for time in times {
        let new = kept.partition_point(|row| row.time < time);
        let last = kept.partition_point(|row| row.time < time.saturating_add(back.max(1)));
        match spans.last_mut().filter(|(_, end)| new <= *end) {
            Some((_, end)) => *end = last.max(*end),
            None => spans.push((new, last)),
        }
    }
    spans.into_iter().map(move |(new, last)| {
        let since = kept[new].time.saturating_sub(back);
        (kept.partition_point(|row| row.time <= since), new, last)
    })
}
