//! Creating a rollup (spec 27, #777). The raw table lists it before its first bucket is computed, so whatever stops the
//! first computation, the next refresh goes on, retention keeps the rows it lacks, and queries use what is done. One that
//! was left out of the list, by a stop between the two commits or by an earlier release, is added when a statement names
//! it. Maintenance doesn't add it: a `DROP` that was stopped leaves one like that, too.

use timelake_format::maintain::UnfinishedRollup;

use super::changed::{first_changes, since};
use super::{
    Contract, Creation, Definition, Lake, Limits, ROWS_AT_ONCE, Reflects, Refresh, RefreshOf, RollupRefresh, Table,
    TableName, begin_record, check_retention, goal_of, is_listed, names, nothing_dropped, of_table, property, refresh,
    refreshable, rollup_of, update_properties,
};
use crate::error::{Error, Result};

/// Rows per row group of a rollup with distributions, about 0.7 MB. One thread reads a row group and merges its states,
/// which takes most of a query's time: with the default of a million rows, one thread did all of it.
const DISTRIBUTION_ROW_GROUP: usize = 8 * 1024;

/// A rollup to create.
pub(crate) struct New<'a> {
    pub name: &'a TableName,
    pub def: &'a Definition,
    pub schema: &'a arrow::datatypes::Schema,
    /// For the rollup's table.
    pub opts: crate::TableOptions,
    /// Whether to compute it now, not only to define it.
    pub with_data: bool,
}

/// Creates a rollup of `raw`, adds it to the raw table's rollups, and computes it. [`Refresh::more`] is whether it still
/// lacks buckets then.
pub(crate) async fn create(raw: &Table, new: New<'_>) -> Result<Refresh> {
    let New { name, def, schema, opts, with_data } = new;
    let lake = raw.lake();
    let mut properties = opts.properties.clone();
    properties.retain(|key, _| key == property::ROLLUP_REFRESH_INTERVAL);
    let interval = Contract::from_properties(&properties)?.rollup_refresh_interval;
    check_retention(name, def.width, interval, raw.name(), raw.contract())?;
    let mut definition = def.properties()?;
    if def.has_distributions() && !opts.properties.contains_key(property::ROW_GROUP_ROWS) {
        definition.insert(property::ROW_GROUP_ROWS.into(), DISTRIBUTION_ROW_GROUP.to_string());
    }
    // Boxed, or the future of every statement has its size.
    let begun = Box::pin(begin_record(raw)).await?;
    let raw = begun.as_ref().map_or(raw, |begun| &begun.table);
    // The first rollup begins the record. If there are others, and it can't begin, the shared writer's retention adds no
    // drop to it. One that begins later can lack those that only this rollup shows. So nothing says then that all drops
    // since now are recorded.
    if raw.contract().dropped_before.is_some() || raw.contract().rollups.is_empty() {
        let last = raw.metadata().last_sequence_number();
        let created_after = raw.current_snapshot().map_or(last, |snapshot| snapshot.sequence_number());
        definition.insert(property::ROLLUP_CREATED_AFTER.into(), created_after.to_string());
    }
    definition.extend([of_table(raw)]);
    // Without rows, there is nothing to compute, and the first ones to come needn't wait for this statement.
    let has_rows = has_rows(raw).await?;
    let run = uuid::Uuid::now_v7().to_string();
    if with_data && has_rows {
        definition.insert(property::ROLLUP_CREATING.into(), run.clone());
    }
    let rollup = lake.create_table_with(name, schema, opts, definition).await?;
    let raw = match list(raw, &rollup, def).await {
        // Another process can have shortened the retention meanwhile, while the table had no such rollup.
        Err(e @ Error::Invalid(_)) => {
            lake.drop_table(name).await?;
            return Err(e);
        }
        Err(e) => {
            release(lake, name, &run).await;
            return Err(e);
        }
        Ok(raw) => raw,
    };
    if with_data {
        return fill(lake, name, Some(&raw), &run, Limits::default()).await;
    }
    Ok(Refresh { more: has_rows, ..Refresh::default() })
}

/// Goes on with the creation of `rollup`, which [waits for that](waits_for), as a statement asks that defines it by `def`
/// from `raw`. An error if it has another definition. With [`Refresh::more`] if another process is at it.
pub(crate) async fn go_on(raw: &Table, rollup: &Table, def: &Definition, with_data: bool) -> Result<Refresh> {
    let name = rollup.name();
    if Definition::of(rollup)? != *def {
        return Err(Error::invalid(format!(
            "rollup {name} is there with another definition, and its creation isn't finished. To replace it, run DROP \
             MATERIALIZED ROLLUP {name} first"
        )));
    }
    let lake = raw.lake();
    if !with_data && !is_listed(raw, name) && is_unrecorded(raw, rollup) {
        return Err(Error::invalid(format!(
            "rollup {name} can't be added to the rollups of {} WITH NO DATA: it has buckets, and nothing tells which rows \
             were deleted or dropped since, so they have to be computed again first. Run REFRESH MATERIALIZED ROLLUP \
             {name}, or DROP MATERIALIZED ROLLUP {name} and then this statement",
            raw.name()
        )));
    }
    let added = add_to_list(raw, rollup, def, Limits::default()).await?;
    let has_rows = has_rows(raw).await?;
    if !with_data || !has_rows {
        return Ok(added.then(Refresh { more: has_rows && has_first_to_end(rollup), ..Refresh::default() }));
    }
    let filled = match claim(lake, name, false).await? {
        Some(run) => fill(lake, name, None, &run, Limits::default()).await?,
        None => Refresh { more: true, ..Refresh::default() },
    };
    Ok(added.then(filled))
}

/// Gives the first computation of rollup `name`, if that isn't finished, to a new run, whose name it returns. `None` if
/// another one seems to be at it, unless this one `takes_over`.
async fn claim(lake: &Lake, name: &TableName, takes_over: bool) -> Result<Option<String>> {
    let run = uuid::Uuid::now_v7().to_string();
    let newest = lake.load(name).await?;
    let claimed = update_properties(&newest, |rollup| {
        let is_free = has_first_to_end(rollup) && (takes_over || !is_being_created(rollup));
        let claim = is_free.then(|| (property::ROLLUP_CREATING.to_string(), run.clone()));
        Ok((claim.into_iter().collect(), vec![]))
    });
    let claimed = claimed.await?;
    let is_left = has_first_to_end(&claimed) && run_of(&claimed) != Some(&run);
    Ok((!is_left).then_some(run))
}

/// Brings rollup `name` up to date, and adds it to the list of its raw table first if it isn't there. If its first
/// computation isn't finished, this takes it over from whoever is at it, and the maintenance after appends leaves it to
/// this one. Otherwise, its small steps would be faster than the large ones, which were for nothing then.
pub(crate) async fn refresh_listed(lake: &Lake, name: &TableName, limits: Limits) -> Result<Refresh> {
    let rollup = lake.table(name).await?;
    let def = Definition::of(&rollup)?;
    let raw = lake.table(&def.source).await?;
    let added = if is_listed(&raw, name) {
        Refresh::default()
    } else {
        add_to_list(&lake.load(&def.source).await?, &lake.load(name).await?, &def, limits).await?
    };
    if has_first_to_end(&rollup)
        && has_rows(&raw).await?
        && let Some(run) = claim(lake, name, true).await?
    {
        return Ok(added.then(fill(lake, name, None, &run, limits).await?));
    }
    Ok(added.then(refresh(lake, name, None, RollupRefresh::Always, None, limits).await?))
}

/// Computes rollup `name` for the first time, as `run`, which has claimed it. If that isn't finished then, others needn't
/// wait for it: after an error, at a limit, or if there are no rows any more.
async fn fill(lake: &Lake, name: &TableName, raw: Option<&Table>, run: &str, limits: Limits) -> Result<Refresh> {
    let mut done = Refresh::default();
    let (mode, creation) = (RollupRefresh::Always, Creation::Own(run));
    let of = RefreshOf { lake, name, mode, search: None, limits, rows_at_once: ROWS_AT_ONCE, creation };
    let ended = of.run(raw, &mut done).await;
    if ended.is_err() || done.more || done.committed.is_none() {
        release(lake, name, run).await;
    }
    ended.map(|()| done)
}

/// Says that `run` no longer computes rollup `name`, if that isn't finished, so that others needn't wait. If that fails,
/// they wait until it counts as stopped.
async fn release(lake: &Lake, name: &TableName, run: &str) {
    if let Ok(rollup) = lake.load(name).await {
        let own = |rollup: &Table| {
            let own = run_of(rollup).filter(|r| *r == run && has_first_to_end(rollup));
            own.map(|_| property::ROLLUP_CREATING.to_string())
        };
        let _ = update_properties(&rollup, |rollup| Ok((vec![], own(rollup).into_iter().collect()))).await;
    }
}

/// The run that began to compute `rollup`, or went on with that.
pub(super) fn run_of(rollup: &Table) -> Option<&str> {
    rollup.metadata().properties().get(property::ROLLUP_CREATING).map(String::as_str)
}

/// Whether nothing is recorded yet as what `rollup` has: its first computation hasn't begun, or not ended.
pub(super) fn has_first_to_end(rollup: &Table) -> bool {
    matches!(Reflects::of(rollup), None | Some(Reflects::Nothing))
}

/// Whether a statement seems to be computing `rollup` for the first time: it has begun, and hasn't been without a commit for long.
pub(super) fn is_being_created(rollup: &Table) -> bool {
    if run_of(rollup).is_none() || !has_first_to_end(rollup) {
        return false;
    }
    let Some(timeout) = rollup.contract().rollup_create_timeout else { return true };
    // Clocks differ. One that is ahead by more than this doesn't hold up the others for longer.
    let ago = chrono::Utc::now().timestamp_millis().abs_diff(rollup.metadata().last_updated_ms());
    u128::from(ago) < timeout.as_millis()
}

/// Whether `raw` has data files. A rollup of an empty table lacks nothing.
async fn has_rows(raw: &Table) -> Result<bool> {
    Ok(raw.current_snapshot().is_some() && !raw.files().await?.is_empty())
}

/// Adds `rollup` to the list of `raw`, its raw table, unless it is there. An error if it isn't one that `raw` can have.
/// Returns what had to be computed before that.
async fn add_to_list(raw: &Table, rollup: &Table, def: &Definition, limits: Limits) -> Result<Refresh> {
    let (lake, name) = (raw.lake(), rollup.name());
    if is_listed(raw, name) {
        return Ok(Refresh::default());
    }
    let mut done = Refresh::default();
    let (mut raw, mut rollup) = (raw.clone(), rollup.clone());
    if is_unrecorded(&raw, &rollup) {
        // Rows can be gone that it has buckets of, and nothing would say so to queries once it is in the list.
        refreshable(def, &raw, &rollup)?;
        done = refresh(lake, name, None, RollupRefresh::Always, None, limits).await?;
        (raw, rollup) = (lake.load(raw.name()).await?, lake.load(name).await?);
    }
    list(&raw, &rollup, def).await?;
    Ok(done)
}

/// Whether nothing tells what happened to rows that `rollup` has buckets of, since `raw` kept no record without a rollup.
fn is_unrecorded(raw: &Table, rollup: &Table) -> bool {
    let goal = goal_of(raw, rollup).map(|goal| Reflects::Snapshot { id: goal.id, sequence: goal.sequence });
    Reflects::of(rollup).into_iter().chain(goal).any(|reflects| since(raw, rollup, reflects).unrecorded)
}

/// Adds `rollup` to the list of `raw`. Returns the version that has it.
async fn list(raw: &Table, rollup: &Table, def: &Definition) -> Result<Table> {
    let name = rollup.name();
    let listed = update_properties(raw, |raw| {
        if is_listed(raw, name) {
            return Ok((vec![], vec![]));
        }
        check_retention(name, def.width, rollup.contract().rollup_refresh_interval, raw.name(), raw.contract())?;
        refreshable(def, raw, rollup)?;
        if is_unrecorded(raw, rollup) {
            return Err(Error::Conflict(format!(
                "{name}: snapshots of {} expired while the rollup was added to its list. Run the statement again",
                raw.name()
            )));
        }
        let mut names = raw.contract().rollups.clone();
        // Without rollups from before this release, none has to look for what an earlier one dropped. If this one has
        // buckets already, its next refresh looks.
        let first = names.is_empty() && raw.contract().dropped_before.is_none() && rollup.current_snapshot().is_none();
        names.push(name.to_string());
        let rollups = (property::ROLLUPS.into(), names.join(","));
        let records = first.then(nothing_dropped).into_iter().chain(first_changes(raw));
        Ok((std::iter::once(rollups).chain(records).collect(), vec![]))
    });
    listed.await
}

/// What a rollup lacks whose creation isn't finished.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lacks {
    /// Its raw table doesn't list it.
    List,
    /// Buckets, which a statement is computing.
    BucketsInWork,
    /// Buckets, or all of them.
    Buckets,
}

impl Lacks {
    /// The same for `rollup` of `raw`, in words.
    fn reason(self, raw: &TableName, rollup: &TableName) -> String {
        match self {
            Self::List => format!(
                "{raw} doesn't list it as one of its rollups, since its creation or its removal was stopped. No query on \
                 {raw} uses it, and no maintenance refreshes it. REFRESH MATERIALIZED ROLLUP {rollup} goes on with it, \
                 DROP MATERIALIZED ROLLUP {rollup} removes it"
            ),
            Self::BucketsInWork => "it doesn't have all of its buckets yet. A statement computes them, or was \
                 stopped a short time ago (see rollup-create-timeout). Queries read the rows for the others"
                .to_string(),
            Self::Buckets => format!(
                "it doesn't have all of its buckets yet, since its first computation was stopped, or left to \
                 maintenance. The next `timelake maintain` of {raw} goes on, and so does REFRESH MATERIALIZED ROLLUP \
                 {rollup}. Queries read the rows for the others"
            ),
        }
    }
}

/// What `rollup` lacks of a creation that is finished, by `raw`, its raw table.
async fn lacks(raw: &Table, rollup: &Table) -> Result<Option<Lacks>> {
    if !is_listed(raw, rollup.name()) {
        return Ok(Some(Lacks::List));
    }
    if !has_first_to_end(rollup) || !has_rows(raw).await? {
        return Ok(None);
    }
    Ok(Some(if is_being_created(rollup) { Lacks::BucketsInWork } else { Lacks::Buckets }))
}

/// Why the creation of `table` isn't finished, if it is a rollup whose raw table is there.
pub(crate) async fn waits_for(table: &Table) -> Result<Option<String>> {
    let Ok(source) = Definition::source(table) else { return Ok(None) };
    let mut raw = match table.lake().table(&source).await {
        Err(Error::NotFound(_)) => return Ok(None),
        raw => raw?,
    };
    let mut lacks_now = lacks(&raw, table).await?;
    if lacks_now == Some(Lacks::List) {
        // It can have been listed since this process looked last.
        raw = table.lake().load(&source).await?;
        lacks_now = lacks(&raw, table).await?;
    }
    Ok(lacks_now.map(|lacks| lacks.reason(&source, table.name())))
}

/// Why no query on `raw` uses `rollup`, if `raw` doesn't list it. If it can't be added either, that is why.
pub(super) fn unlisted(raw: &Table, rollup: &Table) -> Option<String> {
    if is_listed(raw, rollup.name()) {
        return None;
    }
    let cannot = Definition::of(rollup).and_then(|def| refreshable(&def, raw, rollup)).err();
    Some(cannot.map_or_else(|| Lacks::List.reason(raw.name(), rollup.name()), |e| e.to_string()))
}

/// Why no query on `raw`, which has rows, uses `rollup`, if that has no bucket yet.
pub(crate) fn no_bucket_yet(raw: &Table, rollup: &Table) -> Option<String> {
    let lacks = if is_being_created(rollup) { Lacks::BucketsInWork } else { Lacks::Buckets };
    Reflects::of(rollup).is_none().then(|| lacks.reason(raw.name(), rollup.name()))
}

/// The rollups of `table` whose creation isn't finished, and `table` itself if it is a rollup that its raw table doesn't
/// list. Those that can't be read aren't among them.
pub(crate) async fn unfinished(table: &Table) -> Vec<UnfinishedRollup> {
    let named = |rollup: &TableName, reason| UnfinishedRollup { rollup: rollup.to_string(), reason };
    let own = async {
        let source = Definition::source(table).ok()?;
        let mut raw = table.lake().table(&source).await.ok()?;
        if !is_listed(&raw, table.name()) {
            // It can have been listed since this process looked last.
            raw = table.lake().load(&source).await.ok()?;
        }
        Some(named(table.name(), unlisted(&raw, table)?))
    };
    let listed = names(table).map(|name| async move {
        let rollup = rollup_of(table, table.lake().table(&name).await).ok()??;
        let lacks = lacks(table, &rollup).await.ok()??;
        Some(named(&name, lacks.reason(table.name(), &name)))
    });
    let (own, listed) = futures::join!(own, futures::future::join_all(listed));
    own.into_iter().chain(listed.into_iter().flatten()).collect()
}

#[cfg(test)]
mod tests;
