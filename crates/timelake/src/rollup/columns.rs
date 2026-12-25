//! Which columns a rollup's definition means. It names them, and Iceberg tells columns apart by their field ids:
//! another engine can rename a column, or give its name to another one. Then the rollup's buckets are those of other
//! columns than the names say, and can't answer for them or be extended.
//!
//! Timelake 0.7.0 and older go by the names when they write, which stays when the names are changed back:
//!
//! - Their refresh takes the values of the wrong column into the rollup, or none. It loses the ids, which are in the
//!   summary of the rollup's snapshots for that reason. A rollup without them counts only if no column ever had another
//!   name. Other programs lose them too.
//! - Their compaction gives each of two columns that have swapped names the values of the other one in the raw table.
//!   (It refuses a file with a name that the table doesn't have.) The raw table's snapshots say since when all commits
//!   went by field ids. If that isn't since the last refresh, the rollup counts only if no column ever shared a name.

use timelake_format::keys::{ColumnHistory, OtherColumn};
use timelake_format::rollup::{Aggregate, DefinitionIds, RollupFieldIds};

use super::{Definition, Reflects, in_history};
use crate::error::{Error, Result};
use crate::summary;
use crate::table::{Table, column_history};

/// How an error ends when nothing else helps.
pub(super) const CREATE_AGAIN: &str = ". Drop the rollup and create it again";

/// The field ids of the columns that `rollup`, defined by `def`, was computed from and stored in. An error that says
/// which column isn't what it was, or may not have been, if there is one, and what helps then.
pub(crate) fn field_ids(def: &Definition, raw: &Table, rollup: &Table) -> Result<RollupFieldIds> {
    let stored: Option<RollupFieldIds> = rollup.summary_value(summary::ROLLUP_FIELD_IDS).map(str::parse).transpose()?;
    let reflects = Reflects::of(rollup);
    let known = match &stored {
        _ if reflects.is_none() => Known::Nothing,
        Some(ids) => Known::Stored(ids),
        None => Known::Names,
    };
    let time = raw.contract().time_column.as_deref();
    let time = time.ok_or_else(|| Error::invalid(format!("{} has no time column any more", raw.name())))?;
    let of_raw = Names { keys: &def.keys, time, aggregates: |a| a.column.as_deref() };
    let of_rollup = Names { keys: &def.keys, time: &def.bucket, aggregates: |a| Some(&a.name) };
    let ids = of_raw.ids(def, raw, &known.map(|ids| &ids.source)).and_then(|source| {
        Ok(RollupFieldIds { source, rollup: of_rollup.ids(def, rollup, &known.map(|ids| &ids.rollup))? })
    });
    let error = |what: String| Error::invalid(format!("rollup {}: {what}{CREATE_AGAIN}", rollup.name()));
    let ids = ids.map_err(|what| match known {
        // The values are still those of the columns with these ids.
        Known::Stored(_) => error(format!("{what}. Changing the names back can be enough, and loses nothing")),
        Known::Nothing | Known::Names => error(what),
    })?;
    let older = "and Timelake 0.7.0 or older, or another program, wrote to";
    if matches!(known, Known::Names) {
        let why = format!("had another name before, or another column had its name, {older} the rollup last");
        sound(raw, &ids.source, ColumnHistory::had_other_name, &why)
            .and_then(|()| sound(rollup, &ids.rollup, ColumnHistory::had_other_name, &why))
            .map_err(error)?;
    } else if in_history(raw, rollup)
        // Otherwise it is started over: computed again from the rows as they are now. What it keeps is from before.
        && reflects.and_then(Reflects::sequence).is_some_and(|last| raw.by_field_id_after() > last)
    {
        let name = raw.name();
        let why = format!("shared a name with another one before, {older} {name} after the rollup's last refresh");
        sound(raw, &ids.source, ColumnHistory::shared_a_name, &why).map_err(error)?;
    }
    Ok(ids)
}

/// An error that says `why` if one of the columns `ids` of `table`, or of its key, is `suspect`: a program that goes by
/// names can have mixed up its values with those of another one.
fn sound(
    table: &Table,
    ids: &DefinitionIds,
    suspect: fn(&ColumnHistory, i32) -> Option<bool>,
    why: &str,
) -> Result<(), String> {
    let columns = column_history(table.metadata());
    let key = table.contract().key_ids.iter();
    let key = key.flat_map(|k| k.series_key.iter().chain([&k.time_column]).chain(&k.ingest_time_column));
    let own = ids.series_key.iter().chain([&ids.time_column]).chain(ids.aggregates.iter().flatten());
    for id in own.chain(key) {
        let name = columns.name_now(*id).map_or("", String::as_str);
        match suspect(&columns, *id) {
            Some(false) => {}
            Some(true) => {
                let column = format!("column {name} of {}", table.name());
                return Err(format!("{column} {why}. So the rollup can have values of another column"));
            }
            None => return Err(describe(table, name, OtherColumn::Unknown)),
        }
    }
    Ok(())
}

/// What is known of a rollup's columns.
enum Known<'a, T> {
    /// It was never refreshed: the columns that have the names now are meant.
    Nothing,
    /// Their field ids.
    Stored(&'a T),
    /// Their names: Timelake 0.7.0 and older stored no field ids.
    Names,
}

impl<'a, T> Known<'a, T> {
    fn map<U>(&self, of: impl Fn(&'a T) -> &'a U) -> Known<'a, U> {
        match self {
            Self::Nothing => Known::Nothing,
            Self::Stored(ids) => Known::Stored(of(ids)),
            Self::Names => Known::Names,
        }
    }
}

/// The columns of one of the two tables that a definition names.
struct Names<'a> {
    keys: &'a [String],
    time: &'a str,
    /// The column of an aggregate, if it has one there.
    aggregates: fn(&Aggregate) -> Option<&str>,
}

impl Names<'_> {
    /// Their field ids in `table`, if they are the columns that are `known`. Otherwise what happened to one.
    fn ids(&self, def: &Definition, table: &Table, known: &Known<'_, DefinitionIds>) -> Result<DefinitionIds, String> {
        let columns = column_history(table.metadata());
        let id = |name: &str, stored: &dyn Fn(&DefinitionIds) -> Option<i32>| {
            let id = match known {
                Known::Nothing => columns.id_now(name).ok_or(OtherColumn::Missing),
                Known::Stored(ids) => match stored(ids) {
                    Some(id) => columns.same_column(name, Some(id)),
                    None => return Err(format!("{} doesn't have the field id of {name}", summary::ROLLUP_FIELD_IDS)),
                },
                Known::Names => match columns.id_now(name) {
                    // Whether it was that column all along is for `sound` to say.
                    Some(id) => Ok(id),
                    None => columns.same_column(name, None),
                },
            };
            id.map_err(|column| describe(table, name, column))
        };
        let keys = self.keys.iter().enumerate();
        let aggregates = def.aggregates.iter().map(self.aggregates).enumerate();
        Ok(DefinitionIds {
            series_key: keys
                .map(|(i, key)| id(key, &|ids| ids.series_key.get(i).copied()))
                .collect::<Result<_, _>>()?,
            time_column: id(self.time, &|ids| Some(ids.time_column))?,
            aggregates: aggregates
                .map(|(i, name)| name.map(|n| id(n, &|ids| ids.aggregates.get(i).copied().flatten())).transpose())
                .collect::<Result<_, _>>()?,
        })
    }
}

/// What happened to the column `name` of `table`.
fn describe(table: &Table, name: &str, column: OtherColumn) -> String {
    let table = table.name();
    match column {
        OtherColumn::Renamed(now) => format!("column {name} of {table} was renamed to {now}"),
        OtherColumn::Replaced => format!("column {name} of {table} was replaced by another one"),
        OtherColumn::Missing => format!("{table} has no column {name}"),
        OtherColumn::Unknown => format!(
            "can't tell whether column {name} of {table} is still the one it was: another program has removed a schema \
             from the table's metadata"
        ),
    }
}
