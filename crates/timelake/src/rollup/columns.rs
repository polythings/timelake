//! Which columns a rollup's definition means. It names them, and Iceberg tells columns apart by their field ids: another
//! engine can rename a column, or give its name to another one. Then the rollup's buckets are those of other columns than
//! the names say, and can't answer for them or be extended.

use timelake_format::keys::OtherColumn;
use timelake_format::rollup::{Aggregate, DefinitionIds, RollupFieldIds};

use super::{Definition, Reflects};
use crate::alter::update_properties;
use crate::error::{Error, Result};
use crate::property;
use crate::table::{Table, column_history};

/// The field ids of the columns that `rollup`, defined by `def`, was computed from and stored in. An error that says
/// which column isn't what it was, if there is one: nothing but creating the rollup again helps then.
pub(crate) fn field_ids(def: &Definition, raw: &Table, rollup: &Table) -> Result<RollupFieldIds> {
    let stored = stored(rollup)?;
    let known = match &stored {
        Some(ids) => Known::Stored(ids),
        None if Reflects::of(rollup).is_none() => Known::Nothing,
        None => Known::Names,
    };
    let time = raw.contract().time_column.as_deref();
    let time = time.ok_or_else(|| Error::invalid(format!("{} has no time column any more", raw.name())))?;
    let of_raw = Names { keys: &def.keys, time, aggregates: |a| a.column.as_deref() };
    let of_rollup = Names { keys: &def.keys, time: &def.bucket, aggregates: |a| Some(&a.name) };
    let ids = of_raw.ids(def, raw, &known.map(|ids| &ids.source)).and_then(|source| {
        Ok(RollupFieldIds { source, rollup: of_rollup.ids(def, rollup, &known.map(|ids| &ids.rollup))? })
    });
    ids.map_err(|what| Error::invalid(format!("rollup {}: {what}. Drop the rollup and create it again", rollup.name())))
}

/// `rollup` with its field ids stored, if it hadn't any: a new one, or one from Timelake 0.7.0 or older. An error as from
/// [`field_ids`].
pub(super) async fn store(def: &Definition, raw: &Table, rollup: Table) -> Result<Table> {
    field_ids(def, raw, &rollup)?;
    if stored(&rollup)?.is_some() {
        return Ok(rollup);
    }
    update_properties(&rollup, |rollup| {
        let ids = field_ids(def, raw, rollup)?;
        Ok((vec![(property::ROLLUP_FIELD_IDS.into(), ids.to_string())], vec![]))
    })
    .await
}

/// The field ids that `rollup` has stored.
fn stored(rollup: &Table) -> Result<Option<RollupFieldIds>> {
    Ok(rollup.metadata().properties().get(property::ROLLUP_FIELD_IDS).map(|s| s.parse()).transpose()?)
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
                    None => return Err(format!("{} doesn't have the field id of {name}", property::ROLLUP_FIELD_IDS)),
                },
                Known::Names => columns.same_column(name, None),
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
