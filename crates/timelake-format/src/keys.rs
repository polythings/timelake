//! Which columns a table's key columns are today. The properties `timelake.time-column`,
//! `timelake.series-key`, and `timelake.ingest-time-column` hold names. Iceberg knows a column by
//! its field id, and another program can rename one: then a property's name belongs to no column,
//! or to another one. Rows would be told apart by the wrong column, and readings removed as
//! duplicates. The table's metadata has the field ids: in its sort orders, its partition spec, and
//! its earlier schemas.

use std::fmt::Write as _;
use std::result::Result as StdResult;

use crate::contract::Contract;
use crate::{FormatError, Result, property};

/// A column of one of a table's schemas.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PastColumn {
    /// Its field id.
    pub id: i32,
    /// Its name in that schema.
    pub name: String,
    /// Whether it has a value in every row.
    pub required: bool,
    /// Whether rows from before it was added have a value in it (Iceberg's `initial-default`).
    pub has_default: bool,
}

/// One of the schemas in a table's metadata.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PastSchema {
    /// Its schema id; they count up from 0.
    pub id: i32,
    /// Its top-level columns.
    pub columns: Vec<PastColumn>,
}

impl PastSchema {
    fn named(&self, name: &str) -> Option<&PastColumn> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// The field ids of the columns with `names`, if it has all of them.
    fn ids(&self, names: &[String]) -> Option<Vec<i32>> {
        names.iter().map(|n| Some(self.named(n)?.id)).collect()
    }
}

/// What a table's metadata says about its columns, now and before.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnHistory {
    /// Every schema the metadata still has, by id.
    pub schemas: Vec<PastSchema>,
    /// The id of the current one.
    pub current: i32,
    /// The field ids of the columns of each sort order the table has had, oldest first.
    pub sort_orders: Vec<Vec<i32>>,
    /// The field id of the column that the partition spec takes the time from.
    pub partition_time: Option<i32>,
}

/// The key columns of a table under the names they have now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct KeyNames {
    pub series_key: Vec<String>,
    pub time_column: Option<String>,
    pub ingest_time_column: Option<String>,
    /// One of them had another name before, or another column had one of their names.
    pub changed: bool,
}

/// One of the properties that name columns, for errors.
struct Property {
    key: &'static str,
    names: Vec<String>,
}

impl ColumnHistory {
    /// The schemas, oldest first.
    fn oldest_first(&self) -> Vec<&PastSchema> {
        let mut schemas: Vec<_> = self.schemas.iter().collect();
        schemas.sort_by_key(|s| s.id);
        schemas
    }

    fn current(&self) -> Option<&PastSchema> {
        self.schemas.iter().find(|s| s.id == self.current)
    }

    /// Whether the metadata still has the table's first schema and every later one.
    pub(crate) fn is_complete(&self) -> bool {
        self.oldest_first().iter().zip(0..).all(|(s, id)| s.id == id)
    }

    /// The key columns that `contract`, as the properties have it, names; or why they can't be told.
    pub(crate) fn key_names(&self, contract: &Contract) -> StdResult<KeyNames, String> {
        let mut ids = vec![];
        if contract.is_time_series() {
            ids = self.key_ids(contract)?;
        }
        let ingest = contract.ingest_time_column.as_ref().map(|name| self.ingest_id(contract, name)).transpose()?;
        ids.extend(ingest);
        let mut names = ids.iter().map(|&id| self.name_now(id)).collect::<Option<Vec<_>>>().ok_or("not checked")?;
        let changed = ids.iter().zip(&names).any(|(id, name)| {
            let columns = self.schemas.iter().flat_map(|s| &s.columns);
            columns.into_iter().any(|c| (c.id == *id) != (c.name == *name))
        });
        let ingest_time_column = ingest.and_then(|_| names.pop());
        let time_column = contract.is_time_series().then(|| names.pop()).flatten();
        Ok(KeyNames { series_key: names, time_column, ingest_time_column, changed })
    }

    /// Whether the properties that name the key columns can change from what `old` has to what `new`
    /// has, both read with [`Contract::from_properties`]: to other names of the same columns, or to
    /// ones that settle which columns are meant. An error if `new` doesn't settle that.
    pub fn allows_change(&self, old: &Contract, new: &Contract) -> Result<bool> {
        let key = |c: &Contract| c.is_time_series().then(|| self.key_ids(c)).transpose();
        let ingest = |c: &Contract| c.ingest_time_column.as_ref().map(|name| self.ingest_id(c, name)).transpose();
        let (new_key, new_ingest) = (key(new).map_err(FormatError::new)?, ingest(new).map_err(FormatError::new)?);
        Ok(key(old).map_or(new_key.is_some(), |old| old == new_key)
            && ingest(old).map_or(true, |old| old == new_ingest))
    }

    fn name_now(&self, id: i32) -> Option<String> {
        self.current()?.columns.iter().find(|c| c.id == id).map(|c| c.name.clone())
    }

    /// The field ids of the series key's columns and of the time column.
    ///
    /// Two places in the metadata have them: a sort order with as many columns as the properties
    /// name, the last of them the partition spec's time column, and the oldest schema that has all
    /// the names. If they disagree, the sort order counts if its columns have the names now, or had
    /// them at different times, as when only one of two properties followed a rename. If that isn't
    /// so either, the ids can't be told.
    fn key_ids(&self, contract: &Contract) -> StdResult<Vec<i32>, String> {
        let names = contract.sort_columns();
        let property = key_property(contract);
        let oldest = self.oldest_first().into_iter().find_map(|s| s.ids(&names));
        let now = self.current().and_then(|s| s.ids(&names));
        let in_order = |ids: &&Vec<i32>| ids.len() == names.len() && ids.last().copied() == self.partition_time;
        let mut orders: Vec<&Vec<i32>> = self.sort_orders.iter().filter(in_order).collect();
        orders.dedup();
        let had_names = |ids: &&Vec<i32>| {
            let columns = || self.schemas.iter().flat_map(|s| &s.columns);
            ids.iter().zip(&names).all(|(id, name)| columns().any(|c| c.id == *id && c.name == *name))
        };
        let mut by_name = orders.iter().copied().filter(had_names);
        let only = by_name.next().filter(|first| by_name.all(|ids| ids == *first));
        let agreed = [&oldest, &now].into_iter().flatten().find(|ids| orders.contains(ids)).or(only);
        let ids = match (agreed, orders.as_slice(), oldest.as_ref()) {
            (Some(ids), _, _) | (None, [], Some(ids)) => ids.clone(),
            // The schema that had the names is gone.
            (None, [ids], None) if !self.is_complete() => (*ids).clone(),
            (None, [], None) => return Err(property.unknown()),
            (None, [ids, ..], _) => return Err(property.disputed(ids.iter().filter_map(|&id| self.name_now(id)))),
        };
        match ids.iter().zip(&names).find(|(id, _)| self.name_now(**id).is_none()) {
            Some((id, name)) => Err(format!(
                "{} names the column {name:?} (field id {id}), which another program has dropped. Without it, Timelake \
                 can't tell the table's series and their rows apart: copy the rows into a new table",
                if Some(name) == contract.time_column.as_ref() { property::TIME_COLUMN } else { property::SERIES_KEY },
            )),
            None => Ok(ids),
        }
    }

    /// The field id of the insertion-time column, which the properties call `name`. Only the
    /// schemas have it: the oldest one that has all the key columns' names too, or else this one.
    fn ingest_id(&self, contract: &Contract, name: &str) -> StdResult<i32, String> {
        let property = Property { key: property::INGEST_TIME_COLUMN, names: vec![name.to_string()] };
        let schemas = self.oldest_first();
        let all = contract.write_order();
        let with_all = schemas.iter().find(|s| s.ids(&all).is_some());
        let column = with_all.into_iter().chain(&schemas).find_map(|s| s.named(name));
        let column = column.ok_or_else(|| format!("{}, or unset it", property.unknown()))?;
        // Timelake makes this column required. If the first schema is gone and the column with the
        // name isn't, the name may have been another column's when the table was created.
        if !self.is_complete() && !column.required {
            return Err(format!(
                "{} names {name:?}, but the table's first schema is gone from its metadata, and the column with that \
                 name can have nulls, so it may be another one. Set it to a column without nulls, or unset it",
                property.key
            ));
        }
        if self.name_now(column.id).is_none() {
            return Err(format!(
                "{} names the column {name:?} (field id {}), which another program has dropped. Set it to another \
                 timestamp column, or unset it",
                property.key, column.id
            ));
        }
        Ok(column.id)
    }
}

/// The property to name in an error about the key: the series key's if there is one.
fn key_property(contract: &Contract) -> Property {
    if contract.series_key.is_empty() {
        Property { key: property::TIME_COLUMN, names: contract.time_column.iter().cloned().collect() }
    } else {
        Property { key: property::SERIES_KEY, names: contract.series_key.clone() }
    }
}

impl Property {
    fn disputed(&self, sorted_by: impl Iterator<Item = String>) -> String {
        format!(
            "{} names {}, but the table is sorted by {}, and the metadata doesn't say which columns are meant. Set it to \
             the names that the right columns have now",
            self.key,
            quoted(&self.names),
            quoted(&sorted_by.collect::<Vec<_>>())
        )
    }

    fn unknown(&self) -> String {
        format!(
            "{} names {}, which no schema of the table has. Set it to the names of the table's columns",
            self.key,
            quoted(&self.names)
        )
    }
}

/// `"a", "b"`.
fn quoted(names: &[String]) -> String {
    let mut out = String::new();
    for (i, name) in names.iter().enumerate() {
        let _ = write!(out, "{}{name:?}", if i == 0 { "" } else { ", " });
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    /// A schema with columns by id and name; the insertion time is required.
    fn schema(id: i32, columns: &[(i32, &str)]) -> PastSchema {
        let column =
            |&(id, name): &(i32, &str)| PastColumn { id, name: name.into(), required: id == 5, has_default: false };
        PastSchema { id, columns: columns.iter().map(column).collect() }
    }

    const CREATED: [(i32, &str); 5] = [(1, "time"), (2, "device"), (3, "slot"), (4, "arrived"), (5, "_ingest_ts")];

    /// A table with the series key `device`, made with [`CREATED`]; then its columns were `later`.
    fn history(later: &[(i32, &str)]) -> ColumnHistory {
        ColumnHistory {
            schemas: vec![schema(1, later), schema(0, &CREATED)],
            current: 1,
            sort_orders: vec![vec![2, 1]],
            partition_time: Some(1),
        }
    }

    fn contract(key: &str, ingest: &str) -> Contract {
        let properties =
            [(property::TIME_COLUMN, "time"), (property::SERIES_KEY, key), (property::INGEST_TIME_COLUMN, ingest)];
        Contract::from_properties(&HashMap::from(properties.map(|(k, v)| (k.to_string(), v.to_string())))).unwrap()
    }

    /// The series key, the time column, and the insertion time, with whether a name changed.
    fn names(history: &ColumnHistory) -> StdResult<(String, String, String, bool), String> {
        let k = history.key_names(&contract("device", "_ingest_ts"))?;
        Ok((k.series_key.join(","), k.time_column.unwrap(), k.ingest_time_column.unwrap(), k.changed))
    }

    fn found(key: &str, time: &str, ingest: &str, changed: bool) -> (String, String, String, bool) {
        (key.into(), time.into(), ingest.into(), changed)
    }

    #[test]
    fn key_columns_keep_their_field_ids() {
        assert_eq!(names(&history(&CREATED)).unwrap(), found("device", "time", "_ingest_ts", false));
        // Another column is added, dropped, or renamed.
        let more = [(1, "time"), (2, "device"), (4, "sent"), (5, "_ingest_ts"), (6, "slot")];
        assert_eq!(names(&history(&more)).unwrap(), found("device", "time", "_ingest_ts", false));
        let renamed = [(1, "ts"), (2, "dev"), (3, "slot"), (4, "arrived"), (5, "inserted")];
        assert_eq!(names(&history(&renamed)).unwrap(), found("dev", "ts", "inserted", true));
        let swapped = [(1, "arrived"), (2, "slot"), (3, "device"), (4, "time"), (5, "_ingest_ts")];
        assert_eq!(names(&history(&swapped)).unwrap(), found("slot", "arrived", "_ingest_ts", true));
        let ingest = [(1, "time"), (2, "device"), (3, "slot"), (4, "_ingest_ts"), (5, "arrived")];
        assert_eq!(names(&history(&ingest)).unwrap(), found("device", "time", "arrived", true));
        // The old name belongs to a new column.
        let again = [(1, "time"), (2, "dev"), (5, "_ingest_ts"), (6, "device")];
        assert_eq!(names(&history(&again)).unwrap(), found("dev", "time", "_ingest_ts", true));
    }

    /// Whatever the default sort order is now, and whichever schemas the metadata still has.
    #[test]
    fn every_source_in_the_metadata_counts() {
        let swapped = [(1, "time"), (2, "slot"), (3, "device"), (5, "_ingest_ts")];
        // Another engine sorts by the column that has the name now.
        let mut h = history(&swapped);
        h.sort_orders.push(vec![3, 1]);
        assert_eq!(names(&h).unwrap(), found("slot", "time", "_ingest_ts", true));
        // No sort order: the oldest schema has the names. One of other columns doesn't count.
        for sort_orders in [vec![], vec![vec![]], vec![vec![3, 2]], vec![vec![2, 3, 1]]] {
            let h = ColumnHistory { sort_orders, ..history(&swapped) };
            assert_eq!(names(&h).unwrap(), found("slot", "time", "_ingest_ts", true));
        }
        // The first schema is gone, and no other one has the name.
        let renamed = [(1, "time"), (2, "dev"), (5, "_ingest_ts")];
        let mut h = history(&renamed);
        h.schemas.truncate(1);
        assert_eq!(names(&h).unwrap().0, "dev");
    }

    #[test]
    fn columns_that_cannot_be_told_are_an_error() {
        let error = |h: &ColumnHistory, key: &str, ingest: &str| h.key_names(&contract(key, ingest)).unwrap_err();
        let gone = |id: i32| -> Vec<_> { CREATED.into_iter().filter(|c| c.0 != id).collect() };
        for (id, name) in [(1, "time"), (2, "device"), (5, "_ingest_ts")] {
            let why = error(&history(&gone(id)), "device", "_ingest_ts");
            assert!(why.contains(&format!("the column {name:?} (field id {id})")), "{why}");
            // Another column has the name now.
            let mut again = gone(id);
            again.push((6, name));
            assert_eq!(error(&history(&again), "device", "_ingest_ts"), why);
        }
        let why = error(&history(&CREATED), "sensor", "_ingest_ts");
        assert!(
            why.contains("timelake.series-key names \"sensor\", but the table is sorted by \"device\", \"time\""),
            "{why}"
        );
        let mut unsorted = history(&CREATED);
        unsorted.sort_orders.clear();
        let why = error(&unsorted, "sensor", "_ingest_ts");
        assert!(why.starts_with("timelake.series-key names \"sensor\", which no schema of the table has"), "{why}");
        let why = error(&history(&CREATED), "device", "inserted");
        assert!(why.starts_with("timelake.ingest-time-column names \"inserted\", which no schema"), "{why}");
    }

    /// Without the first schema, a swap from before can't be seen. Timelake's own insertion time
    /// has no nulls, so a column with the name that can have nulls isn't trusted.
    #[test]
    fn the_insertion_time_needs_the_first_schema() {
        let swapped = [(1, "time"), (2, "device"), (4, "_ingest_ts"), (5, "arrived")];
        let mut h = history(&swapped);
        h.schemas.truncate(1);
        let why = names(&h).unwrap_err();
        assert!(why.contains("first schema is gone"), "{why}");
        h.schemas = vec![schema(1, &CREATED)];
        assert_eq!(names(&h).unwrap().2, "_ingest_ts");
    }

    /// One property followed a rename and the other didn't: no schema has both names.
    #[test]
    fn properties_can_have_names_from_different_schemas() {
        let renamed = history(&[(1, "ts"), (2, "dev"), (3, "slot"), (5, "_ingest_ts")]);
        let key = |history: &ColumnHistory, key| history.key_names(&contract(key, "_ingest_ts")).map(|k| k.series_key);
        assert_eq!(key(&renamed, "dev").unwrap(), ["dev"]);
        assert!(key(&renamed, "slot").is_err(), "never a name of the column that the table is sorted by");
        // Two orders whose columns have had the names: it could be either.
        let mut both = history(&[(1, "ts"), (2, "dev"), (3, "device"), (5, "_ingest_ts")]);
        both.schemas.push(schema(2, &[(1, "ts"), (2, "x"), (3, "dev"), (5, "_ingest_ts")]));
        both.current = 2;
        assert_eq!(key(&both, "dev").unwrap(), ["x"]);
        both.sort_orders.push(vec![3, 1]);
        assert!(key(&both, "dev").is_err());
    }

    /// The way out of an error: the property is set to the name that the column has now.
    #[test]
    fn a_property_can_name_the_column_as_it_is_called_now() {
        // Adopted after a swap: the sort order was made for the names as they are now.
        let swapped = [(1, "time"), (2, "slot"), (3, "device"), (5, "_ingest_ts")];
        let h = ColumnHistory { sort_orders: vec![vec![3, 1]], ..history(&swapped) };
        assert_eq!(h.key_names(&contract("device", "_ingest_ts")).unwrap().series_key, ["device"]);
        let h = history(&swapped);
        assert_eq!(h.key_names(&contract("slot", "_ingest_ts")).unwrap().series_key, ["slot"]);
    }
}
