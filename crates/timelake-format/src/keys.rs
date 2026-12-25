//! Which columns a table's key columns are. The properties `timelake.time-column`,
//! `timelake.series-key`, and `timelake.ingest-time-column` hold names. Iceberg knows a column by
//! its field id, and another program can rename one: then a property's name belongs to no column,
//! or to another one. Rows would be told apart by the wrong column, and readings removed as
//! duplicates. So a table stores the field ids too ([`KeyIds`]). For one from before that, the
//! sort order it was created with has them.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::result::Result as StdResult;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::contract::{Chunk, Contract};
use crate::settings::PREFIX;
use crate::{FormatError, Result, property};

/// The field ids of a table's key columns, as `timelake.key-field-ids` stores them:
/// `{"series-key":[2],"time-column":1,"ingest-time-column":5}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct KeyIds {
    /// The columns of the series key.
    pub series_key: Vec<i32>,
    /// The time column.
    pub time_column: i32,
    /// The insertion-time column, if the table has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingest_time_column: Option<i32>,
    /// Whether the settings of the series key or the time once named other columns, until they were
    /// set back. What Timelake 0.7.0 and older wrote meanwhile is by those columns.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub settings_changed: bool,
}

impl KeyIds {
    /// The ids of the columns whose values make a reading, without the insertion time.
    fn sorted_by(&self) -> Self {
        Self { ingest_time_column: None, ..self.clone() }
    }

    /// The columns that Timelake sorts files by.
    pub(crate) fn sort_columns(&self) -> Vec<i32> {
        self.series_key.iter().copied().chain([self.time_column]).collect()
    }
}

impl fmt::Display for KeyIds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&serde_json::to_string(self).map_err(|_| fmt::Error)?)
    }
}

impl FromStr for KeyIds {
    type Err = FormatError;

    fn from_str(s: &str) -> Result<Self> {
        serde_json::from_str(s).map_err(|e| {
            FormatError::new(format!(
                "{} can't be read ({e}). If another program changed it, set the time column to the name it has now, \
                 and Timelake finds the key columns again: timelake alter TABLE --set time-column=NAME",
                property::KEY_FIELD_IDS
            ))
        })
    }
}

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
    /// The fields inside it: those of a struct, the element of a list, or the key and value of a map.
    pub inside: Vec<Self>,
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

/// One of the sort orders in a table's metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PastSortOrder {
    /// Its order id, which data files name.
    pub id: i32,
    /// The field ids of the columns it sorts by.
    pub columns: Vec<i32>,
    /// Whether it sorts every column by its values, ascending, with nulls first, as Timelake does.
    pub ascending: bool,
}

/// One of the partition specs in a table's metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PastPartitionSpec {
    /// Its spec id, which manifests name.
    pub id: i32,
    /// For each of its fields, the field id of the column that it is made of, and the transform that makes it.
    pub fields: Vec<(i32, String)>,
}

/// What a table's metadata says about its columns, now and before.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnHistory {
    /// Every schema the metadata still has, by id.
    pub schemas: Vec<PastSchema>,
    /// The id of the current one.
    pub current: i32,
    /// The sort orders the table has had, oldest first.
    pub sort_orders: Vec<PastSortOrder>,
    /// Every partition spec the metadata still has.
    pub partition_specs: Vec<PastPartitionSpec>,
}

/// Why a column that was stored by its name isn't the one with that name now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OtherColumn {
    /// It was renamed to this.
    Renamed(String),
    /// It was dropped, and another column has its name.
    Replaced,
    /// No column has the name.
    Missing,
    /// Its field id wasn't stored, and a schema that could tell is gone from the metadata.
    Unknown,
}

/// A property that names key columns, the names, and the field ids of the columns it means.
#[derive(Clone)]
struct Setting<'a> {
    key: &'static str,
    names: Vec<&'a String>,
    ids: Vec<i32>,
}

fn settings<'a>(contract: &'a Contract, ids: &KeyIds) -> [Setting<'a>; 3] {
    let KeyIds { series_key, time_column, ingest_time_column, .. } = ids;
    [
        Setting { key: property::SERIES_KEY, names: contract.series_key.iter().collect(), ids: series_key.clone() },
        Setting { key: property::TIME_COLUMN, names: contract.time_column.iter().collect(), ids: vec![*time_column] },
        Setting {
            key: property::INGEST_TIME_COLUMN,
            names: contract.ingest_time_column.iter().collect(),
            ids: ingest_time_column.iter().copied().collect(),
        },
    ]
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

    /// The field id of the column that the first partition spec takes the time from. Another program may have added
    /// other specs since.
    fn partition_time(&self) -> Option<i32> {
        let first = self.partition_specs.iter().min_by_key(|s| s.id)?;
        first.fields.iter().find(|(_, transform)| Chunk::from_transform(transform).is_some()).map(|(id, _)| *id)
    }

    /// The partition specs that aren't what the settings in `contract` mean, by id, with what they are by.
    pub(crate) fn other_partitionings(&self, contract: &Contract) -> BTreeMap<i32, String> {
        let named = || self.id_now(contract.time_column.as_deref()?);
        let time = contract.key_ids.as_ref().map(|ids| ids.time_column).or_else(named);
        let as_set = |spec: &PastPartitionSpec| match (contract.chunk, spec.fields.as_slice()) {
            (None, []) => true,
            (Some(chunk), [(id, transform)]) => Some(*id) == time && transform == chunk.transform_name(),
            _ => false,
        };
        let by = |(id, transform): &(i32, String)| {
            let name = self.name_now(*id).cloned().unwrap_or_else(|| format!("field {id}"));
            format!("{transform}({name})")
        };
        let others = self.partition_specs.iter().filter(|spec| !as_set(spec));
        others.map(|spec| (spec.id, spec.fields.iter().map(by).collect::<Vec<_>>().join(", "))).collect()
    }

    /// The name that the column with this field id has now.
    pub fn name_now(&self, id: i32) -> Option<&String> {
        self.current()?.columns.iter().find(|c| c.id == id).map(|c| &c.name)
    }

    /// The field id of the column that has `name` now.
    pub fn id_now(&self, name: &str) -> Option<i32> {
        self.current()?.named(name).map(|c| c.id)
    }

    /// The field id of a column that was stored by its `name`, if it still has that name. `id` is the
    /// one it had then. Without it, the column with the name is the same one if no other had it in
    /// any schema.
    pub fn same_column(&self, name: &str, id: Option<i32>) -> StdResult<i32, OtherColumn> {
        let now = self.id_now(name);
        let others = || self.schemas.iter().filter_map(|s| s.named(name)).map(|c| c.id).filter(|id| Some(*id) != now);
        match (id.or_else(|| others().min()), now) {
            (Some(id), Some(now)) if id == now => Ok(id),
            (Some(id), now) => Err(match (self.name_now(id), now) {
                (Some(renamed), _) => OtherColumn::Renamed(renamed.clone()),
                (None, Some(_)) => OtherColumn::Replaced,
                (None, None) => OtherColumn::Missing,
            }),
            (None, None) => Err(OtherColumn::Missing),
            (None, Some(now)) => self.is_complete().then_some(now).ok_or(OtherColumn::Unknown),
        }
    }

    /// Whether a column in one of the schemas is `like` this.
    fn has(&self, like: impl Fn(&PastColumn) -> bool) -> bool {
        self.schemas.iter().flat_map(|s| &s.columns).any(like)
    }

    /// Whether the column `id` had another name before than now, or [shared one](Self::shared_a_name). To a program that
    /// goes by names, it was another column then, or none. `None` if that can't be told, since a schema is gone from the
    /// metadata.
    pub fn had_other_name(&self, id: i32) -> Option<bool> {
        let now = self.name_now(id)?;
        Some(self.shared_a_name(id)? || self.has(|c| c.id == id && c.name != *now))
    }

    /// Whether another column has had one of the names of column `id`, now or before, or the fields inside it were
    /// others. Then a program that goes by names can have written the values of the one into the other. `None` as for
    /// [`Self::had_other_name`].
    pub fn shared_a_name(&self, id: i32) -> Option<bool> {
        let now = self.current()?.columns.iter().find(|c| c.id == id)?;
        let shared = || self.share_names(|c| c.id == id) || self.has(|c| c.id == id && c.inside != now.inside);
        self.is_complete().then(shared)
    }

    /// Whether the metadata still has the table's first schema and every later one.
    pub(crate) fn is_complete(&self) -> bool {
        self.oldest_first().iter().zip(0..).all(|(s, id)| s.id == id)
    }

    /// `contract`, as the properties have it, with the field ids of the key columns and the names
    /// they have now; or why they can't be told.
    pub(crate) fn resolve(&self, contract: &Contract) -> StdResult<Contract, String> {
        let ids = self.key_ids(contract)?;
        self.agree(contract, &ids)?;
        Ok(self.with_names_now(contract, ids))
    }

    fn with_names_now(&self, contract: &Contract, ids: KeyIds) -> Contract {
        let name = |id: &i32| self.name_now(*id).cloned();
        let key: Vec<i32> = settings(contract, &ids).iter().flat_map(|s| s.ids.iter().copied()).collect();
        let key_names_moved = ids.settings_changed || !self.is_complete() || self.share_names(|c| key.contains(&c.id));
        let names_moved = key_names_moved || self.share_names(|_| true) || self.fields_inside_moved();
        let sorted_by = ids.sort_columns();
        let by_key = self.sort_orders.iter().filter(|order| order.ascending && order.columns == sorted_by);
        Contract {
            series_key: ids.series_key.iter().filter_map(name).collect(),
            time_column: name(&ids.time_column),
            ingest_time_column: ids.ingest_time_column.as_ref().and_then(name),
            key_ids: Some(ids),
            key_sort_orders: by_key.map(|order| order.id).collect(),
            key_names_moved,
            names_moved,
            ..contract.clone()
        }
    }

    /// Whether a name of one of the columns `among` them, now or before, has also been another column's.
    fn share_names(&self, among: impl Fn(&PastColumn) -> bool) -> bool {
        let columns = || self.schemas.iter().flat_map(|s| &s.columns);
        let names: HashMap<&str, i32> = columns().filter(|c| among(c)).map(|c| (c.name.as_str(), c.id)).collect();
        columns().any(|c| names.get(c.name.as_str()).is_some_and(|id| *id != c.id))
    }

    /// Whether the fields inside a column differ between two schemas in more than some that only one of them has. A
    /// cast from the one struct to the other, by name or by position, can then give a field the values of another.
    fn fields_inside_moved(&self) -> bool {
        let mut inside: HashMap<i32, Vec<HashSet<(i32, &str)>>> = HashMap::new();
        let mut columns: Vec<_> = self.schemas.iter().flat_map(|s| &s.columns).collect();
        while let Some(c) = columns.pop() {
            inside.entry(c.id).or_default().push(c.inside.iter().map(|f| (f.id, f.name.as_str())).collect());
            columns.extend(&c.inside);
        }
        inside.into_values().any(|mut fields| {
            fields.sort_by_key(HashSet::len);
            fields.windows(2).any(|pair| !pair[0].is_subset(&pair[1]))
        })
    }

    /// The first sort order, if it is that of a key: Timelake creates a table sorted by its series
    /// key and time, and partitioned by that time.
    fn first_order(&self) -> Option<&Vec<i32>> {
        let first = self.sort_orders.iter().map(|order| &order.columns).find(|ids| !ids.is_empty())?;
        (first.last().copied() == self.partition_time()).then_some(first)
    }

    /// The field ids of the key columns, all of them still in the table: the ones that Timelake
    /// stored, or else those that the metadata has.
    fn key_ids(&self, contract: &Contract) -> StdResult<KeyIds, String> {
        let ids = contract.key_ids.clone().map_or_else(|| self.find_key_ids(contract), Ok)?;
        let key = ids.sort_columns();
        if let Some(first) = self.first_order().filter(|first| **first != key) {
            return Err(format!(
                "{} has the columns with the field ids {key:?}, but the table was created with the key {first:?}. If \
                 another program changed this property, remove it with that program",
                property::KEY_FIELD_IDS,
            ));
        }
        for setting in settings(contract, &ids) {
            let dropped = setting.ids.iter().enumerate().find(|(_, id)| self.name_now(**id).is_none());
            if let Some((i, id)) = dropped {
                return Err(dropped_column(setting.key, setting.names.get(i).copied(), *id));
            }
        }
        Ok(ids)
    }

    /// Without stored field ids, the first sort order has them, however many the settings name.
    /// Without one like that, the names count, in the oldest schema that has them, if none before it
    /// is missing.
    fn find_key_ids(&self, contract: &Contract) -> StdResult<KeyIds, String> {
        let names = contract.sort_columns();
        let has_time = contract.time_column.is_some();
        let named = || {
            let oldest = self.oldest_first().into_iter().find_map(|s| s.ids(&names));
            oldest.filter(|_| has_time && self.is_complete())
        };
        let ids = self.first_order().cloned().or_else(named);
        let Some((time, series_key)) = ids.as_ref().and_then(|ids| ids.split_last()) else {
            return Err(format!(
                "can't tell which columns {} and {} mean ({}): the table's first sort order isn't that of a table \
                 that Timelake created, and {}. If another program changed these settings, set them back with it; \
                 otherwise, copy the rows into a new table",
                property::SERIES_KEY,
                property::TIME_COLUMN,
                quoted(&names),
                match (has_time, self.is_complete()) {
                    (false, _) => "no time column is set",
                    (_, true) => "no schema has these names",
                    (_, false) => "the first schema is gone",
                },
            ));
        };
        let ingest_time_column = contract.ingest_time_column.as_ref().map(|n| self.find_ingest_time(n)).transpose()?;
        Ok(KeyIds { series_key: series_key.to_vec(), time_column: *time, ingest_time_column, settings_changed: false })
    }

    /// The field id of the insertion-time column. It is in no sort order, so only the schemas tell.
    fn find_ingest_time(&self, name: &String) -> StdResult<i32, String> {
        let key = property::INGEST_TIME_COLUMN;
        // Timelake makes this column required, so one that is comes first: after a swap that the
        // setting followed, the name was another column's before.
        let named: Vec<_> = self.oldest_first().into_iter().filter_map(|s| s.named(name)).collect();
        let column = named.iter().find(|c| c.required).or_else(|| named.first());
        let column = column
            .ok_or_else(|| format!("{key} names {name:?}, which no schema of the table has. {OTHER_INGEST_TIME}"))?;
        // If the first schema is gone, the name may have been another column's when the table was
        // created.
        if !self.is_complete() && !column.required {
            return Err(format!(
                "{key} names {name:?}, but the table's first schema is gone from its metadata, and the column with \
                 that name can have nulls, so it may be another one. {OTHER_INGEST_TIME}"
            ));
        }
        Ok(column.id)
    }

    /// Errors if a setting doesn't have the names of the columns with `ids`, and a rename doesn't
    /// explain that. If an earlier schema is gone from the metadata, a rename can be the reason
    /// without showing. That is enough for ids that Timelake stored; those of a sort order only
    /// count if no other column has had the name.
    fn agree(&self, contract: &Contract, ids: &KeyIds) -> StdResult<(), String> {
        let had_name = |(id, name): (&i32, &&String)| {
            let is_named = |c: &PastColumn| c.name == **name;
            self.has(|c| c.id == *id && is_named(c))
                || (!self.is_complete() && (contract.key_ids.is_some() || !self.has(is_named)))
        };
        let mut wrong = settings(contract, ids).to_vec();
        wrong.retain(|s| s.names.len() != s.ids.len() || !s.ids.iter().zip(&s.names).all(had_name));
        if wrong.is_empty() { Ok(()) } else { Err(self.wrong_names(&wrong)) }
    }

    /// The error for settings that name other columns than they mean. Its command sets all of them
    /// back at once, since one that leaves another wrong is refused.
    fn wrong_names(&self, wrong: &[Setting<'_>]) -> String {
        let (mut differences, mut options, mut other_length) = (vec![], vec![], false);
        for Setting { key, names, ids } in wrong {
            let now: Vec<_> = ids.iter().filter_map(|&id| self.name_now(id)).collect();
            differences.push(format!(
                "{key} names {}, but by the table's metadata it is {}",
                quoted(names),
                quoted(&now)
            ));
            let setting = key.trim_start_matches(PREFIX);
            if !now.is_empty() {
                let names: Vec<_> = now.iter().map(|n| n.as_str()).collect();
                options.push(format!("--set {setting}={}", names.join(",")));
            } else if *key != property::SERIES_KEY {
                options.push(format!("--unset {setting}"));
            }
            other_length |= *key == property::SERIES_KEY && names.len() != ids.len();
        }
        let differences = differences.join(", and ");
        // Another engine may have sorted its table by the time only, with rows that differ in more.
        let of_another =
            if other_length { "If another engine created the table, copy the rows into a new one. " } else { "" };
        let back = if options.is_empty() {
            "remove it with that program".to_string()
        } else {
            format!("set it back: timelake alter TABLE {}", options.join(" "))
        };
        format!(
            "{differences}, and no rename there explains the difference. {of_another}If another program changed the \
             setting, {back}"
        )
    }

    /// The field ids to store when the settings that name key columns change from `old` to `new`,
    /// both read with [`Contract::from_properties`]. The key is fixed when a table is created: a
    /// setting takes the names that its columns have now, and nothing else. Only the insertion-time
    /// column can be another one, or none, if it can't be told or was dropped.
    pub fn settle(&self, old: &Contract, new: &Contract) -> Result<KeyIds> {
        let fixed = |now: &str| {
            FormatError::new(format!(
                "the key columns are fixed when the table is created: {}, {}, and {} can only be set to the names that \
                 the same columns have now{now}",
                property::SERIES_KEY,
                property::TIME_COLUMN,
                property::INGEST_TIME_COLUMN,
            ))
        };
        if old.sort_columns().is_empty() && old.key_ids.is_none() {
            return Err(fixed(""));
        }
        let ids = match self.key_ids(old) {
            Err(_) if new.ingest_time_column != old.ingest_time_column => self.with_another_ingest_time(old, new),
            ids => ids,
        };
        let mut ids = ids.map_err(FormatError::new)?;
        // Files are sorted by the series and the time, whatever the insertion time.
        let sorted_by = Contract { ingest_time_column: None, ..old.clone() };
        ids.settings_changed |= self.agree(&sorted_by, &ids.sorted_by()).is_err();
        let now = self.with_names_now(new, ids.clone());
        let follows = (new.series_key == now.series_key || new.series_key == old.series_key)
            && (new.time_column == now.time_column || new.time_column == old.time_column)
            && (new.ingest_time_column == now.ingest_time_column || new.ingest_time_column == old.ingest_time_column);
        if !follows {
            return Err(fixed(&format!(" ({})", now.write_order().join(", "))));
        }
        self.agree(new, &ids).map_err(FormatError::new)?;
        Ok(ids)
    }

    /// The field ids of `old`'s key, with the insertion-time column that `new` names.
    fn with_another_ingest_time(&self, old: &Contract, new: &Contract) -> StdResult<KeyIds, String> {
        let mut key = Contract { ingest_time_column: None, ..old.clone() };
        if let Some(ids) = &mut key.key_ids {
            ids.ingest_time_column = None;
        }
        let ids = self.key_ids(&key)?;
        let column = |name: &String| {
            let column = self.current().and_then(|s| s.named(name));
            column.map(|c| c.id).ok_or_else(|| {
                format!(
                    "{} names {name:?}, which the table doesn't have. {OTHER_INGEST_TIME}",
                    property::INGEST_TIME_COLUMN
                )
            })
        };
        Ok(KeyIds { ingest_time_column: new.ingest_time_column.as_ref().map(column).transpose()?, ..ids })
    }
}

/// What to do about an insertion-time column that is gone or can't be told.
const OTHER_INGEST_TIME: &str = "Set it to another timestamp column, or unset it";

fn dropped_column(key: &str, name: Option<&String>, id: i32) -> String {
    let what_now = if key == property::INGEST_TIME_COLUMN {
        OTHER_INGEST_TIME
    } else {
        "Without it, Timelake can't tell the table's series and their rows apart: copy the rows into a new table"
    };
    let name = name.map_or_default(|n| format!(" {n:?}"));
    format!("{key} names the column{name} (field id {id}), which another program has dropped. {what_now}")
}

/// `"a", "b"`, or `nothing`.
fn quoted(names: &[impl fmt::Debug]) -> String {
    if names.is_empty() {
        return "nothing".to_string();
    }
    names.iter().map(|name| format!("{name:?}")).collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::slice::from_ref;

    use super::*;

    fn column(id: i32, name: &str, inside: Vec<PastColumn>) -> PastColumn {
        PastColumn { id, name: name.into(), required: id == 5, has_default: false, inside }
    }

    /// A schema with columns by id and name; the insertion time is required.
    fn schema(id: i32, columns: &[(i32, &str)]) -> PastSchema {
        PastSchema { id, columns: columns.iter().map(|&(id, name)| column(id, name, vec![])).collect() }
    }

    /// Ascending orders by these columns, with ids from 1 on.
    fn orders(by: &[&[i32]]) -> Vec<PastSortOrder> {
        by.iter().zip(1..).map(|(ids, id)| PastSortOrder { id, columns: ids.to_vec(), ascending: true }).collect()
    }

    const CREATED: [(i32, &str); 5] = [(1, "time"), (2, "device"), (3, "slot"), (4, "arrived"), (5, "_ingest_ts")];

    /// A table with the series key `device`, made with [`CREATED`]; then its columns were `later`.
    fn history(later: &[(i32, &str)]) -> ColumnHistory {
        ColumnHistory {
            schemas: vec![schema(1, later), schema(0, &CREATED)],
            current: 1,
            sort_orders: orders(&[&[2, 1]]),
            partition_specs: vec![PastPartitionSpec { id: 0, fields: vec![(1, "day".into())] }],
        }
    }

    fn contract(key: &str, ingest: &str) -> Contract {
        let properties =
            [(property::TIME_COLUMN, "time"), (property::SERIES_KEY, key), (property::INGEST_TIME_COLUMN, ingest)];
        Contract::from_properties(&HashMap::from(properties.map(|(k, v)| (k.to_string(), v.to_string())))).unwrap()
    }

    /// The series key, the time column, and the insertion time, with whether a name was another column's too.
    fn names(history: &ColumnHistory) -> StdResult<(String, String, String, bool), String> {
        let c = history.resolve(&contract("device", "_ingest_ts"))?;
        Ok((c.series_key.join(","), c.time_column.unwrap(), c.ingest_time_column.unwrap(), c.key_names_moved))
    }

    fn found(key: &str, time: &str, ingest: &str, moved: bool) -> (String, String, String, bool) {
        (key.into(), time.into(), ingest.into(), moved)
    }

    #[test]
    fn key_columns_keep_their_field_ids() {
        assert_eq!(names(&history(&CREATED)).unwrap(), found("device", "time", "_ingest_ts", false));
        // Another column is added, dropped, or renamed.
        let more = [(1, "time"), (2, "device"), (4, "sent"), (5, "_ingest_ts"), (6, "slot")];
        assert_eq!(names(&history(&more)).unwrap(), found("device", "time", "_ingest_ts", false));
        let renamed = [(1, "ts"), (2, "dev"), (3, "slot"), (4, "arrived"), (5, "inserted")];
        assert_eq!(names(&history(&renamed)).unwrap(), found("dev", "ts", "inserted", false));
        let swapped = [(1, "arrived"), (2, "slot"), (3, "device"), (4, "time"), (5, "_ingest_ts")];
        assert_eq!(names(&history(&swapped)).unwrap(), found("slot", "arrived", "_ingest_ts", true));
        let time = [(1, "at"), (2, "device"), (3, "slot"), (4, "time"), (5, "_ingest_ts")];
        assert_eq!(names(&history(&time)).unwrap(), found("device", "at", "_ingest_ts", true));
        let ingest = [(1, "time"), (2, "device"), (3, "slot"), (4, "_ingest_ts"), (5, "arrived")];
        assert_eq!(names(&history(&ingest)).unwrap(), found("device", "time", "arrived", true));
        // The old name belongs to a new column, now or for a while.
        let again = [(1, "time"), (2, "dev"), (5, "_ingest_ts"), (6, "device")];
        assert_eq!(names(&history(&again)).unwrap(), found("dev", "time", "_ingest_ts", true));
        let dropped = [(1, "time"), (2, "dev"), (5, "_ingest_ts")];
        let schemas = vec![schema(0, &CREATED), schema(1, &again), schema(2, &dropped)];
        let later = ColumnHistory { schemas, current: 2, ..history(&dropped) };
        assert_eq!(names(&later).unwrap(), found("dev", "time", "_ingest_ts", true));
    }

    /// Whether the last-value index of a table with these columns, one schema after the other, can have a value of
    /// another column.
    fn index_may_be_wrong(schemas: &[&[PastColumn]]) -> bool {
        let first = CREATED.map(|(id, name)| column(id, name, vec![])).to_vec();
        let schemas = schemas.iter().zip(0..).map(|(more, id)| PastSchema { id, columns: [&first, *more].concat() });
        let h = ColumnHistory { schemas: schemas.collect(), current: 0, ..history(&CREATED) };
        let c = h.resolve(&contract("device", "_ingest_ts")).unwrap();
        assert!(!c.key_names_moved, "the key's names are the same");
        assert_eq!(c.index_counts(), !c.names_moved);
        c.names_moved
    }

    /// Any column can have its name from another one, not only one of the key.
    #[test]
    fn names_of_values_move_too() {
        let c = |id: i32, name: &str| column(id, name, vec![]);
        let created = [c(6, "low"), c(7, "high")];
        assert!(!index_may_be_wrong(&[&created]));
        assert!(!index_may_be_wrong(&[&created, &[c(6, "bottom"), c(7, "high")]]), "renamed");
        assert!(!index_may_be_wrong(&[&created, &[c(7, "high")], &[c(7, "high"), c(8, "top")]]), "dropped, and added");
        assert!(index_may_be_wrong(&[&created, &[c(6, "high"), c(7, "low")]]), "swapped");
        assert!(index_may_be_wrong(&[&created, &[c(7, "high")], &[c(7, "high"), c(8, "low")]]), "added again");
        let renamed = [c(6, "bottom"), c(7, "high")];
        assert!(index_may_be_wrong(&[&created, &renamed, &[&renamed[..], &[c(8, "low")]].concat()]), "added again");
        assert!(index_may_be_wrong(&[&created, &[c(6, "high"), c(7, "low")], &created]), "swapped, and back");
    }

    /// The key's names may have moved if the key can't be told.
    #[test]
    fn an_index_counts_only_with_a_known_key() {
        let properties = [(property::TIME_COLUMN, "time"), (property::INGEST_TIME_COLUMN, "_ingest_ts")];
        let of_table = |key: &str, now: &[(i32, &str)]| {
            let properties = properties.into_iter().chain([(property::SERIES_KEY, key)]);
            let properties = properties.map(|(k, v)| (k.to_string(), v.to_string())).collect();
            Contract::of_table(&properties, &history(now)).unwrap()
        };
        let known = of_table("device", &CREATED);
        assert!(known.unknown_keys.is_none() && known.index_counts());
        let dropped = [CREATED[0], CREATED[2], CREATED[4]];
        for (key, now) in [("slot", &CREATED[..]), ("device", &dropped[..])] {
            let unknown = of_table(key, now);
            assert!(unknown.unknown_keys.is_some() && !unknown.index_counts());
        }
    }

    /// So can a field inside one, and one that only takes the place of another.
    #[test]
    fn names_inside_columns_move_too() {
        let c = |id: i32, name: &str| column(id, name, vec![]);
        for depth in 0..3 {
            let of = |fields: &[PastColumn]| {
                (0..depth).fold(column(20, "s", fields.to_vec()), |s, i| column(21 + i, "list", vec![s]))
            };
            let created = of(&[c(10, "low"), c(11, "high")]);
            let more = of(&[c(10, "low"), c(12, "mean"), c(11, "high")]);
            let fewer = of(&[c(11, "high")]);
            assert!(!index_may_be_wrong(&[&[], from_ref(&created), &[more], &[fewer]]), "added, and dropped");
            for (what, later) in [
                ("swapped", [c(10, "high"), c(11, "low")]),
                ("added again", [c(12, "low"), c(11, "high")]),
                ("another in its place", [c(12, "mean"), c(11, "high")]),
            ] {
                assert!(index_may_be_wrong(&[from_ref(&created), &[of(&later)]]), "{what}");
            }
        }
    }

    /// A column that a rollup, for one, has stored by its name: with the field id if `id` is set.
    #[test]
    fn a_stored_name_is_followed_to_its_column() {
        let same = |later: &[(i32, &str)], id| history(later).same_column("slot", id);
        for id in [Some(3), None] {
            assert_eq!(same(&CREATED, id), Ok(3));
            assert_eq!(same(&SWAPPED, id), Err(OtherColumn::Renamed("device".into())));
            assert_eq!(same(&[(1, "time")], id), Err(OtherColumn::Missing));
            assert_eq!(same(&[(1, "time"), (6, "slot")], id), Err(OtherColumn::Replaced));
        }
        // A name that only came later, and one that came back to its column.
        let h = history(&[(1, "time"), (6, "place")]);
        assert_eq!((h.same_column("place", None), h.id_now("place"), h.id_now("slot")), (Ok(6), Some(6), None));
        // Without the first schema, only an id tells.
        let mut h = history(&CREATED);
        h.schemas.remove(1);
        assert_eq!(h.same_column("slot", None), Err(OtherColumn::Unknown));
        assert_eq!(h.same_column("slot", Some(3)), Ok(3));
        assert_eq!(h.same_column("slot", Some(2)), Err(OtherColumn::Renamed("device".into())));
    }

    const SWAPPED: [(i32, &str); 4] = [(1, "time"), (2, "slot"), (3, "device"), (5, "_ingest_ts")];

    /// What a program that goes by names can't tell: that a column had another name, or shared one.
    #[test]
    fn columns_that_had_other_names() {
        let (no, yes) = (Some(false), Some(true));
        let other = |h: &ColumnHistory| [1, 2, 3, 4, 5].map(|id| h.had_other_name(id));
        let shared = |h: &ColumnHistory| [1, 2, 3, 4, 5].map(|id| h.shared_a_name(id));
        assert_eq!((other(&history(&CREATED)), shared(&history(&CREATED))), ([no; 5], [no; 5]));
        // The names are swapped, also if they were changed back since. The fourth column is gone.
        assert_eq!(other(&history(&SWAPPED)), [no, yes, yes, None, no]);
        assert_eq!(shared(&history(&SWAPPED)), [no, yes, yes, None, no]);
        let mut back = history(&SWAPPED);
        back.current = 0;
        assert_eq!((other(&back), shared(&back)), ([no, yes, yes, no, no], [no, yes, yes, no, no]));
        // A new name, and another column under the old one of a column that is gone, or that has a new one.
        let renamed = history(&[(1, "time"), (2, "unit"), (6, "slot")]);
        assert_eq!([1, 2, 6].map(|id| renamed.had_other_name(id)), [no, yes, yes]);
        assert_eq!([1, 2, 6].map(|id| renamed.shared_a_name(id)), [no, no, yes]);
        let taken = history(&[(1, "time"), (2, "unit"), (6, "device")]);
        assert_eq!([2, 6].map(|id| taken.shared_a_name(id)), [yes, yes]);
        // The fields inside a column count as well.
        let place = |fields: &[(i32, &str)]| {
            column(3, "place", fields.iter().map(|&(id, name)| column(id, name, vec![])).collect())
        };
        let with = |id, place| PastSchema { id, columns: vec![column(1, "time", vec![]), place] };
        let schemas = vec![with(0, place(&[(7, "x"), (8, "y")])), with(1, place(&[(7, "y"), (8, "x")]))];
        let inside = ColumnHistory { schemas, ..history(&CREATED) };
        assert_eq!([1, 3].map(|id| inside.shared_a_name(id)), [no, yes]);
        // Without the first schema, nothing tells.
        back.schemas.retain(|s| s.id != 0);
        back.current = 1;
        assert_eq!((back.had_other_name(1), back.shared_a_name(1)), (None, None));
    }

    /// The first sort order that isn't empty is the one the table was created with.
    #[test]
    fn the_first_sort_order_has_the_key() {
        // Another engine sorts by the column that has the name now.
        let h = ColumnHistory { sort_orders: orders(&[&[], &[2, 1], &[3, 1]]), ..history(&SWAPPED) };
        assert_eq!(names(&h).unwrap(), found("slot", "time", "_ingest_ts", true));
        // The setting has followed the swap.
        assert_eq!(h.resolve(&contract("slot", "_ingest_ts")).unwrap().series_key, ["slot"]);
        // One that doesn't end with the partition's time doesn't count: the oldest schema has the names.
        for by in [&[][..], &[&[][..]], &[&[3, 2]]] {
            let h = ColumnHistory { sort_orders: orders(by), ..history(&SWAPPED) };
            assert_eq!(names(&h).unwrap(), found("slot", "time", "_ingest_ts", true));
        }
        // One with more columns than the setting names does.
        let h = ColumnHistory { sort_orders: orders(&[&[2, 3, 1]]), ..history(&SWAPPED) };
        assert!(names(&h).unwrap_err().ends_with("--set series-key=slot,device"));
        // The first schema is gone, and no other one has the name.
        let renamed = [(1, "time"), (2, "dev"), (5, "_ingest_ts")];
        let mut h = history(&renamed);
        h.schemas.truncate(1);
        assert_eq!(names(&h).unwrap(), found("dev", "time", "_ingest_ts", true));
        // Now neither the order nor the schemas tell.
        h.sort_orders.clear();
        assert!(names(&h).unwrap_err().contains("the first schema is gone"));
        h.schemas = vec![schema(1, &CREATED)];
        assert!(names(&h).unwrap_err().contains("the first schema is gone"), "a name may have moved before");
    }

    /// After a swap, a schema with the names would say the wrong column. If the first one is gone,
    /// that could be the reason why they differ from the sort order, or another program changed the
    /// setting. With ids that Timelake stored, only a rename can be.
    #[test]
    fn stored_ids_decide() {
        let stored = r#"{"series-key":[2],"time-column":1,"ingest-time-column":5}"#;
        let ids: KeyIds = stored.parse().unwrap();
        assert_eq!(ids.to_string(), stored);
        assert!("[2,1]".parse::<KeyIds>().is_err());
        let with_ids = |key: &str| Contract { key_ids: Some(ids.clone()), ..contract(key, "_ingest_ts") };

        let mut h = history(&SWAPPED);
        h.schemas.truncate(1);
        assert!(names(&h).unwrap_err().contains("timelake alter TABLE --set series-key=slot"));
        let c = h.resolve(&with_ids("device")).unwrap();
        assert_eq!((c.series_key, c.key_ids.as_ref(), c.key_names_moved), (vec!["slot".to_string()], Some(&ids), true));
        // With a first sort order that isn't a key's, too, but not against one that is.
        h.sort_orders = orders(&[&[3]]);
        assert_eq!(h.resolve(&with_ids("device")).unwrap().series_key, ["slot"]);
        h.sort_orders = orders(&[&[3, 1]]);
        let why = h.resolve(&with_ids("device")).unwrap_err();
        assert!(why.contains("[2, 1], but the table was created with the key [3, 1]"), "{why}");

        let without_ingest =
            Contract { key_ids: Some(KeyIds { ingest_time_column: None, ..ids.clone() }), ..with_ids("device") };
        assert!(history(&CREATED).resolve(&without_ingest).unwrap_err().ends_with("--unset ingest-time-column"));
    }

    /// Another program changed or removed settings. Stored ids or the first sort order tell, and the
    /// command in the error is accepted.
    #[test]
    fn a_changed_setting_is_an_error_with_the_way_back() {
        let h = history(&CREATED);
        let ids: KeyIds = r#"{"series-key":[2],"time-column":1,"ingest-time-column":5}"#.parse().unwrap();
        // The table remembers it, since an older version may have written by the other columns.
        let changed = KeyIds { settings_changed: true, ..ids.clone() };
        assert_eq!(changed.to_string().parse::<KeyIds>().unwrap(), changed);
        for key_ids in [None, Some(ids.clone())] {
            let created = Contract { key_ids, ..contract("device", "_ingest_ts") };
            let with_key = |key: &[&str]| Contract {
                series_key: key.iter().map(ToString::to_string).collect(),
                ..created.clone()
            };
            let of_another = "If another engine created the table, copy the rows into a new one";
            for (key, names) in
                [(&["slot"][..], r#""slot""#), (&["device", "slot"], r#""device", "slot""#), (&[], "nothing")]
            {
                let why = h.resolve(&with_key(key)).unwrap_err();
                assert!(why.starts_with(&format!("timelake.series-key names {names}, but by")), "{why}");
                assert!(why.ends_with("timelake alter TABLE --set series-key=device"), "{why}");
                assert_eq!(why.contains(of_another), key.len() != 1, "{why}");
                assert_eq!(h.settle(&with_key(key), &created).unwrap(), changed);
            }
            let without_time = Contract { time_column: None, ..created.clone() };
            let why = h.resolve(&without_time).unwrap_err();
            assert!(
                why.starts_with(r#"timelake.time-column names nothing, but by the table's metadata it is "time""#),
                "{why}"
            );
            assert!(why.ends_with("timelake alter TABLE --set time-column=time"), "{why}");
            assert_eq!(h.settle(&without_time, &created).unwrap(), changed);

            // One at a time would be refused, so the command has both.
            let both = Contract { time_column: None, ..with_key(&["slot"]) };
            assert!(h.resolve(&both).unwrap_err().ends_with("--set series-key=device --set time-column=time"));
            assert_eq!(h.settle(&both, &created).unwrap(), changed);
            let back = Contract { key_ids: Some(changed.clone()), ..created.clone() };
            let resolved = h.resolve(&back).unwrap();
            assert!(resolved.key_names_moved && !resolved.index_counts());
            assert_eq!(h.settle(&back, &created).unwrap(), changed, "for good");
            // The files aren't sorted by the insertion time.
            assert_eq!(h.settle(&created, &created).unwrap(), ids);
            let another_time =
                Contract { ingest_time_column: Some("arrived".into()), key_ids: Some(ids.clone()), ..created.clone() };
            assert_eq!(h.settle(&another_time, &created).unwrap(), ids);

            // Sorted by the time alone: another engine's table, or the setting was added.
            let by_time = ColumnHistory { sort_orders: orders(&[&[1]]), ..h.clone() };
            let key_ids = created.key_ids.clone().map(|ids| KeyIds { series_key: vec![], ..ids });
            let why = by_time.resolve(&Contract { key_ids, ..created.clone() }).unwrap_err();
            assert!(why.contains(of_another) && !why.contains("timelake alter"), "{why}");
        }
        // Without a time column, the only name isn't taken for one.
        let unsorted = ColumnHistory { sort_orders: vec![], ..h };
        let why = unsorted.resolve(&Contract { time_column: None, ..contract("device", "") }).unwrap_err();
        assert!(why.contains(r#"mean ("device")"#) && why.contains("no time column is set"), "{why}");
    }

    /// The settings take the names that the same columns have now, one at a time or together.
    #[test]
    fn settings_settle_on_the_same_columns() {
        let h = history(&[(1, "ts"), (2, "dev"), (3, "slot"), (4, "arrived"), (6, "_ingest_ts")]);
        let settle = |old: &Contract, key: &str, time: &str, ingest: Option<&str>| {
            let new = Contract {
                series_key: key.split(',').filter(|s| !s.is_empty()).map(str::to_string).collect(),
                time_column: (!time.is_empty()).then(|| time.into()),
                ingest_time_column: ingest.map(str::to_string),
                ..old.clone()
            };
            h.settle(old, &new).ok().map(|ids| ids.to_string())
        };
        // The insertion-time column was dropped, and another one has its name.
        let old = contract("device", "_ingest_ts");
        let without = Some(r#"{"series-key":[2],"time-column":1}"#.to_string());
        assert_eq!(settle(&old, "device", "time", None), without);
        assert_eq!(settle(&old, "dev", "ts", None), without);
        let with = Some(r#"{"series-key":[2],"time-column":1,"ingest-time-column":4}"#.to_string());
        assert_eq!(settle(&old, "device", "ts", Some("arrived")), with);
        assert_eq!(settle(&old, "dev", "ts", Some("_ingest_ts")), None, "nobody said that the new one is meant");
        for (key, time) in [("", "time"), ("slot", "time"), ("dev,slot", "time"), ("dev", "arrived"), ("dev", "")] {
            assert_eq!(settle(&old, key, time, None), None, "{key:?}, {time:?}");
        }
        assert_eq!(settle(&old, "device", "time", Some("gone")), None);
        // Once it is settled, it can't change again.
        let old =
            Contract { key_ids: Some(r#"{"series-key":[2],"time-column":1}"#.parse().unwrap()), ..contract("dev", "") };
        assert_eq!(settle(&old, "dev", "ts", Some("arrived")), None);
        assert_eq!(settle(&old, "dev", "ts", None), without);
        // A table without a time column gets no key.
        let plain = Contract { time_column: None, series_key: vec![], ..contract("dev", "") };
        assert_eq!(settle(&plain, "", "ts", None), None);
    }

    #[test]
    fn columns_that_cannot_be_told_are_an_error() {
        let error = |h: &ColumnHistory, key: &str, ingest: &str| h.resolve(&contract(key, ingest)).unwrap_err();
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
            why.starts_with(r#"timelake.series-key names "sensor", but by the table's metadata it is "device""#),
            "{why}"
        );
        let mut unsorted = history(&CREATED);
        unsorted.sort_orders.clear();
        let why = error(&unsorted, "sensor", "_ingest_ts");
        assert!(why.contains(r#"mean ("sensor", "time")"#) && why.contains("no schema has these names"), "{why}");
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

    /// A name that two columns have had is the one's that has no nulls. The oldest schema would say
    /// the other one after a swap that the setting followed.
    #[test]
    fn the_insertion_time_is_the_required_column() {
        let h = history(&[(1, "time"), (2, "device"), (4, "_ingest_ts"), (5, "arrived")]);
        for setting in ["_ingest_ts", "arrived"] {
            assert_eq!(h.resolve(&contract("device", setting)).unwrap().ingest_time_column.unwrap(), "arrived");
        }
    }

    /// One property followed a rename and the other didn't: no schema has both names.
    #[test]
    fn properties_can_have_names_from_different_schemas() {
        let renamed = history(&[(1, "ts"), (2, "dev"), (3, "slot"), (5, "_ingest_ts")]);
        let key = |history: &ColumnHistory, key| history.resolve(&contract(key, "_ingest_ts")).map(|c| c.series_key);
        assert_eq!(key(&renamed, "dev").unwrap(), ["dev"]);
        assert!(key(&renamed, "slot").is_err(), "never a name of the column that the table is sorted by");
    }

    /// The way out of an error: the property is set to the name that the column has now.
    #[test]
    fn a_property_can_name_the_column_as_it_is_called_now() {
        // Adopted after a swap: the sort order was made for the names as they are now.
        let h = ColumnHistory { sort_orders: orders(&[&[3, 1]]), ..history(&SWAPPED) };
        assert_eq!(h.resolve(&contract("device", "_ingest_ts")).unwrap().series_key, ["device"]);
        let h = history(&SWAPPED);
        assert_eq!(h.resolve(&contract("slot", "_ingest_ts")).unwrap().series_key, ["slot"]);
    }

    /// Another program can add sort orders, and make one of them the table's default.
    #[test]
    fn the_key_has_its_sort_orders() {
        let of = |h: &ColumnHistory| h.resolve(&contract("device", "_ingest_ts")).unwrap();
        let mut h = history(&CREATED);
        assert_eq!(of(&h).key_sort_orders, [1]);
        h.sort_orders = orders(&[&[2, 1], &[1], &[1, 2], &[2, 1, 3], &[2, 1], &[2, 1]]);
        h.sort_orders[4].ascending = false;
        let named = |c: &Contract| [Some(1), Some(6), Some(2), None].map(|id| c.names_key_order(id));
        let c = of(&h);
        assert_eq!((&c.key_sort_orders[..], c.written_sort_order()), (&[1, 6][..], Some(6)));
        assert_eq!(named(&c), [true, true, false, false]);
        let swapped = ColumnHistory { sort_orders: h.sort_orders.clone(), ..history(&SWAPPED) };
        assert_eq!(of(&swapped).key_sort_orders, [1, 6]);
        h.sort_orders.retain(|order| order.id == 2);
        assert_eq!(h.resolve(&contract("", "_ingest_ts")).unwrap().written_sort_order(), Some(2));
        let plain = Contract::of_table(&HashMap::new(), &h).unwrap();
        assert_eq!((plain.key_sort_orders.len(), plain.written_sort_order()), (0, None), "a table without a key");
    }
}
