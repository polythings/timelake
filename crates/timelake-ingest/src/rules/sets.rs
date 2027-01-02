//! Where a pipeline's rule sets are stored: each as numbered files in a folder of its own, which isn't in the table's, so
//! that they outlive it. A change is the next file, so a rule set is replaced in one step, and two programs that change
//! it don't lose each other's work.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use timelake::Table;
use timelake_format::layout::rule_sets_dir;

use crate::config::{RuleConfig, RuleSet, Selector, SettingConfig};
use crate::destination::AppendError;
use crate::error::{Error, Result};
use crate::numbered::{Numbered, Version, all_in};

const EXTENSION: &str = "json";

/// The rule set that has the rules of the YAML file. No other can have this name, since theirs begin with a letter or a
/// digit.
pub(super) const FILE: &str = "_file";

/// The longest name of a rule set, in bytes: it is that of a folder.
const MAX_NAME: usize = 128;

/// The rule sets of a pipeline.
#[derive(Debug)]
pub(super) struct SetStore {
    objects: Arc<dyn ObjectStore>,
    folder: Path,
    uri: String,
}

/// A rule set as it was when somebody looked.
#[derive(Clone, Debug)]
pub(super) struct Stored {
    pub number: u64,
    pub content: Arc<Content>,
}

/// All rule sets of a pipeline, by name.
pub(super) type Sets = BTreeMap<String, Stored>;

/// What is in a rule set, piece by piece, so that one that this Timelake can't read doesn't stop the others.
#[derive(Debug, Default)]
pub(super) struct Content {
    pub rules: Vec<Result<RuleConfig, Wrong>>,
    pub settings: Vec<Result<SettingConfig, WrongSetting>>,
    pub series: Vec<Result<Map<String, Value>, Wrong>>,
    pub retired: Vec<Result<Selector, Wrong>>,
    /// The keys that this Timelake doesn't know: a newer one can have stored it.
    pub unknown: Vec<String>,
    /// Why nothing of it can be read.
    pub unreadable: Option<String>,
}

/// Something that can't be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Wrong {
    /// Its name, if it has one.
    pub name: Option<String>,
    pub why: String,
}

/// A setting that can't be read.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct WrongSetting {
    /// With the name of its rule.
    pub wrong: Wrong,
    /// Its key, and the series or groups that it is for, if these can be read.
    pub is_for: Option<(Option<String>, Vec<Selector>)>,
}

/// A rule set as it is stored, before anybody knows whether its pieces can be read.
#[derive(Default, Deserialize)]
#[serde(default)]
struct Raw {
    rules: Vec<Value>,
    settings: Vec<Value>,
    series: Vec<Value>,
    retired: Vec<Value>,
    #[serde(flatten)]
    others: BTreeMap<String, Value>,
}

impl Stored {
    /// `set`, which isn't stored yet.
    pub(super) fn of(set: &RuleSet) -> Result<Self> {
        let file = serde_json::to_vec(set).map_err(|e| Error::config(format!("rules: {e}")))?;
        Ok(Self { number: 0, content: Arc::new(Content::read(&file)) })
    }
}

impl Content {
    fn read(file: &[u8]) -> Self {
        fn each<T: DeserializeOwned>(all: Vec<Value>, name: &str) -> Vec<Result<T, Wrong>> {
            let one = |value: Value| {
                let name = value.get(name).and_then(Value::as_str).map(str::to_string);
                T::deserialize(value).map_err(|e| Wrong { name, why: e.to_string() })
            };
            all.into_iter().map(one).collect()
        }
        let setting = |value: Value| {
            #[derive(Deserialize)]
            struct IsFor {
                key: Option<String>,
                #[serde(rename = "for")]
                groups: Vec<Selector>,
            }
            let is_for = IsFor::deserialize(&value).ok().map(|IsFor { key, groups }| (key, groups));
            let one = each(vec![value], "rule").pop()?;
            Some(one.map_err(|wrong| WrongSetting { wrong, is_for }))
        };
        match serde_json::from_slice::<Raw>(file) {
            Ok(Raw { rules, settings, series, retired, others }) => Self {
                rules: each(rules, "name"),
                settings: settings.into_iter().filter_map(setting).collect(),
                series: each(series, ""),
                retired: each(retired, ""),
                unknown: others.into_keys().collect(),
                unreadable: None,
            },
            Err(e) => Self { unreadable: Some(e.to_string()), ..Self::default() },
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        let Self { rules, settings, series, retired, unknown, unreadable } = self;
        rules.is_empty()
            && settings.is_empty()
            && series.is_empty()
            && retired.is_empty()
            && unknown.is_empty()
            && unreadable.is_none()
    }
}

/// Whether a program can give a rule set this name.
pub(super) fn check_name(name: &str) -> Result<()> {
    let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
    let begins_well = name.bytes().next().is_some_and(|first| first.is_ascii_alphanumeric());
    if begins_well && name.len() <= MAX_NAME && name.bytes().all(plain) {
        return Ok(());
    }
    Err(Error::config(format!(
        "a rule set's name has 1 to {MAX_NAME} letters, digits, `.`, `_`, and `-`, and begins with a letter or a digit; \
         got {name:?}"
    )))
}

/// Why nothing of a rule set can be read, by its name, and the number of its newest file.
pub(super) type Unreadable = BTreeMap<String, (u64, String)>;

/// Those of `sets` that can be read, and the others.
pub(super) fn split(sets: Sets) -> (Sets, Unreadable) {
    let mut unreadable = Unreadable::new();
    let mut readable = sets;
    readable.retain(|name, stored| {
        let why = stored.content.unreadable.as_ref();
        unreadable.extend(why.map(|why| (name.clone(), (stored.number, why.clone()))));
        why.is_none()
    });
    (readable, unreadable)
}

impl SetStore {
    /// Those of `pipeline` for `table`.
    pub(super) fn of(table: &Table, pipeline: &str) -> Result<Self> {
        let storage = table.lake().storage();
        let uri = rule_sets_dir(table.lake().location(), table.name(), pipeline);
        Ok(Self { objects: storage.object_store(), folder: storage.path(&uri)?, uri })
    }

    /// Where they are, for people.
    pub(super) fn uri(&self) -> &str {
        &self.uri
    }

    fn files(&self, name: &str) -> Numbered {
        Numbered::new(self.objects.clone(), self.folder.clone().join(name), EXTENSION)
    }

    /// The rule sets as they are now. Those that are as in `known` aren't read again.
    pub(super) async fn load(&self, known: &Sets) -> Result<Sets, AppendError> {
        let there = all_in(&*self.objects, &self.folder, EXTENSION).await.map_err(timelake::Error::from)?;
        let mut sets = Sets::new();
        for (name, number) in there {
            let stored = match known.get(&name).filter(|known| known.number == number) {
                Some(known) => known.clone(),
                None => self.newest(&name).await?,
            };
            sets.insert(name, stored);
        }
        Ok(sets)
    }

    async fn newest(&self, name: &str) -> Result<Stored, AppendError> {
        let files = self.files(name);
        loop {
            let version = files.newest().await.map_err(timelake::Error::from)?;
            if version.number() == 0 {
                return Ok(Stored { number: 0, content: Arc::default() });
            }
            // It is gone if others have stored two more since. Then there is a newer one.
            let Some(file) = files.read(&version).await.map_err(timelake::Error::from)? else { continue };
            return Ok(Stored { number: version.number(), content: Arc::new(Content::read(&file)) });
        }
    }

    /// The rule set `name`, or an empty one. Errs if this Timelake can't read all of it.
    pub(super) async fn read(&self, name: &str) -> Result<RuleSet> {
        let files = self.files(name);
        loop {
            let version = files.newest().await.map_err(timelake::Error::from)?;
            if version.number() == 0 {
                return Ok(RuleSet::default());
            }
            if let Some(file) = files.read(&version).await.map_err(timelake::Error::from)? {
                return whole(name, &file);
            }
        }
    }

    /// Stores what `change` makes of the rule set `name`, until no other program has changed it meanwhile. Returns
    /// whether anything is different.
    ///
    /// `lost` is the last number that somebody knows if its files are gone. Then also an empty one is something else,
    /// and the numbers go on from there, since whoever knows a number doesn't read the file again.
    pub(super) async fn change(
        &self,
        name: &str,
        lost: Option<u64>,
        change: impl Fn(&[u8]) -> Result<RuleSet>,
    ) -> Result<bool> {
        let files = self.files(name);
        loop {
            let version = files.newest().await.map_err(timelake::Error::from)?;
            let old = match files.read(&version).await.map_err(timelake::Error::from)? {
                Some(file) => file,
                None if version.number() == 0 => Bytes::from_static(b"{}"),
                None => continue,
            };
            let new = change(&old)?;
            new.check()?;
            let new = serde_json::to_vec(&new).map_err(|e| Error::config(format!("rules: {e}")))?;
            if new == *old && !(lost.is_some() && version.number() == 0) {
                return Ok(false);
            }
            let version = if version.number() == 0 { Version::gone(lost.unwrap_or(0)) } else { version };
            if files.write(version, new.into()).await.map_err(timelake::Error::from)?.is_some() {
                return Ok(true);
            }
        }
    }
}

/// The rule set `name` from its `file`.
pub(crate) fn whole(name: &str, file: &[u8]) -> Result<RuleSet> {
    serde_json::from_slice(file).map_err(|e| Error::config(format!("the stored rule set {name:?} can't be read: {e}")))
}
