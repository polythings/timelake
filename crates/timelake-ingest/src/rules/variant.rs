//! A rule with the limits that it has for a series or group: its own, or those of a setting.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value;
use uuid::Uuid;

use timelake_format::contract::duration_micros;

use super::check::{Check, Memory};
use super::events::NAMESPACE;
use super::select::{Index, Rank, parsed};
use super::telling::Telling;
use crate::config::{OnChange, RuleConfig, RuleKind};

/// What tells the memories of a series or group apart.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Which {
    pub rule: Arc<str>,
    /// The key of the setting, if it has one.
    pub key: Option<Arc<str>>,
    /// Whether it isn't about what the rule looks for, but about the condition without which it doesn't look.
    pub is_while: bool,
}

impl Which {
    pub(super) fn new(rule: &str, key: Option<&str>) -> Self {
        Self { rule: rule.into(), key: key.map(Arc::from), is_while: false }
    }
}

/// What a memory was made by: two hashes, or 0. So a change is noticed also if it was made while nothing ran.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Made {
    /// Of the limits and times that the rule compares with.
    pub limits: u64,
    /// Of the rest that decides what it finds. Not of what is only copied into events, and not of `late_rows`, whose
    /// change every look allows for ([`ReadingRule::adopt`](super::readings::ReadingRule::adopt)).
    pub meaning: u64,
}

pub(super) fn hash(value: &Value) -> u64 {
    // With 1 more bit than none.
    Uuid::new_v5(&NAMESPACE, value.to_string().as_bytes()).as_u64_pair().0 | 1
}

impl Made {
    pub(super) fn of(rule: &RuleConfig) -> Result<Self, String> {
        let (kind, limits) = rule.kind.split()?;
        let RuleConfig { filter, per, only_while, .. } = rule;
        let meaning = serde_json::json!([kind, filter, per, only_while]);
        Ok(Self { limits: hash(&limits), meaning: hash(&meaning) })
    }
}

/// A rule with one set of limits.
#[derive(Debug)]
pub(super) struct Variant {
    pub which: Which,
    /// The rule's place among all.
    pub place: usize,
    pub enabled: bool,
    pub kind: RuleKind,
    pub severity: Option<String>,
    pub target: Option<String>,
    /// As JSON.
    pub params: Option<String>,
    /// `None` for missing data, which no row shows.
    pub check: Option<Check>,
    pub telling: Telling,
    /// How long the clock waits for rows that are on their way (µs).
    pub settle: i64,
    pub on_change: OnChange,
    pub made: Made,
    /// The rule sets that it comes from, with their versions, for people: `north/v3`. `None` for the YAML file.
    pub version: Option<String>,
}

impl Variant {
    /// `rule`, which has the limits of the setting `key` already. `settle` is what it has if it doesn't say (µs).
    pub(super) fn new(rule: &RuleConfig, key: Option<&str>, place: usize, settle: i64) -> Result<Self, String> {
        Ok(Self {
            which: Which::new(&rule.name, key),
            place,
            enabled: rule.enabled,
            kind: rule.kind.clone(),
            severity: rule.severity.clone(),
            target: rule.target.clone(),
            params: rule.params.clone().map(|params| Value::Object(params).to_string()),
            check: Check::of(&rule.kind),
            telling: Telling { interval: duration_micros(rule.min_interval) },
            settle: rule.settle.map_or(settle, duration_micros),
            on_change: rule.on_change,
            made: Made::of(rule)?,
            version: None,
        })
    }

    /// Nothing, for a series or group that the rule hasn't heard of, or not since its last event, which was at
    /// `newest_event`.
    pub(super) fn nothing(&self, newest_event: Option<i64>) -> Memory {
        Memory { newest_event, made: self.made, ..Memory::default() }
    }
}

/// The limits of a setting.
#[derive(Debug)]
pub(super) struct Setting {
    pub key: Option<String>,
    /// `None` if it can't be used.
    pub variant: Option<Arc<Variant>>,
}

/// All that a rule is, for one series or another.
#[derive(Debug)]
pub(super) struct Variants {
    /// The rule with its own limits, unless it only applies with settings.
    own: Option<Arc<Variant>>,
    settings: Vec<Setting>,
    /// Which of `settings` are for a series or group. They are in the order in which they count.
    index: Index,
}

impl Variants {
    pub(super) fn new(own: Option<Arc<Variant>>, settings: Vec<Setting>, index: Index) -> Self {
        Self { own, settings, index }
    }

    /// Those that look at the series or group `name`, the one without a key first.
    pub(super) fn of(&self, name: &str) -> Vec<&Arc<Variant>> {
        if self.index.is_empty() {
            return self.own.iter().collect();
        }
        let best = self.closest(name);
        let own = self.own.iter().filter(|_| !best.contains_key(&None));
        let settings = best.values().filter_map(|setting| setting.variant.as_ref());
        own.chain(settings).filter(|variant| variant.enabled).collect()
    }

    /// The settings that count for `name`, by their keys.
    fn closest(&self, name: &str) -> BTreeMap<Option<&str>, &Setting> {
        let mut best: BTreeMap<Option<&str>, (Rank, usize)> = BTreeMap::new();
        let name = parsed(name);
        for (of, rank) in self.index.find(&name) {
            let known = best.entry(self.settings[of].key.as_deref()).or_insert((rank, of));
            if (rank, std::cmp::Reverse(of)) > (known.0, std::cmp::Reverse(known.1)) {
                *known = (rank, of);
            }
        }
        best.into_iter().map(|(key, (_, of))| (key, &self.settings[of])).collect()
    }

    /// Whether the setting with this key that counts for `name` can't be used.
    pub(super) fn is_unclear(&self, name: &str, key: Option<&str>) -> bool {
        !self.index.is_empty() && self.closest(name).get(&key).is_some_and(|setting| setting.variant.is_none())
    }

    /// The one with this key, if it looks at `name`.
    pub(super) fn find(&self, name: &str, key: Option<&str>) -> Option<&Arc<Variant>> {
        self.of(name).into_iter().find(|variant| variant.which.key.as_deref() == key)
    }

    /// The rule with its own limits and all settings.
    pub(super) fn all(&self) -> impl Iterator<Item = &Arc<Variant>> {
        self.own.iter().chain(self.settings.iter().filter_map(|setting| setting.variant.as_ref()))
    }
}
