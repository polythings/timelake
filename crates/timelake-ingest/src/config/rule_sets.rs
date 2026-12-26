//! Rule sets: rules, settings of rules for some of the series, and what is known of the series. They are stored in the
//! lake, where a program can replace them while pipelines run (spec 36).

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::rules::yes;
use super::{Config, LimitsConfig, RuleConfig, RuleKind, Secret, is_default, optional_as_text, optional_duration};
use crate::error::{Error, Result};

/// The keys of [`RuleEngineConfig`] that are stored with the rules.
pub(super) const STORED: [&str; 3] = ["settings", "series", "retired"];

/// What there is to the rules besides, and how they change while the pipeline runs.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RuleEngineConfig {
    /// How often to look for rule sets that another program has changed, with one listing. The default is 5 s if there
    /// is a rule when the pipeline opens, and never if there is none. With `0s` it doesn't look: changes count once the
    /// pipeline is opened again, or once another process that works on the same rows has learned of them.
    #[serde(deserialize_with = "optional_duration")]
    pub look_every: Option<Duration>,
    /// Rule sets that have to be there when the pipeline opens. Without them it doesn't open, so that nobody takes a
    /// lake that has lost them for one that never had any.
    pub rule_sets: Vec<String>,
    /// An address where rule sets are read and written by HTTP. Without it there is none.
    pub http: Option<RuleHttpConfig>,
    /// Settings of the rules for some of the series or groups.
    pub settings: Vec<SettingConfig>,
    /// See [`RuleSet::series`].
    pub series: Vec<Map<String, Value>>,
    /// See [`RuleSet::retired`].
    pub retired: Vec<Selector>,
}

impl RuleEngineConfig {
    /// `data_tokens` are those of the inputs.
    pub(super) fn validate<'a>(&self, mut data_tokens: impl Iterator<Item = &'a Secret>) -> Result<()> {
        let Some(RuleHttpConfig { token, .. }) = &self.http else { return Ok(()) };
        if token.expose().trim().is_empty() {
            return Err(Error::config("rule_engine.http.token: must not be blank"));
        }
        if data_tokens.any(|data| data.expose() == token.expose()) {
            return Err(Error::config(
                "rule_engine.http.token: must not be the token of an input, or whoever sends data could change rules",
            ));
        }
        Ok(())
    }
}

/// Where rule sets are read and written by HTTP.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleHttpConfig {
    /// The address to listen at (default `127.0.0.1:9465`, which only this machine reaches).
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// The bearer token that requests need. Another one than that of an input: who sends data shouldn't change rules.
    pub token: Secret,
}

fn default_listen() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 9465).into()
}

/// Rules, and what belongs to them. A program replaces a rule set as a whole, and doesn't touch the others.
///
/// ```
/// let set: timelake_ingest::RuleSet = serde_json::from_str(r#"{
///   "settings": [
///     { "rule": "overheated", "for": [{ "device": "p-17" }, { "device": { "like": "t-%" } }], "limits": { "max": 95 } }
///   ],
///   "retired": [{ "device": "p-03" }]
/// }"#)?;
/// assert_eq!(set.settings[0].rule, "overheated");
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RuleSet {
    /// Its rules. If another rule set has one of the same name, that of the YAML file counts, and otherwise that of the
    /// rule set whose name comes first in the alphabet.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<RuleConfig>,
    /// Settings for rules of any rule set.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub settings: Vec<SettingConfig>,
    /// Series that are known although they may never have sent a row, each with all columns of the series key:
    /// `missing_data` reports them, too ([`never_sent`](super::MissingRule::never_sent)).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub series: Vec<Map<String, Value>>,
    /// Series that rules don't look at any more. Their open incidents end.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub retired: Vec<Selector>,
}

/// What a rule does differently for some of the series or groups that it is about.
///
/// A rule applies everywhere with its own limits, unless it says `settings_only: true`. A setting without a `key`
/// replaces those for its series. One with a `key` applies beside them, with incidents of its own. Of several with the
/// same key for one series, that with exact values comes before one with a pattern, then that which names more columns,
/// then that with the longest pattern, and then that of the rule set which comes first.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingConfig {
    /// The rule's name.
    pub rule: String,
    /// Tells several settings apart that apply side by side, such as `high` and `very-high`. It is in the events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// `for`: the series or groups that it is for, each with a progress of its own.
    #[serde(rename = "for")]
    pub groups: Vec<Selector>,
    /// `false` turns the rule off there.
    #[serde(default = "yes", skip_serializing_if = "Clone::clone")]
    pub enabled: bool,
    /// Limits and times that replace those of the rule, by the names that they have there: `{"max": 95, "for": "1m"}`.
    /// One that is `null` isn't there any more.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub limits: Map<String, Value>,
    /// Instead of the rule's.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "optional_as_text",
        deserialize_with = "optional_duration"
    )]
    pub min_interval: Option<Duration>,
    /// Instead of the rule's.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "optional_as_text",
        deserialize_with = "optional_duration"
    )]
    pub settle: Option<Duration>,
    /// Instead of the rule's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub severity: Option<String>,
    /// Instead of the rule's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// Instead of the rule's, as a whole.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Map<String, Value>>,
}

/// Which series or groups something is for: those that match in every column that is named. They are columns of the
/// series key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Selector(pub BTreeMap<String, Match>);

/// How a value of the series key has to be.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Match {
    /// `{"like": "t-%"}`: `%` stands for any text and `_` for one character, as in SQL. `\` in front of one of them
    /// takes that away.
    Like {
        /// The pattern.
        like: String,
    },
    /// This one.
    Is(Value),
}

/// Changes a rule set in one step, and keeps what it doesn't name: what a program sends that sets one rule or one limit.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RuleSetChange {
    /// What to take away first.
    pub remove: Removed,
    /// Each replaces the rule of the same name, or is added.
    pub rules: Vec<RuleConfig>,
    /// Each replaces the setting with the same `rule`, `key`, and `for`, or is added.
    pub settings: Vec<SettingConfig>,
    /// To add.
    pub series: Vec<Map<String, Value>>,
    /// To add.
    pub retired: Vec<Selector>,
}

/// What a [`RuleSetChange`] takes away. What isn't there is ignored.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Removed {
    /// The names of rules.
    pub rules: Vec<String>,
    /// Settings.
    pub settings: Vec<SettingId>,
    /// Of [`RuleSet::series`].
    pub series: Vec<Map<String, Value>>,
    /// Of [`RuleSet::retired`].
    pub retired: Vec<Selector>,
}

/// What tells a setting from the others of its rule set.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettingId {
    /// The rule's name.
    pub rule: String,
    /// The setting's key, if it has one.
    #[serde(default)]
    pub key: Option<String>,
    /// `for`: the same as in the setting.
    #[serde(rename = "for")]
    pub groups: Vec<Selector>,
}

impl SettingConfig {
    fn is(&self, rule: &str, key: Option<&str>, groups: &[Selector]) -> bool {
        self.rule == rule && self.key.as_deref() == key && self.groups == groups
    }

    /// What it is, for people.
    pub(crate) fn name(&self) -> String {
        let key = self.key.as_ref().map_or(String::new(), |key| format!(" {key:?}"));
        let groups = serde_json::to_string(&self.groups).unwrap_or_default();
        format!("setting{key} of the rule {:?} for {groups}", self.rule)
    }

    /// `rule` as it is where this setting applies, or why the two don't go together.
    pub(crate) fn applied_to(
        &self,
        rule: &RuleConfig,
        max_age: Duration,
        limits: &LimitsConfig,
    ) -> Result<RuleConfig, String> {
        if self.groups.is_empty() {
            return Err("for: needs the series or groups that it is for".into());
        }
        let mut rule = rule.clone();
        if !self.limits.is_empty() {
            let mut kind = serde_json::to_value(&rule.kind).map_err(|e| e.to_string())?;
            let Some((_, Value::Object(keys))) = kind.as_object_mut().and_then(|kind| kind.iter_mut().next()) else {
                return Err("limits: the rule has none".into());
            };
            for (key, value) in &self.limits {
                if !rule.kind.limits().contains(&key.as_str()) {
                    return Err(format!(
                        "limits: {key:?} isn't one of those that the rule has ({})",
                        rule.kind.limits().join(", ")
                    ));
                }
                keys.insert(key.clone(), value.clone());
            }
            rule.kind = serde_json::from_value(kind).map_err(|e| format!("limits: {e}"))?;
        }
        rule.enabled = self.enabled;
        rule.min_interval = self.min_interval.unwrap_or(rule.min_interval);
        rule.settle = self.settle.or(rule.settle);
        for (own, other) in [(&mut rule.severity, &self.severity), (&mut rule.target, &self.target)] {
            if other.is_some() {
                own.clone_from(other);
            }
        }
        if self.params.is_some() {
            rule.params.clone_from(&self.params);
        }
        rule.check(max_age, limits)?;
        Ok(rule)
    }
}

impl RuleKind {
    /// The limits and times that a setting can replace.
    fn limits(&self) -> &'static [&'static str] {
        match self {
            Self::Range(_) => &["min", "max", "hysteresis", "for", "count"],
            Self::RateOfChange(_) => &["max", "per"],
            Self::Flatline(_) => &["for", "tolerance"],
            Self::MissingData(_) => &["after", "never_sent"],
            Self::Sql(_) => &["for", "count"],
            Self::TooOften(_) => &["count", "within"],
            Self::Expected(_) => &["within"],
        }
    }

    /// The kind as JSON, without its limits, and these. Both together say all that it is.
    pub(crate) fn split(&self) -> Result<(Value, Value), String> {
        let mut kind = serde_json::to_value(self).map_err(|e| e.to_string())?;
        let mut limits = Map::new();
        if let Some(Value::Object(keys)) = kind.as_object_mut().and_then(|kind| kind.values_mut().next()) {
            limits.extend(self.limits().iter().filter_map(|key| keys.remove_entry(*key)));
        }
        Ok((kind, Value::Object(limits)))
    }
}

impl RuleSet {
    pub(crate) fn is_empty(&self) -> bool {
        is_default(self)
    }

    /// Errs if something in it can never be used, whatever the table and the other rule sets are like, and if it has a
    /// variable (`${NAME}`): whoever reads it would get the text, and a value would be stored in the lake.
    pub(crate) fn check(&self) -> Result<()> {
        let mut names = HashSet::new();
        for rule in &self.rules {
            if rule.name.is_empty() {
                return Err(Error::config("rules: a rule needs a name"));
            }
            if !names.insert(&rule.name) {
                return Err(Error::config(format!("rules: two rules are named {:?}", rule.name)));
            }
        }
        let mut names = HashSet::new();
        for setting in &self.settings {
            if !names.insert(setting.name()) {
                return Err(Error::config(format!("settings: there are two of this one: {}", setting.name())));
            }
        }
        let value = serde_json::to_value(self).map_err(|e| Error::config(format!("rules: {e}")))?;
        match with_variable(&value) {
            Some(text) => Err(Error::config(format!(
                "rules: {text:?} has a variable. Rules are stored in the lake, and `params` go into every event, so \
                 they can't have any"
            ))),
            None => Ok(()),
        }
    }

    pub(crate) fn apply(&mut self, change: RuleSetChange) {
        let RuleSetChange { remove, rules, settings, series, retired } = change;
        self.rules.retain(|rule| !remove.rules.contains(&rule.name));
        self.settings
            .retain(|setting| !remove.settings.iter().any(|id| setting.is(&id.rule, id.key.as_deref(), &id.groups)));
        self.series.retain(|one| !remove.series.contains(one));
        self.retired.retain(|one| !remove.retired.contains(one));
        put(&mut self.rules, rules, |rule| rule.name.clone());
        put(&mut self.settings, settings, SettingConfig::name);
        put(&mut self.series, series, |one| serde_json::to_string(one).unwrap_or_default());
        put(&mut self.retired, retired, |one| serde_json::to_string(one).unwrap_or_default());
    }
}

/// Puts each of `new` in the place of the one in `all` with the same name, or behind them.
fn put<T>(all: &mut Vec<T>, new: Vec<T>, name: impl Fn(&T) -> String) {
    if new.is_empty() {
        return;
    }
    let mut places: HashMap<String, usize> = all.iter().enumerate().map(|(place, one)| (name(one), place)).collect();
    for one in new {
        match places.entry(name(&one)) {
            Entry::Occupied(place) => all[*place.get()] = one,
            Entry::Vacant(place) => {
                place.insert(all.len());
                all.push(one);
            }
        }
    }
}

fn with_variable(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) => text.contains("${").then_some(text),
        Value::Array(items) => items.iter().find_map(with_variable),
        Value::Object(fields) => fields
            .iter()
            .find_map(|(key, value)| if key.contains("${") { Some(key.as_str()) } else { with_variable(value) }),
        _ => None,
    }
}

impl Config {
    /// What the configuration has of a rule set.
    pub(crate) fn rule_set(&self) -> RuleSet {
        let RuleEngineConfig { settings, series, retired, .. } = &self.rule_engine;
        RuleSet {
            rules: self.rules.clone(),
            settings: settings.clone(),
            series: series.clone(),
            retired: retired.clone(),
        }
    }
}
