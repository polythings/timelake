//! What the rules watch for (spec 36).

use std::collections::HashSet;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{LimitsConfig, as_text, duration, is_default, optional_as_text, optional_duration};
use crate::error::{Error, Result};

/// A rule: a condition that is looked for in the rows that were committed, in each series by itself.
/// When it begins to hold, there is an event `raised`, and when it ends, one `cleared`.
///
/// ```
/// let config = timelake_ingest::Config::from_yaml("
/// name: plant-1
/// rules:
///   - name: overheated
///     where: tag = 'temperature'
///     severity: critical
///     range: {column: value, max: 80, hysteresis: 5, for: 30s}
///   - name: silent
///     missing_data: {after: 5m}
/// outputs:
///   table: {name: iot.readings}
/// ")?;
/// assert_eq!(config.rules[0].name, "overheated");
/// # Ok::<(), timelake_ingest::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Keys", into = "Keys")]
pub struct RuleConfig {
    /// Names the rule in its events. Its state is kept under this name too, so a rule that is
    /// renamed begins anew.
    pub name: String,
    /// Whether anything is looked for (default yes). If not, the rule's open incidents end.
    pub enabled: bool,
    /// Copied into the events, such as `critical`.
    pub severity: Option<String>,
    /// Copied into the events: a name that tells a consumer what to do, such as which job to start.
    pub target: Option<String>,
    /// Copied into the events as JSON, for the consumer.
    pub params: Option<Map<String, Value>>,
    /// `where`: a condition in SQL on the table's columns. Only rows for which it is true count.
    pub filter: Option<String>,
    /// Columns of the series key: the rule looks at all series together that have the same values in
    /// them, such as all sensors of one pump. The default is each series by itself.
    pub per: Option<Vec<String>>,
    /// Whether a row counts that arrives after a newer one of its series.
    pub late_rows: LateRows,
    /// At most one event `raised` in this time, for each series or group (default 0: no limit). What the rule
    /// finds meanwhile is in the next one.
    pub min_interval: Duration,
    /// How long a decision that no row has made waits for rows that are on their way, such as that an
    /// expected row didn't come (default: twice `buffer.max_age`).
    pub settle: Option<Duration>,
    /// `while`: a condition on another series, without which the rule looks for nothing.
    pub only_while: Option<WhileConfig>,
    /// Whether the rule applies only where a [setting](super::SettingConfig) says so, and nowhere with its own limits.
    pub settings_only: bool,
    /// What happens to incidents that are open when a limit or time of the rule changes.
    pub on_change: OnChange,
    /// What the rule watches for.
    pub kind: RuleKind,
}

/// A condition on the newest row of another series, such as that a pump runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhileConfig {
    /// Columns of the series key: the other series has the same values in them.
    pub per: Vec<String>,
    /// `where`: a condition in SQL that says which rows it is about. The newest of them counts.
    #[serde(rename = "where")]
    pub filter: String,
    /// The condition in SQL that has to be true for that row. Without such a row it isn't.
    pub when: String,
}

/// What a rule does with what it remembers when one of its limits or times changes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnChange {
    /// It goes on: an incident that is one by the new limits, too, stays open.
    #[default]
    Continue,
    /// It begins anew: what is open is cleared, and raised again if the newest row says so.
    Restart,
}

/// Which rows count for a rule that counts rows or waits for them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LateRows {
    /// Those that are newer than every row of their series before them: a row is a signal.
    #[default]
    Ignore,
    /// Each one, whenever it arrives, and only once: a row is something that happened.
    Count,
}

/// What a rule watches for. In the configuration, the key says which.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RuleKind {
    /// `range`: a value over a maximum or under a minimum.
    Range(RangeRule),
    /// `rate_of_change`: a value that changes too fast from one reading to the next.
    RateOfChange(RateRule),
    /// `flatline`: a value that stays the same for too long.
    Flatline(FlatlineRule),
    /// `missing_data`: a series without new readings.
    MissingData(MissingRule),
    /// `sql`: any condition on one row.
    Sql(SqlRule),
    /// `too_often`: many rows in a short time.
    TooOften(TooOftenRule),
    /// `expected`: a row that has to follow another one.
    Expected(ExpectedRule),
}

/// A value over `max` or under `min`. With one of them it is a threshold.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeRule {
    /// A column of numbers.
    pub column: String,
    /// The smallest value that is fine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// The largest value that is fine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    /// How far back inside the range the value has to come before the event is cleared (default 0),
    /// so that a value close to the limit doesn't make an event with every reading.
    #[serde(default)]
    pub hysteresis: f64,
    /// `for`: how long the value has to be outside (default 0: one reading is enough).
    #[serde(default, rename = "for", serialize_with = "as_text", deserialize_with = "duration")]
    pub held_for: Duration,
    /// How many readings in a row have to be outside (default 1). With `for`, both have to be true.
    #[serde(default = "one")]
    pub count: u32,
}

fn one() -> u32 {
    1
}

/// A value that changes by more than `max` per `per`, up or down, from one reading of its series to
/// the next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateRule {
    /// A column of numbers.
    pub column: String,
    /// The largest change that is fine.
    pub max: f64,
    /// The time that `max` is about, such as `1m`.
    #[serde(serialize_with = "as_text", deserialize_with = "duration")]
    pub per: Duration,
}

/// A value that stays the same, as that of a stuck sensor.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlatlineRule {
    /// A column of numbers.
    pub column: String,
    /// `for`: how long, from the first reading with the value.
    #[serde(rename = "for", serialize_with = "as_text", deserialize_with = "duration")]
    pub held_for: Duration,
    /// How far a value may be from the first one and still count as the same (default 0).
    #[serde(default)]
    pub tolerance: f64,
}

/// A series whose newest row in the table is too old. This is looked for by the clock, in the
/// table's last-value index, since no row arrives that could show it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MissingRule {
    /// How old the newest row may be. More than `buffer.max_age`, or rows that wait for their commit
    /// would count as missing.
    #[serde(serialize_with = "as_text", deserialize_with = "duration")]
    pub after: Duration,
    /// How often to look (default 1 minute). All rules are looked at together, at the shortest of
    /// these times.
    #[serde(default = "every_minute", serialize_with = "as_text", deserialize_with = "duration")]
    pub check_every: Duration,
    /// Whether a series counts that is [known](super::RuleSet::series) and has never sent a row (default yes). Its
    /// time begins when a pipeline learns of it.
    #[serde(default = "yes")]
    pub never_sent: bool,
}

pub(super) fn yes() -> bool {
    true
}

fn every_minute() -> Duration {
    Duration::from_mins(1)
}

/// A condition in SQL on the columns of one row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlRule {
    /// The condition, such as `value > 2 * setpoint AND mode <> 'service'`. Rows for which it is null
    /// don't count.
    pub when: String,
    /// What has to be true before the event is cleared. The default is that `when` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clear_when: Option<String>,
    /// A column of numbers whose value the events have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// `for`: how long `when` has to be true (default 0: one reading is enough).
    #[serde(default, rename = "for", serialize_with = "as_text", deserialize_with = "duration")]
    pub held_for: Duration,
    /// For how many rows in a row `when` has to be true (default 1). With `for`, both have to be.
    #[serde(default = "one")]
    pub count: u32,
}

/// At least `count` rows within `within` of each other, such as a device that connects again and again.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TooOftenRule {
    /// A condition in SQL: which rows are counted (default: all that the rule's `where` lets through).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// How many rows are too many.
    pub count: u32,
    /// The longest time from the first of them to the last.
    #[serde(serialize_with = "as_text", deserialize_with = "duration")]
    pub within: Duration,
}

/// A row that has to follow another one, such as the answer to a command.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedRule {
    /// A condition in SQL: the row after which another one is expected. A later one begins the wait again.
    pub start: String,
    /// The row that is expected.
    pub expect: String,
    /// A row after which nobody has to wait any longer: the expected one won't come.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort: Option<String>,
    /// How long after `start`, by the times of the rows.
    #[serde(serialize_with = "as_text", deserialize_with = "duration")]
    pub within: Duration,
}

/// A rule as it is written.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Keys {
    name: String,
    #[serde(default = "yes", skip_serializing_if = "Clone::clone")]
    enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    severity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    params: Option<Map<String, Value>>,
    #[serde(default, rename = "where", skip_serializing_if = "Option::is_none")]
    filter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    per: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "is_default")]
    late_rows: LateRows,
    #[serde(
        default,
        skip_serializing_if = "Duration::is_zero",
        serialize_with = "as_text",
        deserialize_with = "duration"
    )]
    min_interval: Duration,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "optional_as_text",
        deserialize_with = "optional_duration"
    )]
    settle: Option<Duration>,
    #[serde(default, rename = "while", skip_serializing_if = "Option::is_none")]
    only_while: Option<WhileConfig>,
    #[serde(default, skip_serializing_if = "is_default")]
    settings_only: bool,
    #[serde(default, skip_serializing_if = "is_default")]
    on_change: OnChange,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    range: Option<RangeRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rate_of_change: Option<RateRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    flatline: Option<FlatlineRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    missing_data: Option<MissingRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sql: Option<SqlRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    too_often: Option<TooOftenRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected: Option<ExpectedRule>,
}

impl TryFrom<Keys> for RuleConfig {
    type Error = String;

    fn try_from(keys: Keys) -> Result<Self, String> {
        let kinds = [
            keys.range.map(RuleKind::Range),
            keys.rate_of_change.map(RuleKind::RateOfChange),
            keys.flatline.map(RuleKind::Flatline),
            keys.missing_data.map(RuleKind::MissingData),
            keys.sql.map(RuleKind::Sql),
            keys.too_often.map(RuleKind::TooOften),
            keys.expected.map(RuleKind::Expected),
        ];
        let mut kinds = kinds.into_iter().flatten();
        let (Some(kind), None) = (kinds.next(), kinds.next()) else {
            return Err(format!(
                "rule {:?} needs one of range, rate_of_change, flatline, missing_data, sql, too_often, and \
                 expected, and no more",
                keys.name
            ));
        };
        Ok(Self {
            name: keys.name,
            enabled: keys.enabled,
            severity: keys.severity,
            target: keys.target,
            params: keys.params,
            filter: keys.filter,
            per: keys.per,
            late_rows: keys.late_rows,
            min_interval: keys.min_interval,
            settle: keys.settle,
            only_while: keys.only_while,
            settings_only: keys.settings_only,
            on_change: keys.on_change,
            kind,
        })
    }
}

impl From<RuleConfig> for Keys {
    fn from(rule: RuleConfig) -> Self {
        let mut keys = Self {
            name: rule.name,
            enabled: rule.enabled,
            severity: rule.severity,
            target: rule.target,
            params: rule.params,
            filter: rule.filter,
            per: rule.per,
            late_rows: rule.late_rows,
            min_interval: rule.min_interval,
            settle: rule.settle,
            only_while: rule.only_while,
            settings_only: rule.settings_only,
            on_change: rule.on_change,
            range: None,
            rate_of_change: None,
            flatline: None,
            missing_data: None,
            sql: None,
            too_often: None,
            expected: None,
        };
        match rule.kind {
            RuleKind::Range(kind) => keys.range = Some(kind),
            RuleKind::RateOfChange(kind) => keys.rate_of_change = Some(kind),
            RuleKind::Flatline(kind) => keys.flatline = Some(kind),
            RuleKind::MissingData(kind) => keys.missing_data = Some(kind),
            RuleKind::Sql(kind) => keys.sql = Some(kind),
            RuleKind::TooOften(kind) => keys.too_often = Some(kind),
            RuleKind::Expected(kind) => keys.expected = Some(kind),
        }
        keys
    }
}

/// Checks what types alone don't. `max_age` is `buffer.max_age`.
pub(super) fn validate(rules: &[RuleConfig], max_age: Duration, limits: &LimitsConfig) -> Result<()> {
    let mut names = HashSet::new();
    for rule in rules {
        if !names.insert(&rule.name) {
            return Err(Error::config(format!("rules: two rules are named {:?}", rule.name)));
        }
        rule.check(max_age, limits).map_err(|why| {
            Error::config(if rule.name.is_empty() { why } else { format!("rule {:?}: {why}", rule.name) })
        })?;
    }
    Ok(())
}

impl RuleConfig {
    /// Why the rule could never work as it is meant, whatever the table is like.
    pub(crate) fn check(&self, max_age: Duration, limits: &LimitsConfig) -> Result<(), String> {
        if self.name.is_empty() {
            return Err("rules: a rule needs a name".into());
        }
        wrong(&self.kind, max_age).or_else(|| self.wrong(limits)).map_or(Ok(()), Err)
    }

    /// Whether it counts rows or waits for them.
    fn is_about_rows(&self) -> bool {
        matches!(self.kind, RuleKind::TooOften(_) | RuleKind::Expected(_))
    }

    /// Why the settings that every rule can have don't go together with its kind.
    fn wrong(&self, limits: &LimitsConfig) -> Option<String> {
        let twice = self
            .per
            .iter()
            .flatten()
            .enumerate()
            .find(|(i, name)| self.per.iter().flatten().take(*i).any(|n| n == *name));
        if let Some((_, name)) = twice {
            return Some(format!("per: {name:?} is named twice"));
        }
        if self.late_rows == LateRows::Count && !self.is_about_rows() {
            return Some("late_rows: count is for too_often and expected; the others go by the newest row".into());
        }
        if self.settle.is_some() && !self.is_about_rows() && self.min_interval.is_zero() {
            return Some("settle: only too_often, expected, and min_interval wait for something".into());
        }
        let RuleKind::TooOften(TooOftenRule { count, .. }) = &self.kind else { return None };
        let (count, most) = (*count as usize, limits.max_occurrences);
        if count > most {
            return Some(format!("too_often.count: must be at most limits.max_occurrences ({most})"));
        }
        // No series can ever have so many of them if not even one has a place for all.
        let most = limits.all_occurrences();
        (self.late_rows == LateRows::Count && count > most).then(|| {
            format!("too_often.count: must be at most {most} with late_rows: count, 10 times limits.max_rule_series")
        })
    }
}

/// Why a rule of this `kind` could never work as it is meant.
fn wrong(kind: &RuleKind, max_age: Duration) -> Option<String> {
    let negative = |key: &str, n: f64| (!n.is_finite() || n < 0.0).then(|| format!("{key}: must be 0 or more"));
    let zero = |key: &str, d: Duration| d.is_zero().then(|| format!("{key}: must be more than 0"));
    let few = |key: &str, count: u32, least: u32| (count < least).then(|| format!("{key}: must be at least {least}"));
    match kind {
        RuleKind::Range(RangeRule { min, max, hysteresis, count, .. }) => {
            let not_a_number = [min, max].into_iter().flatten().any(|n| !n.is_finite());
            let clears = min.zip(*max).is_none_or(|(min, max)| min + hysteresis <= max - hysteresis);
            negative("range.hysteresis", *hysteresis)
                .or_else(|| (min.is_none() && max.is_none()).then(|| "range: needs min, max, or both".into()))
                .or_else(|| not_a_number.then(|| "range: min and max have to be numbers".into()))
                .or_else(|| (!clears).then(|| "range: no value is far enough inside of min and max to clear it".into()))
                .or_else(|| few("range.count", *count, 1))
        }
        RuleKind::RateOfChange(RateRule { max, per, .. }) => {
            negative("rate_of_change.max", *max).or_else(|| zero("rate_of_change.per", *per))
        }
        RuleKind::Flatline(FlatlineRule { held_for, tolerance, .. }) => {
            negative("flatline.tolerance", *tolerance).or_else(|| zero("flatline.for", *held_for))
        }
        RuleKind::MissingData(MissingRule { after, check_every, .. }) => zero("missing_data.check_every", *check_every)
            .or_else(|| {
                (*after <= max_age).then(|| {
                    format!(
                        "missing_data.after: must be more than buffer.max_age ({max_age:?}), the time rows may wait \
                             for their commit"
                    )
                })
            }),
        RuleKind::Sql(SqlRule { count, .. }) => few("sql.count", *count, 1),
        RuleKind::TooOften(TooOftenRule { count, within, .. }) => {
            few("too_often.count", *count, 2).or_else(|| zero("too_often.within", *within))
        }
        RuleKind::Expected(ExpectedRule { within, .. }) => zero("expected.within", *within),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;

    fn read(rules: &str) -> Result<Vec<RuleConfig>, String> {
        let text = format!("name: p\noutputs: {{table: {{name: iot.r}}}}\nrules:\n{rules}");
        Config::from_yaml_with(&text, |_| None).map(|c| c.rules).map_err(|e| e.to_string())
    }

    #[test]
    fn reads_every_kind_of_rule() {
        let rules = read(
            "  - {name: hot, where: tag = 't', severity: high, range: {column: v, max: 80, hysteresis: 5, for: 30s}}
  - {name: jump, rate_of_change: {column: v, max: 10, per: 1m}}
  - {name: stuck, flatline: {column: v, for: 10m, tolerance: 0.5}}
  - {name: silent, missing_data: {after: 5m}}
  - {name: odd, sql: {when: v > w, clear_when: v < w - 1, column: v, count: 3}}
  - {name: often, per: [site], late_rows: count, min_interval: 1h, too_often: {count: 5, within: 1m}}
  - {name: no_answer, settle: 5s, expected: {start: a, expect: b, abort: c, within: 1m}}",
        )
        .unwrap();
        let [hot, jump, stuck, silent, odd, often, no_answer] = &rules[..] else { panic!("{rules:?}") };
        assert_eq!((hot.filter.as_deref(), hot.severity.as_deref()), (Some("tag = 't'"), Some("high")));
        let column = || "v".to_string();
        let range = RangeRule {
            column: column(),
            min: None,
            max: Some(80.0),
            hysteresis: 5.0,
            held_for: Duration::from_secs(30),
            count: 1,
        };
        assert_eq!(hot.kind, RuleKind::Range(range));
        let minute = Duration::from_mins(1);
        assert_eq!(jump.kind, RuleKind::RateOfChange(RateRule { column: column(), max: 10.0, per: minute }));
        let flat = FlatlineRule { column: column(), held_for: 10 * minute, tolerance: 0.5 };
        assert_eq!(stuck.kind, RuleKind::Flatline(flat));
        assert_eq!(
            silent.kind,
            RuleKind::MissingData(MissingRule { after: 5 * minute, check_every: minute, never_sent: true })
        );
        let sql = SqlRule {
            when: "v > w".into(),
            clear_when: Some("v < w - 1".into()),
            column: Some(column()),
            held_for: Duration::ZERO,
            count: 3,
        };
        assert_eq!(odd.kind, RuleKind::Sql(sql));
        assert_eq!((&odd.per, odd.late_rows, odd.min_interval), (&None, LateRows::Ignore, Duration::ZERO));
        let too_often = TooOftenRule { when: None, count: 5, within: minute };
        assert_eq!((&often.kind, often.late_rows), (&RuleKind::TooOften(too_often), LateRows::Count));
        assert_eq!((often.per.as_deref(), often.min_interval), (Some(&["site".to_string()][..]), 60 * minute));
        let answer = ExpectedRule { start: "a".into(), expect: "b".into(), abort: Some("c".into()), within: minute };
        assert_eq!((&no_answer.kind, no_answer.settle), (&RuleKind::Expected(answer), Some(Duration::from_secs(5))));
    }

    /// A rule that can't do what it is meant to do is found when the file is read, not when nothing
    /// is reported.
    #[test]
    fn names_what_is_wrong_with_a_rule() {
        for (rule, expected) in [
            ("{name: a}", "one of range"),
            ("{name: a, sql: {when: x}, missing_data: {after: 1h}}", "one of range"),
            ("{name: a, range: {column: v}}", "min, max"),
            ("{name: a, range: {column: v, max: 1, hysterese: 2}}", "hysterese"),
            ("{name: a, range: {column: v, max: 1, hysteresis: -2}}", "range.hysteresis"),
            ("{name: a, range: {column: v, min: 0, max: 10, hysteresis: 6}}", "far enough"),
            ("{name: a, range: {column: v, max: .nan}}", "max"),
            ("{name: a, rate_of_change: {column: v, max: 1, per: 0s}}", "rate_of_change.per"),
            ("{name: a, flatline: {column: v, for: 0s}}", "flatline.for"),
            ("{name: a, flatline: {column: v}}", "for"),
            ("{name: a, missing_data: {after: 10s}}", "buffer.max_age"),
            ("{name: a, missing_data: {after: 1h, check_every: 0s}}", "check_every"),
            ("{name: a, treshold: {column: v, max: 1}}", "treshold"),
            ("{name: a, range: {column: v, max: 1, count: 0}}", "range.count"),
            ("{name: a, sql: {when: x, count: 0}}", "sql.count"),
            ("{name: a, too_often: {count: 1, within: 1m}}", "too_often.count"),
            ("{name: a, too_often: {count: 2000, within: 1m}}", "max_occurrences"),
            ("{name: a, too_often: {count: 2, within: 0s}}", "too_often.within"),
            ("{name: a, expected: {start: x, within: 1m}}", "expect"),
            ("{name: a, expected: {start: x, expect: y, within: 0s}}", "expected.within"),
            ("{name: a, per: [b, b], missing_data: {after: 1h}}", "named twice"),
            ("{name: a, late_rows: count, range: {column: v, max: 1}}", "late_rows"),
            ("{name: a, settle: 1s, range: {column: v, max: 1}}", "settle"),
            ("{name: '', missing_data: {after: 1h}}", "name"),
        ] {
            let error = read(&format!("  - {rule}")).expect_err(rule);
            assert!(error.contains(expected), "{rule}: {error}");
        }
        let twice = "  - {name: a, missing_data: {after: 1h}}\n  - {name: a, missing_data: {after: 2h}}";
        assert!(read(twice).unwrap_err().contains("two rules"), "{:?}", read(twice));
    }
}
