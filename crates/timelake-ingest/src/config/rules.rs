//! What the rules watch for (spec 36).

use std::collections::HashSet;
use std::time::Duration;

use serde::Deserialize;

use super::duration;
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
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(try_from = "Keys")]
pub struct RuleConfig {
    /// Names the rule in its events. Its state is kept under this name too, so a rule that is
    /// renamed begins anew.
    pub name: String,
    /// Copied into the events, such as `critical`.
    pub severity: Option<String>,
    /// `where`: a condition in SQL on the table's columns. Only rows for which it is true count.
    pub filter: Option<String>,
    /// What the rule watches for.
    pub kind: RuleKind,
}

/// What a rule watches for. In the configuration, the key says which.
#[derive(Clone, Debug, PartialEq)]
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
}

/// A value over `max` or under `min`. With one of them it is a threshold.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeRule {
    /// A column of numbers.
    pub column: String,
    /// The smallest value that is fine.
    #[serde(default)]
    pub min: Option<f64>,
    /// The largest value that is fine.
    #[serde(default)]
    pub max: Option<f64>,
    /// How far back inside the range the value has to come before the event is cleared (default 0),
    /// so that a value close to the limit doesn't make an event with every reading.
    #[serde(default)]
    pub hysteresis: f64,
    /// `for`: how long the value has to be outside (default 0: one reading is enough).
    #[serde(default, rename = "for", deserialize_with = "duration")]
    pub held_for: Duration,
}

/// A value that changes by more than `max` per `per`, up or down, from one reading of its series to
/// the next.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateRule {
    /// A column of numbers.
    pub column: String,
    /// The largest change that is fine.
    pub max: f64,
    /// The time that `max` is about, such as `1m`.
    #[serde(deserialize_with = "duration")]
    pub per: Duration,
}

/// A value that stays the same, as that of a stuck sensor.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlatlineRule {
    /// A column of numbers.
    pub column: String,
    /// `for`: how long, from the first reading with the value.
    #[serde(rename = "for", deserialize_with = "duration")]
    pub held_for: Duration,
    /// How far a value may be from the first one and still count as the same (default 0).
    #[serde(default)]
    pub tolerance: f64,
}

/// A series whose newest row in the table is too old. This is looked for by the clock, in the
/// table's last-value index, since no row arrives that could show it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MissingRule {
    /// How old the newest row may be. More than `buffer.max_age`, or rows that wait for their commit
    /// would count as missing.
    #[serde(deserialize_with = "duration")]
    pub after: Duration,
    /// How often to look (default 1 minute). All rules are looked at together, at the shortest of
    /// these times.
    #[serde(default = "every_minute", deserialize_with = "duration")]
    pub check_every: Duration,
}

fn every_minute() -> Duration {
    Duration::from_mins(1)
}

/// A condition in SQL on the columns of one row.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlRule {
    /// The condition, such as `value > 2 * setpoint AND mode <> 'service'`. Rows for which it is null
    /// don't count.
    pub when: String,
    /// What has to be true before the event is cleared. The default is that `when` is false.
    #[serde(default)]
    pub clear_when: Option<String>,
    /// A column of numbers whose value the events have.
    #[serde(default)]
    pub column: Option<String>,
    /// `for`: how long `when` has to be true (default 0: one reading is enough).
    #[serde(default, rename = "for", deserialize_with = "duration")]
    pub held_for: Duration,
}

/// A rule as it is written.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Keys {
    name: String,
    #[serde(default)]
    severity: Option<String>,
    #[serde(default, rename = "where")]
    filter: Option<String>,
    #[serde(default)]
    range: Option<RangeRule>,
    #[serde(default)]
    rate_of_change: Option<RateRule>,
    #[serde(default)]
    flatline: Option<FlatlineRule>,
    #[serde(default)]
    missing_data: Option<MissingRule>,
    #[serde(default)]
    sql: Option<SqlRule>,
}

impl TryFrom<Keys> for RuleConfig {
    type Error = String;

    fn try_from(keys: Keys) -> Result<Self, String> {
        let Keys { name, severity, filter, range, rate_of_change, flatline, missing_data, sql } = keys;
        let mut kinds = [
            range.map(RuleKind::Range),
            rate_of_change.map(RuleKind::RateOfChange),
            flatline.map(RuleKind::Flatline),
            missing_data.map(RuleKind::MissingData),
            sql.map(RuleKind::Sql),
        ]
        .into_iter()
        .flatten();
        match (kinds.next(), kinds.next()) {
            (Some(kind), None) => Ok(Self { name, severity, filter, kind }),
            _ => Err(format!(
                "rule {name:?} needs one of range, rate_of_change, flatline, missing_data, and sql, and no more"
            )),
        }
    }
}

/// Checks what types alone don't. `max_age` is `buffer.max_age`.
pub(super) fn validate(rules: &[RuleConfig], max_age: Duration) -> Result<()> {
    let mut names = HashSet::new();
    for rule in rules {
        if rule.name.is_empty() {
            return Err(Error::config("rules: a rule needs a name"));
        }
        if !names.insert(&rule.name) {
            return Err(Error::config(format!("rules: two rules are named {:?}", rule.name)));
        }
        if let Some(wrong) = wrong(&rule.kind, max_age) {
            return Err(Error::config(format!("rule {:?}: {wrong}", rule.name)));
        }
    }
    Ok(())
}

/// Why a rule of this `kind` could never work as it is meant.
fn wrong(kind: &RuleKind, max_age: Duration) -> Option<String> {
    let negative = |key: &str, n: f64| (!n.is_finite() || n < 0.0).then(|| format!("{key}: must be 0 or more"));
    let zero = |key: &str, d: Duration| d.is_zero().then(|| format!("{key}: must be more than 0"));
    match kind {
        RuleKind::Range(RangeRule { min, max, hysteresis, .. }) => {
            let not_a_number = [min, max].into_iter().flatten().any(|n| !n.is_finite());
            let clears = min.zip(*max).is_none_or(|(min, max)| min + hysteresis <= max - hysteresis);
            negative("range.hysteresis", *hysteresis)
                .or_else(|| (min.is_none() && max.is_none()).then(|| "range: needs min, max, or both".into()))
                .or_else(|| not_a_number.then(|| "range: min and max have to be numbers".into()))
                .or_else(|| (!clears).then(|| "range: no value is far enough inside of min and max to clear it".into()))
        }
        RuleKind::RateOfChange(RateRule { max, per, .. }) => {
            negative("rate_of_change.max", *max).or_else(|| zero("rate_of_change.per", *per))
        }
        RuleKind::Flatline(FlatlineRule { held_for, tolerance, .. }) => {
            negative("flatline.tolerance", *tolerance).or_else(|| zero("flatline.for", *held_for))
        }
        RuleKind::MissingData(MissingRule { after, check_every }) => zero("missing_data.check_every", *check_every)
            .or_else(|| {
                (*after <= max_age).then(|| {
                    format!(
                        "missing_data.after: must be more than buffer.max_age ({max_age:?}), the time rows may wait \
                             for their commit"
                    )
                })
            }),
        RuleKind::Sql(_) => None,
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
  - {name: odd, sql: {when: v > w, clear_when: v < w - 1, column: v}}",
        )
        .unwrap();
        let [hot, jump, stuck, silent, odd] = &rules[..] else { panic!("{rules:?}") };
        assert_eq!((hot.filter.as_deref(), hot.severity.as_deref()), (Some("tag = 't'"), Some("high")));
        let column = || "v".to_string();
        let range = RangeRule {
            column: column(),
            min: None,
            max: Some(80.0),
            hysteresis: 5.0,
            held_for: Duration::from_secs(30),
        };
        assert_eq!(hot.kind, RuleKind::Range(range));
        let minute = Duration::from_mins(1);
        assert_eq!(jump.kind, RuleKind::RateOfChange(RateRule { column: column(), max: 10.0, per: minute }));
        let flat = FlatlineRule { column: column(), held_for: 10 * minute, tolerance: 0.5 };
        assert_eq!(stuck.kind, RuleKind::Flatline(flat));
        assert_eq!(silent.kind, RuleKind::MissingData(MissingRule { after: 5 * minute, check_every: minute }));
        let sql = SqlRule {
            when: "v > w".into(),
            clear_when: Some("v < w - 1".into()),
            column: Some(column()),
            held_for: Duration::ZERO,
        };
        assert_eq!(odd.kind, RuleKind::Sql(sql));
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
            ("{name: '', missing_data: {after: 1h}}", "name"),
        ] {
            let error = read(&format!("  - {rule}")).expect_err(rule);
            assert!(error.contains(expected), "{rule}: {error}");
        }
        let twice = "  - {name: a, missing_data: {after: 1h}}\n  - {name: a, missing_data: {after: 2h}}";
        assert!(read(twice).unwrap_err().contains("two rules"), "{:?}", read(twice));
    }
}
