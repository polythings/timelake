//! The rules that are in force: what the rule sets say, made for the columns of the table. Another version of a rule
//! set, or another schema, makes others.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::{Map, Value, json};
use timelake::arrow::array::{ArrayRef, RecordBatch, new_null_array};
use timelake::arrow::compute::cast;
use timelake::arrow::datatypes::{Field, Schema, SchemaRef};
use timelake::arrow::error::ArrowError;
use timelake::datafusion::common::{DFSchema, ScalarValue};
use timelake::datafusion::logical_expr::{Expr, ident, lit};
use timelake::{Lake, Session, Table, TableName};
use timelake_format::contract::duration_micros;

use super::check::Check;
use super::condition::Condition;
use super::located::widest;
use super::missing::{Awaited, Missing, MissingData};
use super::readings::ReadingRule;
use super::select::{Index, names_with, parsed, rows_with};
use super::sets::{Content, FILE, Sets, Wrong, WrongSetting};
use super::state::State;
use super::telling::Telling;
use super::variant::{Setting, Variant, Variants, Which, hash};
use crate::config::{Config, LateRows, LimitsConfig, RuleConfig, RuleKind, SettingConfig, WhileConfig};
use crate::error::{Error, Result};
use crate::stats::Counters;

/// The table that rules are about, and what they go by if they don't say.
#[derive(Clone, Debug)]
pub(super) struct Source {
    pub lake: Lake,
    pub name: TableName,
    pub schema: SchemaRef,
    /// The names of the series key's columns and of the time, and their positions.
    series_key: Vec<String>,
    keys: Vec<usize>,
    time_column: String,
    time: usize,
    /// The positions of all columns but the insertion time.
    values: Vec<usize>,
    /// `buffer.max_age`.
    max_age: Duration,
    /// `limits.max_rule_series`.
    pub most_series: usize,
    /// `limits.max_occurrences`.
    pub most_occurrences: usize,
    /// So many rows may be remembered of all series and groups.
    pub all_occurrences: usize,
    limits: LimitsConfig,
    /// The contract's column for the insertion time.
    ingest_time: Option<String>,
}

/// A rule that can't be used now. What the state remembers of it stays.
#[derive(Debug)]
pub(super) struct SetAside {
    /// With its own limits, if somebody can tell.
    pub variant: Option<Arc<Variant>>,
    /// Whether it would look at the rows of commits.
    pub misses_rows: bool,
}

/// The rules in force, and what they need to look at rows.
#[derive(Debug)]
pub(super) struct InForce {
    pub schema: SchemaRef,
    /// The columns that name what rules look at by itself. The first ones are those of the series key, for a series,
    /// and the others are for groups of series.
    pub groupings: Vec<Vec<usize>>,
    pub time: usize,
    /// All columns but the insertion time.
    pub values: Vec<usize>,
    pub readings: Vec<ReadingRule>,
    pub missing: Option<Missing>,
    /// How often to look for missing data. Also if none of the rules about it can be used now: whoever looks finds out
    /// that the table has another schema.
    pub sweeps_every: Option<Duration>,
    /// The rules that can't be used now.
    pub set_aside: BTreeMap<Arc<str>, SetAside>,
    pub left_out: Vec<LeftOut>,
    /// The series that nobody looks at.
    pub retired: Index,
    pub sets: Sets,
    /// The numbers of [`Self::sets`].
    pub numbers: BTreeMap<String, u64>,
    /// For each rule, a hash of all that decides what it finds.
    pub made: BTreeMap<String, u64>,
    pub most_occurrences: usize,
    pub counters: Arc<Counters>,
}

/// A part of a rule set that isn't used, and why. The rest is.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LeftOut {
    /// The name of the rule set: `_file` is what the YAML file says.
    pub rule_set: String,
    /// The rule that it is or belongs to, if it is about one.
    pub rule: Option<String>,
    /// What it is.
    pub what: String,
    /// Why it can't be used.
    pub reason: String,
}

/// What a condition of another series needs (`while`).
#[derive(Debug)]
pub(super) struct While {
    /// Where the state remembers whether it is true.
    pub which: Which,
    /// A hash of the condition.
    pub made: u64,
    /// The columns that name a group: a position in [`InForce::groupings`].
    pub grouping: usize,
    pub filter: Condition,
    pub when: Condition,
}

impl Source {
    /// Errs if rules can't work with the table's columns, unless there is no time column at all.
    pub(super) fn new(lake: &Lake, config: &Config, table: &Table) -> Result<Option<Self>> {
        let (schema, contract) = (table.schema(), table.contract());
        let Some(time_column) = contract.time_column.clone() else { return Ok(None) };
        let mut source = Self {
            lake: lake.clone(),
            name: table.name().clone(),
            keys: vec![],
            time: 0,
            values: vec![],
            series_key: contract.series_key.clone(),
            time_column,
            ingest_time: contract.ingest_time_column.clone(),
            max_age: config.buffer.max_age,
            most_series: config.limits.max_rule_series,
            most_occurrences: config.limits.max_occurrences,
            all_occurrences: config.limits.all_occurrences(),
            limits: config.limits.clone(),
            schema: Arc::new(Schema::empty()),
        };
        source
            .set_schema(schema)
            .map_err(|name| Error::config(format!("rules: they can't use the column {name:?} of {}", table.name())))?;
        Ok(Some(source))
    }

    /// Errs with the name of a column that rules can't go by.
    fn set_schema(&mut self, schema: SchemaRef) -> Result<(), String> {
        let position = |name: &String| {
            let found = schema.index_of(name).ok().filter(|i| !schema.field(*i).data_type().is_nested());
            found.ok_or_else(|| name.clone())
        };
        self.keys = self.series_key.iter().map(position).collect::<Result<_, _>>()?;
        self.time = position(&self.time_column)?;
        let values = schema.fields().iter().enumerate().filter(|(_, f)| Some(f.name()) != self.ingest_time.as_ref());
        self.values = values.map(|(position, _)| position).collect();
        self.schema = schema;
        Ok(())
    }

    /// The same table with other columns, or `None` if rules can't go by these.
    pub(super) fn with_schema(&self, schema: SchemaRef) -> Option<Self> {
        let mut other = self.clone();
        other.set_schema(schema).ok().map(|()| other)
    }

    /// The rows of the table with one of `times` (µs) that `filter` is true for.
    pub(super) async fn rows_at(
        &self,
        session: &Session,
        filter: &Condition,
        times: &BTreeSet<i64>,
    ) -> timelake::Result<Vec<RecordBatch>> {
        let data_type = self.schema.field(self.time).data_type();
        let time = |time: &i64| ScalarValue::TimestampMicrosecond(Some(*time), Some("UTC".into())).cast_to(data_type);
        let times = times.iter().map(time).collect::<Result<Vec<_>, _>>()?;
        let column = || ident(self.schema.field(self.time).name());
        // The range leaves out files, and there can be too many times in the list for that.
        let range = times
            .first()
            .zip(times.last())
            .map(|(first, last)| column().between(lit(first.clone()), lit(last.clone())));
        let is_one = column().in_list(times.iter().cloned().map(lit).collect(), false);
        let table =
            session.sql(&format!("SELECT * FROM \"{}\".\"{}\"", self.name.namespace(), self.name.name())).await?;
        let rows = table.filter(range.into_iter().fold(is_one, Expr::and).and(filter.expr()))?;
        Ok(rows.collect().await?)
    }

    /// The columns of the series key.
    pub(super) fn key_fields(&self) -> Vec<Arc<Field>> {
        self.keys.iter().map(|key| self.schema.fields()[*key].clone()).collect()
    }

    /// The columns `names` with the types that names of series have.
    fn widest(&self, names: &[String]) -> SchemaRef {
        let fields = self.key_fields().into_iter().filter(|field| names.contains(field.name()));
        let fields = fields.map(|field| Field::new(field.name(), widest(field.data_type()), true));
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    }
}

/// The rule sets in the order in which they count.
fn in_order(sets: &Sets) -> impl Iterator<Item = (&str, &Content)> {
    let file = sets.get_key_value(FILE);
    let others = sets.iter().filter(|(name, _)| *name != FILE);
    file.into_iter().chain(others).map(|(name, stored)| (name.as_str(), &*stored.content))
}

/// A setting, with the name of its rule set.
type OfSet<'a> = (&'a str, Result<&'a SettingConfig, &'a WrongSetting>);

/// Settings by the name of their rule.
type Settings<'a> = HashMap<&'a str, Vec<OfSet<'a>>>;

/// The settings in `sets`, and all that can't be read.
fn readable(sets: &Sets) -> (Settings<'_>, Vec<LeftOut>) {
    let mut left_out = vec![];
    let mut settings = Settings::new();
    for (set, content) in in_order(sets) {
        let mut leave_out = |rule: Option<String>, what: &str, reason: &str| {
            left_out.push(LeftOut { rule_set: set.into(), rule, what: what.into(), reason: reason.into() });
        };
        if let Some(why) = &content.unreadable {
            leave_out(None, "all of it", why);
        }
        for key in &content.unknown {
            leave_out(None, &format!("the key {key:?}"), "this version of Timelake doesn't know it");
        }
        for Wrong { name, why } in content.rules.iter().filter_map(|rule| rule.as_ref().err()) {
            let what = name.as_ref().map_or("a rule".into(), |name| format!("the rule {name:?}"));
            leave_out(name.clone(), &what, why);
        }
        for setting in &content.settings {
            match setting {
                Ok(setting) => settings.entry(&setting.rule).or_default().push((set, Ok(setting))),
                Err(setting) => {
                    let Wrong { name, why } = &setting.wrong;
                    if let Some(rule) = name {
                        settings.entry(rule).or_default().push((set, Err(setting)));
                    }
                    let what = name.as_ref().map_or("a setting".into(), |rule| format!("a setting of {rule:?}"));
                    leave_out(name.clone(), &what, why);
                }
            }
        }
        for Wrong { why, .. } in content.series.iter().filter_map(|series| series.as_ref().err()) {
            leave_out(None, "one of series", why);
        }
        for Wrong { why, .. } in content.retired.iter().filter_map(|retired| retired.as_ref().err()) {
            leave_out(None, "one of retired", why);
        }
    }
    (settings, left_out)
}

impl InForce {
    /// What `sets` say for the table `source`.
    pub(super) fn new(source: &Source, sets: Sets, counters: Arc<Counters>) -> Self {
        let (settings, mut left_out) = readable(&sets);
        // A rule that can't be read is still one that this name belongs to.
        let mut set_aside: BTreeMap<Arc<str>, SetAside> = BTreeMap::new();
        for one in left_out.iter().filter(|one| one.what.starts_with("the rule ")) {
            set_aside
                .extend(one.rule.as_deref().map(|rule| (rule.into(), SetAside { variant: None, misses_rows: true })));
        }
        let mut owners: HashMap<&str, &str> = HashMap::new();
        let mut rules = vec![];
        for (set, content) in in_order(&sets) {
            for rule in content.rules.iter().flatten() {
                match owners.entry(&rule.name) {
                    std::collections::hash_map::Entry::Occupied(owner) => left_out.push(LeftOut {
                        rule_set: set.into(),
                        rule: Some(rule.name.clone()),
                        what: format!("the rule {:?}", rule.name),
                        reason: format!("the rule set {:?} has a rule of this name", owner.get()),
                    }),
                    std::collections::hash_map::Entry::Vacant(place) => {
                        place.insert(set);
                        set_aside.remove(rule.name.as_str());
                        rules.push((set, rule));
                    }
                }
            }
        }
        for (rule, settings) in &settings {
            if owners.contains_key(rule) {
                continue;
            }
            let readable = settings.iter().filter_map(|(set, setting)| Some((set, setting.ok()?)));
            left_out.extend(readable.map(|(set, setting)| LeftOut {
                rule_set: (*set).into(),
                rule: Some(setting.rule.clone()),
                what: format!("the {}", setting.name()),
                reason: "there is no such rule".into(),
            }));
        }
        let mut compiler = Compiler {
            source,
            session: Session::new(source.lake.clone()),
            schema: source.schema.clone(),
            groupings: vec![source.keys.clone()],
            made: BTreeMap::new(),
            left_out: vec![],
            sets: &sets,
        };
        let (mut readings, mut about_missing) = (vec![], vec![]);
        for (place, (set, rule)) in rules.iter().enumerate().filter(|(_, (_, rule))| rule.enabled) {
            let settings = settings.get(rule.name.as_str()).map_or(&[][..], Vec::as_slice);
            let made = if let RuleKind::MissingData(_) = &rule.kind {
                let columns = compiler.columns_for_missing(rule);
                columns.map(|columns| about_missing.push((place, *set, *rule, settings, columns)))
            } else {
                compiler.reading_rule(place, set, rule, settings).map(|rule| readings.push(rule))
            };
            if let Err(why) = made {
                compiler.leave_out_rule(place, set, rule, &why, &mut set_aside);
            }
        }
        let sweeps = rules.iter().filter_map(|(_, rule)| match &rule.kind {
            RuleKind::MissingData(missing) if rule.enabled => Some(missing.check_every),
            _ => None,
        });
        let retired = compiler.retired(&sets);
        let mut known = compiler.known_series(&sets);
        known.retain(|(name, _)| retired.find(&parsed(name)).next().is_none());
        let missing = compiler.missing(&about_missing, known, &mut set_aside);
        let Compiler { groupings, made, left_out: more, .. } = compiler;
        left_out.extend(more);
        Self {
            schema: source.schema.clone(),
            groupings,
            time: source.time,
            values: source.values.clone(),
            readings,
            missing,
            sweeps_every: sweeps.min(),
            set_aside,
            left_out,
            retired,
            numbers: sets.iter().map(|(name, stored)| (name.clone(), stored.number)).collect(),
            made,
            sets,
            most_occurrences: source.most_occurrences,
            counters,
        }
    }

    /// Whether there is any rule, also one that can't be used now.
    pub(super) fn has_rules(&self) -> bool {
        !self.readings.is_empty() || self.missing.is_some() || !self.set_aside.is_empty()
    }

    /// Whether a rule looks at the rows of a commit, or would if it could be used.
    pub(super) fn looks_at_rows(&self) -> bool {
        !self.readings.is_empty() || self.set_aside.values().any(|rule| rule.misses_rows)
    }

    /// How to tell of the end of `which`, which nobody looks at any more, and with which limits.
    pub(super) fn last_words(
        &self,
        which: &Which,
        name: &str,
        is_group: bool,
        about_missing: bool,
    ) -> (Telling, Option<&Arc<Variant>>) {
        let set_aside = || self.set_aside.get(&which.rule)?.variant.as_ref();
        let variant = self.variant(which, name, is_group, about_missing).or_else(set_aside);
        (variant.map_or(Telling { interval: 0 }, |variant| variant.telling), variant)
    }

    /// Whether nobody looks at the series or group `name`.
    pub(super) fn is_retired(&self, name: &str) -> bool {
        !self.retired.is_empty() && self.retired.find(&parsed(name)).next().is_some()
    }

    /// The rule that remembers `which` of `name`, a series or a group: one about missing data, or one of the others.
    pub(super) fn variant(
        &self,
        which: &Which,
        name: &str,
        is_group: bool,
        about_missing: bool,
    ) -> Option<&Arc<Variant>> {
        self.variants(which, is_group, about_missing)?.find(name, which.key.as_deref())
    }

    /// Whether a setting is for `which` of `name` that can't be used now, so that nobody can say more about it.
    pub(super) fn is_unclear(&self, which: &Which, name: &str, is_group: bool, about_missing: bool) -> bool {
        let variants = self.variants(which, is_group, about_missing);
        variants.is_some_and(|variants| variants.is_unclear(name, which.key.as_deref()))
    }

    fn variants(&self, which: &Which, is_group: bool, about_missing: bool) -> Option<&Variants> {
        if which.is_while {
            return None;
        }
        if about_missing {
            let mut rules = self.missing.iter().flat_map(|missing| &missing.rules);
            return Some(&rules.find(|rule| rule.name == which.rule && rule.per.is_some() == is_group)?.variants);
        }
        let mut rules = self.readings.iter();
        Some(&rules.find(|rule| rule.name == which.rule && (rule.grouping > 0) == is_group)?.variants)
    }

    /// Of the groups in `state`, those of which every series that is known is retired.
    pub(super) fn retired_groups(&self, state: &State) -> HashSet<Arc<str>> {
        let mut retired = HashSet::new();
        if self.retired.is_empty() || state.groups.is_empty() {
            return retired;
        }
        let is_wanted = |columns: &Vec<String>, name: &Map<String, Value>| name.keys().all(|key| columns.contains(key));
        let groupings = self.groupings.iter().skip(1);
        let groupings: Vec<Vec<String>> =
            groupings.map(|keys| keys.iter().map(|key| self.schema.field(*key).name().clone()).collect()).collect();
        let part = |name: &Map<String, Value>, columns: &[String]| -> Vec<Option<String>> {
            columns.iter().map(|column| name.get(column).map(Value::to_string)).collect()
        };
        // Whether one of its series is looked at.
        let mut groups: Vec<HashMap<Vec<Option<String>>, bool>> = vec![HashMap::new(); groupings.len()];
        for name in state.series.keys() {
            let (is_retired, name) = (self.is_retired(name), parsed(name));
            for (columns, groups) in groupings.iter().zip(&mut groups) {
                *groups.entry(part(&name, columns)).or_default() |= !is_retired;
            }
        }
        for name in state.groups.keys() {
            let values = parsed(name);
            let of = groupings.iter().zip(&groups).filter(|(columns, _)| is_wanted(columns, &values));
            let mut of = of.filter_map(|(columns, groups)| groups.get(&part(&values, columns)));
            if of.next() == Some(&false) {
                retired.insert(name.clone());
            }
        }
        retired
    }
}

/// Makes rules for the columns of a table.
struct Compiler<'a> {
    source: &'a Source,
    session: Session,
    /// The columns that conditions are about.
    schema: SchemaRef,
    /// See [`InForce::groupings`].
    groupings: Vec<Vec<usize>>,
    made: BTreeMap<String, u64>,
    left_out: Vec<LeftOut>,
    sets: &'a Sets,
}

/// A rule about missing data: its place, its rule set, its settings, and the columns that its conditions use.
type AboutMissing<'a> = (usize, &'a str, &'a RuleConfig, &'a [OfSet<'a>], BTreeSet<String>);

impl Compiler<'_> {
    fn leave_out_rule(
        &mut self,
        place: usize,
        set: &str,
        rule: &RuleConfig,
        why: &str,
        set_aside: &mut BTreeMap<Arc<str>, SetAside>,
    ) {
        self.left_out.push(LeftOut {
            rule_set: set.into(),
            rule: Some(rule.name.clone()),
            what: format!("the rule {:?}", rule.name),
            reason: why.into(),
        });
        let misses_rows = !matches!(rule.kind, RuleKind::MissingData(_));
        let version = self.versions([set]);
        let variant = Variant::new(rule, None, place, 0).ok().map(|variant| Arc::new(Variant { version, ..variant }));
        set_aside.insert(rule.name.as_str().into(), SetAside { variant, misses_rows });
    }

    /// The versions of these rule sets, each once and without the YAML file.
    fn versions<const N: usize>(&self, sets: [&str; N]) -> Option<String> {
        let mut versions: Vec<String> = vec![];
        for set in sets.into_iter().filter(|set| *set != FILE) {
            let version = format!("{set}/v{}", self.sets.get(set)?.number);
            if !versions.contains(&version) {
                versions.push(version);
            }
        }
        (!versions.is_empty()).then(|| versions.join(", "))
    }

    fn condition(&self, key: &str, sql: &str) -> Result<Condition, String> {
        let schema = DFSchema::try_from(self.schema.clone()).map_err(|e| e.to_string())?;
        Condition::new(&self.session, &schema, sql).map_err(|why| format!("{key}: {why}"))
    }

    /// A column whose values can be compared.
    fn number(&self, name: &str) -> Result<usize, String> {
        let position = self.schema.index_of(name).map_err(|_| format!("the table has no column {name:?}"))?;
        match self.schema.field(position).data_type() {
            data_type if data_type.is_numeric() => Ok(position),
            data_type => Err(format!("the column {name:?} has the type {data_type}, which isn't a number")),
        }
    }

    fn filter(&self, rule: &RuleConfig) -> Result<Option<Condition>, String> {
        rule.filter.as_ref().map(|sql| self.condition("where", sql)).transpose()
    }

    /// The columns that name a group of series, in the key's order, or `None` if `per` has all of the key.
    fn per(&self, per: &[String]) -> Result<Option<Vec<String>>, String> {
        let keys = &self.source.series_key;
        if let Some(other) = per.iter().find(|name| !keys.contains(name)) {
            return Err(format!("per: {other:?} isn't in the table's series key ({})", keys.join(", ")));
        }
        let per: Vec<String> = keys.iter().filter(|key| per.contains(key)).cloned().collect();
        Ok((per.len() < keys.len()).then_some(per))
    }

    /// The columns that name what `rule` looks at by itself.
    fn names(&self, rule: &RuleConfig) -> Result<Option<Vec<String>>, String> {
        rule.per.as_ref().map_or(Ok(None), |per| self.per(per))
    }

    /// The place of the columns `per` in [`Self::groupings`].
    fn grouping(&mut self, per: Option<&[String]>) -> Result<usize, String> {
        let Some(per) = per else { return Ok(0) };
        let position = |name: &String| self.source.schema.index_of(name).map_err(|e| e.to_string());
        let per = per.iter().map(position).collect::<Result<Vec<_>, _>>()?;
        let known = self.groupings.iter().skip(1).position(|known| *known == per);
        Ok(known.map_or_else(
            || {
                self.groupings.push(per);
                self.groupings.len() - 1
            },
            |known| known + 1,
        ))
    }

    /// The two conditions of `while`, with the columns of its group: `where`, and `when`.
    fn conditions_of_while(
        &self,
        rule: &RuleConfig,
        only: &WhileConfig,
    ) -> Result<(Vec<String>, Condition, Condition), String> {
        let keys = &self.source.series_key;
        let per = self.per(&only.per).map_err(|why| format!("while.{why}"))?;
        let per = per.ok_or("while.per: these are all columns of the series key, and it is about another series")?;
        let names = self.names(rule)?.unwrap_or_else(|| keys.clone());
        if let Some(other) = per.iter().find(|name| !names.contains(name)) {
            return Err(format!("while.per: the rule looks at groups that can have several values of {other:?}"));
        }
        Ok((per, self.condition("while.where", &only.filter)?, self.condition("while.when", &only.when)?))
    }

    /// The rule for each series, with its `settings`. Where one applies that can't be used, the rule doesn't look: its
    /// own limits aren't those that somebody wants there.
    fn variants(
        &mut self,
        place: usize,
        of: &str,
        rule: &RuleConfig,
        settings: &[OfSet<'_>],
    ) -> Result<Variants, String> {
        let Source { max_age, limits, series_key, .. } = self.source;
        rule.check(*max_age, limits)?;
        let settle = duration_micros(max_age.saturating_mul(2));
        let own = Variant::new(rule, None, place, settle)?;
        let own = Arc::new(Variant { version: self.versions([of]), ..own });
        let keys = self.source.widest(&self.names(rule)?.unwrap_or_else(|| series_key.clone()));
        let (mut variants, mut used, mut left_out) = (vec![], vec![], vec![]);
        for (set, setting) in settings {
            let setting = match setting {
                Ok(setting) => setting,
                Err(WrongSetting { is_for: Some((key, groups)), .. }) => {
                    variants.push(Setting { key: key.clone(), variant: None });
                    used.push((*set, None, groups));
                    continue;
                }
                Err(_) => return Err(format!("nobody can tell for what one of its settings in {set} is")),
            };
            let variant = setting
                .applied_to(rule, *max_age, limits)
                .and_then(|rule| Variant::new(&rule, setting.key.as_deref(), place, settle));
            match variant {
                Ok(variant) => {
                    let version = self.versions([of, *set]);
                    let variant = Some(Arc::new(Variant { version, ..variant }));
                    variants.push(Setting { key: setting.key.clone(), variant });
                }
                Err(why) => {
                    variants.push(Setting { key: setting.key.clone(), variant: None });
                    left_out.push((*set, *setting, why));
                }
            }
            used.push((*set, Some(*setting), &setting.groups));
        }
        let selectors = used.iter().enumerate().flat_map(|(of, (.., groups))| groups.iter().map(move |g| (of, g)));
        let (index, wrong) = Index::new(selectors, &keys);
        left_out
            .extend(wrong.into_iter().filter_map(|(of, why)| Some((used[of].0, used[of].1?, format!("for: {why}")))));
        self.left_out.extend(left_out.into_iter().map(|(set, setting, reason)| LeftOut {
            rule_set: set.into(),
            rule: Some(rule.name.clone()),
            what: format!("the {}", setting.name()),
            reason,
        }));
        let own = (!rule.settings_only).then_some(own);
        let unusable: Vec<_> =
            variants.iter().map(|setting| setting.variant.is_none().then_some(&setting.key)).collect();
        let unusable = json!(unusable);
        let variants = Variants::new(own, variants, index);
        let selectors: Vec<_> = used.iter().map(|(.., groups)| groups).collect();
        let made: Vec<_> =
            variants.all().map(|v| json!([v.which.key, v.enabled, v.made.limits, v.made.meaning])).collect();
        self.made.insert(rule.name.clone(), hash(&json!([rule.settings_only, made, selectors, unusable])));
        Ok(variants)
    }

    /// `rule`, which looks at rows.
    fn reading_rule(
        &mut self,
        place: usize,
        set: &str,
        rule: &RuleConfig,
        settings: &[OfSet<'_>],
    ) -> Result<ReadingRule, String> {
        let maybe = |key: &str, sql: &Option<String>| sql.as_ref().map(|sql| self.condition(key, sql)).transpose();
        let (column, conditions) = match &rule.kind {
            RuleKind::Range(range) => (Some(&range.column), vec![]),
            RuleKind::RateOfChange(rate) => (Some(&rate.column), vec![]),
            RuleKind::Flatline(flat) => (Some(&flat.column), vec![]),
            RuleKind::Sql(sql) => {
                let when = self.condition("sql.when", &sql.when)?;
                (sql.column.as_ref(), vec![Some(when), maybe("sql.clear_when", &sql.clear_when)?])
            }
            RuleKind::TooOften(often) => (None, vec![maybe("too_often.when", &often.when)?]),
            RuleKind::Expected(expected) => {
                let start = self.condition("expected.start", &expected.start)?;
                let expect = self.condition("expected.expect", &expected.expect)?;
                (None, vec![Some(start), Some(expect), maybe("expected.abort", &expected.abort)?])
            }
            RuleKind::MissingData(_) => return Err("it isn't about rows".into()),
        };
        let column = column.map(|name| self.number(name)).transpose()?;
        let filter = self.filter(rule)?;
        let names = self.names(rule)?;
        let grouping = self.grouping(names.as_deref())?;
        let only_while = match &rule.only_while {
            None => None,
            Some(only) => {
                let (per, filter, when) = self.conditions_of_while(rule, only)?;
                let which = Which { is_while: true, ..Which::new(&rule.name, None) };
                let made = hash(&json!(only));
                Some(While { which, made, grouping: self.grouping(Some(&per))?, filter, when })
            }
        };
        Ok(ReadingRule {
            name: rule.name.as_str().into(),
            filter,
            column,
            conditions,
            check: Check::of(&rule.kind).ok_or("it isn't about rows")?,
            grouping,
            counts_late_rows: rule.late_rows == LateRows::Count,
            only_while,
            variants: self.variants(place, set, rule, settings)?,
            #[cfg(test)]
            failures: std::sync::atomic::AtomicU32::default(),
            #[cfg(test)]
            clock_failures: std::sync::atomic::AtomicU32::default(),
        })
    }

    /// The columns that the conditions of a rule about missing data use.
    fn columns_for_missing(&self, rule: &RuleConfig) -> Result<BTreeSet<String>, String> {
        let mut used: BTreeSet<String> = self.filter(rule)?.iter().flat_map(Condition::columns).collect();
        if let Some(only) = &rule.only_while {
            let (_, filter, when) = self.conditions_of_while(rule, only)?;
            used.extend(filter.columns().chain(when.columns()));
        }
        Ok(used)
    }

    /// The rules about missing data. Only the columns that are used are read.
    fn missing(
        &mut self,
        rules: &[AboutMissing<'_>],
        known: Vec<(Arc<str>, Map<String, Value>)>,
        set_aside: &mut BTreeMap<Arc<str>, SetAside>,
    ) -> Option<Missing> {
        let Source { series_key, time_column, most_series, .. } = self.source;
        let mut used: BTreeSet<&String> = series_key.iter().chain([time_column]).collect();
        used.extend(rules.iter().flat_map(|(.., columns)| columns));
        let fields = self.schema.fields().iter().filter(|f| used.contains(f.name()));
        // A series that never sent a row has no values in the others.
        let fields: Vec<_> = fields.map(|f| f.as_ref().clone().with_nullable(true)).collect();
        self.schema = Arc::new(Schema::new(fields));
        let mut compiled = vec![];
        for (place, set, rule, settings, _) in rules {
            match self.missing_rule(*place, set, rule, settings) {
                Ok(rule) => compiled.push(rule),
                Err(why) => self.leave_out_rule(*place, set, rule, &why, set_aside),
            }
        }
        if compiled.is_empty() {
            return None;
        }
        let position = |name: &String| self.schema.index_of(name).ok();
        let keys: Vec<usize> = series_key.iter().filter_map(position).collect();
        Some(Missing {
            rules: compiled,
            awaited: self.awaited(known).unwrap_or_default(),
            time: position(time_column)?,
            keys,
            schema: self.schema.clone(),
            most: *most_series,
            unclear: AtomicUsize::new(0),
            unwatched: AtomicUsize::new(0),
        })
    }

    fn missing_rule(
        &mut self,
        place: usize,
        set: &str,
        rule: &RuleConfig,
        settings: &[OfSet<'_>],
    ) -> Result<MissingData, String> {
        let filter = self.filter(rule)?;
        let position = |name: &String| self.schema.index_of(name).map_err(|e| e.to_string());
        let per = self.names(rule)?.map(|per| per.iter().map(position).collect::<Result<Vec<_>, _>>()).transpose()?;
        let only_while = match &rule.only_while {
            None => None,
            Some(only) => {
                let (per, filter, when) = self.conditions_of_while(rule, only)?;
                Some((per.iter().map(position).collect::<Result<Vec<_>, _>>()?, filter, when))
            }
        };
        let variants = self.variants(place, set, rule, settings)?;
        Ok(MissingData { name: rule.name.as_str().into(), filter, per, only_while, variants })
    }

    /// The series that are known although they may never have sent a row, with their names.
    fn known_series(&mut self, sets: &Sets) -> Vec<(Arc<str>, Map<String, Value>)> {
        let all = in_order(sets).flat_map(|(set, content)| content.series.iter().flatten().map(move |one| (set, one)));
        let all: Vec<_> = all.collect();
        let keys = self.source.widest(&self.source.series_key);
        let names = names_with(&all.iter().map(|(_, one)| *one).collect::<Vec<_>>(), &keys);
        let (mut known, mut seen) = (vec![], HashSet::new());
        for ((set, one), name) in all.into_iter().zip(names) {
            let is_whole = |name: &Arc<str>| parsed(name).len() == keys.fields().len();
            match name {
                Ok(name) if !is_whole(&name) => {
                    self.leave_out_one(set, "series", one, "it needs a value for each column of the series key");
                }
                Ok(name) => {
                    if seen.insert(name.clone()) {
                        known.push((name, one.clone()));
                    }
                }
                Err(why) => self.leave_out_one(set, "series", one, &why),
            }
        }
        known
    }

    fn leave_out_one(&mut self, set: &str, of: &str, one: impl serde::Serialize, why: &str) {
        let what = format!("{} of {of}", serde_json::to_string(&one).unwrap_or_default());
        self.left_out.push(LeftOut { rule_set: set.into(), rule: None, what, reason: why.into() });
    }

    /// Rows for the series that are `known`, in the columns that rules about missing data use.
    fn awaited(&self, known: Vec<(Arc<str>, Map<String, Value>)>) -> Result<Awaited, ArrowError> {
        let keys = self.source.widest(&self.source.series_key);
        let rows = rows_with(&known.iter().map(|(_, one)| one).collect::<Vec<_>>(), &keys)?;
        let columns = self.schema.fields().iter().map(|field| match rows.column_by_name(field.name()) {
            Some(column) => cast(column, field.data_type()),
            None => Ok(new_null_array(field.data_type(), known.len())),
        });
        let columns = columns.collect::<Result<Vec<ArrayRef>, _>>()?;
        let rows = RecordBatch::try_new(self.schema.clone(), columns)?;
        Ok(Awaited { names: known.into_iter().map(|(name, _)| name).collect(), rows: Some(rows) })
    }

    fn retired(&mut self, sets: &Sets) -> Index {
        let all = in_order(sets).flat_map(|(set, content)| content.retired.iter().flatten().map(move |one| (set, one)));
        let all: Vec<_> = all.collect();
        let keys = self.source.widest(&self.source.series_key);
        let (index, wrong) = Index::new(all.iter().enumerate().map(|(i, (_, one))| (i, *one)), &keys);
        for (i, why) in wrong {
            self.leave_out_one(all[i].0, "retired", all[i].1, &why);
        }
        index
    }
}
