//! Rule sets, for programs: to read them and to change them, also while pipelines run.

use std::sync::Arc;

use serde::Serialize;

use crate::config::{Config, RuleSet, RuleSetChange};
use crate::error::{Error, Result};
use crate::pipeline::open_table;
use crate::prepare::Steps;
use crate::rules::{LeftOut, Opening, Rules};
use crate::stats::Counters;

/// The rule sets of a pipeline. They are stored in the lake beside its table, so every process that runs the pipeline
/// goes by them, and learns of a change within [`look_every`](crate::config::RuleEngineConfig::look_every).
///
/// The rule set `_file` has what the YAML file says. A program can read it, and only the file changes it.
#[derive(Clone, Debug)]
pub struct RuleSets {
    of: Of,
}

#[derive(Clone, Debug)]
enum Of {
    /// Of a pipeline that runs here, and goes by a change at once.
    Pipeline(Arc<Steps>),
    /// Of one that needn't run.
    Table(Arc<Rules>),
}

/// A rule set that has something in it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Version {
    /// Its name.
    pub name: String,
    /// How often it has been stored.
    pub version: u64,
}

/// What came of a change.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Changed {
    /// Whether the rule set is another one now.
    pub changed: bool,
    /// What can't be used of it, and why. It is stored all the same: a setting can come before its rule.
    pub left_out: Vec<LeftOut>,
}

impl RuleSets {
    pub(crate) fn of(steps: Arc<Steps>) -> Self {
        Self { of: Of::Pipeline(steps) }
    }

    /// Those of the pipeline that `config` describes, whether it runs or not. The table has to exist.
    pub async fn open(config: Config) -> Result<Self> {
        config.validate()?;
        let lake = config.lake()?;
        let table = open_table(&lake, &config.outputs.table).await?;
        let counters = Arc::new(Counters::new(&config.name, config.limits.max_commits_behind));
        match Rules::new(&lake, &config, &counters, &table, Opening::Beside).await? {
            Some(rules) => Ok(Self { of: Of::Table(Arc::new(rules)) }),
            None => Err(Self::none()),
        }
    }

    fn none() -> Error {
        Error::config(
            "rules: the pipeline runs without any. With rule_engine.look_every, it takes them also if there are none at \
             first",
        )
    }

    async fn rules(&self) -> Result<Arc<Rules>> {
        let rules = match &self.of {
            Of::Pipeline(steps) => steps.current().rules.clone().ok_or_else(Self::none)?,
            Of::Table(rules) => rules.clone(),
        };
        rules.reload().await.map_err(Error::from)?;
        Ok(rules)
    }

    /// Those that have something in them, by name.
    pub async fn list(&self) -> Result<Vec<Version>> {
        let sets = self.rules().await?.rule_sets();
        Ok(sets.into_iter().map(|(name, version)| Version { name, version }).collect())
    }

    /// What can't be used of all of them, and why.
    pub async fn left_out(&self) -> Result<Vec<LeftOut>> {
        Ok(self.rules().await?.left_out())
    }

    /// The rule set `name`. One that was never stored is empty.
    pub async fn get(&self, name: &str) -> Result<RuleSet> {
        self.rules().await?.read_set(name).await
    }

    /// Stores `new` as the rule set `name`, in the place of what it was.
    pub async fn replace(&self, name: &str, new: RuleSet) -> Result<Changed> {
        self.store(name, |_| Ok(new.clone())).await
    }

    /// Changes a part of the rule set `name`. Of two programs that do so at the same time, neither loses anything.
    pub async fn change(&self, name: &str, change: RuleSetChange) -> Result<Changed> {
        let changed = |file: &[u8]| {
            let mut set = crate::rules::whole(name, file)?;
            set.apply(change.clone());
            Ok(set)
        };
        self.store(name, changed).await
    }

    /// Takes the rule set `name` away. What is open of its rules ends.
    pub async fn remove(&self, name: &str) -> Result<Changed> {
        self.replace(name, RuleSet::default()).await
    }

    async fn store(&self, name: &str, change: impl Fn(&[u8]) -> Result<RuleSet>) -> Result<Changed> {
        let rules = self.rules().await?;
        let changed = rules.change_set(name, change).await?;
        let left_out = rules.left_out().into_iter().filter(|one| one.rule_set == name).collect();
        Ok(Changed { changed, left_out })
    }
}
