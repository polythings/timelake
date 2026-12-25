//! `timelake-ingest`: a pipeline as a service, until the process is asked to stop.

use std::io::{IsTerminal, read_to_string, stderr, stdin};
use std::path::{Path, PathBuf};
use std::pin::pin;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use serde::de::DeserializeOwned;
use timelake_ingest::{Changed, Config, LeftOut, RuleSets, Service, retry_rules};
use timelake_service::Signals;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "Takes records in and commits them to a Timelake table")]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
struct Args {
    #[command(subcommand)]
    command: Option<Command>,
    /// The pipeline's configuration (YAML).
    #[arg(env = "TIMELAKE_INGEST_CONFIG", required = true)]
    config: Option<PathBuf>,
    /// Read the configuration, report a mistake in it, and exit. Doesn't open the lake.
    #[arg(long)]
    check: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Work on the pipeline's rules, also while it runs.
    #[command(subcommand)]
    Rules(RulesCommand),
}

/// Which pipeline, and which of its rule sets.
#[derive(clap::Args)]
struct Of {
    /// The pipeline's configuration (YAML).
    config: PathBuf,
    /// The rule set.
    name: String,
}

#[derive(Subcommand)]
enum RulesCommand {
    /// List the rule sets, or print one as JSON.
    Show {
        /// The pipeline's configuration (YAML).
        config: PathBuf,
        /// The rule set. `_file` is what the pipeline's configuration says.
        name: Option<String>,
    },
    /// Store a file as a rule set, in the place of what it was.
    Replace {
        #[command(flatten)]
        of: Of,
        /// The rule set (YAML or JSON); `-` reads it from the standard input.
        file: PathBuf,
    },
    /// Change a part of a rule set.
    Change {
        #[command(flatten)]
        of: Of,
        /// What to change (YAML or JSON); `-` reads it from the standard input.
        file: PathBuf,
    },
    /// Take a rule set away.
    Remove {
        #[command(flatten)]
        of: Of,
    },
    /// Look again at the commits that a rule failed on, and write the events that are found.
    Retry {
        /// The pipeline's configuration (YAML).
        #[arg(env = "TIMELAKE_INGEST_CONFIG")]
        config: PathBuf,
        /// Give up those that a rule fails on again, and those whose rows somebody has deleted.
        #[arg(long)]
        forget: bool,
    },
}

impl RulesCommand {
    fn config(&self) -> &PathBuf {
        match self {
            Self::Show { config, .. } | Self::Retry { config, .. } => config,
            Self::Replace { of, .. } | Self::Change { of, .. } | Self::Remove { of } => &of.config,
        }
    }
}

/// What `file` has, as YAML, of which JSON is a part.
fn parsed<T: DeserializeOwned>(file: &Path) -> Result<T> {
    let text = if file == Path::new("-") { read_to_string(stdin()) } else { std::fs::read_to_string(file) };
    let text = text.with_context(|| format!("can't read {}", file.display()))?;
    yaml_serde::from_str(&text).with_context(|| file.display().to_string())
}

fn say_what_is_left_out(left_out: &[LeftOut]) {
    for LeftOut { rule_set, what, reason, .. } in left_out {
        eprintln!("not used: {what} of the rule set {rule_set:?}: {reason}");
    }
}

async fn work_on_rules(command: RulesCommand, config: Config) -> Result<()> {
    let sets = async |config| RuleSets::open(config).await;
    let Changed { changed, left_out } = match command {
        RulesCommand::Retry { forget, .. } => return retry(config, forget).await,
        RulesCommand::Show { name: Some(name), .. } => {
            println!("{}", serde_json::to_string_pretty(&sets(config).await?.get(&name).await?)?);
            return Ok(());
        }
        RulesCommand::Show { name: None, .. } => {
            let sets = sets(config).await?;
            for set in sets.list().await? {
                println!("{} (version {})", set.name, set.version);
            }
            say_what_is_left_out(&sets.left_out().await?);
            return Ok(());
        }
        RulesCommand::Replace { of, file } => sets(config).await?.replace(&of.name, parsed(&file)?).await?,
        RulesCommand::Change { of, file } => sets(config).await?.change(&of.name, parsed(&file)?).await?,
        RulesCommand::Remove { of } => sets(config).await?.remove(&of.name).await?,
    };
    println!("{}", if changed { "changed" } else { "nothing to change" });
    say_what_is_left_out(&left_out);
    Ok(())
}

/// Looks again at what the rules failed on. An error if something is left.
async fn retry(config: Config, forget: bool) -> Result<()> {
    match retry_rules(config, forget).await? {
        0 => Ok(()),
        left => bail!("{left} commits are left that a rule fails on; the reasons are in the log"),
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(stderr).with_ansi(stderr().is_terminal()).init();

    let command = args.command.map(|Command::Rules(command)| command);
    let path = command.as_ref().map(RulesCommand::config).cloned().or(args.config);
    let config = Config::read(&path.context("the configuration is missing")?)?;
    if args.check {
        return Ok(());
    }
    let runtime = Runtime::new()?;
    let ended = match command {
        Some(command) => runtime.block_on(work_on_rules(command, config)),
        None => runtime.block_on(run(config)),
    };
    // Without waiting for threads: one that looks up a host can hang for a long time.
    runtime.shutdown_background();
    ended
}

/// Runs the service until it ends or a signal asks it to stop. A second signal ends it at once.
async fn run(config: Config) -> Result<()> {
    // Before anything is opened, so that a signal sent right after the start isn't missed.
    let mut signals = Signals::new()?;
    let (name, table) = (config.name.clone(), config.outputs.table.name.to_string());
    let service = tokio::select! {
        service = Service::open(config) => service?,
        // Storage that can't be reached is tried again for minutes. Nothing was taken in yet.
        signal = signals.next() => {
            tracing::info!(pipeline = %name, "{signal}: stopped while opening");
            return Ok(());
        }
    };
    tracing::info!(pipeline = %name, %table, status = %service.status_addr()?, "ingesting");
    let (stop, stopped) = oneshot::channel::<()>();
    let mut running = pin!(service.run(async { drop(stopped.await) }));
    tokio::select! {
        ended = &mut running => return Ok(ended?),
        signal = signals.next() => {
            tracing::info!(pipeline = %name, "{signal}: committing what is buffered, then stopping");
        }
    }
    drop(stop);
    tokio::select! {
        ended = running => ended?,
        signal = signals.next() => bail!("a second signal, {signal}: ended without waiting for the commits"),
    }
    tracing::info!(pipeline = %name, "stopped");
    Ok(())
}
