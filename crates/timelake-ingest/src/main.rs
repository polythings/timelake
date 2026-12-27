//! `timelake-ingest`: a pipeline as a service, until the process is asked to stop.

use std::io::{IsTerminal, read_to_string, stderr, stdin};
use std::path::{Path, PathBuf};
use std::pin::pin;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use clap::{Parser, Subcommand, ValueEnum};
use serde::de::DeserializeOwned;
use timelake::TableName;
use timelake_ingest::{Changed, Config, LeftOut, Order, Replay, RuleSets, Service, retry_rules};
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
    /// Work on the pipeline's functions, also while it runs.
    #[command(subcommand)]
    Functions(FunctionsCommand),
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

#[derive(Subcommand)]
enum FunctionsCommand {
    /// Call a function with the rows that the table has already, and with nothing remembered. The running function isn't
    /// touched, and nothing is sent.
    Replay(ReplayArgs),
}

#[derive(clap::Args)]
struct ReplayArgs {
    /// The pipeline's configuration (YAML).
    #[arg(env = "TIMELAKE_INGEST_CONFIG")]
    config: PathBuf,
    /// The function's name.
    #[arg(long)]
    function: String,
    /// By which time it sees the rows.
    #[arg(long, value_enum, default_value_t)]
    order: By,
    /// Only rows that arrived until then, such as `2026-01-31T00:00:00Z`.
    #[arg(long)]
    until: Option<DateTime<Utc>>,
    /// The table for its rows, which is created if it isn't there. Its events go to `<TABLE>_events`. Without it, the
    /// command only says how many there are.
    #[arg(long, value_name = "TABLE")]
    into: Option<TableName>,
}

#[derive(Clone, Copy, Default, ValueEnum)]
enum By {
    /// When they arrived: what the function would have done then.
    #[default]
    Arrival,
    /// Their own time: what it would have done had every row come at once.
    EventTime,
}

/// Replays a function, and says what it came to.
async fn replay(args: ReplayArgs, config: Config) -> Result<()> {
    let mut replay = Replay::default();
    replay.order = match args.order {
        By::Arrival => Order::Arrival,
        By::EventTime => Order::EventTime,
    };
    replay.until = args.until.map(|until| until.timestamp_micros());
    if let Some(rows) = args.into {
        let events = TableName::new(rows.namespace(), &format!("{}_events", rows.name()))?;
        replay.into = Some((rows, events));
    }
    let done = replay.run(&config, &args.function).await?;
    let (rows, events) = done.results;
    println!("{} rows seen, {} of them too old for it", done.seen, done.late);
    println!("{rows} rows and {events} events returned");
    Ok(())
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
async fn retry(config: &Path, forget: bool) -> Result<()> {
    match retry_rules(Config::read(config)?, forget).await? {
        0 => Ok(()),
        left => bail!("{left} commits are left that a rule fails on; the reasons are in the log"),
    }
}

fn main() -> Result<()> {
    let args = Args::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(stderr).with_ansi(stderr().is_terminal()).init();

    let path = match &args.command {
        Some(Command::Rules(command)) => Some(command.config()),
        Some(Command::Functions(FunctionsCommand::Replay(args))) => Some(&args.config),
        None => args.config.as_ref(),
    };
    let config = Config::read(path.context("the configuration is missing")?)?;
    if args.check {
        return Ok(());
    }
    let runtime = Runtime::new()?;
    let ended = match args.command {
        Some(Command::Rules(command)) => runtime.block_on(work_on_rules(command, config)),
        Some(Command::Functions(FunctionsCommand::Replay(args))) => runtime.block_on(replay(args, config)),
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
