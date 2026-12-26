//! `timelake-ingest`: a pipeline as a service, until the process is asked to stop.

use std::io::{IsTerminal, stderr};
use std::path::{Path, PathBuf};
use std::pin::pin;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use clap::{Args as Arguments, Parser, Subcommand, ValueEnum};
use timelake::TableName;
use timelake_ingest::{Config, Order, Replay, Service, retry_rules};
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

#[derive(Subcommand)]
enum RulesCommand {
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

#[derive(Arguments)]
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
async fn replay(args: ReplayArgs) -> Result<()> {
    let config = Config::read(&args.config)?;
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

    let runtime = Runtime::new()?;
    let ended = match args.command {
        Some(Command::Rules(RulesCommand::Retry { config, forget })) => runtime.block_on(retry(&config, forget)),
        Some(Command::Functions(FunctionsCommand::Replay(args))) => runtime.block_on(replay(args)),
        None => {
            let config = Config::read(&args.config.context("the configuration is missing")?)?;
            if args.check {
                return Ok(());
            }
            runtime.block_on(run(config))
        }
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
