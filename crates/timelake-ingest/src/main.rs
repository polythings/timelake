//! `timelake-ingest`: a pipeline as a service, until the process is asked to stop.

use std::io::{IsTerminal, stderr};
use std::path::PathBuf;
use std::pin::pin;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use timelake_ingest::{Config, Service, retry_rules};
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

#[derive(Subcommand)]
enum RulesCommand {
    /// Look again at the commits that a rule failed on, and write the events that are found.
    Retry {
        /// The pipeline's configuration (YAML).
        #[arg(env = "TIMELAKE_INGEST_CONFIG")]
        config: PathBuf,
        /// Give up those that a rule fails on again, and those that the table's history doesn't have any more.
        #[arg(long)]
        forget: bool,
    },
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

    let (path, forget) = match args.command {
        Some(Command::Rules(RulesCommand::Retry { config, forget })) => (Some(config), Some(forget)),
        None => (args.config, None),
    };
    let config = Config::read(&path.context("the configuration is missing")?)?;
    if args.check {
        return Ok(());
    }
    let runtime = Runtime::new()?;
    let ended = match forget {
        Some(forget) => runtime.block_on(retry(config, forget)),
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
