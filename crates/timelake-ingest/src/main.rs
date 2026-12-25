//! `timelake-ingest`: a pipeline as a service, until the process is asked to stop.

use std::io::{IsTerminal, stderr};
use std::path::PathBuf;
use std::pin::pin;

use anyhow::{Result, bail};
use clap::Parser;
use timelake_ingest::{Config, Service};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "Takes records in and commits them to a Timelake table")]
struct Args {
    /// The pipeline's configuration (YAML).
    #[arg(env = "TIMELAKE_INGEST_CONFIG")]
    config: PathBuf,
    /// Read the configuration, report a mistake in it, and exit. Doesn't open the lake.
    #[arg(long)]
    check: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(stderr).with_ansi(stderr().is_terminal()).init();

    let config = Config::read(&args.config)?;
    if args.check {
        return Ok(());
    }
    let runtime = Runtime::new()?;
    let ended = runtime.block_on(run(config));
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

/// The signals that ask the process to stop: Ctrl-C, and the SIGTERM that a container gets.
#[cfg(unix)]
struct Signals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    fn new() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self { interrupt: signal(SignalKind::interrupt())?, terminate: signal(SignalKind::terminate())? })
    }

    async fn next(&mut self) -> &'static str {
        tokio::select! {
            _ = self.interrupt.recv() => "SIGINT",
            _ = self.terminate.recv() => "SIGTERM",
        }
    }
}

/// The signal that asks the process to stop: Ctrl-C.
#[cfg(windows)]
struct Signals(tokio::signal::windows::CtrlC);

#[cfg(windows)]
impl Signals {
    fn new() -> std::io::Result<Self> {
        tokio::signal::windows::ctrl_c().map(Self)
    }

    async fn next(&mut self) -> &'static str {
        self.0.recv().await;
        "Ctrl-C"
    }
}
