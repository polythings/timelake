//! `timelake-ingest`: a pipeline as a service, until the process is asked to stop.

use std::io::{IsTerminal, stderr};
use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use timelake_ingest::{Config, Service};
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

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(stderr).with_ansi(stderr().is_terminal()).init();

    let config = Config::read(&args.config)?;
    if args.check {
        return Ok(());
    }
    // Before anything is opened, so that a signal sent right after the start isn't missed.
    let stop = stop_signal()?;
    let (name, table) = (config.name.clone(), config.outputs.table.name.to_string());
    let service = Service::open(config).await?;
    tracing::info!(pipeline = %name, %table, status = %service.status_addr()?, "ingesting");
    service
        .run(async {
            let signal = stop.await;
            tracing::info!(pipeline = %name, "{signal}: committing what is buffered, then stopping");
        })
        .await?;
    tracing::info!(pipeline = %name, "stopped");
    Ok(())
}

/// Resolves when the process is asked to stop: Ctrl-C, or the SIGTERM that a container gets.
#[cfg(unix)]
fn stop_signal() -> Result<impl Future<Output = &'static str>> {
    use tokio::signal::unix::{SignalKind, signal};
    let (mut interrupt, mut terminate) = (signal(SignalKind::interrupt())?, signal(SignalKind::terminate())?);
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => "SIGINT",
            _ = terminate.recv() => "SIGTERM",
        }
    })
}

#[cfg(not(unix))]
#[expect(clippy::unnecessary_wraps, reason = "listening for signals can fail on Unix")]
fn stop_signal() -> Result<impl Future<Output = &'static str>> {
    Ok(async {
        if tokio::signal::ctrl_c().await.is_err() {
            // Without a handler the process can only be killed.
            std::future::pending::<()>().await;
        }
        "Ctrl-C"
    })
}
