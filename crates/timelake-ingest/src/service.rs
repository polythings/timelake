//! A pipeline as a service: its inputs, a health check, and metrics, until it is told to stop.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use timelake_service::Limits;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use crate::config::{Config, InputConfig, ServiceConfig};
use crate::error::{Error, Result};
use crate::http::HttpServer;
use crate::pipeline::Pipeline;
use crate::rule_http::RuleServer;
use crate::stats::Stats;

/// How long the last answers may take once the pipeline has ended, as far as the time to stop allows.
const ANSWERS: Duration = Duration::from_secs(5);
/// What they get if no time is left: the requests that wait learn that they have to come again.
const LAST_ANSWERS: Duration = Duration::from_secs(1);
/// The status address has few callers, each with a short request.
const STATUS_LIMITS: Limits =
    Limits { client_timeout: Duration::from_secs(10), max_connections: 64, stop_timeout: ANSWERS };

/// A pipeline with its inputs listening.
#[derive(Debug)]
pub struct Service {
    pipeline: Pipeline,
    config: ServiceConfig,
    inputs: Vec<HttpServer>,
    rules: Option<RuleServer>,
    status: TcpListener,
}

impl Service {
    /// Opens the pipeline and listens at every address, so that a mistake in the configuration or a
    /// port in use is an error here.
    pub async fn open(config: Config) -> Result<Self> {
        let (service, inputs, rules) = (config.service, config.inputs.clone(), config.rule_engine.http.clone());
        // Before the table is created.
        config.validate()?;
        let status = TcpListener::bind(service.listen)
            .await
            .map_err(|source| Error::Listen { address: service.listen, source })?;
        // Boxed: it is large, and a service opens once.
        let pipeline = Box::pin(Pipeline::open(config)).await?;
        let mut servers = vec![];
        for input in inputs {
            if let InputConfig::Http(http) = input {
                servers.push(HttpServer::bind(&pipeline, http).await?);
            }
        }
        let rules = match rules {
            Some(http) => Some(RuleServer::bind(pipeline.rule_sets(), http).await?),
            None => None,
        };
        Ok(Self { pipeline, config: service, inputs: servers, rules, status })
    }

    /// The pipeline, to push batches to or to look at.
    pub fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }

    /// Where the HTTP input `name` listens.
    pub fn input_addr(&self, name: &str) -> Option<SocketAddr> {
        self.inputs.iter().find(|s| s.name() == name)?.local_addr().ok()
    }

    /// Where rule sets are read and written, if anywhere.
    pub fn rules_addr(&self) -> Option<SocketAddr> {
        self.rules.as_ref()?.local_addr()
    }

    /// Where the health check and the metrics are.
    pub fn status_addr(&self) -> Result<SocketAddr> {
        self.status.local_addr().map_err(|e| Error::Config(format!("the listener has no address: {e}")))
    }

    /// Runs until `stop` resolves. Then `/ready` says no, inputs take no more connections, what the
    /// pipeline holds is committed, and the requests that wait for it are answered. All of that takes
    /// [`ServiceConfig::shutdown_timeout`] and a second at most, and errs if batches were left.
    ///
    /// Also returns if the pipeline stops by itself, with the reason ([`Error::Stopped`]): whoever
    /// runs the service can start it again, which reads the table as it is by then.
    pub async fn run(self, stop: impl Future<Output = ()>) -> Result<()> {
        let Self { pipeline, config, inputs, rules, status } = self;
        let (stopping, stopped) = watch::channel(false);
        let mut servers = JoinSet::new();
        for server in inputs {
            servers.spawn(server.serve(until(stopped.clone())));
        }
        if let Some(rules) = rules {
            servers.spawn(rules.serve(until(stopped.clone())));
        }
        let routes = Router::new()
            .route("/health", get(|| async { "ok\n" }))
            .route("/ready", get(ready))
            .route("/metrics", get(metrics))
            .with_state((pipeline.clone(), stopped));
        // Answers until everything is committed.
        let (until_closed, closing) = oneshot::channel::<()>();
        servers.spawn(timelake_service::serve(status, routes, STATUS_LIMITS, async {
            let _ = closing.await;
        }));
        tokio::select! {
            () = stop => {}
            () = pipeline.ended() => {}
        }
        let began = Instant::now();
        stopping.send_replace(true);
        let closed = pipeline.close(config.shutdown_timeout).await;
        drop(until_closed);
        // The commits are done, or won't be, so what is left is writing the answers.
        let answered = async { while servers.join_next().await.is_some() {} };
        let left = config.shutdown_timeout.saturating_sub(began.elapsed()).clamp(LAST_ANSWERS, ANSWERS);
        if tokio::time::timeout(left, answered).await.is_err() {
            tracing::warn!("some requests weren't answered before stopping");
        }
        closed
    }
}

async fn until(mut stopped: watch::Receiver<bool>) {
    // An error means the service is gone, which is a stop too.
    let _ = stopped.wait_for(|stopped| *stopped).await;
}

type Status = State<(Pipeline, watch::Receiver<bool>)>;

/// Whether the service should get requests: not while it stops, nor while writes fail.
async fn ready(State((pipeline, stopped)): Status) -> impl IntoResponse {
    if *stopped.borrow() {
        return (StatusCode::SERVICE_UNAVAILABLE, "stopping\n");
    }
    match pipeline.stats().failing {
        // The reason is in the log: it can name addresses that callers of this needn't know.
        Some(_) => (StatusCode::SERVICE_UNAVAILABLE, "writing to the lake fails; see the log\n"),
        None => (StatusCode::OK, "ready\n"),
    }
}

async fn metrics(State((pipeline, _)): Status) -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], render(&pipeline.stats()))
}

/// The counts in Prometheus' text format.
fn render(stats: &Stats) -> String {
    let gauge = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
    let metrics = [
        ("batches_total", "counter", "Batches accepted.", stats.batches),
        ("messages_total", "counter", "Messages in the accepted batches.", stats.messages),
        ("refused_batches_total", "counter", "Batches refused because the pipeline was full.", stats.refused),
        ("rows_total", "counter", "Rows committed to the output table.", stats.rows),
        ("rejected_records_total", "counter", "Records written to the dead-letter table.", stats.rejected),
        ("ignored_records_total", "counter", "Records left out because no field has a column.", stats.ignored),
        ("duplicate_batches_total", "counter", "Batches that were in the table already.", stats.duplicates),
        ("commits_total", "counter", "Commits of rows to the output table.", stats.commits),
        ("events_total", "counter", "Events of rules written to the events table.", stats.events),
        (
            "rule_skipped_rows_total",
            "counter",
            "Rows that the rules left out: late, from the future, or given up after a failure.",
            stats.rule_skips,
        ),
        (
            "rule_unknown_time_rows_total",
            "counter",
            "Rows that the rules left out: sent again without a time, and their first one can't be told any more.",
            stats.rule_unknown_times,
        ),
        ("rule_errors_total", "counter", "Rows on which a rule's condition failed.", stats.rule_errors),
        (
            "rule_series_forgotten_total",
            "counter",
            "Series and groups that the rules have forgotten: there are too many.",
            stats.rule_series_forgotten,
        ),
        (
            "rule_rows_forgotten_total",
            "counter",
            "Rows that rules with late_rows: count no longer remember: there are too many.",
            stats.rule_rows_forgotten,
        ),
        (
            "rule_skipped_commits",
            "gauge",
            "Commits that a rule failed on and has to look at again.",
            gauge(stats.rule_skipped_commits),
        ),
        (
            "failing_rules",
            "gauge",
            "Rules and rule sets that don't do all of their work now, or that can't be used.",
            gauge(stats.failing_rules.len()),
        ),
        ("failures_total", "counter", "Reads and writes of tables that failed and were tried again.", stats.failures),
        ("panics_total", "counter", "Batches whose records made the pipeline panic.", stats.panics),
        ("failing", "gauge", "1 while a table can't be read or written.", u64::from(stats.failing.is_some())),
        ("held_batches", "gauge", "Batches accepted and not committed yet.", gauge(stats.held_batches)),
        ("held_bytes", "gauge", "Bytes of the batches not committed yet.", gauge(stats.held_bytes)),
    ];
    let mut out = String::new();
    for (name, kind, help, value) in metrics {
        let name = format!("timelake_ingest_{name}");
        // Writing to a string can't fail.
        let _ = write!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n");
    }
    out
}
