//! A pipeline as a service: its inputs, a health check, and metrics, until it is told to stop.

use std::any::Any;
use std::fmt::{self, Write as _};
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use futures::FutureExt;
use futures::future::BoxFuture;
use timelake_service::Limits;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::config::{Config, InputConfig, KinesisConfig, ServiceConfig};
use crate::error::{Error, Result, panic_message};
use crate::functions::FunctionStats;
use crate::http::HttpServer;
#[cfg(feature = "kinesis")]
use crate::kinesis::KinesisReader;
use crate::pipeline::Pipeline;
use crate::rule_http::RuleServer;
use crate::stats::{Spent, Stats};

/// How long the last answers may take once the pipeline has ended, as far as the time to stop allows.
const ANSWERS: Duration = Duration::from_secs(5);
/// What they get if no time is left: the requests that wait learn that they have to come again.
const LAST_ANSWERS: Duration = Duration::from_secs(1);
/// The status address has few callers, each with a short request.
const STATUS_LIMITS: Limits =
    Limits { client_timeout: Duration::from_secs(10), max_connections: 64, stop_timeout: ANSWERS };

/// Reads from another service until the future it gets resolves.
type Reader = Box<dyn FnOnce(BoxFuture<'static, ()>) -> BoxFuture<'static, Result<()>> + Send>;

/// A pipeline with its inputs listening.
pub struct Service {
    pipeline: Pipeline,
    config: ServiceConfig,
    servers: Vec<HttpServer>,
    readers: Vec<Reader>,
    rules: Option<RuleServer>,
    status: TcpListener,
}

impl fmt::Debug for Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { pipeline, config, servers, .. } = self;
        let mut service = f.debug_struct("Service");
        service.field("pipeline", pipeline).field("config", config).field("servers", servers).finish_non_exhaustive()
    }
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
        let (mut servers, mut readers) = (vec![], vec![]);
        for input in inputs {
            match input {
                InputConfig::Push(_) => {}
                InputConfig::Http(http) => servers.push(HttpServer::bind(&pipeline, http).await?),
                InputConfig::Kinesis(kinesis) => readers.push(kinesis_reader(&pipeline, kinesis)?),
            }
        }
        let rules = match rules {
            Some(http) => Some(RuleServer::bind(pipeline.rule_sets(), http).await?),
            None => None,
        };
        Ok(Self { pipeline, config: service, servers, readers, rules, status })
    }

    /// The pipeline, to push batches to or to look at.
    pub fn pipeline(&self) -> &Pipeline {
        &self.pipeline
    }

    /// Where the HTTP input `name` listens.
    pub fn input_addr(&self, name: &str) -> Option<SocketAddr> {
        self.servers.iter().find(|s| s.name() == name)?.local_addr().ok()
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
    /// Also returns if the pipeline or an input stops by itself, with the reason ([`Error::Stopped`]):
    /// whoever runs the service can start it again, which reads the table as it is by then.
    pub async fn run(self, stop: impl Future<Output = ()>) -> Result<()> {
        let Self { pipeline, config, servers, readers, rules, status } = self;
        let (stopping, stopped) = watch::channel(false);
        let mut inputs = JoinSet::new();
        for server in servers {
            inputs.spawn(server.serve(until(stopped.clone())));
        }
        let (failed, mut failures) = mpsc::unbounded_channel();
        for read in readers {
            let (read, failed) = (read(until(stopped.clone()).boxed()), failed.clone());
            inputs.spawn(async move {
                let ended = AssertUnwindSafe(read).catch_unwind().await;
                let panicked = |panic: Box<dyn Any + Send>| {
                    Err(Error::Stopped(format!("an input panicked: {}", panic_message(&*panic))))
                };
                if let Err(why) = ended.unwrap_or_else(panicked) {
                    // Nobody listens once the service stops.
                    let _ = failed.send(why);
                }
            });
        }
        if let Some(rules) = rules {
            inputs.spawn(rules.serve(until(stopped.clone())));
        }
        let routes = Router::new()
            .route("/health", get(|| async { "ok\n" }))
            .route("/ready", get(ready))
            .route("/metrics", get(metrics))
            .with_state((pipeline.clone(), stopped));
        // Answers until everything is committed.
        let (until_closed, closing) = oneshot::channel::<()>();
        inputs.spawn(timelake_service::serve(status, routes, STATUS_LIMITS, async {
            let _ = closing.await;
        }));
        let input_ended = tokio::select! {
            () = stop => Ok(()),
            () = pipeline.ended() => Ok(()),
            Some(why) = failures.recv() => Err(why),
        };
        let began = Instant::now();
        stopping.send_replace(true);
        let closed = pipeline.close(config.shutdown_timeout).await;
        drop(until_closed);
        // The commits are done, or won't be, so what is left is writing the answers.
        let answered = async { while inputs.join_next().await.is_some() {} };
        let left = config.shutdown_timeout.saturating_sub(began.elapsed()).clamp(LAST_ANSWERS, ANSWERS);
        if tokio::time::timeout(left, answered).await.is_err() {
            tracing::warn!("some requests weren't answered, or some inputs weren't done, before stopping");
        }
        closed.and(input_ended)
    }
}

#[cfg(feature = "kinesis")]
fn kinesis_reader(pipeline: &Pipeline, config: KinesisConfig) -> Result<Reader> {
    let reader = KinesisReader::new(pipeline, config)?;
    Ok(Box::new(|stop| reader.run(stop).boxed()))
}

#[cfg(not(feature = "kinesis"))]
fn kinesis_reader(_: &Pipeline, KinesisConfig { name, .. }: KinesisConfig) -> Result<Reader> {
    Err(Error::Config(format!("input {name:?}: this build has no Kinesis (feature kinesis)")))
}

async fn until(mut stopped: watch::Receiver<bool>) {
    // An error means the service is gone, which is a stop too.
    let _ = stopped.wait_for(|stopped| *stopped).await;
}

type Status = State<(Pipeline, watch::Receiver<bool>)>;

/// Whether the service should get requests: not while it stops, nor while a table or a stream fails.
async fn ready(State((pipeline, stopped)): Status) -> impl IntoResponse {
    if *stopped.borrow() {
        return (StatusCode::SERVICE_UNAVAILABLE, "stopping\n");
    }
    match pipeline.stats().failing {
        // The reason is in the log: it can name addresses that callers of this needn't know.
        Some(_) => (StatusCode::SERVICE_UNAVAILABLE, "a table or a stream can't be read or written; see the log\n"),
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
        (
            "duplicate_batches_total",
            "counter",
            "Batches that were in the table already, without those that came again while the first was on its way.",
            stats.duplicates,
        ),
        (
            "returned_batches_total",
            "counter",
            "Batches that didn't fit the table's new schema, and had to be sent or read again.",
            stats.returned,
        ),
        ("commits_total", "counter", "Commits of rows to the output table.", stats.commits),
        ("commit_attempts_total", "counter", "Attempts to make these commits.", stats.attempts),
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
        (
            "rule_unknown_batches_total",
            "counter",
            "Batches that the rules left out: sent again, and neither they nor their rows in the table can be read.",
            stats.rule_unknown_batches,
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
        (
            "failing",
            "gauge",
            "1 while a table or a stream can't be read or written.",
            u64::from(stats.failing.is_some()),
        ),
        (
            "batch_ids_lost",
            "gauge",
            "1 while batches with an id wait for `timelake maintain`: a file of the table's batch ids was deleted.",
            u64::from(stats.batch_ids_lost),
        ),
        (
            "commits_behind",
            "gauge",
            "Commits that a table has got since its maintenance began last, while there is some to do.",
            gauge(stats.commits_behind),
        ),
        ("held_batches", "gauge", "Batches accepted and not committed yet.", gauge(stats.held_batches)),
        ("held_bytes", "gauge", "Bytes of the batches not committed yet.", gauge(stats.held_bytes)),
    ];
    let mut out = String::new();
    for (name, kind, help, value) in metrics {
        let name = format!("timelake_ingest_{name}");
        // Writing to a string can't fail.
        let _ = write!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}\n");
    }
    of_steps(stats, &mut out);
    of_inputs(stats, &mut out);
    of_functions(stats, &mut out);
    out
}

/// The values of a metric, each with its labels.
type Values = Vec<(String, f64)>;

/// `n` as a value.
fn whole(n: u64) -> f64 {
    Duration::from_secs(n).as_secs_f64()
}

/// The time spent in each step.
fn of_steps(stats: &Stats, out: &mut String) {
    let Spent { decoding, writing, committing, waiting, judging, maintaining, failing } = stats.spent;
    let steps = [
        ("decode", decoding),
        ("write", writing),
        ("commit", committing),
        ("wait", waiting),
        ("rules", judging),
        ("maintain", maintaining),
        ("failed", failing),
    ];
    let values = steps.iter().map(|(step, time)| (format!("step=\"{step}\""), time.as_secs_f64())).collect();
    labelled([("seconds_total", "counter", "Time that the batches took in each step.", values)], out);
}

/// The metrics that each input has for itself.
fn of_inputs(stats: &Stats, out: &mut String) {
    // Names have no character that would need an escape.
    let of = |input: &str| format!("input=\"{input}\"");
    let connected = stats.connected.iter().map(|(input, connected)| (of(input), whole(u64::from(*connected))));
    let reading = stats.streams.iter().map(|(input, stream)| (of(input), whole(u64::from(stream.reads))));
    let gaps = stats.streams.iter().map(|(input, stream)| (of(input), whole(stream.gaps)));
    let stalled = stats.streams.iter().map(|(input, stream)| (of(input), whole(stream.stalled as u64)));
    let behind = stats.streams.iter().flat_map(|(input, stream)| {
        stream
            .behind
            .iter()
            .map(move |(shard, behind)| (format!("{},shard=\"{shard}\"", of(input)), behind.as_secs_f64()))
    });
    let metrics = [
        ("connected", "gauge", "1 while the service that the input reads from answers.", connected.collect()),
        ("stream_reading", "gauge", "1 while this process reads the stream, and not another.", reading.collect()),
        (
            "stream_gaps_total",
            "counter",
            "Times that the stream had deleted records before they were read.",
            gaps.collect(),
        ),
        ("stream_behind_seconds", "gauge", "How far the table is behind the shard.", behind.collect()),
        (
            "stream_stalled_shards",
            "gauge",
            "Shards of which nothing gets into the table, although this process reads them.",
            stalled.collect(),
        ),
    ];
    labelled(metrics, out);
}

/// The metrics that each function has for itself.
fn of_functions(stats: &Stats, out: &mut String) {
    let values = |value: fn(&FunctionStats) -> f64| -> Values {
        stats.functions.iter().map(|(name, function)| (format!("function=\"{name}\""), value(function))).collect()
    };
    let delays = stats
        .functions
        .iter()
        .filter_map(|(name, function)| Some((format!("function=\"{name}\""), function.delay?.as_secs_f64())));
    let metrics = [
        ("function_rows_total", "counter", "Rows that the function was called with.", values(|f| whole(f.rows))),
        (
            "function_late_rows_total",
            "counter",
            "Rows older than its max_age when they arrived, which it wasn't called with.",
            values(|f| whole(f.late_rows)),
        ),
        ("function_results_total", "counter", "Rows that it returned.", values(|f| whole(f.results))),
        ("function_events_total", "counter", "Its events and requests.", values(|f| whole(f.events))),
        (
            "function_failures_total",
            "counter",
            "Times that it couldn't go on, and began again from what was stored.",
            values(|f| whole(f.failures)),
        ),
        (
            "function_failing",
            "gauge",
            "1 while it stands still because of a failure.",
            values(|f| whole(u64::from(f.failing.is_some()))),
        ),
        (
            "function_commits_behind",
            "gauge",
            "Commits of the table that it hasn't seen.",
            values(|f| whole(f.commits_behind as u64)),
        ),
        (
            "function_delay_seconds",
            "gauge",
            "From the arrival of the last rows it was called with to their results in the tables.",
            delays.collect(),
        ),
        (
            "function_program_seconds_total",
            "counter",
            "Time that its process worked.",
            values(|f| f.in_program.as_secs_f64()),
        ),
        (
            "function_busy_seconds_total",
            "counter",
            "Time from new rows to their results in the tables, without waiting for rows.",
            values(|f| f.busy.as_secs_f64()),
        ),
    ];
    labelled(metrics, out);
}

/// Writes metrics that have a value for each of some labels.
fn labelled<const N: usize>(metrics: [(&str, &str, &str, Values); N], out: &mut String) {
    for (name, kind, help, values) in metrics {
        if values.is_empty() {
            continue;
        }
        let name = format!("timelake_ingest_{name}");
        let _ = write!(out, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
        for (labels, value) in values {
            let _ = writeln!(out, "{name}{{{labels}}} {value}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nothing would be read any more, and nobody would know.
    #[tokio::test]
    async fn an_input_that_panics_ends_the_service_with_the_reason() {
        let dir = tempfile::TempDir::new().unwrap();
        let yaml = format!(
            "name: p\nwarehouse: {}\nservice: {{listen: '127.0.0.1:0', shutdown_timeout: 1s}}\noutputs:\n  table:\n    \
             name: iot.r\n    create: {{schema: 'time:timestamptz, value:double', time_column: time}}\n",
            dir.path().display()
        );
        let config = Config::from_yaml_with(&yaml, |_| None).unwrap();
        let mut service = Service::open(config).await.unwrap();
        service.readers.push(Box::new(|_| async { panic!("a mistake") }.boxed()));
        let ended = tokio::time::timeout(Duration::from_secs(20), service.run(std::future::pending())).await.unwrap();
        let why = ended.unwrap_err().to_string();
        assert!(why.ends_with("an input panicked: a mistake"), "{why}");
    }
}
