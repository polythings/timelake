//! The MQTT input: every message is acknowledged to the broker once its rows are committed.
//!
//! The broker keeps what isn't acknowledged for as long as it keeps the client's session, and sends
//! it again after a reconnect. So a crash loses nothing, and what was committed just before it comes
//! twice: a message has no id that could tell (its packet id is used again and again).

use std::fmt;
use std::future;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use futures::{StreamExt, stream};
use rumqttc::{
    AckMode, AsyncClient, ConnAck, ConnectionError, Event, EventLoop, ManualAck, MqttOptions, Packet, Publish, QoS,
    SubAck, SubscribeFilterInput, SubscribeReasonCode, Transport,
};
use tokio::time::{Instant, sleep_until};

use crate::config::{MqttConfig, TlsConfig};
use crate::error::{Error, Result, WaitError};
use crate::payload::Message;
use crate::pipeline::{Input, Pipeline};
use crate::relay::Relay;
use crate::stats::{Backoff, LONGEST_RETRY};

/// The largest message MQTT has. A smaller limit would end the connection at a larger message, and
/// the broker would send it again, for ever.
const LARGEST_PACKET: usize = 268_435_455 + 5;
/// When no message came for so long, the broker waits for acknowledgements or has nothing to send.
const QUIET: Duration = Duration::from_millis(100);

/// Reads the topics of one MQTT input, once [`MqttReader::run`] runs.
pub struct MqttReader {
    input: Input,
    config: MqttConfig,
    client: AsyncClient,
    events: EventLoop,
    /// Whether the last try to connect has reached a machine.
    reached: Arc<AtomicBool>,
}

impl fmt::Debug for MqttReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MqttReader").field("config", &self.config).finish_non_exhaustive()
    }
}

impl MqttReader {
    /// A reader for the pipeline's input of that name. It doesn't connect yet, so a broker that is
    /// down is no error here; a certificate that can't be read is.
    pub fn new(pipeline: &Pipeline, config: MqttConfig) -> Result<Self> {
        let invalid = |why: String| Error::Config(format!("input {:?}: {why}", config.name));
        let input = pipeline.input(&config.name).ok_or_else(|| invalid("the pipeline has none of that name".into()))?;
        let id = config.client_id.clone().unwrap_or_else(|| format!("{}-{}", input.pipeline_name(), config.name));
        let mut options = MqttOptions::new(id, (config.url.host.clone(), config.url.port));
        let keep_alive = u16::try_from(config.keep_alive.as_secs()).unwrap_or(u16::MAX);
        options.set_keep_alive(keep_alive);
        options.set_clean_session(false).set_ack_mode(AckMode::Manual);
        options.set_max_packet_size(LARGEST_PACKET, LARGEST_PACKET);
        let reached = Arc::<AtomicBool>::default();
        let reaches = reached.clone();
        options.set_socket_connector(move |host, network| {
            let reaches = reaches.clone();
            async move {
                reaches.store(false, Ordering::Relaxed);
                let socket = rumqttc::default_socket_connect(host, network).await?;
                reaches.store(true, Ordering::Relaxed);
                Ok(socket)
            }
        });
        match (&config.username, &config.password) {
            (Some(name), Some(password)) => {
                options.set_credentials(name.clone(), password.expose().to_owned());
            }
            (Some(name), None) => {
                options.set_username(name.clone());
            }
            (None, _) => {}
        }
        if config.url.tls {
            options.set_transport(transport(&config.tls).map_err(|why| invalid(format!("tls: {why}")))?);
        }
        // Never full: it has an acknowledgement for each message that isn't acknowledged yet.
        let built = AsyncClient::builder(options).unbounded().try_build();
        let (client, events) = built.map_err(|e| invalid(e.to_string()))?;
        input.connection(false);
        Ok(Self { input, config, client, events, reached })
    }

    /// The input's name.
    pub fn name(&self) -> &str {
        &self.config.name
    }

    /// Reads messages until `stop` resolves, or the pipeline ends. Then it takes no more, waits until
    /// those it has are settled, acknowledges them, and disconnects. A connection that fails is tried
    /// again until it works, with waits from 0.2 to 30 seconds.
    pub async fn run(self, stop: impl Future<Output = ()>) {
        let Self { input, config, client, events, reached } = self;
        // Polling must not end halfway, or a packet can be lost. In the stream it goes on instead.
        let events = stream::unfold(events, |mut events| async { Some((events.poll().await, events)) });
        let (mut events, mut stop) = (pin!(events), pin!(stop));
        let mut session = Session::new(input, config, client, reached);
        while session.stage != Stage::Ended {
            let (paused, quiet) = (session.paused, session.quiet_at());
            tokio::select! {
                biased;
                () = &mut stop, if session.stage == Stage::Reading => session.stop().await,
                Some(settled) = session.relay.settled() => session.settled(settled),
                Some(event) = events.next(), if paused.is_none() => session.on(event).await,
                // No more messages are there right now.
                () = future::ready(()), if session.relay.has_more() => session.push().await,
                () = sleep_until(paused.unwrap_or_else(Instant::now)), if paused.is_some() => session.paused = None,
                () = sleep_until(quiet.unwrap_or_else(Instant::now)), if quiet.is_some() => session.commit(),
            }
        }
    }
}

/// How the connection is made for `mqtts://`.
fn transport(tls: &TlsConfig) -> Result<Transport, String> {
    let read = |path: &Path| std::fs::read(path).map_err(|e| format!("reading {}: {e}", path.display()));
    let Some(authorities) = &tls.ca_file else {
        return Transport::try_tls_with_default_config().map_err(|e| format!("the system's certificates: {e}"));
    };
    let client = match (&tls.cert_file, &tls.key_file) {
        (Some(certificate), Some(key)) => Some((read(certificate)?, read(key)?)),
        _ => None,
    };
    Ok(Transport::tls(read(authorities)?, client, None))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Reading,
    /// Takes no more messages, and waits for those it took.
    Stopping,
    /// Everything is acknowledged, and the broker hears that this was all.
    Leaving,
    Ended,
}

/// The state of one input between the events of its connection.
struct Session {
    /// Messages of this connection, with an acknowledgement for those that want one.
    relay: Relay<Option<ManualAck>>,
    config: MqttConfig,
    client: AsyncClient,
    stage: Stage,
    /// When the connection was made, while there is one.
    since: Option<Instant>,
    /// No connection is tried until then.
    paused: Option<Instant>,
    backoff: Backoff,
    last_message: Instant,
    /// A commit was asked for since the last message.
    asked: bool,
    /// The broker's session has the topics of this configuration.
    subscribed: bool,
    reached: Arc<AtomicBool>,
    /// A try to connect may have made a new session, and its answer didn't arrive.
    unsure: bool,
    /// The broker keeps messages for this client, or has said so once.
    kept: bool,
    /// When the last connection ended, if the broker kept messages then.
    gone: Option<DateTime<Utc>>,
    /// A message of a topic that isn't in the configuration was reported.
    strange: bool,
}

impl Session {
    fn new(input: Input, config: MqttConfig, client: AsyncClient, reached: Arc<AtomicBool>) -> Self {
        Self {
            relay: Relay::new(input, config.ack),
            config,
            client,
            stage: Stage::Reading,
            since: None,
            paused: None,
            backoff: Backoff::default(),
            last_message: Instant::now(),
            asked: false,
            subscribed: false,
            reached,
            unsure: false,
            kept: false,
            gone: None,
            strange: false,
        }
    }

    async fn on(&mut self, event: Result<Event, ConnectionError>) {
        match event {
            Ok(Event::Incoming(Packet::ConnAck(ack))) => self.connected(&ack).await,
            Ok(Event::Incoming(Packet::SubAck(ack))) => self.answered(&ack),
            Ok(Event::Incoming(Packet::Publish(message))) => self.received(message).await,
            Ok(_) => {}
            Err(e) => self.disconnected(&e),
        }
    }

    async fn connected(&mut self, ack: &ConnAck) {
        self.since = Some(Instant::now());
        self.kept |= ack.session_present;
        let is_same = ack.session_present && !std::mem::take(&mut self.unsure);
        self.subscribed &= is_same;
        tracing::info!(input = %self.config.name, session = ack.session_present, "connected to the broker");
        // A broker that still has the session has its topics too, but maybe those of an earlier
        // configuration. Subscribing again sends every retained message again.
        if self.subscribed {
            self.relay.input.connection(true);
        } else {
            self.subscribe();
        }
        if let Some(gone) = self.gone.take().filter(|_| !is_same) {
            self.forgotten(gone, !ack.session_present).await;
        }
    }

    /// The broker has a new session for the input, which had one until `gone`, or may have.
    async fn forgotten(&mut self, gone: DateTime<Utc>, is_certain: bool) {
        let has = if is_certain { "has" } else { "may have" };
        let why = if is_certain { "" } else { ". A connection failed before the broker's answer came, which tells" };
        let gap = self.relay.input.gap(format!(
            "the broker {has} forgotten the session of the client, and with it the messages that it kept for this \
             input: those that came after {}, when the connection ended, and before that those that it hadn't sent or \
             that weren't acknowledged{why}",
            gone.to_rfc3339_opts(SecondsFormat::Millis, true)
        ));
        // At once, since a connection that ends takes what the relay still has with it.
        if self.relay.take(Some(gap), None).await.is_err() || self.relay.push().await.is_err() {
            self.pipeline_ended();
        }
    }

    fn subscribe(&self) {
        let topics = self.config.topics.iter().map(|t| SubscribeFilterInput::new(t.filter(), QoS::AtLeastOnce));
        if let Err(e) = self.client.try_subscribe_many(topics) {
            tracing::error!(input = %self.config.name, "can't subscribe: {e}");
        }
    }

    fn answered(&mut self, ack: &SubAck) {
        let answers = self.config.topics.iter().zip(&ack.return_codes);
        self.kept |= ack.return_codes.iter().any(|code| *code != SubscribeReasonCode::Failure);
        let refused: Vec<_> =
            answers.filter(|(_, code)| **code == SubscribeReasonCode::Failure).map(|(t, _)| t.filter()).collect();
        if refused.is_empty() {
            self.subscribed = true;
            self.relay.input.connection(true);
        } else {
            // The other topics are read. Whoever looks at the metrics sees that something is wrong.
            tracing::error!(
                input = %self.config.name,
                "the broker refuses the topics {refused:?}; may this user read them?"
            );
        }
    }

    fn disconnected(&mut self, why: &ConnectionError) {
        self.relay.input.connection(false);
        // The broker sends them again to the next connection, which is the one to acknowledge them.
        self.relay.forget();
        let since = self.since.take();
        if since.is_some() && self.kept {
            self.gone = Some(Utc::now());
        }
        // With these the broker has made no session.
        let none = matches!(why, ConnectionError::Tls(_) | ConnectionError::ConnectionRefused(_));
        self.unsure |= since.is_none() && !none && self.reached.load(Ordering::Relaxed);
        if self.stage != Stage::Reading {
            self.stage = Stage::Ended;
            return;
        }
        if since.is_some_and(|since| since.elapsed() > LONGEST_RETRY) {
            self.backoff = Backoff::default();
        }
        let wait = self.backoff.next();
        tracing::error!(input = %self.config.name, "no connection to the broker: {why}; trying again in {wait:?}");
        self.paused = Some(Instant::now() + wait);
    }

    async fn received(&mut self, message: Publish) {
        // Not acknowledged, so the broker keeps it for the next connection.
        if self.stage != Stage::Reading {
            return;
        }
        (self.last_message, self.asked) = (Instant::now(), false);
        let ack = self.client.prepare_ack(&message);
        let message = self.message(message);
        if self.relay.take(message, ack).await.is_err() {
            self.pipeline_ended();
        }
    }

    async fn push(&mut self) {
        if self.relay.push().await.is_err() {
            self.pipeline_ended();
        }
    }

    /// What the pipeline gets of a message, or `None` if it has no records.
    fn message(&mut self, message: Publish) -> Option<Message> {
        // An empty message is how a retained one is deleted.
        if message.payload.is_empty() || (message.retain && !self.config.retained) {
            return None;
        }
        let topic = String::from_utf8_lossy(&message.topic);
        let Some(fields) = self.config.topics.iter().find_map(|t| t.fields(&topic)) else {
            if !std::mem::replace(&mut self.strange, true) {
                tracing::warn!(
                    input = %self.config.name, %topic,
                    "leaving out messages of topics that aren't in the configuration: the broker has them from an \
                     earlier subscription of this client_id"
                );
            }
            return None;
        };
        let read = Message::new(self.config.format.payload(message.payload, &self.config.decode));
        let read = fields.into_iter().fold(read, |read, (name, value)| read.with_field(name, value));
        Some(read.with_source(&*topic))
    }

    fn settled(&mut self, settled: Result<Vec<Option<ManualAck>>, WaitError>) {
        match settled {
            Ok(acks) => {
                for ack in acks.into_iter().flatten() {
                    if let Err(e) = self.client.try_manual_ack(ack) {
                        tracing::error!(input = %self.config.name, "can't acknowledge a message: {e}");
                    }
                }
            }
            Err(_) => self.pipeline_ended(),
        }
        self.leave_if_done();
    }

    /// The messages that aren't acknowledged are for whoever connects next.
    fn pipeline_ended(&mut self) {
        self.relay.forget();
        self.stage = Stage::Stopping;
        self.leave_if_done();
    }

    /// When to commit for a broker that waits for acknowledgements before it sends more.
    fn quiet_at(&self) -> Option<Instant> {
        (!self.asked && self.relay.waiting() >= self.config.in_flight).then(|| self.last_message + QUIET)
    }

    fn commit(&mut self) {
        self.asked = true;
        self.relay.input.commit_soon();
    }

    async fn stop(&mut self) {
        self.stage = Stage::Stopping;
        if self.relay.has_more() {
            self.push().await;
        }
        self.commit();
        self.leave_if_done();
    }

    fn leave_if_done(&mut self) {
        if self.stage == Stage::Stopping && self.relay.waiting() == 0 {
            let left = self.since.is_some() && self.client.try_disconnect().is_ok();
            self.stage = if left { Stage::Leaving } else { Stage::Ended };
        }
    }
}
