//! An MQTT broker for one client, with what the input relies on: a session that outlives its
//! connection, and a limit on the messages that wait for an acknowledgement.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use rumqttc::tokio_rustls::TlsAcceptor;
use rumqttc::{ConnAck, ConnectReturnCode, Error, Packet, Publish, QoS, SubAck, SubscribeReasonCode};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

const MAX: usize = 300 << 20;

#[derive(Default)]
struct State {
    /// What the client did, in order.
    log: Vec<String>,
    session: bool,
    subscribed: bool,
    connected: bool,
    /// Packets of the client after which the connection ends without an answer. The broker takes in a `connect`, and
    /// not a `subscribe`.
    lost: Vec<&'static str>,
    next_id: u16,
    waiting: VecDeque<Publish>,
    /// Sent, and not acknowledged.
    sent: Vec<Publish>,
    drop_connection: bool,
}

/// The broker's end of the tests.
#[derive(Clone)]
pub(crate) struct Broker {
    pub(crate) address: SocketAddr,
    state: Arc<Mutex<State>>,
    changed: Arc<Notify>,
}

impl Broker {
    /// Listens on 127.0.0.1. At most `in_flight` messages wait for an acknowledgement. Topics that
    /// start with `secret` are refused.
    pub(crate) async fn start(in_flight: usize, tls: Option<TlsAcceptor>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let broker = Self { address, state: Arc::default(), changed: Arc::default() };
        let serving = broker.clone();
        tokio::spawn(async move {
            // One connection at a time, like a client's.
            while let Ok((stream, _)) = listener.accept().await {
                match &tls {
                    Some(tls) => match tls.accept(stream).await {
                        Ok(stream) => serving.serve(stream, in_flight).await,
                        Err(e) => serving.log(format!("tls: {e}")),
                    },
                    None => serving.serve(stream, in_flight).await,
                }
                serving.log("gone".into());
            }
        });
        broker
    }

    /// Sends a message once the client has room for it.
    pub(crate) fn publish(&self, topic: &str, payload: impl Into<Vec<u8>>) {
        self.send(Publish::new(topic, QoS::AtLeastOnce, payload));
    }

    pub(crate) fn send(&self, message: Publish) {
        self.state.lock().unwrap().waiting.push_back(message);
        self.changed.notify_one();
    }

    /// Ends the connection, as a network that fails does.
    pub(crate) fn drop_connection(&self) {
        self.state.lock().unwrap().drop_connection = true;
        self.changed.notify_one();
    }

    /// Ends the connection, and has forgotten the session and its messages by the next one, as a broker does that
    /// has kept them in memory and is started again.
    pub(crate) fn forget(&self) {
        let mut state = self.state.lock().unwrap();
        (state.session, state.subscribed, state.drop_connection) = (false, false, true);
        state.waiting.clear();
        state.sent.clear();
        drop(state);
        self.changed.notify_one();
    }

    /// Ends the connection after the next one of each of these packets, `connect` or `subscribe`.
    pub(crate) fn lose(&self, packets: &[&'static str]) {
        self.state.lock().unwrap().lost.extend(packets);
    }

    /// How many messages are sent and not acknowledged, and how many aren't sent.
    pub(crate) fn unacknowledged(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (state.sent.len(), state.waiting.len())
    }

    /// What the client did so far, as soon as it has done `what`, for which it has a minute.
    pub(crate) async fn log_with(&self, what: &str) -> Vec<String> {
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(60) {
            let log = self.state.lock().unwrap().log.clone();
            if log.iter().any(|l| l == what) {
                return log;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no {what:?} in {:?}", self.state.lock().unwrap().log);
    }

    fn log(&self, what: String) {
        self.state.lock().unwrap().log.push(what);
    }

    async fn serve(&self, mut stream: impl AsyncRead + AsyncWrite + Unpin, in_flight: usize) {
        let (mut read, mut out) = (BytesMut::new(), BytesMut::new());
        self.state.lock().unwrap().connected = false;
        loop {
            loop {
                match Packet::read(&mut read, MAX) {
                    Ok(Packet::Disconnect) => return self.log("disconnect".into()),
                    Ok(packet) => self.answer(&packet, &mut out),
                    Err(Error::InsufficientBytes(_)) => break,
                    Err(e) => return self.log(format!("sent {e}")),
                }
            }
            if self.next_messages(in_flight, &mut out) || stream.write_all(&out.split()).await.is_err() {
                return;
            }
            tokio::select! {
                n = stream.read_buf(&mut read) => if !matches!(n, Ok(1..)) { return },
                () = self.changed.notified() => {}
            }
        }
    }

    /// Adds the messages that may be sent now, or says that the connection ends.
    fn next_messages(&self, in_flight: usize, out: &mut BytesMut) -> bool {
        let mut state = self.state.lock().unwrap();
        while state.connected && state.subscribed && state.sent.len() < in_flight {
            let Some(mut message) = state.waiting.pop_front() else { break };
            if message.qos != QoS::AtMostOnce {
                state.next_id += 1;
                message.pkid = state.next_id;
                state.sent.push(message.clone());
            }
            Packet::Publish(message).write(out, MAX).unwrap();
        }
        std::mem::take(&mut state.drop_connection)
    }

    fn answer(&self, packet: &Packet, out: &mut BytesMut) {
        let mut state = self.state.lock().unwrap();
        let mut is_lost = |what| {
            let lost = state.lost.iter().position(|lost| *lost == what);
            lost.map(|at| state.lost.remove(at)).is_some()
        };
        let is_lost = match packet {
            Packet::Connect(_) => is_lost("connect"),
            Packet::Subscribe(_) => is_lost("subscribe"),
            _ => false,
        };
        state.drop_connection |= is_lost;
        match packet {
            Packet::Connect(connect) => {
                state.log.push(format!("connect {} clean={}", connect.client_id, connect.clean_session));
                let ack = ConnAck::new(ConnectReturnCode::Success, std::mem::replace(&mut state.session, true));
                if is_lost {
                    return;
                }
                state.connected = true;
                Packet::ConnAck(ack).write(out, MAX).unwrap();
                for message in &mut state.sent {
                    message.dup = true;
                    Packet::Publish(message.clone()).write(out, MAX).unwrap();
                }
            }
            Packet::Subscribe(_) if is_lost => {}
            Packet::Subscribe(subscribe) => {
                state.subscribed = true;
                let filters: Vec<_> = subscribe.filters.iter().map(|f| f.path.as_str()).collect();
                state.log.push(format!("subscribe {}", filters.join(" ")));
                let code = |filter: &&str| {
                    if filter.starts_with("secret") {
                        return SubscribeReasonCode::Failure;
                    }
                    SubscribeReasonCode::Success(QoS::AtLeastOnce)
                };
                Packet::SubAck(SubAck::new(subscribe.pkid, filters.iter().map(code).collect()))
                    .write(out, MAX)
                    .unwrap();
            }
            Packet::PubAck(ack) => {
                state.log.push(format!("ack {}", ack.pkid));
                state.sent.retain(|m| m.pkid != ack.pkid);
            }
            Packet::PingReq => {
                Packet::PingResp.write(out, MAX).unwrap();
            }
            other => state.log.push(format!("{other:?}")),
        }
    }
}
