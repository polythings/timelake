//! The MQTT input, with a small broker in this process and a lake in a temporary directory.
#![cfg(feature = "mqtt")]
#![expect(clippy::unwrap_used, reason = "test code")]

mod broker;
mod limit;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use broker::Broker;
use limit::limit;
use rcgen::{CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rumqttc::tokio_rustls::TlsAcceptor;
use rumqttc::tokio_rustls::rustls::pki_types::PrivateKeyDer;
use rumqttc::tokio_rustls::rustls::server::WebPkiClientVerifier;
use rumqttc::tokio_rustls::rustls::{RootCertStore, ServerConfig};
use rumqttc::{Publish, QoS};
use tempfile::TempDir;
use timelake::arrow::array::AsArray;
use timelake::arrow::datatypes::Int64Type;
use timelake::{Lake, Session};
use timelake_ingest::config::InputConfig;
use timelake_ingest::{Config, MqttReader, Pipeline};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Commits when the test says so, when the broker waits, or at the end.
const SLOW: &str = "buffer: {max_age: 1h}";

/// Far longer than what is waited for takes.
const SOON: Duration = Duration::from_secs(30);

struct Reading {
    dir: TempDir,
    pipeline: Pipeline,
    stop: oneshot::Sender<()>,
    reader: JoinHandle<()>,
}

fn record(second: usize) -> String {
    format!(r#"{{"time": "2026-01-01T00:00:{second:02}Z", "value": 1.5}}"#)
}

/// A pipeline that reads `plants/{device}/data` from `url`.
async fn read(url: &str, input: &str, more: &str) -> Reading {
    let dir = TempDir::new().unwrap();
    let yaml = format!(
        "name: p\nwarehouse: {}\ninputs: [{{type: mqtt, name: sensors, url: '{url}', topics: ['plants/{{device}}/data', \
         'raw/#'{input}}}]\noutputs:\n  table:\n    name: iot.r\n    create:\n      schema: 'time:timestamptz, \
         device:string, value:double'\n      time_column: time\n      series_key: [device]\n{more}",
        dir.path().display()
    );
    let config = Config::from_yaml(&yaml).unwrap();
    let InputConfig::Mqtt(mqtt) = config.inputs[0].clone() else { panic!("not an MQTT input") };
    let pipeline = Pipeline::open(config).await.unwrap();
    let reader = MqttReader::new(&pipeline, mqtt).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let reader = tokio::spawn(reader.run(async move { drop(stopped.await) }));
    Reading { dir, pipeline, stop, reader }
}

impl Reading {
    async fn count(&self, sql: &str) -> i64 {
        let lake = Lake::open(&self.dir.path().display().to_string(), HashMap::new()).unwrap();
        let batches = Session::new(lake).sql(sql).await.unwrap().collect().await.unwrap();
        batches[0].column(0).as_primitive::<Int64Type>().value(0)
    }

    async fn accepted(&self, messages: u64) {
        let accepted = async {
            while self.pipeline.stats().messages < messages {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(SOON, accepted).await.expect("the messages aren't accepted");
    }
}

/// A broker that waits after two messages gets each pair acknowledged in order, once it is
/// committed: the buffer's age of an hour would never let it go on.
#[tokio::test]
async fn messages_are_acknowledged_once_they_are_committed() {
    let _limit = limit();
    let broker = Broker::start(2, None).await;
    let r = read(&format!("mqtt://{}", broker.address), "], in_flight: 2", SLOW).await;
    (0..6).for_each(|s| broker.publish(if s < 3 { "plants/a/data" } else { "plants/b/data" }, record(s)));
    let log = broker.log_with("ack 6").await;
    assert_eq!(
        log,
        [
            "connect p-sensors clean=false",
            "subscribe plants/+/data raw/#",
            "ack 1",
            "ack 2",
            "ack 3",
            "ack 4",
            "ack 5",
            "ack 6"
        ]
    );
    assert_eq!(r.count("SELECT count(*) FROM iot.r WHERE device = 'a'").await, 3);
    assert_eq!(r.count("SELECT count(*) FROM iot.r WHERE device = 'b'").await, 3);
    assert_eq!(r.pipeline.stats().connected, [("sensors".into(), true)].into());
}

/// What wasn't committed when the connection failed is sent again, and is in the table once.
#[tokio::test]
async fn a_connection_that_fails_loses_nothing() {
    let _limit = limit();
    let broker = Broker::start(20, None).await;
    let r = read(&format!("mqtt://{}", broker.address), "]", SLOW).await;
    (0..3).for_each(|s| broker.publish("plants/a/data", record(s)));
    r.accepted(3).await;
    broker.drop_connection();
    broker.log_with("gone").await;
    assert_eq!(broker.unacknowledged(), (3, 0));
    r.accepted(6).await;
    r.pipeline.flush().await.unwrap();
    let log = broker.log_with("ack 3").await;
    // Not subscribed again: the broker still had the session.
    assert_eq!(log[2..], ["gone", "connect p-sensors clean=false", "ack 1", "ack 2", "ack 3"]);
    assert_eq!(r.count("SELECT count(*) FROM iot.r").await, 3);
    assert_eq!(r.pipeline.stats().gaps, [("sensors".into(), 0)].into());
}

/// Nobody can say which messages a broker had when it lost them, so the input says when that was.
#[tokio::test]
async fn a_session_that_the_broker_has_forgotten_is_reported() {
    let _limit = limit();
    let broker = Broker::start(20, None).await;
    // The refusal of one topic doesn't matter for the others.
    let r = read(&format!("mqtt://{}", broker.address), ", 'secret/#']", SLOW).await;
    broker.publish("plants/a/data", record(0));
    r.accepted(1).await;
    broker.forget();
    broker.log_with("gone").await;
    broker.publish("plants/a/data", record(1));
    // The two records and the dead letter.
    r.accepted(3).await;
    r.pipeline.flush().await.unwrap();
    assert_eq!(r.pipeline.stats().gaps, [("sensors".into(), 1)].into());
    assert_eq!(r.count("SELECT count(*) FROM iot.r").await, 2);
    let letter = "SELECT count(*) FROM iot.r_dead_letter WHERE reason LIKE 'the broker has forgotten the session%'";
    assert_eq!(r.count(letter).await, 1);
}

/// The answer to the first connection after that is the only one that says so. If it is lost, the next one finds the
/// new session, which has no topics.
#[tokio::test]
async fn a_new_session_is_noticed_whatever_the_broker_says() {
    let _limit = limit();
    for (lost, is_certain) in [(&["connect"][..], false), (&["subscribe"], true), (&["connect", "subscribe"], false)] {
        let broker = Broker::start(20, None).await;
        let r = read(&format!("mqtt://{}", broker.address), "]", SLOW).await;
        broker.publish("plants/a/data", record(0));
        r.accepted(1).await;
        broker.lose(lost);
        broker.forget();
        broker.publish("plants/a/data", record(1));
        r.accepted(3).await;
        r.pipeline.flush().await.unwrap();
        assert_eq!(r.pipeline.stats().gaps, [("sensors".into(), 1)].into(), "{lost:?}");
        assert_eq!(r.count("SELECT count(*) FROM iot.r").await, 2, "{lost:?}");
        let has = if is_certain { "has" } else { "may have" };
        let letter = format!(
            "SELECT count(*) FROM iot.r_dead_letter WHERE reason LIKE 'the broker {has} forgotten the session%'"
        );
        assert_eq!(r.count(&letter).await, 1, "{lost:?}");
    }
}

/// A stop commits and acknowledges what was taken, and says goodbye. What comes after is the broker's.
#[tokio::test]
async fn a_stop_leaves_nothing_unacknowledged() {
    let _limit = limit();
    let broker = Broker::start(20, None).await;
    let r = read(&format!("mqtt://{}", broker.address), "]", SLOW).await;
    broker.publish("plants/a/data", record(0));
    r.accepted(1).await;
    r.stop.send(()).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    broker.publish("plants/a/data", record(1));
    r.pipeline.close(SOON).await.unwrap();
    tokio::time::timeout(SOON, r.reader).await.expect("the reader doesn't stop").unwrap();
    let log = broker.log_with("gone").await;
    assert_eq!(log[2..], ["ack 1", "disconnect", "gone"]);
    // Whether it was still sent depends on how fast the first one was committed.
    let (sent, waiting) = broker.unacknowledged();
    assert_eq!(sent + waiting, 1);
}

/// Without waiting for the commit, for a broker with a small limit and data that may be lost.
#[tokio::test]
async fn messages_can_be_acknowledged_at_once() {
    let _limit = limit();
    let broker = Broker::start(2, None).await;
    let r = read(&format!("mqtt://{}", broker.address), "], ack: received", SLOW).await;
    (0..5).for_each(|s| broker.publish("plants/a/data", record(s)));
    broker.log_with("ack 5").await;
    assert_eq!(r.pipeline.stats().commits, 0);
}

/// Each kind of message is settled, so none is sent for ever.
#[tokio::test]
async fn every_message_is_settled() {
    let _limit = limit();
    let broker = Broker::start(20, None).await;
    let limits = "buffer: {max_age: 1h, max_bytes: 1MiB}\nlimits: {max_held_bytes: 1MiB}";
    let r = read(&format!("mqtt://{}", broker.address), "], retained: false", limits).await;
    // A record's own device wins.
    broker.publish("plants/a/data", r#"{"time": "2026-01-01T00:00:00Z", "device": "own"}"#);
    broker.publish("plants/a/data", "21.5");
    broker.publish("plants/a/data", "");
    broker.publish("raw/b", record(1));
    broker.publish("other/a", record(2));
    broker.publish("plants/a/data", vec![b' '; 2 << 20]);
    broker.send(Publish { retain: true, ..Publish::new("plants/a/data", QoS::AtLeastOnce, record(3)) });
    broker.send(Publish::new("plants/a/data", QoS::AtMostOnce, record(4)));
    r.accepted(5).await;
    r.pipeline.flush().await.unwrap();
    broker.log_with("ack 7").await;
    assert_eq!(broker.unacknowledged(), (0, 0));
    let devices = "SELECT count(*) FROM iot.r WHERE device IS NULL OR device IN ('own', 'a')";
    assert_eq!((r.count("SELECT count(*) FROM iot.r").await, r.count(devices).await), (3, 3));
    for letter in [
        "source = 'plants/a/data' AND payload = '21.5' AND reason LIKE 'not a JSON object%'",
        "source = 'plants/a/data' AND length(payload) = 65536 AND reason LIKE 'the message takes 2097%'",
    ] {
        assert_eq!(r.count(&format!("SELECT count(*) FROM iot.r_dead_letter WHERE {letter}")).await, 1, "{letter}");
    }
}

/// The topics that the broker allows are read, and the metrics say that something is wrong.
#[tokio::test]
async fn a_refused_topic_is_reported() {
    let _limit = limit();
    let broker = Broker::start(20, None).await;
    let r = read(&format!("mqtt://{}", broker.address), ", 'secret/#']", SLOW).await;
    broker.publish("plants/a/data", record(0));
    r.accepted(1).await;
    assert_eq!(r.pipeline.stats().connected, [("sensors".into(), false)].into());
}

/// TLS with a private authority, and a certificate for the client.
#[tokio::test]
async fn a_broker_with_tls() {
    let _limit = limit();
    let mut authority = CertificateParams::default();
    authority.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let authority = CertifiedIssuer::self_signed(authority, KeyPair::generate().unwrap()).unwrap();
    let signed = |name: &str| {
        let key = KeyPair::generate().unwrap();
        (CertificateParams::new([name.to_string()]).unwrap().signed_by(&key, &authority).unwrap(), key)
    };
    let mut trusted = RootCertStore::empty();
    trusted.add(authority.der().clone()).unwrap();
    let (certificate, key) = signed("localhost");
    let config = ServerConfig::builder()
        .with_client_cert_verifier(WebPkiClientVerifier::builder(trusted.into()).build().unwrap())
        .with_single_cert(vec![certificate.der().clone()], PrivateKeyDer::Pkcs8(key.serialize_der().into()))
        .unwrap();
    let broker = Broker::start(20, Some(TlsAcceptor::from(Arc::new(config)))).await;

    let files = TempDir::new().unwrap();
    let write = |name: &str, text: String| {
        let path = files.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.display().to_string()
    };
    let (certificate, key) = signed("sensors");
    let (ca, cert) = (write("ca.pem", authority.pem()), write("client.pem", certificate.pem()));
    let tls =
        format!("], tls: {{ca_file: {ca}, cert_file: {cert}, key_file: {}}}", write("key.pem", key.serialize_pem()));
    let r = read(&format!("mqtts://localhost:{}", broker.address.port()), &tls, SLOW).await;
    broker.publish("plants/a/data", record(0));
    r.accepted(1).await;
    r.pipeline.flush().await.unwrap();
    broker.log_with("ack 1").await;
}
