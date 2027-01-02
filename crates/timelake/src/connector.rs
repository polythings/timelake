//! The HTTP client of object stores.
//!
//! `object_store`'s own connector encrypts with what the whole process has chosen for rustls, and panics if nothing is.
//! That choice belongs to the program, not to a library in it, so this connector hands ring to its clients instead.

use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Duration;

use object_store::client::{ClientConfigKey, HttpClient, HttpConnector};
use object_store::{ClientOptions, Error, Result};
use rand::seq::SliceRandom;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::{Client, NoProxy, Proxy};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, ring};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use rustls_platform_verifier::Verifier;

use crate::contract::parse_duration;

/// Connects with the options that have a [`ClientConfigKey`], with a user agent, and with default headers. Certificates
/// and DNS resolvers that were added in code aren't used: `object_store` doesn't hand them out, and a lake's options are
/// all text.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Connector;

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> Result<HttpClient> {
        Ok(HttpClient::new(client(options)?))
    }
}

fn client(options: &ClientOptions) -> Result<Client> {
    use ClientConfigKey as Key;

    let text = |key: Key| options.get_config_value(&key);
    let switch = |key: Key| text(key).map_or(Ok(false), |value| of_switch(key, &value));
    let duration = |key: Key| text(key).map(|value| of_duration(key, &value)).transpose();
    let number = |key: Key| text(key).map(|value| value.parse().map_err(|_| wrong(key, &value))).transpose();

    let (http1, http2) = (switch(Key::Http1Only)?, switch(Key::Http2Only)?);
    let mut client = Client::builder()
        .user_agent(text(Key::UserAgent).unwrap_or_else(|| concat!("timelake/", env!("CARGO_PKG_VERSION")).into()))
        .https_only(!switch(Key::AllowHttp)?)
        // A compressed answer wouldn't have the length of the object.
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .tls_backend_preconfigured(encryption(options, http1, http2)?);
    if let Some(headers) = options.get_default_headers() {
        client = client.default_headers(headers.clone());
    }
    if let Some(url) = text(Key::ProxyUrl) {
        let proxy = Proxy::all(url).map_err(failed)?;
        client = client.proxy(proxy.no_proxy(text(Key::ProxyExcludes).and_then(|hosts| NoProxy::from_string(&hosts))));
    }
    if let Some(timeout) = duration(Key::Timeout)? {
        client = client.timeout(timeout);
    }
    if let Some(timeout) = duration(Key::ConnectTimeout)? {
        client = client.connect_timeout(timeout);
    }
    if let Some(timeout) = duration(Key::ReadTimeout)? {
        client = client.read_timeout(timeout);
    }
    if let Some(timeout) = duration(Key::PoolIdleTimeout)? {
        client = client.pool_idle_timeout(timeout);
    }
    if let Some(connections) = number(Key::PoolMaxIdlePerHost)? {
        client = client.pool_max_idle_per_host(connections);
    }
    if let Some(interval) = duration(Key::Http2KeepAliveInterval)? {
        client = client.http2_keep_alive_interval(interval);
    }
    if let Some(timeout) = duration(Key::Http2KeepAliveTimeout)? {
        client = client.http2_keep_alive_timeout(timeout);
    }
    if switch(Key::Http2KeepAliveWhileIdle)? {
        client = client.http2_keep_alive_while_idle(true);
    }
    if let Some(bytes) = text(Key::Http2MaxFrameSize) {
        let bytes: u32 = bytes.parse().map_err(|_| wrong(Key::Http2MaxFrameSize, &bytes))?;
        client = client.http2_max_frame_size(bytes);
    }
    if http1 {
        client = client.http1_only();
    }
    if http2 {
        client = client.http2_prior_knowledge();
    }
    if switch(Key::RandomizeAddresses)? {
        client = client.dns_resolver(Arc::new(AnyAddress));
    }
    client.build().map_err(failed)
}

/// How a client encrypts: with ring, and whom it trusts by `options`.
fn encryption(options: &ClientOptions, http1: bool, http2: bool) -> Result<ClientConfig> {
    use ClientConfigKey as Key;

    let ring = Arc::new(ring::default_provider());
    let config = ClientConfig::builder_with_provider(ring.clone()).with_safe_default_protocol_versions();
    let config = config.map_err(failed)?;
    let switch = |key: Key| options.get_config_value(&key).map_or(Ok(false), |value| of_switch(key, &value));
    // That of a proxy, which counts only if there is one.
    let own = options.get_config_value(&Key::ProxyUrl).and(options.get_config_value(&Key::ProxyCaCertificate));
    let own = own.map(|pem| CertificateDer::pem_slice_iter(pem.as_bytes()).collect::<Result<Vec<_>, _>>());
    let own = own.transpose().map_err(failed)?.unwrap_or_default();
    let mut config = if switch(Key::AllowInvalidCertificates)? {
        config.dangerous().with_custom_certificate_verifier(Arc::new(Anyone(ring))).with_no_client_auth()
    } else if switch(Key::NoSystemCertificates)? {
        let mut roots = RootCertStore::empty();
        for certificate in own {
            roots.add(certificate).map_err(failed)?;
        }
        config.with_root_certificates(roots).with_no_client_auth()
    } else {
        let system = Verifier::new_with_extra_roots(own, ring).map_err(failed)?;
        config.dangerous().with_custom_certificate_verifier(Arc::new(system)).with_no_client_auth()
    };
    config.alpn_protocols = match (http1, http2) {
        (true, _) => vec!["http/1.1".into()],
        (false, true) => vec!["h2".into()],
        (false, false) => vec!["h2".into(), "http/1.1".into()],
    };
    Ok(config)
}

fn of_switch(key: ClientConfigKey, value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "y" => Ok(true),
        "0" | "false" | "off" | "no" | "n" => Ok(false),
        _ => Err(wrong(key, value)),
    }
}

fn of_duration(key: ClientConfigKey, value: &str) -> Result<Duration> {
    if let Some(millis) = value.strip_suffix("ms") {
        return millis.trim().parse().map(Duration::from_millis).map_err(|_| wrong(key, value));
    }
    parse_duration(value).map_err(|_| wrong(key, value))
}

fn wrong(key: ClientConfigKey, value: &str) -> Error {
    Error::Generic { store: "HTTP client", source: format!("invalid value {value:?} for {}", key.as_ref()).into() }
}

fn failed(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic { store: "HTTP client", source: error.into() }
}

/// Takes the addresses of a host in any order, so that the connections go to all of its servers.
#[derive(Debug)]
struct AnyAddress;

impl Resolve for AnyAddress {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let found = tokio::task::spawn_blocking(move || {
                let mut found: Vec<_> = (name.as_str(), 0).to_socket_addrs()?.collect();
                found.shuffle(&mut rand::rng());
                Ok::<_, std::io::Error>(found)
            });
            Ok(Box::new(found.await??.into_iter()) as Addrs)
        })
    }
}

/// Trusts every server, for `allow_invalid_certificates`.
#[derive(Debug)]
struct Anyone(Arc<CryptoProvider>);

impl ServerCertVerifier for Anyone {
    fn verify_server_cert(
        &self,
        _certificate: &CertificateDer<'_>,
        _issuers: &[CertificateDer<'_>],
        _server: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _certificate: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A client is made without a choice of the process, and leaves none behind.
    #[test]
    fn the_process_keeps_its_choice() {
        assert!(CryptoProvider::get_default().is_none());
        for (key, value) in [
            ("allow_http", "true"),
            ("allow_invalid_certificates", "true"),
            ("disable_system_certificates", "true"),
            ("http2_only", "true"),
            ("http1_only", "false"),
            ("timeout", "90s"),
            ("connect_timeout", "2 seconds"),
            ("read_timeout", "500ms"),
            ("proxy_url", "http://proxy.test:3128"),
            ("randomize_addresses", "false"),
            ("user_agent", "pump"),
        ] {
            let options = ClientOptions::new().with_config(key.parse().unwrap(), value);
            Connector.connect(&options).unwrap_or_else(|e| panic!("{key} = {value}: {e}"));
        }
        assert!(CryptoProvider::get_default().is_none());
    }

    #[test]
    fn a_wrong_value_is_an_error() {
        for (key, value) in
            [("timeout", "soon"), ("allow_invalid_certificates", "perhaps"), ("pool_max_idle_per_host", "-1")]
        {
            let options = ClientOptions::new().with_config(key.parse().unwrap(), value);
            let error = Connector.connect(&options).unwrap_err().to_string();
            assert!(error.contains(&format!("invalid value {value:?} for {key}")), "{error}");
        }
    }
}
