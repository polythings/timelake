//! Serving a [`Catalog`] over HTTP: who may call it, and how much a client may take. TLS is left to what is in front of
//! it.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use std::{fmt, io};

use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::uri::Authority;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use timelake_service::{Limits, has_token};
use tokio::net::TcpListener;

use crate::catalog::Catalog;
use crate::error::Error;
use crate::rest::answer::Failure;
use crate::rest::{MAX_REQUEST_BYTES, router};

/// A secret that clients send (`Authorization: Bearer …`). It isn't printed.
#[derive(Clone, PartialEq, Eq)]
pub struct Token(String);

impl Token {
    /// A token from its text, which has to be one that a header can have.
    pub fn new(text: impl Into<String>) -> io::Result<Self> {
        let text = text.into();
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_graphic()) {
            let why = "a token needs at least one character, and only ASCII letters, digits, and punctuation";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, why));
        }
        Ok(Self(text))
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(…)")
    }
}

/// Who may call a catalog. Whoever may can use every table of the warehouse (spec 32).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Access {
    /// Clients that send this token.
    Token(Token),
    /// Programs on this machine, so only at an address that no other one reaches. A web page that is open in a browser
    /// here is refused.
    Local,
    /// Anyone who reaches it, because something in front of it checks requests.
    Anyone,
}

impl Access {
    /// Errors if this lets anyone in who reaches `address`, and doesn't say so.
    pub fn check_address(&self, address: SocketAddr) -> io::Result<()> {
        if *self != Self::Local || address.ip().is_loopback() {
            return Ok(());
        }
        let why = format!("other machines can reach {address}, so clients need a token");
        Err(io::Error::new(io::ErrorKind::InvalidInput, why))
    }

    fn check(&self, request: &Request) -> Result<(), Failure> {
        let refused = |status, why| Err(Failure::not_authorized(status, why));
        match self {
            Self::Token(Token(token)) if !has_token(request.headers(), &["Bearer"], token) => {
                refused(StatusCode::UNAUTHORIZED, "send the catalog's token (Authorization: Bearer …)")
            }
            Self::Local if !is_local(request.headers()) => refused(
                StatusCode::FORBIDDEN,
                "without a token, this catalog answers only programs that call localhost",
            ),
            _ => Ok(()),
        }
    }
}

/// Whether a program on this machine sent the request. A browser says from which site a page's request comes (`Origin`),
/// but not always for a page of the same site, which a site can pretend to be by pointing its own name here. Then
/// the name in the request (`Host`) is that one.
fn is_local(headers: &HeaderMap) -> bool {
    let host = headers.get(header::HOST).and_then(|host| host.to_str().ok()?.parse::<Authority>().ok());
    let named = host.is_some_and(|host| {
        let host = host.host().trim_start_matches('[').trim_end_matches(']');
        host.eq_ignore_ascii_case("localhost") || host.parse().is_ok_and(|ip: IpAddr| ip.is_loopback())
    });
    named && !headers.contains_key(header::ORIGIN)
}

/// Serves `catalog` until `stop` resolves, then finishes the requests under way. Errors at once if `access` is
/// [`Access::Local`] and other machines can reach the listener.
pub async fn serve(
    listener: TcpListener,
    catalog: Catalog,
    access: Access,
    limits: Limits,
    stop: impl Future<Output = ()> + Send,
) -> io::Result<()> {
    access.check_address(listener.local_addr()?)?;
    let routes = router(catalog)
        .layer(from_fn_with_state(limits.client_timeout, read_body))
        // The outer one, so that a body is only read for those who may send one.
        .layer(from_fn_with_state(Arc::new(access), authorize));
    timelake_service::serve(listener, routes, limits, stop).await;
    // The version hints and heads of the last commits.
    timelake::flush().await;
    Ok(())
}

async fn authorize(State(access): State<Arc<Access>>, request: Request, next: Next) -> Response {
    let Err(refusal) = access.check(&request) else { return next.run(request).await };
    let mut response = refusal.into_response();
    if response.status() == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    response
}

/// Reads the body before the catalog has the request: a client that stops sending it doesn't keep its place.
async fn read_body(State(limit): State<Duration>, request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let refused = |why: String| Failure::from(Error::BadRequest(why)).into_response();
    match tokio::time::timeout(limit, to_bytes(body, MAX_REQUEST_BYTES)).await {
        Ok(Ok(body)) => next.run(Request::from_parts(parts, body.into())).await,
        Ok(Err(e)) => refused(format!("the body can't be read, or has more than {MAX_REQUEST_BYTES} bytes: {e}")),
        Err(_) => refused(format!("the body didn't arrive within {limit:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_this_machine_needs_no_token() {
        let token = Access::Token(Token::new("secret").unwrap());
        for (address, others) in [("127.0.0.1:80", false), ("[::1]:80", false), ("0.0.0.0:80", true), ("[::]:80", true)]
        {
            let address = address.parse().unwrap();
            assert_eq!(Access::Local.check_address(address).is_err(), others, "{address}");
            assert!(token.check_address(address).is_ok() && Access::Anyone.check_address(address).is_ok());
        }
    }

    #[test]
    fn a_token_fits_a_header_and_is_not_printed() {
        for wrong in ["", "with space", "line\n", "ключ"] {
            assert!(Token::new(wrong).is_err(), "{wrong:?}");
        }
        assert_eq!(format!("{:?}", Access::Token(Token::new("secret").unwrap())), "Token(Token(…))");
    }

    #[test]
    fn a_web_page_is_no_local_program() {
        let sent = |headers: &[(&'static str, &'static str)]| {
            is_local(
                &headers
                    .iter()
                    .map(|&(name, value)| (name.parse().unwrap(), HeaderValue::from_static(value)))
                    .collect(),
            )
        };
        for host in ["localhost", "LOCALHOST:8181", "127.0.0.1:8181", "[::1]:8181"] {
            assert!(sent(&[("host", host)]), "{host}");
            assert!(!sent(&[("host", host), ("origin", "https://example.org")]), "{host}");
        }
        for host in ["example.org:8181", "localhost.example.org", "192.168.1.5:8181", ""] {
            assert!(!sent(&[("host", host)]), "{host}");
        }
        assert!(!sent(&[]));
    }
}
