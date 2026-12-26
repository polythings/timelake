//! Rule sets by HTTP, at an address and with a token of their own: who sends data needn't be able to change what is
//! looked for in it.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use serde::de::DeserializeOwned;
use timelake_service::{Limits, has_token};
use tokio::net::TcpListener;

use crate::commit::on_blocking_thread;
use crate::config::{RuleHttpConfig, Secret};
use crate::error::{Error, Result};
use crate::rule_sets::{Changed, RuleSets, Version};
use crate::rules::LeftOut;

/// The most bytes of a rule set in a request. One setting has some 200.
const MAX_BODY: usize = 32 * 1024 * 1024;
/// Few programs change rules. A request takes some requests to the object store.
const LIMITS: Limits =
    Limits { client_timeout: Duration::from_secs(30), max_connections: 64, stop_timeout: Duration::from_secs(10) };

/// Listens for programs that read and change rule sets.
#[derive(Debug)]
pub(crate) struct RuleServer {
    listener: TcpListener,
    routes: Router,
}

/// The answer to `GET /rule-sets`.
#[derive(Serialize)]
struct All {
    rule_sets: Vec<Version>,
    left_out: Vec<LeftOut>,
}

impl RuleServer {
    pub(crate) async fn bind(rule_sets: RuleSets, config: RuleHttpConfig) -> Result<Self> {
        let RuleHttpConfig { listen, token } = config;
        let listener = TcpListener::bind(listen).await.map_err(|source| Error::Listen { address: listen, source })?;
        let routes = Router::new()
            .route("/rule-sets", get(list))
            .route("/rule-sets/{name}", get(read).put(replace).patch(change).delete(remove))
            .layer(DefaultBodyLimit::max(MAX_BODY))
            // Before anything of the request is read.
            .layer(from_fn_with_state(Arc::new(token), only_with_token))
            .with_state(rule_sets);
        Ok(Self { listener, routes })
    }

    pub(crate) fn local_addr(&self) -> Option<SocketAddr> {
        self.listener.local_addr().ok()
    }

    pub(crate) async fn serve(self, stop: impl Future<Output = ()> + Send) {
        timelake_service::serve(self.listener, self.routes, LIMITS, stop).await;
    }
}

async fn only_with_token(State(token): State<Arc<Secret>>, request: Request, next: Next) -> Response {
    if has_token(request.headers(), &["Bearer"], token.expose()) {
        return next.run(request).await;
    }
    let answer = refused(StatusCode::UNAUTHORIZED, "the request needs the token of the rules (rule_engine.http.token)");
    ([(header::WWW_AUTHENTICATE, "Bearer")], answer).into_response()
}

fn refused(status: StatusCode, why: &str) -> Response {
    (status, Json(serde_json::json!({ "error": why }))).into_response()
}

fn answer(result: Result<impl Serialize>) -> Response {
    match result {
        Ok(answer) => Json(answer).into_response(),
        Err(Error::Config(why)) => refused(StatusCode::BAD_REQUEST, &why),
        Err(e) => {
            // It can name addresses that callers needn't know.
            tracing::error!("a request for rule sets failed: {e}");
            refused(StatusCode::SERVICE_UNAVAILABLE, "reading or writing the lake fails; see the log")
        }
    }
}

fn parsed<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).map_err(|e| Error::config(format!("the body: {e}")))
}

/// The answer to a change. With many settings it is a lot to read and to compare, so it is made on a thread of its own.
async fn apart(change: impl Future<Output = Result<Changed>> + Send + 'static) -> Response {
    let stopped = || Err(Error::Engine(timelake::Error::Invalid("the change of the rules stopped".into())));
    answer(on_blocking_thread(change).await.unwrap_or_else(stopped))
}

async fn list(State(sets): State<RuleSets>) -> Response {
    let all = async { Ok(All { rule_sets: sets.list().await?, left_out: sets.left_out().await? }) };
    answer(all.await)
}

async fn read(State(sets): State<RuleSets>, Path(name): Path<String>) -> Response {
    answer(sets.get(&name).await)
}

async fn replace(State(sets): State<RuleSets>, Path(name): Path<String>, body: Bytes) -> Response {
    apart(async move { sets.replace(&name, parsed(&body)?).await }).await
}

async fn change(State(sets): State<RuleSets>, Path(name): Path<String>, body: Bytes) -> Response {
    apart(async move { sets.change(&name, parsed(&body)?).await }).await
}

async fn remove(State(sets): State<RuleSets>, Path(name): Path<String>) -> Response {
    answer(sets.remove(&name).await)
}
