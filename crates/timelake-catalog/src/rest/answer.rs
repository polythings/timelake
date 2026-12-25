//! Reading requests and writing answers: every error leaves in the API's error model.

use std::error::Error as StdError;

use axum::Json;
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde::de::DeserializeOwned;

use super::types::ErrorBody;
use crate::error::Error;

/// An answer with a JSON body.
pub(super) type Answer<T> = Result<Json<T>, Failure>;
/// An answer without a body (204).
pub(super) type NoContent = Result<StatusCode, Failure>;

/// An error, as the API answers with one.
#[derive(Debug)]
pub(crate) struct Failure(ErrorBody);

impl Failure {
    /// A request from someone who may not make it: `status` is 401, or 403 if no token would help.
    pub(crate) fn not_authorized(status: StatusCode, why: &str) -> Self {
        Self(ErrorBody::new(status.as_u16(), "NotAuthorizedException", format!("Not authorized: {why}")))
    }
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Self(ErrorBody::new(e.status(), e.kind(), e.to_string()))
    }
}

impl From<ErrorBody> for Failure {
    fn from(body: ErrorBody) -> Self {
        Self(body)
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.0.code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        if status.is_server_error() {
            tracing::warn!(status = status.as_u16(), "{}", self.0.message());
        }
        (status, Json(self.0)).into_response()
    }
}

/// `value` as the answer.
#[expect(clippy::unnecessary_wraps, reason = "handlers return it as their result")]
pub(super) fn json<T>(value: T) -> Answer<T> {
    Ok(Json(value))
}

/// axum's extractor `E`, whose own refusals are plain text.
#[derive(Debug)]
pub(super) struct Read<E>(pub(super) E);

impl<S: Send + Sync, E: FromRequestParts<S, Rejection: StdError>> FromRequestParts<S> for Read<E> {
    type Rejection = Failure;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Failure> {
        E::from_request_parts(parts, state).await.map(Self).map_err(|e| refusal(&e))
    }
}

/// A body: not every client says that it is JSON (`Content-Type`), which axum's own extractor asks for.
impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for Read<Json<T>> {
    type Rejection = Failure;

    async fn from_request(request: Request, state: &S) -> Result<Self, Failure> {
        let bytes = Bytes::from_request(request, state).await.map_err(|e| refusal(&e))?;
        Json::from_bytes(&bytes).map(Self).map_err(|e| refusal(&e))
    }
}

fn refusal(e: &impl StdError) -> Failure {
    let why = e.source().map_or_default(|source| format!(": {source}"));
    Error::BadRequest(format!("{e}{why}")).into()
}
