// SPDX-License-Identifier: Apache-2.0

//! Request pipeline: body limit, header validation, API-key auth, and idempotency.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use ma_api::ApiError;
use ma_domain::AuthContext;
use ma_store::idempotency::request_hash;
use serde_json::Value;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};

use crate::error::{error_response, store_error};
use crate::isolation::IsolationGuard;
use crate::state::{AppState, ShutdownSignal};
use crate::{metrics, observability};

use self::auth::{
    audit_admin_failure, authenticate, authorize_idempotent_write, is_admin_path,
    is_secret_issuance_path, parse_idempotency_key, validate_headers,
};

mod auth;
mod churn;
pub(crate) mod human_auth;
mod identity_lane;
pub(crate) mod launcher;
mod oidc;
mod rate_limit;
mod response;
#[cfg(test)]
mod tests;

use self::response::{apply_no_store, rate_limited_response};

pub(crate) use self::auth::{authorize_rbac, decode_cursor, encode_page_cursor};
pub(crate) use self::identity_lane::ContextAuth;
pub use self::oidc::{OidcClaims, OidcError, OidcVerifier};
pub use self::rate_limit::PreAuthLimiter;

fn preauth_client(request: &Request) -> String {
    request
        .extensions()
        .get::<ConnectInfo<std::net::SocketAddr>>()
        .map(|info| info.0.ip().to_string())
        .unwrap_or_else(|| "unknown".to_owned())
}

fn enforce_preauth_limit(state: &AppState, request: &Request) -> Result<(), Response> {
    match state.auth_limiter.check(&preauth_client(request)) {
        Ok(()) => Ok(()),
        Err(retry_after_seconds) => {
            let mut response = rate_limited_response(retry_after_seconds);
            apply_no_store(&mut response);
            Err(response)
        }
    }
}

/// Bounds unauthenticated `/v1/**` traffic before credential extraction, DB
/// lookups, or OIDC verification. Health/readiness probes and `/metrics` are
/// exempt so API load cannot trigger probe restarts.
pub(crate) async fn preauth_limit(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if let Err(response) = enforce_preauth_limit(&state, &request) {
        return response;
    }
    next.run(request).await
}

/// Bounds unauthenticated public enrollment traffic with the shared pre-auth
/// limiter and global concurrent budget, and marks every response no-store.
pub(crate) async fn public_enrollment(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    if let Err(response) = enforce_preauth_limit(&state, &request) {
        return response;
    }
    let Some(_permit) = state.auth_limiter.try_accept() else {
        let mut response = rate_limited_response(1);
        apply_no_store(&mut response);
        return response;
    };
    let request_id = ma_store::audit::new_request_id();
    let header_id = request_id.clone();
    let started = Instant::now();
    let _in_flight = metrics::global().track_in_flight();
    let mut response = ma_store::audit::with_request_id(request_id, next.run(request)).await;
    apply_no_store(&mut response);
    metrics::global().record_request(response.status().as_u16(), started.elapsed());
    if let Ok(value) = HeaderValue::from_str(&header_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    response
}

/// Runs the full API middleware pipeline for `/v1/**` routes.
pub(crate) async fn api_pipeline(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let shutdown = request.extensions().get::<ShutdownSignal>().cloned();
    let request_id = request
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .map(str::to_owned)
        .unwrap_or_else(ma_store::audit::new_request_id);
    let header_id = request_id.clone();
    let method = request.method().as_str().to_owned();
    let path = request.uri().path().to_owned();
    let started = Instant::now();
    let _in_flight = metrics::global().track_in_flight();
    let span = observability::start_request_span(&method, &path, Some(&request_id));
    let oidc = request.extensions().get::<Arc<OidcVerifier>>().cloned();
    let mut response = ma_store::audit::with_request_id(
        request_id,
        api_pipeline_inner(State(state), request, next, oidc),
    )
    .await;
    apply_no_store(&mut response);
    let elapsed = started.elapsed();
    let status = response.status().as_u16();
    metrics::global().record_request(status, elapsed);
    if let Some(span) = span {
        span.finish(status, elapsed);
    }
    if let Ok(value) = HeaderValue::from_str(&header_id) {
        response.headers_mut().insert("x-request-id", value);
    }
    if let Some(shutdown) = shutdown
        && shutdown.is_enabled()
        && is_event_stream(&response)
    {
        let (parts, body) = response.into_parts();
        let body = if shutdown.is_triggered() {
            Body::empty()
        } else {
            shutdown_event_stream(body, shutdown)
        };
        response = Response::from_parts(parts, body);
    }
    track_sse_stream(response)
}

struct SseTrackedStream {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, axum::Error>> + Send>>,
    active: bool,
}

impl Stream for SseTrackedStream {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl Drop for SseTrackedStream {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            metrics::global().sse_finished();
        }
    }
}

fn track_sse_stream(response: Response) -> Response {
    if !is_event_stream(&response) {
        return response;
    }
    metrics::global().sse_started();
    let (parts, body) = response.into_parts();
    let stream = SseTrackedStream {
        inner: Box::pin(body.into_data_stream()),
        active: true,
    };
    Response::from_parts(parts, Body::from_stream(stream))
}

fn is_event_stream(response: &Response) -> bool {
    response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"))
}

fn shutdown_event_stream(body: Body, mut shutdown: ShutdownSignal) -> Body {
    let mut stream = body.into_data_stream();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, axum::Error>>(8);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                () = shutdown.wait() => break,
                () = tx.closed() => break,
                chunk = stream.next() => {
                    match chunk {
                        Some(Ok(bytes)) => {
                            if tx.send(Ok(bytes)).await.is_err() {
                                break;
                            }
                        }
                        Some(Err(error)) => {
                            let _ = tx.send(Err(error)).await;
                            break;
                        }
                        None => break,
                    }
                }
            }
        }
    });
    Body::from_stream(ReceiverStream::new(rx))
}

async fn api_pipeline_inner(
    State(state): State<AppState>,
    request: Request,
    next: Next,
    oidc: Option<Arc<OidcVerifier>>,
) -> Response {
    let (parts, body) = request.into_parts();
    if let Err(error) = validate_headers(&parts.headers, parts.uri.path()) {
        return error_response(&error);
    }
    if let Some(lane) = identity_lane::lane_for(parts.method.as_str(), parts.uri.path()) {
        let Some(permit) = state.auth_limiter.try_accept() else {
            return rate_limited_response(1);
        };
        return identity_lane::run(state, parts, body, oidc, next, lane, permit).await;
    }
    let auth = {
        let Some(_permit) = state.auth_limiter.try_accept() else {
            return rate_limited_response(1);
        };
        match authenticate(
            &state,
            &parts.headers,
            parts.method.as_str(),
            parts.uri.path(),
            oidc.as_deref(),
        )
        .await
        {
            Ok(auth) => auth,
            Err(error) => return error_response(&error),
        }
    };
    if !IsolationGuard::principal_exempt(&auth.principal)
        && let Some(error) = state.isolation_guard.protected_request_error()
    {
        return error_response(&error);
    }
    if matches!(auth.principal, ma_domain::Principal::ApiKey { .. })
        && let Err(error) =
            human_auth::ensure_workspace_not_archived(&state, auth.workspace_id.as_str()).await
    {
        return error_response(&error);
    }
    let workspace_id = auth.workspace_id.as_str().to_owned();
    ma_store::rls::with_workspace_context(
        workspace_id,
        authenticated_pipeline(state, parts, body, auth, next),
    )
    .await
}

#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
async fn authenticated_pipeline(
    state: AppState,
    parts: axum::http::request::Parts,
    body: Body,
    auth: AuthContext,
    next: Next,
) -> Response {
    match state
        .store
        .check_rate_limit(auth.workspace_id.as_str())
        .await
    {
        Ok(decision) if decision.allowed => {}
        Ok(decision) => {
            let mut response = error_response(&ApiError::RateLimit(
                "workspace request rate limit exceeded".to_owned(),
            ));
            if let Some(seconds) = decision.retry_after_seconds
                && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
            {
                response.headers_mut().insert(RETRY_AFTER, value);
            }
            return response;
        }
        Err(error) => return error_response(&store_error(error)),
    }
    if let Some(response) = churn::enforce(
        &state,
        auth.workspace_id.as_str(),
        parts.method.as_str(),
        parts.uri.path(),
    )
    .await
    {
        return response;
    }
    if let Err(error) = identity_lane::reject_unsupported_idempotency(
        &parts.headers,
        parts.method.as_str(),
        parts.uri.path(),
    ) {
        return error_response(&error);
    }
    let bytes = match to_bytes(body, state.max_body_bytes).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return error_response(&ApiError::RequestTooLarge(
                "request body exceeds the configured limit".to_owned(),
            ));
        }
    };
    let method = parts.method.as_str().to_owned();
    let path = parts.uri.path().to_owned();
    let query = parts.uri.query().unwrap_or("").to_owned();
    let idempotency_key = match parse_idempotency_key(&parts.headers) {
        Ok(key) => key,
        Err(error) => return error_response(&error),
    };
    if let Err(error) = authorize_rbac(&auth, &method, &path) {
        if is_admin_path(&path) {
            audit_admin_failure(&state, &auth, &method, &path).await;
        }
        return error_response(&error);
    }
    let request_access = match crate::authz::for_request(
        &state,
        &auth,
        &parts.headers,
        is_admin_path(&path),
    )
    .await
    {
        Ok(access) => access,
        Err(error) => return error_response(&error),
    };
    let mut request = Request::from_parts(parts, Body::from(bytes.clone()));
    let is_write = matches!(method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE");
    if idempotency_key.is_some() && is_secret_issuance_path(&path, &method) {
        return error_response(&ApiError::InvalidRequest(
            "Idempotency-Key is not supported on credential issuance routes".to_owned(),
        ));
    }

    if let Some(key) = idempotency_key.filter(|_| is_write) {
        if let Err(error) = authorize_idempotent_write(&auth, &path) {
            if is_admin_path(&path) {
                audit_admin_failure(&state, &auth, &method, &path).await;
            }
            return error_response(&error);
        }
        let hash = request_hash(&method, &path, &query, &bytes);
        let mut transaction = match state
            .store
            .lock_idempotency(auth.workspace_id.as_str(), &key, &method, &path)
            .await
        {
            Ok(transaction) => transaction,
            Err(error) => return error_response(&store_error(error)),
        };
        match state
            .store
            .load_idempotency(
                &mut transaction,
                auth.workspace_id.as_str(),
                &key,
                &method,
                &path,
            )
            .await
        {
            Ok(Some(record)) => {
                if let Err(error) = transaction.commit().await {
                    tracing::warn!(%error, "failed to release idempotency lock");
                }
                if record.request_hash == hash {
                    return stored_response(record.status_code, &record.response_body);
                }
                return error_response(&ApiError::Conflict(
                    "idempotency key reused with a different request".to_owned(),
                ));
            }
            Ok(None) => {}
            Err(error) => return error_response(&store_error(error)),
        }
        request.extensions_mut().insert(auth.clone());
        request.extensions_mut().insert(request_access);
        let response = next.run(request).await;
        let status = response.status();
        if is_admin_path(&path) && !status.is_success() {
            audit_admin_failure(&state, &auth, &method, &path).await;
        }
        if status.as_u16() >= 500 {
            drop(transaction);
            return response;
        }
        let (response_parts, response_body) = response.into_parts();
        let response_bytes = match to_bytes(response_body, 16 * 1024 * 1024).await {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::error!(%error, "failed to buffer idempotent response body");
                drop(transaction);
                return error_response(&ApiError::Api(
                    "idempotent response could not be stored".to_owned(),
                ));
            }
        };
        let json = match serde_json::from_slice::<Value>(&response_bytes) {
            Ok(json) => json,
            Err(error) => {
                tracing::error!(%error, "idempotent response body is not JSON");
                drop(transaction);
                return error_response(&ApiError::Api(
                    "idempotent response could not be stored".to_owned(),
                ));
            }
        };
        if let Err(error) = state
            .store
            .store_idempotency(
                &mut transaction,
                auth.workspace_id.as_str(),
                &key,
                &method,
                &path,
                &hash,
                status.as_u16(),
                &json,
            )
            .await
        {
            tracing::error!(%error, "failed to persist idempotent response");
            drop(transaction);
            return error_response(&ApiError::Api(
                "failed to persist idempotent response".to_owned(),
            ));
        }
        if let Err(error) = transaction.commit().await {
            tracing::error!(%error, "failed to commit idempotency record");
            return error_response(&ApiError::Api(
                "failed to commit idempotent response".to_owned(),
            ));
        }
        return Response::from_parts(response_parts, Body::from(response_bytes));
    }

    let audit_auth = auth.clone();
    request.extensions_mut().insert(auth);
    request.extensions_mut().insert(request_access);
    let response = next.run(request).await;
    if is_admin_path(&path) && !response.status().is_success() {
        audit_admin_failure(&state, &audit_auth, &method, &path).await;
    }
    response
}
fn stored_response(status_code: i16, body: &Value) -> Response {
    let status = u16::try_from(status_code)
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    (
        status,
        [(CONTENT_TYPE, "application/json")],
        Body::from(bytes),
    )
        .into_response()
}
