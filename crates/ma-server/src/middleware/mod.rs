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
use ma_store::idempotency::{IdempotencyClaim, IdempotencyLease, request_hash};
use serde_json::Value;
use tokio_stream::Stream;

use crate::authz::{AuthenticatedRequest, RequestAccess};
use crate::error::{error_response, store_error};
use crate::isolation::IsolationGuard;
use crate::state::AppState;
use crate::{metrics, observability};

use self::auth::{
    audit_admin_failure, authenticate, authorize_idempotent_write, authorize_rbac, is_admin_path,
    is_secret_issuance_path, parse_idempotency_key, validate_headers,
};

mod api_path;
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
mod workspace_key;

use self::api_path::ApiPath;
use self::response::{apply_no_store, rate_limited_response};

pub(crate) use self::auth::{decode_cursor, encode_page_cursor};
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
        api_pipeline_inner(State(state), request, next, oidc, path),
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

async fn api_pipeline_inner(
    State(state): State<AppState>,
    request: Request,
    next: Next,
    oidc: Option<Arc<OidcVerifier>>,
    path: String,
) -> Response {
    let (parts, body) = request.into_parts();
    let api = ApiPath::new(&path);
    if let Err(error) = validate_headers(&parts.headers, &api) {
        return error_response(&error);
    }
    if let Some(lane) = identity_lane::lane_for(parts.method.as_str(), &api) {
        let Some(permit) = state.auth_limiter.try_accept() else {
            return rate_limited_response(1);
        };
        return identity_lane::run(state, parts, body, oidc, next, lane, permit, &api).await;
    }
    let authenticated = {
        let Some(_permit) = state.auth_limiter.try_accept() else {
            return rate_limited_response(1);
        };
        match authenticate(
            &state,
            &parts.headers,
            parts.method.as_str(),
            &api,
            oidc.as_deref(),
        )
        .await
        {
            Ok(authenticated) => authenticated,
            Err(error) => return error_response(&error),
        }
    };
    if !IsolationGuard::principal_exempt(&authenticated.auth.principal)
        && let Some(error) = state.isolation_guard.protected_request_error()
    {
        return error_response(&error);
    }
    if authenticated.workspace_archived {
        return error_response(&human_auth::archived());
    }
    let workspace_id = authenticated.auth.workspace_id.as_str().to_owned();
    ma_store::rls::with_workspace_context(
        workspace_id,
        authenticated_pipeline(state, parts, body, authenticated, next, &api),
    )
    .await
}

/// Runs the admitted-credential portion of the pipeline. Every decision that
/// depends only on headers, method, and path runs before the request body is
/// buffered, so a caller that rate limiting, RBAC, or storage authorization
/// rejects cannot force the server to read up to `max_body_bytes`.
#[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
async fn authenticated_pipeline(
    state: AppState,
    parts: axum::http::request::Parts,
    body: Body,
    authenticated: AuthenticatedRequest,
    next: Next,
    api: &ApiPath<'_>,
) -> Response {
    let auth = authenticated.auth;
    let api_key_subject = authenticated.api_key_subject;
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
        api,
    )
    .await
    {
        return response;
    }
    if let Err(error) =
        identity_lane::reject_unsupported_idempotency(&parts.headers, parts.method.as_str(), api)
    {
        return error_response(&error);
    }
    let method = parts.method.as_str().to_owned();
    let query = parts.uri.query().unwrap_or("").to_owned();
    let idempotency_key = match parse_idempotency_key(&parts.headers) {
        Ok(key) => key,
        Err(error) => return error_response(&error),
    };
    if let Err(error) = authorize_rbac(&auth, &method, api) {
        if is_admin_path(api.path()) {
            audit_admin_failure(&state, &auth, &method, api.path()).await;
        }
        return error_response(&error);
    }
    let request_access = match crate::authz::for_request(
        &state,
        &auth,
        &parts.headers,
        is_admin_path(api.path()),
        api_key_subject,
    ) {
        Ok(access) => access,
        Err(error) => return error_response(&error),
    };
    if idempotency_key.is_some() && is_secret_issuance_path(api, &method) {
        return error_response(&ApiError::InvalidRequest(
            "Idempotency-Key is not supported on credential issuance routes".to_owned(),
        ));
    }
    let bytes = match to_bytes(body, state.max_body_bytes).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return error_response(&ApiError::RequestTooLarge(
                "request body exceeds the configured limit".to_owned(),
            ));
        }
    };
    let mut request = Request::from_parts(parts, Body::from(bytes.clone()));
    let is_write = matches!(method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE");

    if let Some(key) = idempotency_key.filter(|_| is_write) {
        if let Err(error) = authorize_idempotent_write(&auth, api) {
            if is_admin_path(api.path()) {
                audit_admin_failure(&state, &auth, &method, api.path()).await;
            }
            return error_response(&error);
        }
        return idempotent_write(
            state,
            auth,
            request_access,
            request,
            next,
            key,
            method,
            api.path(),
            query,
            bytes,
        )
        .await;
    }

    let audit_auth = auth.clone();
    request.extensions_mut().insert(auth);
    request.extensions_mut().insert(request_access);
    let response = next.run(request).await;
    if is_admin_path(api.path()) && !response.status().is_success() {
        audit_admin_failure(&state, &audit_auth, &method, api.path()).await;
    }
    response
}
#[allow(clippy::too_many_arguments)]
async fn idempotent_write(
    state: AppState,
    auth: AuthContext,
    request_access: RequestAccess,
    mut request: Request,
    next: Next,
    key: String,
    method: String,
    path: &str,
    query: String,
    bytes: Bytes,
) -> Response {
    let workspace_id = auth.workspace_id.as_str().to_owned();
    let hash = request_hash(&method, path, &query, &bytes);
    let mut lease =
        match claim_idempotent_lease(&state, &workspace_id, &key, &method, path, &hash).await {
            ClaimAction::Lease(lease) => lease,
            ClaimAction::Respond(response) => return response,
        };
    request.extensions_mut().insert(auth.clone());
    request.extensions_mut().insert(request_access);
    let response = lease.drive(next.run(request)).await;
    let status = response.status();
    if is_admin_path(path) && !status.is_success() {
        audit_admin_failure(&state, &auth, &method, path).await;
    }
    if status.as_u16() >= 500 {
        discard_lease(lease).await;
        return response;
    }
    let buffered = match buffer_json_response(response).await {
        Ok(buffered) => buffered,
        Err(error) => {
            discard_lease(lease).await;
            return error_response(&error);
        }
    };
    finalize_idempotent_response(&mut lease, &hash, status, buffered).await
}

enum ClaimAction {
    Lease(IdempotencyLease),
    Respond(Response),
}

async fn claim_idempotent_lease(
    state: &AppState,
    workspace_id: &str,
    key: &str,
    method: &str,
    path: &str,
    hash: &[u8],
) -> ClaimAction {
    match state
        .store
        .claim_idempotency(workspace_id, key, method, path, hash)
        .await
    {
        Ok(IdempotencyClaim::Replay(record)) => {
            ClaimAction::Respond(stored_response(record.status_code, &record.response_body))
        }
        Ok(IdempotencyClaim::Mismatch) => ClaimAction::Respond(error_response(
            &ApiError::Conflict("idempotency key reused with a different request".to_owned()),
        )),
        Ok(IdempotencyClaim::Claimed(lease)) => ClaimAction::Lease(lease),
        Err(error) => ClaimAction::Respond(error_response(&store_error(error))),
    }
}

struct BufferedJsonResponse {
    parts: axum::http::response::Parts,
    bytes: Bytes,
    json: Value,
}

async fn buffer_json_response(response: Response) -> Result<BufferedJsonResponse, ApiError> {
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 16 * 1024 * 1024).await.map_err(|error| {
        tracing::error!(%error, "failed to buffer idempotent response body");
        ApiError::Api("idempotent response could not be stored".to_owned())
    })?;
    let json = serde_json::from_slice::<Value>(&bytes).map_err(|error| {
        tracing::error!(%error, "idempotent response body is not JSON");
        ApiError::Api("idempotent response could not be stored".to_owned())
    })?;
    Ok(BufferedJsonResponse { parts, bytes, json })
}

async fn finalize_idempotent_response(
    lease: &mut IdempotencyLease,
    hash: &[u8],
    status: StatusCode,
    buffered: BufferedJsonResponse,
) -> Response {
    match lease.finalize(hash, status.as_u16(), &buffered.json).await {
        Ok(true) => Response::from_parts(buffered.parts, Body::from(buffered.bytes)),
        Ok(false) => {
            tracing::error!("idempotency claim was lost before the response was stored");
            error_response(&ApiError::Api(
                "failed to persist idempotent response".to_owned(),
            ))
        }
        Err(error) => {
            tracing::error!(%error, "failed to persist idempotent response");
            error_response(&ApiError::Api(
                "failed to persist idempotent response".to_owned(),
            ))
        }
    }
}

async fn discard_lease(lease: IdempotencyLease) {
    match lease.release().await {
        Ok(true) => {}
        Ok(false) => tracing::warn!("idempotency claim was no longer owned when releasing"),
        Err(error) => tracing::warn!(%error, "failed to release idempotency claim"),
    }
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
