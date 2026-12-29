// SPDX-License-Identifier: Apache-2.0

//! Request pipeline: body limit, header validation, API-key auth, and idempotency.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use bytes::Bytes;
use ma_api::ApiError;
use tokio_stream::Stream;

use crate::authz::AuthenticatedRequest;
use crate::error::{error_response, store_error};
use crate::state::AppState;
use crate::{metrics, observability};
use ma_runtime::isolation::IsolationGuard;

use self::auth::{
    audit_admin_failure, authenticate, authorize_idempotent_write, authorize_rbac, is_admin_path,
    is_secret_issuance_path, parse_idempotency_key, validate_headers,
};

mod api_path;
mod auth;
mod body;
mod churn;
pub(crate) mod human_auth;
mod idempotency;
mod identity_lane;
pub(crate) mod launcher;
mod response;
#[cfg(test)]
mod tests;
mod workspace_key;

use self::api_path::ApiPath;
use self::response::{apply_no_store, rate_limited_response};

pub(crate) use self::auth::{decode_cursor, encode_page_cursor};
pub(crate) use self::identity_lane::ContextAuth;
pub use ma_runtime::oidc::{OidcClaims, OidcError, OidcVerifier};
pub use ma_runtime::rate_limit::PreAuthLimiter;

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

const MAX_CLIENT_REQUEST_ID_BYTES: usize = 128;

struct RequestIds {
    persisted: String,
    response_header: String,
    client_request_id: Option<String>,
}

fn inbound_client_request_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty() && value.len() <= MAX_CLIENT_REQUEST_ID_BYTES)
        .map(str::to_owned)
}

fn request_ids(headers: &HeaderMap) -> RequestIds {
    let persisted = ma_store::audit::new_request_id();
    let client_request_id = inbound_client_request_id(headers);
    let response_header = client_request_id
        .clone()
        .unwrap_or_else(|| persisted.clone());
    RequestIds {
        persisted,
        response_header,
        client_request_id,
    }
}

/// Runs the full API middleware pipeline for `/v1/**` routes.
pub(crate) async fn api_pipeline(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let RequestIds {
        persisted: request_id,
        response_header: header_id,
        client_request_id,
    } = request_ids(request.headers());
    let method = request.method().as_str().to_owned();
    let path = request.uri().path().to_owned();
    let started = Instant::now();
    let _in_flight = metrics::global().track_in_flight();
    if let Some(client_request_id) = client_request_id.as_deref() {
        tracing::debug!(client_request_id, "inbound client request id");
    }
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
    // Admin recovery routes stay reachable even when the workspace has
    // exhausted its request quota, so limits can always be repaired through
    // the API. Pre-auth throttling and admin RBAC still protect these routes.
    if !is_admin_path(api.path()) {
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
    let bytes = match body::read_body(&state, body).await {
        Ok(bytes) => bytes,
        Err(response) => return response,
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
        return idempotency::write(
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
