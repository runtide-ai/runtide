// SPDX-License-Identifier: Apache-2.0

//! Dedicated bearer-credential pipeline for the closed `/internal/launcher/**`
//! operation set.

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::middleware::Next;
use axum::response::Response;
use ma_api::ApiError;
use ma_domain::worker_launch::is_label_safe;
pub(crate) use ma_domain::worker_launch::{
    LAUNCH_DISABLED, LAUNCH_EVENT_INVALID, LAUNCH_NOT_FOUND, LAUNCHER_UNAUTHORIZED,
};

use super::response::apply_no_store;
use crate::error::error_response;
use crate::launcher_operations::{
    LauncherOperation, LauncherOperationMatch, match_launcher_operation,
};
use crate::state::AppState;

/// Resolved launcher identity and operation attached to internal requests.
#[derive(Debug, Clone)]
pub(crate) struct LauncherContext {
    /// Stable label of the credential that authenticated the request.
    pub launcher_id: String,
    /// Matched closed-set operation.
    pub operation: LauncherOperation,
}

/// Secret-free structured log fields for one launcher operation.
#[derive(Debug, Clone, Default)]
pub(crate) struct LauncherLog {
    pub workspace_id: Option<String>,
    pub environment_id: Option<String>,
    pub launch_request_id: Option<String>,
    pub lease_generation: Option<i64>,
}

fn sanitize_launch_log_id(value: &str) -> Option<String> {
    is_label_safe(value).then(|| value.to_owned())
}

impl LauncherLog {
    pub(crate) fn from_match(matched: &LauncherOperationMatch<'_>) -> Self {
        Self {
            launch_request_id: matched.launch_request_id.and_then(sanitize_launch_log_id),
            ..Self::default()
        }
    }

    pub(crate) fn with_launch_id(launch_request_id: &str) -> Self {
        Self {
            launch_request_id: sanitize_launch_log_id(launch_request_id),
            ..Self::default()
        }
    }
}

pub(crate) fn launcher_error_outcome(error: &ApiError) -> &'static str {
    match error {
        ApiError::Coded { code, .. } => code,
        ApiError::NotFound(_) => LAUNCH_NOT_FOUND,
        ApiError::Authentication(_) => LAUNCHER_UNAUTHORIZED,
        ApiError::InvalidRequest(_) => LAUNCH_EVENT_INVALID,
        ApiError::RequestTooLarge(_) => "request_too_large",
        ApiError::Conflict(_) => "conflict",
        ApiError::Permission(_) => "permission_denied",
        ApiError::RateLimit(_) => "rate_limited",
        ApiError::Api(_) | ApiError::Unavailable(_) => "error",
        _ => "error",
    }
}

pub(crate) fn record_launcher_operation(
    operation: LauncherOperation,
    outcome: &'static str,
    log: &LauncherLog,
) {
    crate::metrics::global().record_launcher_operation(operation.as_str(), outcome);
    tracing::info!(
        operation = operation.as_str(),
        outcome,
        workspace_id = ?log.workspace_id,
        environment_id = ?log.environment_id,
        launch_request_id = ?log.launch_request_id,
        lease_generation = ?log.lease_generation,
        "launcher operation"
    );
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")?
        .trim()
        .into()
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    let Some(value) = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    value
        .split(';')
        .next()
        .map(str::trim)
        .is_some_and(|media| media.eq_ignore_ascii_case("application/json"))
}

fn failure(
    operation: LauncherOperation,
    outcome: &'static str,
    log: &LauncherLog,
    error: ApiError,
) -> Response {
    record_launcher_operation(operation, outcome, log);
    let mut response = error_response(&error);
    apply_no_store(&mut response);
    response
}

/// Runs the closed-set, bearer-authentication, content-type, no-store, and
/// operation logging lane for `/internal/launcher/**`.
pub(crate) async fn launcher_pipeline(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let (operation, log) = {
        let Some(matched) =
            match_launcher_operation(request.method().as_str(), request.uri().path())
        else {
            let mut response = error_response(&ApiError::NotFound("route not found".to_owned()));
            apply_no_store(&mut response);
            return response;
        };
        (matched.operation, LauncherLog::from_match(&matched))
    };
    let Some(token) = bearer_token(request.headers()) else {
        return unauthorized(operation, &log);
    };
    let Some(launcher_id) = state.worker_launch.authenticate_launcher(token) else {
        return unauthorized(operation, &log);
    };
    if !state.worker_launch.enabled {
        return failure(
            operation,
            LAUNCH_DISABLED,
            &log,
            ApiError::conflict_for_code(LAUNCH_DISABLED, "worker auto-launch is disabled"),
        );
    }
    if operation.requires_json() && !is_json_content_type(request.headers()) {
        return failure(
            operation,
            LAUNCH_EVENT_INVALID,
            &log,
            ApiError::invalid_for_code(
                LAUNCH_EVENT_INVALID,
                "Content-Type must be application/json",
            ),
        );
    }
    request.extensions_mut().insert(LauncherContext {
        launcher_id,
        operation,
    });
    let (parts, body) = request.into_parts();
    let bytes = match super::body::read_body_error(&state, body).await {
        Ok(bytes) => bytes,
        Err(error) => {
            let outcome = launcher_error_outcome(&error);
            return failure(operation, outcome, &log, error);
        }
    };
    let request = Request::from_parts(parts, Body::from(bytes));
    let mut response = next.run(request).await;
    apply_no_store(&mut response);
    response
}

fn unauthorized(operation: LauncherOperation, log: &LauncherLog) -> Response {
    if operation == LauncherOperation::claims() {
        crate::metrics::global().record_worker_launch_claim("unauthorized");
    }
    failure(
        operation,
        LAUNCHER_UNAUTHORIZED,
        log,
        ApiError::Authentication("invalid launcher credential".to_owned())
            .with_error_code(LAUNCHER_UNAUTHORIZED),
    )
}
