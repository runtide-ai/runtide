// SPDX-License-Identifier: Apache-2.0

//! Environment worker auto-launch extension routes (ADR 0067).

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderValue;
use axum::http::header::RETRY_AFTER;
use axum::response::{IntoResponse, Response};
use ma_api::{ApiError, format_timestamp};
use ma_domain::{AuthContext, ErrorCode, Principal, WorkerDesiredState};
use ma_store::worker_launch::{
    ObservedWorker, RetryWorkerLaunch, SetWorkerDesiredState, WorkerLaunchView, WorkerStatusView,
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult, error_response};
use crate::handlers::{actor, require_read, require_write};
use crate::metrics;
use crate::state::AppState;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetryRequest {}

fn finish(result: ApiResult<Value>) -> Response {
    match result {
        Ok(body) => Json(body).into_response(),
        Err(ApiFailure(error)) => {
            let retry_after = match &error {
                ApiError::Coded { status: 429, .. } => Some("1"),
                ApiError::Coded {
                    status: 409, code, ..
                } if *code == ErrorCode::WorkerLaunchContended.as_str() => Some("1"),
                _ => None,
            };
            let mut response = error_response(&error);
            if let Some(seconds) = retry_after {
                response
                    .headers_mut()
                    .insert(RETRY_AFTER, HeaderValue::from_static(seconds));
            }
            response
        }
    }
}

fn conflict_failure(code: ErrorCode, message: &str) -> ApiFailure {
    ApiFailure(ApiError::conflict_for_code(
        code.as_str(),
        message.to_owned(),
    ))
}

fn disabled_failure() -> ApiFailure {
    conflict_failure(
        ErrorCode::WorkerLaunchDisabled,
        "worker auto-launch is disabled",
    )
}

fn error_outcome(error: &ApiError) -> &'static str {
    match error {
        ApiError::Coded { code, .. } => code,
        ApiError::NotFound(_) => "not_found",
        ApiError::Permission(_) => "permission_denied",
        ApiError::Authentication(_) => "unauthorized",
        ApiError::InvalidRequest(_) => "invalid_request",
        ApiError::Conflict(_) => "conflict",
        ApiError::RateLimit(_) => "rate_limited",
        ApiError::Api(_) | ApiError::Unavailable(_) => "error",
        _ => "error",
    }
}

fn admission_outcome(result: &ApiResult<Value>) -> Option<&'static str> {
    match result {
        Ok(_) => Some("allowed"),
        Err(ApiFailure(ApiError::Coded { code, .. })) => match *code {
            "worker_active_quota_exceeded" => Some("quota"),
            "worker_launch_queue_full" => Some("queue"),
            "worker_launch_rate_limited" => Some("rate_limited"),
            "worker_launch_contended" => Some("contended"),
            "worker_launch_disabled" => Some("disabled"),
            _ => None,
        },
        Err(_) => None,
    }
}

fn record_extension_result(route: &'static str, result: &ApiResult<Value>, admission: bool) {
    let outcome = match result {
        Ok(_) => "ok",
        Err(ApiFailure(error)) => error_outcome(error),
    };
    metrics::global().record_worker_launch_request(route, outcome);
    if admission && let Some(outcome) = admission_outcome(result) {
        metrics::global().record_worker_launch_admission(outcome);
    }
}

fn principal_id(context: &AuthContext) -> Option<&str> {
    match &context.principal {
        Principal::ApiKey { principal_id, .. } => principal_id.as_deref(),
        Principal::Oidc { id, .. } => Some(id.as_str()),
        _ => None,
    }
}

async fn lock_environment_for_write(
    state: &AppState,
    context: &AuthContext,
    environment_id: &str,
) -> ApiResult<()> {
    let environment = state
        .store
        .get_environment(context.workspace_id.as_str(), environment_id)
        .await?;
    if environment.archived_at.is_some() {
        return Err(conflict_failure(
            ErrorCode::EnvironmentArchived,
            "environment is archived",
        ));
    }
    Ok(())
}

fn parse_desired_state_body(bytes: &[u8]) -> ApiResult<(WorkerDesiredState, Option<String>)> {
    let value: Value = serde_json::from_slice(bytes)
        .map_err(|_| ApiFailure(ApiError::InvalidRequest("malformed JSON body".to_owned())))?;
    let object = value.as_object().ok_or_else(|| {
        ApiFailure(ApiError::InvalidRequest(
            "request body must be a JSON object".to_owned(),
        ))
    })?;
    for key in object.keys() {
        if !matches!(key.as_str(), "desired_state" | "profile") {
            return Err(ApiFailure(ApiError::InvalidRequest(format!(
                "unknown field {key:?}"
            ))));
        }
    }
    let desired_state = object
        .get("desired_state")
        .and_then(Value::as_str)
        .and_then(WorkerDesiredState::parse)
        .ok_or_else(|| {
            ApiFailure(ApiError::invalid_for_code(
                ErrorCode::WorkerDesiredStateInvalid.as_str(),
                "desired_state must be running or stopped",
            ))
        })?;
    let profile = match object.get("profile") {
        None | Some(Value::Null) => None,
        Some(Value::String(profile)) => {
            if !ma_domain::worker_launch::is_valid_profile_name(profile) {
                return Err(ApiFailure(ApiError::invalid_for_code(
                    ErrorCode::WorkerProfileInvalid.as_str(),
                    "profile must match ^[a-z0-9][a-z0-9._-]{0,63}$",
                )));
            }
            Some(profile.clone())
        }
        Some(_) => {
            return Err(ApiFailure(ApiError::invalid_for_code(
                ErrorCode::WorkerProfileInvalid.as_str(),
                "profile must be a string",
            )));
        }
    };
    Ok((desired_state, profile))
}

fn parse_retry_body(bytes: &[u8]) -> ApiResult<()> {
    if bytes.is_empty() {
        return Ok(());
    }
    serde_json::from_slice::<RetryRequest>(bytes)
        .map(|_| ())
        .map_err(|error| ApiFailure(ApiError::InvalidRequest(error.to_string())))
}

async fn put_desired_state_inner(
    state: &AppState,
    context: &AuthContext,
    environment_id: &str,
    body: &Bytes,
) -> ApiResult<Value> {
    require_write(context)?;
    lock_environment_for_write(state, context, environment_id).await?;
    if !state.worker_launch.enabled {
        return Err(disabled_failure());
    }
    let (desired_state, profile) = parse_desired_state_body(body)?;
    let admission = state.worker_launch.admission();
    let actor_label = actor(context);
    let view = state
        .store
        .set_worker_desired_state(SetWorkerDesiredState {
            workspace_id: context.workspace_id.as_str(),
            environment_id,
            desired_state,
            profile: profile.as_deref(),
            default_profile: &state.worker_launch.default_profile,
            actor: &actor_label,
            principal_id: principal_id(context),
            admission: &admission,
        })
        .await?;
    Ok(json!({
        "environment_id": view.environment_id,
        "desired_state": view.desired_state.as_str(),
        "profile": view.profile,
        "revision": view.revision,
    }))
}

fn launch_json(launch: &WorkerLaunchView) -> Value {
    json!({
        "launch_request_id": launch.launch_request_id,
        "state": launch.state.as_str(),
        "is_current": launch.is_current,
        "revision": launch.revision,
        "profile": launch.profile,
        "attempt_count": launch.attempt_count,
        "consecutive_failures": launch.consecutive_failures,
        "next_attempt_at": launch.next_attempt_at.map(format_timestamp),
        "lease_owner": launch.lease_owner,
        "lease_expires_at": launch.lease_expires_at.map(format_timestamp),
        "worker_id": launch.worker_id,
        "provider_ref": launch.provider_ref,
        "credential_active": launch.credential_active,
        "last_error_code": launch.last_error_code,
        "last_error_message": launch.last_error_message,
        "first_online_at": launch.first_online_at.map(format_timestamp),
        "presence_last_seen_at": launch.presence_last_seen_at.map(format_timestamp),
        "presence_fresh": launch.presence_fresh,
        "cleanup_required": launch.cleanup_required,
        "blocked_by_launch_id": launch.blocked_by_launch_id,
        "waiting_for_cleanup": launch.waiting_for_cleanup,
        "terminal_reason": launch.terminal_reason.map(ma_domain::LaunchTerminalReason::as_str),
        "requested_at": format_timestamp(launch.requested_at),
        "updated_at": format_timestamp(launch.updated_at),
    })
}

fn observed_worker_json(worker: &ObservedWorker) -> Value {
    json!({
        "worker_id": worker.worker_id,
        "last_polled_at": format_timestamp(worker.last_polled_at),
        "source": worker.source.as_str(),
        "launch_request_id": worker.launch_request_id,
        "worker_type": worker.worker_type,
        "sandbox_provider": worker.sandbox_provider,
        "runtime_version": worker.runtime_version,
    })
}

fn status_json(view: WorkerStatusView) -> Value {
    let workers = &view.workers;
    json!({
        "environment_id": view.environment_id,
        "desired_state": view.desired_state.as_str(),
        "effective_state": view.effective_state.as_str(),
        "state_gate": view.state_gate,
        "profile": view.profile,
        "revision": view.revision,
        "launch": view.launch.as_ref().map(launch_json),
        "workers": {
            "total": workers.total,
            "active": workers.active,
            "auto_online": workers.auto_online,
            "observed": workers
                .observed
                .iter()
                .map(observed_worker_json)
                .collect::<Vec<_>>(),
        },
    })
}

async fn load_status(
    state: &AppState,
    context: &AuthContext,
    environment_id: &str,
) -> ApiResult<Value> {
    let view = state
        .store
        .get_worker_status(
            context.workspace_id.as_str(),
            environment_id,
            &state.worker_launch.default_profile,
            state.worker_launch.presence_timeout_seconds,
        )
        .await?;
    Ok(status_json(view))
}

async fn retry_inner(
    state: &AppState,
    context: &AuthContext,
    environment_id: &str,
    body: &Bytes,
) -> ApiResult<Value> {
    require_write(context)?;
    lock_environment_for_write(state, context, environment_id).await?;
    if !state.worker_launch.enabled {
        return Err(disabled_failure());
    }
    parse_retry_body(body)?;
    let admission = state.worker_launch.admission();
    let actor_label = actor(context);
    state
        .store
        .retry_worker_launch(RetryWorkerLaunch {
            workspace_id: context.workspace_id.as_str(),
            environment_id,
            default_profile: &state.worker_launch.default_profile,
            actor: &actor_label,
            principal_id: principal_id(context),
            admission: &admission,
        })
        .await?;
    load_status(state, context, environment_id).await
}

/// `PUT /v1/runtide/environments/{environment_id}/worker-desired-state`
pub(crate) async fn put_desired_state(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    body: Bytes,
) -> Response {
    let result = put_desired_state_inner(&state, &context, &environment_id, &body).await;
    record_extension_result("desired_state", &result, true);
    finish(result)
}

/// `GET /v1/runtide/environments/{environment_id}/worker-status`
pub(crate) async fn status(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> Response {
    let result = async {
        require_read(&context)?;
        load_status(&state, &context, &environment_id).await
    }
    .await;
    record_extension_result("status", &result, false);
    finish(result)
}

/// `POST /v1/runtide/environments/{environment_id}/worker-retry`
pub(crate) async fn retry(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    body: Bytes,
) -> Response {
    let result = retry_inner(&state, &context, &environment_id, &body).await;
    record_extension_result("retry", &result, true);
    finish(result)
}
