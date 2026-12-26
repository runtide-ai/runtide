// SPDX-License-Identifier: Apache-2.0

//! Worker-launch churn rate lane for Environment lifecycle and desired-state
//! writes (ADR 0067).

use axum::http::HeaderValue;
use axum::http::header::RETRY_AFTER;
use axum::response::Response;
use ma_api::ApiError;
use ma_domain::ErrorCode;

use crate::error::{error_response, store_error};
use crate::state::AppState;

use super::auth::api_segments;

fn is_churn_route(method: &str, path: &str) -> bool {
    let segments = api_segments(path);
    match (method, segments.as_slice()) {
        ("POST", ["environments"]) => true,
        ("DELETE", ["environments", environment_id]) if !environment_id.is_empty() => true,
        (
            "PUT",
            [
                "runtide",
                "environments",
                environment_id,
                "worker-desired-state",
            ],
        ) if !environment_id.is_empty() => true,
        ("POST", ["runtide", "environments", environment_id, "worker-retry"])
            if !environment_id.is_empty() =>
        {
            true
        }
        _ => false,
    }
}

pub(super) async fn enforce(
    state: &AppState,
    workspace_id: &str,
    method: &str,
    path: &str,
) -> Option<Response> {
    if !is_churn_route(method, path) {
        return None;
    }
    let decision = match state
        .store
        .check_worker_launch_rate_limit(workspace_id, state.worker_launch.change_limit_per_minute)
        .await
    {
        Ok(decision) => decision,
        Err(error) => return Some(error_response(&store_error(error))),
    };
    if decision.allowed {
        return None;
    }
    let retry_after = decision.retry_after_seconds.unwrap_or(1);
    crate::metrics::global().record_worker_launch_admission("rate_limited");
    let mut response = error_response(&ApiError::rate_limit_for_code(
        ErrorCode::WorkerLaunchRateLimited.as_str(),
        "worker launch change rate limit exceeded",
    ));
    if let Ok(value) = HeaderValue::from_str(&retry_after.to_string()) {
        response.headers_mut().insert(RETRY_AFTER, value);
    }
    Some(response)
}
