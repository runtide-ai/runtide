// SPDX-License-Identifier: Apache-2.0

//! Readiness, liveness, and metrics probe handlers.

use axum::Json;
use axum::extract::{Extension, State};
use axum::http::header::RETRY_AFTER;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use secrecy::ExposeSecret;
use serde::Serialize;

use crate::error;
use crate::metrics;
use crate::observability;
use crate::state::{AppState, ShutdownSignal};
use ma_runtime::isolation::IsolationGuardState;

#[derive(Debug, Serialize)]
pub(super) struct HealthBody {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    isolation_profile: Option<&'static str>,
}

/// `GET /healthz`
pub(super) async fn healthz() -> Json<HealthBody> {
    Json(HealthBody {
        status: "ok",
        isolation_profile: None,
    })
}

fn shutting_down_response() -> Response {
    let mut response = error::error_response(&ApiError::Unavailable("shutting down".to_owned()));
    response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from_static("5"));
    response
}

async fn database_readiness(state: &AppState) -> Result<&'static str, ApiError> {
    if let Err(error) = state.store.ping().await {
        tracing::warn!(%error, "readiness probe failed: database unreachable");
        return Err(ApiError::Unavailable("database unavailable".to_owned()));
    }
    match state.store.schema_up_to_date().await {
        Ok(true) => {
            if let Some(error) = state.isolation_guard.protected_request_error() {
                tracing::warn!(
                    state = ?state.isolation_guard.state(),
                    "readiness probe failed: isolation profile marker guard is not matched"
                );
                return Err(error);
            }
            Ok(state.isolation_guard.local_profile().as_str())
        }
        Ok(false) => {
            tracing::warn!("readiness probe failed: database schema is behind");
            Err(ApiError::Unavailable(
                "database schema is behind".to_owned(),
            ))
        }
        Err(error) => {
            tracing::warn!(%error, "readiness probe failed: schema check failed");
            Err(ApiError::Unavailable("database unavailable".to_owned()))
        }
    }
}

/// `GET /readyz`
pub(super) async fn readyz(
    State(state): State<AppState>,
    Extension(shutdown): Extension<ShutdownSignal>,
) -> Response {
    if shutdown.is_triggered() {
        return shutting_down_response();
    }
    match database_readiness(&state).await {
        Ok(profile) => (
            StatusCode::OK,
            Json(HealthBody {
                status: "ready",
                isolation_profile: Some(profile),
            }),
        )
            .into_response(),
        Err(error) => error::error_response(&error),
    }
}

/// `GET /metrics`
pub(super) async fn metrics_endpoint(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let authorization = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    let token = observability::metrics_token();
    let token = token.as_ref().map(|value| value.expose_secret());
    if !metrics::metrics_authorized(authorization, token) {
        return error::error_response(&ApiError::Authentication(
            "metrics bearer token required".to_owned(),
        ));
    }
    let snapshot = state.isolation_guard.snapshot();
    let launch_stats = if state.worker_launch.enabled {
        match state
            .store
            .worker_launch_stats("metrics", state.worker_launch.lease_seconds)
            .await
        {
            Ok(stats) => Some(stats),
            Err(error) => {
                tracing::debug!(%error, "worker launch metrics query failed");
                None
            }
        }
    } else {
        None
    };
    (
        StatusCode::OK,
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (axum::http::header::CACHE_CONTROL, "no-store"),
        ],
        metrics::global().render_prometheus_with_pools_isolation_and_launch(
            Some(state.store.pool_stats()),
            Some(state.store.lock_pool_stats()),
            Some((
                snapshot.local_profile.as_str(),
                snapshot.state == IsolationGuardState::Matched,
            )),
            launch_stats.as_ref(),
        ),
    )
        .into_response()
}
