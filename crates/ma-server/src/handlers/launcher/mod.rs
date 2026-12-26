// SPDX-License-Identifier: Apache-2.0

//! Internal launcher API handlers (`/internal/launcher/**`).

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use ma_store::worker_launch::{
    ClaimWorkerLaunches, IssueWorkerLaunchCredential, ReportWorkerLaunch, WorkerLaunchSnapshotQuery,
};
use serde::Serialize;

use crate::error::{ApiFailure, ApiResult, error_response};
use crate::extract::ApiRawQuery;
use crate::metrics;
use crate::middleware::launcher::{
    LauncherContext, LauncherLog, LauncherOperation, launcher_error_outcome,
    record_launcher_operation,
};
use crate::state::AppState;

mod support;

use support::{
    header_lease_owner, map_launcher_store_error, parse_claims_body, parse_credentials_body,
    parse_report_body, parse_snapshot_query,
};

fn finish<T: Serialize>(
    operation: LauncherOperation,
    result: ApiResult<T>,
    log: LauncherLog,
) -> Response {
    let outcome = match &result {
        Ok(_) => "ok",
        Err(ApiFailure(error)) => launcher_error_outcome(error),
    };
    record_launcher_operation(operation, outcome, &log);
    match result {
        Ok(body) => Json(body).into_response(),
        Err(ApiFailure(error)) => error_response(&error),
    }
}

/// `POST /internal/launcher/claims`
pub(crate) async fn claims(
    State(state): State<AppState>,
    Extension(context): Extension<LauncherContext>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut log = LauncherLog::default();
    let result = async {
        let request = parse_claims_body(&body)?;
        let lease_owner = match request.lease_owner {
            Some(owner) => owner,
            None => header_lease_owner(&headers)?.unwrap_or_else(|| context.launcher_id.clone()),
        };
        let batch = state
            .store
            .claim_worker_launches(ClaimWorkerLaunches {
                launcher_id: &context.launcher_id,
                lease_owner: &lease_owner,
                limit: request.limit,
                global_cap: state.worker_launch.global_cap,
                lease_ttl_seconds: state.worker_launch.lease_seconds,
            })
            .await
            .map_err(map_launcher_store_error)?;
        let claim_outcome = if batch.launches.is_empty() {
            if batch.global_active >= batch.global_cap {
                "no_headroom"
            } else {
                "empty"
            }
        } else {
            "claimed"
        };
        metrics::global().record_worker_launch_claim(claim_outcome);
        for item in &batch.launches {
            if item.previous_state != item.launch.state {
                metrics::global().record_worker_launch_transition(
                    item.previous_state.as_str(),
                    item.launch.state.as_str(),
                );
            }
        }
        if let Some(first) = batch.launches.first() {
            log.workspace_id = Some(first.launch.workspace_id.clone());
            log.environment_id = Some(first.launch.environment_id.clone());
            log.launch_request_id = Some(first.launch.launch_request_id.clone());
            log.lease_generation = Some(first.launch.lease_generation);
        }
        Ok(support::claims_response(&batch))
    }
    .await;
    finish(context.operation, result, log)
}

/// `POST /internal/launcher/launches/{launch_request_id}/reports`
pub(crate) async fn reports(
    State(state): State<AppState>,
    Extension(context): Extension<LauncherContext>,
    Path(launch_request_id): Path<String>,
    body: Bytes,
) -> Response {
    let mut log = LauncherLog::with_launch_id(&launch_request_id);
    let parsed = parse_report_body(&body);
    let event_label = match &parsed {
        Ok(request) => request.event.as_str(),
        Err(_) => "invalid",
    };
    let result = match parsed {
        Err(failure) => Err(failure),
        Ok(request) => {
            let backoff = state.worker_launch.backoff();
            match state
                .store
                .report_worker_launch(ReportWorkerLaunch {
                    launcher_id: &context.launcher_id,
                    launch_request_id: &launch_request_id,
                    lease_token: &request.lease_token,
                    event: request.event,
                    worker_id: request.worker_id.as_deref(),
                    provider_ref: request.provider_ref.as_deref(),
                    error_code: request.error_code.as_deref(),
                    error_message: request.error_message.as_deref(),
                    backoff: &backoff,
                    lease_ttl_seconds: state.worker_launch.lease_seconds,
                })
                .await
            {
                Ok(report) => {
                    if report.previous_state != report.launch.state {
                        metrics::global().record_worker_launch_transition(
                            report.previous_state.as_str(),
                            report.launch.state.as_str(),
                        );
                    }
                    if let Some(backoff_ms) = report.backoff_ms {
                        metrics::global()
                            .observe_worker_launch_backoff_seconds(backoff_ms as f64 / 1000.0);
                    }
                    log.workspace_id = Some(report.launch.workspace_id.clone());
                    log.environment_id = Some(report.launch.environment_id.clone());
                    log.launch_request_id = Some(report.launch.launch_request_id.clone());
                    log.lease_generation = Some(report.launch.lease_generation);
                    Ok(support::report_response(&report))
                }
                Err(error) => Err(map_launcher_store_error(error)),
            }
        }
    };
    let outcome = match &result {
        Ok(_) => "accepted",
        Err(ApiFailure(error)) => launcher_error_outcome(error),
    };
    metrics::global().record_worker_launch_report(event_label, outcome);
    finish(context.operation, result, log)
}

/// `POST /internal/launcher/launches/{launch_request_id}/credentials`
pub(crate) async fn credentials(
    State(state): State<AppState>,
    Extension(context): Extension<LauncherContext>,
    Path(launch_request_id): Path<String>,
    body: Bytes,
) -> Response {
    let mut log = LauncherLog::with_launch_id(&launch_request_id);
    let parsed = parse_credentials_body(&body);
    let result = match parsed {
        Err(failure) => Err(failure),
        Ok(request) => {
            let _ = request.worker_id;
            match state
                .store
                .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                    launcher_id: &context.launcher_id,
                    launch_request_id: &launch_request_id,
                    lease_token: &request.lease_token,
                    rotate: request.rotate,
                })
                .await
            {
                Ok(issued) => {
                    log.workspace_id = Some(issued.workspace_id.clone());
                    log.environment_id = Some(issued.environment_id.clone());
                    log.launch_request_id = Some(issued.launch_request_id.clone());
                    metrics::global().record_worker_launch_credential("issue");
                    if issued.revoked_credential_id.is_some() {
                        metrics::global().record_worker_launch_credential("revoke");
                    }
                    Ok(support::credential_response(issued))
                }
                Err(error) => Err(map_launcher_store_error(error)),
            }
        }
    };
    finish(context.operation, result, log)
}

/// `GET /internal/launcher/snapshot`
pub(crate) async fn snapshot(
    State(state): State<AppState>,
    Extension(context): Extension<LauncherContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> Response {
    let mut log = LauncherLog::default();
    let result = async {
        let (limit, cursor) = parse_snapshot_query(&query)?;
        let snapshot = state
            .store
            .worker_launch_snapshot(WorkerLaunchSnapshotQuery {
                launcher_id: &context.launcher_id,
                limit,
                cursor: cursor.as_ref(),
            })
            .await
            .map_err(map_launcher_store_error)?;
        if let Some(first) = snapshot.launches.first() {
            log.workspace_id = Some(first.workspace_id.clone());
            log.environment_id = Some(first.environment_id.clone());
            log.launch_request_id = Some(first.launch_request_id.clone());
        }
        Ok(support::snapshot_response(snapshot))
    }
    .await;
    finish(context.operation, result, log)
}

/// Catch-all registered for unmatched `/internal/launcher/**` paths.
///
/// `launcher_pipeline` rejects unknown method/path pairs before routing, so
/// normal traffic never reaches this handler; the explicit catch-all keeps the
/// unknown-path route inside the no-store launcher layer if router composition
/// changes.
pub(crate) async fn not_found() -> Response {
    error_response(&ApiError::NotFound("route not found".to_owned()))
}
