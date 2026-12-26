// SPDX-License-Identifier: Apache-2.0

//! Self-hosted environment work queue endpoints.

use std::time::{Duration, Instant};

use axum::extract::{Extension, Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::get as routing_get;
use axum::{Json, Router};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::work::{WorkStopRequest, WorkUpdateRequest};
use ma_domain::{AuthContext, Scope};
use ma_store::work::{SessionFence, WorkQueueStats};
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{list_body_nullable_next, require_admin, split_page};
use crate::middleware::decode_cursor;
use crate::render as render_projection;
use crate::state::AppState;

fn require_work_read(context: &AuthContext) -> ApiResult<()> {
    if context.has_scope(Scope::EnvironmentWork)
        || context.has_scope(Scope::WorkspaceRead)
        || context.has_scope(Scope::WorkspaceWrite)
    {
        Ok(())
    } else {
        Err(ApiFailure(ApiError::Permission(
            "credential cannot read environment work".to_owned(),
        )))
    }
}

fn require_work_write(context: &AuthContext) -> ApiResult<()> {
    if context.has_scope(Scope::EnvironmentWork) || context.has_scope(Scope::WorkspaceWrite) {
        Ok(())
    } else {
        Err(ApiFailure(ApiError::Permission(
            "credential cannot modify environment work".to_owned(),
        )))
    }
}

fn require_work_control(context: &AuthContext) -> ApiResult<()> {
    if context.has_scope(Scope::EnvironmentWork)
        || context.has_scope(Scope::WorkspaceWrite)
        || (matches!(context.principal, ma_domain::Principal::SessionClaim { .. })
            && context.has_scope(Scope::SessionClaimed))
    {
        Ok(())
    } else {
        Err(ApiFailure(ApiError::Permission(
            "credential cannot control environment work".to_owned(),
        )))
    }
}

fn parse_work_list_query(query: &[(String, String)]) -> ApiResult<(i64, Option<String>)> {
    let mut limit = 20i64;
    let mut page: Option<&str> = None;
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<u32>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest("invalid limit".to_owned()))
                })?;
                if parsed == 0 {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "limit must be at least 1".to_owned(),
                    )));
                }
                limit = i64::from(parsed.min(1000));
            }
            "page" => page = Some(value),
            "beta" => {}
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    Ok((limit, decode_cursor(page)?))
}

async fn list_work_page(
    state: &AppState,
    context: &AuthContext,
    environment_id: &str,
    query: &[(String, String)],
) -> ApiResult<Value> {
    let (limit, after) = parse_work_list_query(query)?;
    let rows = state
        .store
        .list_environment_work(
            context.workspace_id.as_str(),
            environment_id,
            after.as_deref(),
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows
        .iter()
        .map(|row| render_projection::work(row, None))
        .collect();
    Ok(list_body_nullable_next(data, next_page))
}

fn work_stats_body(stats: &WorkQueueStats) -> Value {
    let workers_polling = if stats.workers_total == 0 {
        Value::Null
    } else {
        Value::from(stats.workers_active)
    };
    json!({
        "type": "work_queue_stats",
        "depth": stats.depth,
        "pending": stats.pending,
        "oldest_queued_at": stats.oldest_queued_at.map(format_timestamp),
        "workers_polling": workers_polling,
    })
}

/// `GET /v1/environments/{environment_id}/work`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_work_read(&context)?;
    let body = list_work_page(&state, &context, &environment_id, &query).await?;
    Ok(Json(body))
}

/// `GET /v1/runtide/admin/environments/{environment_id}/work`
pub(crate) async fn admin_list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let body = list_work_page(&state, &context, &environment_id, &query).await?;
    Ok(Json(body))
}

/// `GET /v1/runtide/admin/environments/{environment_id}/work/stats`
pub(crate) async fn admin_stats(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let stats = state
        .store
        .environment_work_stats(context.workspace_id.as_str(), &environment_id)
        .await?;
    Ok(Json(work_stats_body(&stats)))
}

/// Registers the read-only admin work-queue routes.
pub(crate) fn admin_routes() -> Router<AppState> {
    Router::new()
        .route(
            "/runtide/admin/environments/{environment_id}/work",
            routing_get(admin_list),
        )
        .route(
            "/runtide/admin/environments/{environment_id}/work/stats",
            routing_get(admin_stats),
        )
}

/// `GET /v1/environments/{environment_id}/work/stats`
pub(crate) async fn stats(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_work_read(&context)?;
    let stats = state
        .store
        .environment_work_stats(context.workspace_id.as_str(), &environment_id)
        .await?;
    Ok(Json(work_stats_body(&stats)))
}

async fn wait_for_environment_notification(
    receiver: &mut Option<tokio::sync::broadcast::Receiver<String>>,
    environment_id: &str,
) {
    loop {
        let Some(active) = receiver.as_mut() else {
            std::future::pending::<()>().await;
            return;
        };
        match active.recv().await {
            Ok(payload) if payload == environment_id => return,
            Ok(_) => continue,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => return,
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                *receiver = None;
                return;
            }
        }
    }
}

async fn workspace_archived(state: &AppState, workspace_id: &str) -> ApiResult<bool> {
    Ok(state
        .store
        .get_workspace(workspace_id)
        .await?
        .archived_at
        .is_some())
}

/// `GET /v1/environments/{environment_id}/work/poll`
pub(crate) async fn poll(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    headers: HeaderMap,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_work_write(&context)?;
    if workspace_archived(&state, context.workspace_id.as_str()).await? {
        return Ok(Json(Value::Null));
    }
    let mut block_ms = 0i64;
    let mut reclaim_older_than_ms = 5000i64;
    for (key, value) in &query {
        match key.as_str() {
            "beta" => {}
            "block_ms" => {
                block_ms = value.parse::<i64>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest("invalid block_ms".to_owned()))
                })?;
                if !(1..=999).contains(&block_ms) {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "block_ms must be between 1 and 999".to_owned(),
                    )));
                }
            }
            "reclaim_older_than_ms" => {
                reclaim_older_than_ms = value.parse::<i64>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest(
                        "invalid reclaim_older_than_ms".to_owned(),
                    ))
                })?;
                if reclaim_older_than_ms < 1 {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "reclaim_older_than_ms must be at least 1".to_owned(),
                    )));
                }
            }
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    let worker_id = headers
        .get("anthropic-worker-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let header_value = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let environment_key_id = match &context.principal {
        ma_domain::Principal::EnvironmentKey { id } => Some(id.as_str()),
        _ => None,
    };
    let attribution = ma_store::worker_launch::WorkerPollAttribution {
        environment_key_id,
        launch_request_id_header: header_value("x-runtide-launch-request-id"),
        worker_type: header_value("x-runtide-worker-type"),
        sandbox_provider: header_value("x-runtide-sandbox-provider"),
        runtime_version: header_value("x-runtide-runtime-version"),
    };
    let deadline = Instant::now() + Duration::from_millis(u64::try_from(block_ms).unwrap_or(0));
    let mut notifications = if block_ms > 0 {
        state.store.subscribe_environment_work().await.ok()
    } else {
        None
    };
    loop {
        let poll_started = Instant::now();
        let polled = state
            .store
            .poll_environment_work_attributed(
                context.workspace_id.as_str(),
                &environment_id,
                worker_id,
                &attribution,
                reclaim_older_than_ms,
            )
            .await?;
        crate::metrics::global().record_worker_poll(poll_started.elapsed());
        if let Some((row, secret)) = polled {
            return Ok(Json(render_projection::work(&row, Some(&secret))));
        }
        let now = Instant::now();
        if block_ms == 0 || now >= deadline {
            return Ok(Json(Value::Null));
        }
        if workspace_archived(&state, context.workspace_id.as_str()).await? {
            return Ok(Json(Value::Null));
        }
        let remaining = deadline.saturating_duration_since(now);
        let wait = remaining.min(Duration::from_millis(500));
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = wait_for_environment_notification(&mut notifications, &environment_id) => {}
        }
    }
}

/// `POST /v1/environments/{environment_id}/work/{work_id}/ack`
pub(crate) async fn ack(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((environment_id, work_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    require_work_write(&context)?;
    let worker_id = headers
        .get("anthropic-worker-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let row = state
        .store
        .ack_environment_work(
            context.workspace_id.as_str(),
            &environment_id,
            &work_id,
            worker_id,
        )
        .await?;
    Ok(Json(render_projection::work(&row, None)))
}

/// `POST /v1/environments/{environment_id}/work/{work_id}/heartbeat`
pub(crate) async fn heartbeat(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((environment_id, work_id)): Path<(String, String)>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Response> {
    require_work_control(&context)?;
    let mut expected_last_heartbeat: Option<String> = None;
    let mut desired_ttl_seconds: Option<i32> = None;
    for (key, value) in query {
        match key.as_str() {
            "expected_last_heartbeat" => expected_last_heartbeat = Some(value),
            "beta" => {}
            "desired_ttl_seconds" => {
                let parsed = value.parse::<i32>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest(
                        "invalid desired_ttl_seconds".to_owned(),
                    ))
                })?;
                if parsed <= 0 {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "desired_ttl_seconds must be positive".to_owned(),
                    )));
                }
                desired_ttl_seconds = Some(parsed);
            }
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    let fence = SessionFence::from_auth(&context);
    let heartbeat_started = Instant::now();
    let result = state
        .store
        .heartbeat_environment_work(
            context.workspace_id.as_str(),
            &environment_id,
            &work_id,
            expected_last_heartbeat.as_deref(),
            desired_ttl_seconds,
            fence.as_ref(),
        )
        .await?;
    crate::metrics::global().record_worker_heartbeat(heartbeat_started.elapsed());
    Ok(Json(render_projection::work_heartbeat(&result)).into_response())
}

/// `POST /v1/environments/{environment_id}/work/{work_id}/stop`
pub(crate) async fn stop(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((environment_id, work_id)): Path<(String, String)>,
    ApiJson(request): ApiJson<WorkStopRequest>,
) -> ApiResult<Json<Value>> {
    require_work_control(&context)?;
    let fence = SessionFence::from_auth(&context);
    let row = state
        .store
        .stop_environment_work(
            context.workspace_id.as_str(),
            &environment_id,
            &work_id,
            request.force,
            fence.as_ref(),
        )
        .await?;
    Ok(Json(render_projection::work(&row, None)))
}

/// `GET /v1/environments/{environment_id}/work/{work_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((environment_id, work_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_work_read(&context)?;
    let row = state
        .store
        .get_environment_work(context.workspace_id.as_str(), &environment_id, &work_id)
        .await?;
    Ok(Json(render_projection::work(&row, None)))
}

/// `POST /v1/environments/{environment_id}/work/{work_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((environment_id, work_id)): Path<(String, String)>,
    ApiJson(request): ApiJson<WorkUpdateRequest>,
) -> ApiResult<Json<Value>> {
    require_work_write(&context)?;
    let patch = request.validate()?;
    let row = state
        .store
        .update_environment_work(
            context.workspace_id.as_str(),
            &environment_id,
            &work_id,
            &patch,
        )
        .await?;
    Ok(Json(render_projection::work(&row, None)))
}
