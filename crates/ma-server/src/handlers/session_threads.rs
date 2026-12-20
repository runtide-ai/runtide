// SPDX-License-Identifier: Apache-2.0

//! Session thread list/get/archive, thread events, and thread stream endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderMap;
use axum::response::Response;
use ma_api::ApiError;
use ma_domain::AuthContext;
use serde_json::Value;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiRawQuery;
use crate::handlers::session_events::resolve_stream_cursor;
use crate::handlers::{
    actor, list_body_nullable_next, parse_limit_page, require_read, require_write,
};
use crate::middleware::encode_page_cursor;
use crate::render;
use crate::state::{AppState, ShutdownSignal};
use ma_store::work::SessionFence;

/// `GET /v1/sessions/{session_id}/threads`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(session_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let (limit, after) = parse_limit_page(&query)?;
    let mut rows = state
        .store
        .list_session_threads(
            context.workspace_id.as_str(),
            &session_id,
            after.as_deref(),
            limit + 1,
        )
        .await?;
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let next_page = if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        rows.last()
            .map(|row| encode_page_cursor(&ma_store::sessions::thread_cursor_key(row)))
    } else {
        None
    };
    let data = rows.iter().map(render::session_thread).collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/sessions/{session_id}/threads/{thread_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((session_id, thread_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_session_thread(context.workspace_id.as_str(), &session_id, &thread_id)
        .await?;
    Ok(Json(render::session_thread(&row)))
}

/// `POST /v1/sessions/{session_id}/threads/{thread_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((session_id, thread_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .archive_session_thread(
            context.workspace_id.as_str(),
            &session_id,
            &thread_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::session_thread(&row)))
}

/// `GET /v1/sessions/{session_id}/threads/{thread_id}/events`
pub(crate) async fn list_events(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((session_id, thread_id)): Path<(String, String)>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let (limit, after) = parse_limit_page(&query)?;
    let after_seq =
        match after {
            None => None,
            Some(raw) => Some(raw.parse::<i64>().map_err(|_| {
                ApiFailure(ApiError::InvalidRequest("invalid page cursor".to_owned()))
            })?),
        };
    let mut rows = state
        .store
        .list_session_events(
            context.workspace_id.as_str(),
            &session_id,
            Some(&thread_id),
            after_seq,
            "asc",
            &[],
            None,
            None,
            None,
            None,
            limit + 1,
        )
        .await?;
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let next_page = if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        rows.last()
            .map(|row| encode_page_cursor(&row.seq.to_string()))
    } else {
        None
    };
    let data: Vec<Value> = rows.iter().map(render::session_event).collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/sessions/{session_id}/threads/{thread_id}/stream`
pub(crate) async fn stream(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Extension(shutdown): Extension<ShutdownSignal>,
    Path((session_id, thread_id)): Path<(String, String)>,
    headers: HeaderMap,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Response> {
    require_read(&context)?;
    let after_seq = resolve_stream_cursor(
        &state,
        context.workspace_id.as_str(),
        &session_id,
        Some(&thread_id),
        &headers,
        &query,
    )
    .await?;
    let requested_event_deltas = super::sse::requested_event_deltas(&query);
    let fence = SessionFence::from_auth(&context);
    super::sse::stream_response_ready(
        state.clone(),
        context.workspace_id.to_string(),
        session_id,
        Some(thread_id),
        after_seq,
        fence,
        requested_event_deltas,
        shutdown,
    )
    .await
}
