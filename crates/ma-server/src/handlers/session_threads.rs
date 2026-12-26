// SPDX-License-Identifier: Apache-2.0

//! Session thread list/get/archive, thread events, and thread stream endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderMap;
use axum::response::Response;
use ma_api::ApiError;
use serde_json::Value;

use crate::authz::{PrivacyWrite, ScopedRead};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiRawQuery;
use crate::handlers::session_events::resolve_stream_cursor;
use crate::handlers::{list_body_nullable_next, page_limit, parse_limit_page};
use crate::middleware::{decode_cursor, encode_page_cursor};
use crate::render;
use crate::state::{AppState, ShutdownSignal};

fn parse_list_threads_query(
    query: &[(String, String)],
) -> Result<(i64, Option<String>, Vec<String>), ApiFailure> {
    let mut limit = None;
    let mut page = None;
    let mut statuses = Vec::new();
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
                limit = Some(parsed);
            }
            "page" => page = Some(value.clone()),
            "beta" => {}
            "statuses[]" => {
                if !matches!(
                    value.as_str(),
                    "running" | "idle" | "rescheduling" | "terminated"
                ) {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "statuses must contain only running, idle, rescheduling, or terminated"
                            .to_owned(),
                    )));
                }
                if !statuses.contains(value) {
                    statuses.push(value.clone());
                }
            }
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    let after = decode_cursor(page.as_deref())?;
    Ok((page_limit(limit), after, statuses))
}

/// `GET /v1/sessions/{session_id}/threads`
pub(crate) async fn list(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(session_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let (limit, after, statuses) = parse_list_threads_query(&query)?;
    let mut rows = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_list_session_threads(
                    &access,
                    &session_id,
                    &statuses,
                    after.as_deref(),
                    limit + 1,
                )
                .await?
        }
        None => {
            state
                .store
                .list_session_threads(
                    caller.workspace_id(),
                    &session_id,
                    &statuses,
                    after.as_deref(),
                    limit + 1,
                )
                .await?
        }
    };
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
    ScopedRead(caller): ScopedRead,
    Path((session_id, thread_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_get_session_thread(&access, &session_id, &thread_id)
                .await?
        }
        None => {
            state
                .store
                .get_session_thread(caller.workspace_id(), &session_id, &thread_id)
                .await?
        }
    };
    Ok(Json(render::session_thread(&row)))
}

/// `POST /v1/sessions/{session_id}/threads/{thread_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path((session_id, thread_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_archive_session_thread(&access, &session_id, &thread_id)
        .await?;
    Ok(Json(render::session_thread(&row)))
}

/// `GET /v1/sessions/{session_id}/threads/{thread_id}/events`
pub(crate) async fn list_events(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path((session_id, thread_id)): Path<(String, String)>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let (limit, after) = parse_limit_page(&query)?;
    let after_seq =
        match after {
            None => None,
            Some(raw) => Some(raw.parse::<i64>().map_err(|_| {
                ApiFailure(ApiError::InvalidRequest("invalid page cursor".to_owned()))
            })?),
        };
    let mut rows = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_list_session_events(
                    &access,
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
                .await?
        }
        None => {
            state
                .store
                .list_session_events(
                    caller.workspace_id(),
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
                .await?
        }
    };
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
    ScopedRead(caller): ScopedRead,
    Extension(shutdown): Extension<ShutdownSignal>,
    Path((session_id, thread_id)): Path<(String, String)>,
    headers: HeaderMap,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Response> {
    if let Some(privacy) = caller.privacy() {
        let access = privacy.resource_access();
        state
            .store
            .authorized_get_session(&access, &session_id)
            .await?;
    }
    let after_seq = resolve_stream_cursor(
        &state,
        caller.workspace_id(),
        &session_id,
        Some(&thread_id),
        &headers,
        &query,
    )
    .await?;
    let requested_event_deltas = super::sse::requested_event_deltas(&query);
    let fence = caller.fence();
    super::sse::stream_response_ready(
        state.clone(),
        caller.workspace_id().to_owned(),
        session_id,
        Some(thread_id),
        after_seq,
        fence,
        requested_event_deltas,
        shutdown,
    )
    .await
}
