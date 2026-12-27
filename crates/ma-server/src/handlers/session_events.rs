// SPDX-License-Identifier: Apache-2.0

//! Session event send, list, and SSE stream endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::HeaderMap;
use axum::response::Response;
use ma_api::error::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::format_timestamp;
use ma_api::sessions::{ParsedEvent, SendEventsRequest, parse_send_events};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::authz::{ScopedRead, ScopedWrite};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{page_limit, parse_timestamp_param};
use crate::middleware::{decode_cursor, encode_page_cursor};
use crate::render;
use crate::state::{AppState, ShutdownSignal};

/// Materializes a validated event into its stored wire payload.
pub(crate) fn materialize_event(
    parsed: &ParsedEvent,
    id: String,
    accepted_at: &str,
) -> NewSessionEvent {
    let mut map = parsed.params.clone();
    map.insert("id".to_owned(), Value::String(id.clone()));
    map.insert(
        "processed_at".to_owned(),
        Value::String(accepted_at.to_owned()),
    );
    let mut outcome = None;
    if parsed.event_type == "user.define_outcome" {
        let outcome_id = new_id(IdPrefix::Outcome);
        map.insert("outcome_id".to_owned(), Value::String(outcome_id.clone()));
        if !map.contains_key("max_iterations") {
            map.insert("max_iterations".to_owned(), Value::Null);
        }
        let description = map.get("description").cloned().unwrap_or(Value::Null);
        outcome = Some(json!({
            "type": "outcome_evaluation",
            "outcome_id": outcome_id,
            "description": description,
            "result": "pending",
            "iteration": 0,
            "completed_at": null,
            "explanation": null,
        }));
    }
    let thread_id = map
        .get("session_thread_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    NewSessionEvent {
        id,
        event_type: parsed.event_type.clone(),
        payload: Value::Object(map),
        thread_id,
        outcome,
    }
}

pub(crate) fn event_id_for(
    parsed: &ParsedEvent,
    workspace_id: &str,
    session_id: &str,
    idempotency_key: Option<&str>,
    index: usize,
) -> String {
    if let Some(id) = &parsed.id {
        return id.clone();
    }
    if let Some(key) = idempotency_key {
        let mut hasher = Sha256::new();
        hasher.update(workspace_id.as_bytes());
        hasher.update(b"\n");
        hasher.update(session_id.as_bytes());
        hasher.update(b"\n");
        hasher.update(key.as_bytes());
        hasher.update(b"\n");
        hasher.update(index.to_string().as_bytes());
        let digest = hex::encode(hasher.finalize());
        return format!("sevt_{}", &digest[..32]);
    }
    new_id(IdPrefix::Event)
}

/// `POST /v1/sessions/{session_id}/events`
pub(crate) async fn send(
    State(state): State<AppState>,
    ScopedWrite(caller): ScopedWrite,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    ApiJson(request): ApiJson<SendEventsRequest>,
) -> ApiResult<Json<Value>> {
    let parsed = parse_send_events(&request)?;
    if matches!(
        caller.auth.principal,
        ma_domain::Principal::SessionClaim { .. }
    ) && let Some(event) = parsed.iter().find(|event| {
        !matches!(
            event.event_type.as_str(),
            "user.tool_result" | "user.custom_tool_result"
        )
    }) {
        return Err(ApiFailure(ApiError::Permission(format!(
            "session token cannot send {} events",
            event.event_type
        ))));
    }
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let accepted_at = format_timestamp(OffsetDateTime::now_utc());
    let events: Vec<NewSessionEvent> = parsed
        .iter()
        .enumerate()
        .map(|(index, event)| {
            let id = event_id_for(
                event,
                caller.workspace_id(),
                &session_id,
                idempotency_key,
                index,
            );
            materialize_event(event, id, &accepted_at)
        })
        .collect();
    let fence = caller.fence();
    let append_started = std::time::Instant::now();
    let rows = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_append_events(&access, &session_id, &events, None, fence.as_ref())
                .await?
        }
        None => {
            state
                .store
                .append_events(
                    caller.workspace_id(),
                    &session_id,
                    &events,
                    None,
                    fence.as_ref(),
                    &caller.actor(),
                )
                .await?
        }
    };
    crate::metrics::global().record_event_append(events.len() as u64, append_started.elapsed());
    state.session_fanout.publish_committed(&session_id, &rows);
    let data: Vec<Value> = rows.iter().map(render::session_event).collect();
    Ok(Json(json!({ "data": data })))
}

/// `GET /v1/sessions/{session_id}/events`
pub(crate) async fn list(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(session_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let mut limit: Option<u32> = None;
    let mut page: Option<String> = None;
    let mut order = "asc".to_owned();
    let mut types: Vec<String> = Vec::new();
    let mut created_gte = None;
    let mut created_gt = None;
    let mut created_lte = None;
    let mut created_lt = None;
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
            "page" => page = Some(value),
            "beta" => {}
            "order" => {
                if !matches!(value.as_str(), "asc" | "desc") {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "order must be asc or desc".to_owned(),
                    )));
                }
                order = value;
            }
            "types[]" => types.push(value),
            "created_at[gte]" => created_gte = Some(parse_timestamp_param(&value)?),
            "created_at[gt]" => created_gt = Some(parse_timestamp_param(&value)?),
            "created_at[lte]" => created_lte = Some(parse_timestamp_param(&value)?),
            "created_at[lt]" => created_lt = Some(parse_timestamp_param(&value)?),
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    let limit = page_limit(limit);
    let after_seq =
        match decode_cursor(page.as_deref())? {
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
                    None,
                    after_seq,
                    &order,
                    &types,
                    created_gte,
                    created_gt,
                    created_lte,
                    created_lt,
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
                    None,
                    after_seq,
                    &order,
                    &types,
                    created_gte,
                    created_gt,
                    created_lte,
                    created_lt,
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
    Ok(Json(super::list_body_nullable_next(data, next_page)))
}

/// Resolves the replay cursor for a stream request.
pub(super) fn stream_after_seq(
    last_event_id: Option<&str>,
    query: &[(String, String)],
) -> Result<Option<i64>, ApiFailure> {
    let mut replay = false;
    for (key, value) in query {
        match key.as_str() {
            "replay" => match value.as_str() {
                "1" | "true" => replay = true,
                "0" | "false" => replay = false,
                _ => {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "replay must be 1 or 0".to_owned(),
                    )));
                }
            },
            "beta" => {}
            "event_deltas[]" => {
                if !matches!(
                    value.as_str(),
                    "agent.message"
                        | "agent.thinking"
                        | ma_harness::events::RUNTIDE_THINKING_EVENT_TYPE
                ) {
                    return Err(ApiFailure(ApiError::InvalidRequest(format!(
                        "unsupported event_deltas value {value:?}"
                    ))));
                }
            }
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    if let Some(raw) = last_event_id {
        let parsed = raw.trim().parse::<i64>().map_err(|_| {
            ApiFailure(ApiError::InvalidRequest(
                "Last-Event-ID must be a non-negative integer".to_owned(),
            ))
        })?;
        if parsed < 0 {
            return Err(ApiFailure(ApiError::InvalidRequest(
                "Last-Event-ID must be a non-negative integer".to_owned(),
            )));
        }
        return Ok(Some(parsed));
    }
    if replay {
        return Ok(Some(0));
    }
    Ok(None)
}

/// Resolves stream cursor, defaulting to tailing after the current max sequence.
pub(crate) async fn resolve_stream_cursor(
    state: &AppState,
    workspace_id: &str,
    session_id: &str,
    thread_id: Option<&str>,
    headers: &HeaderMap,
    query: &[(String, String)],
) -> ApiResult<i64> {
    let header = headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok());
    if let Some(seq) = stream_after_seq(header, query)? {
        // Ensure the session/thread exists even when replaying from the start.
        let _ = state
            .store
            .max_session_event_seq(workspace_id, session_id, thread_id)
            .await?;
        return Ok(seq);
    }
    Ok(state
        .store
        .max_session_event_seq(workspace_id, session_id, thread_id)
        .await?)
}

/// `GET /v1/sessions/{session_id}/events/stream`
pub(crate) async fn stream(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Extension(shutdown): Extension<ShutdownSignal>,
    Path(session_id): Path<String>,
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
        None,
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
        None,
        after_seq,
        fence,
        requested_event_deltas,
        shutdown,
    )
    .await
}
