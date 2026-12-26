// SPDX-License-Identifier: Apache-2.0

//! Session CRUD and archive endpoints.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{format_timestamp, validate_agent_mcp_references};
use ma_api::sessions::{
    AgentReference, CreateSessionRequest, SendEventsRequest, UpdateSessionRequest,
    parse_agent_reference, parse_send_events,
};
use ma_store::sessions::{
    AgentSelection, NewSession, SessionFilters, SessionUpdate as StoreSessionUpdate,
};
use serde_json::Value;
use time::OffsetDateTime;

use crate::authz::{PrivacyRead, PrivacyWrite, ScopedRead};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::session_events::{event_id_for, materialize_event};
use crate::handlers::session_resources::to_store_input;
use crate::handlers::{list_body_nullable_next, page_limit, parse_timestamp_param, split_page};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

fn parse_bool(value: &str, field: &str) -> Result<bool, ApiFailure> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "{field} must be a boolean"
        )))),
    }
}

async fn validate_agent_override_references(
    state: &AppState,
    workspace_id: &str,
    agent: &AgentReference,
) -> ApiResult<()> {
    let Some(overrides) = agent.overrides.as_ref().and_then(Value::as_object) else {
        return Ok(());
    };
    let override_tools = overrides.get("tools").and_then(Value::as_array);
    let override_servers = overrides.get("mcp_servers").and_then(Value::as_array);
    if override_tools.is_none() && override_servers.is_none() {
        return Ok(());
    }
    if let (Some(tools), Some(servers)) = (override_tools, override_servers) {
        validate_agent_mcp_references(tools, servers)?;
        return Ok(());
    }
    let record = match agent.version {
        Some(version) => {
            state
                .store
                .get_agent_version(workspace_id, &agent.id, version)
                .await?
        }
        None => state.store.get_agent(workspace_id, &agent.id).await?,
    };
    let base_tools = record
        .config
        .get("tools")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let base_servers = record
        .config
        .get("mcp_servers")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let tools = override_tools.cloned().unwrap_or(base_tools);
    let servers = override_servers.cloned().unwrap_or(base_servers);
    validate_agent_mcp_references(&tools, &servers)?;
    Ok(())
}

/// `POST /v1/sessions`
pub(crate) async fn create(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    headers: HeaderMap,
    ApiJson(request): ApiJson<CreateSessionRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let workspace_id = caller.workspace_id();
    let agent = parse_agent_reference(&request.agent)?;
    validate_agent_override_references(&state, workspace_id, &agent).await?;
    let resources: Vec<_> = request
        .resources
        .unwrap_or_default()
        .iter()
        .map(to_store_input)
        .collect();
    let accepted_at = format_timestamp(OffsetDateTime::now_utc());
    let session_id = new_id(IdPrefix::Session);
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let initial_events = match request.initial_events {
        Some(raw) if !raw.is_empty() => {
            let parsed = parse_send_events(&SendEventsRequest { events: raw })?;
            parsed
                .iter()
                .enumerate()
                .map(|(index, event)| {
                    let id = event_id_for(event, workspace_id, &session_id, idempotency_key, index);
                    materialize_event(event, id, &accepted_at)
                })
                .collect()
        }
        _ => Vec::new(),
    };
    let input = NewSession {
        id: session_id,
        primary_thread_id: new_id(IdPrefix::Thread),
        workspace_id: workspace_id.to_owned(),
        agent: AgentSelection {
            id: agent.id,
            version: agent.version,
            overrides: agent.overrides,
        },
        environment_id: request.environment_id,
        deployment_id: None,
        title: request.title,
        metadata: Value::Object(request.metadata.unwrap_or_default()),
        vault_ids: request.vault_ids.unwrap_or_default(),
        resources,
        initial_events,
    };
    let harnesses = &state.harnesses;
    let access = caller.access();
    let row = state
        .store
        .authorized_create_session_with_admission(
            &access,
            &input,
            state.kms.as_ref(),
            caller.attribution(),
            |harness_id, harness_version, snapshot| {
                let driver = harnesses
                    .resolve(harness_id, harness_version)
                    .map_err(|error| error.to_string())?;
                driver
                    .descriptor()
                    .capabilities
                    .validate_session_execution(snapshot)
            },
        )
        .await?;
    let resources = state
        .store
        .authorized_list_all_session_resources(&access, &row.id)
        .await?;
    Ok(Json(render::session(&row, &resources)))
}

/// `GET /v1/sessions`
pub(crate) async fn list(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let mut limit: Option<u32> = None;
    let mut page = None;
    let mut filters = SessionFilters {
        order: "desc".to_owned(),
        ..SessionFilters::default()
    };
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
            "page" => page = Some(value),
            "beta" => {}
            "include_archived" => {
                filters.include_archived = parse_bool(&value, "include_archived")?
            }
            "agent_id" => filters.agent_id = Some(value),
            "agent_version" => {
                let version = value.parse::<i32>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest(
                        "agent_version must be an integer".to_owned(),
                    ))
                })?;
                if version < 1 {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "agent_version must be >= 1".to_owned(),
                    )));
                }
                filters.agent_version = Some(version);
            }
            "memory_store_id" => filters.memory_store_id = Some(value),
            "order" => {
                if !matches!(value.as_str(), "asc" | "desc") {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "order must be asc or desc".to_owned(),
                    )));
                }
                filters.order = value;
            }
            "statuses[]" => {
                if !matches!(
                    value.as_str(),
                    "rescheduling" | "running" | "idle" | "terminated"
                ) {
                    return Err(ApiFailure(ApiError::InvalidRequest(format!(
                        "invalid status filter {value:?}"
                    ))));
                }
                statuses.push(value);
            }
            "created_at[gte]" => filters.created_gte = Some(parse_timestamp_param(&value)?),
            "created_at[gt]" => filters.created_gt = Some(parse_timestamp_param(&value)?),
            "created_at[lte]" => filters.created_lte = Some(parse_timestamp_param(&value)?),
            "created_at[lt]" => filters.created_lt = Some(parse_timestamp_param(&value)?),
            "deployment_id" => filters.deployment_id = Some(value),
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    filters.statuses = statuses;
    filters.after_id = decode_cursor(page.as_deref())?;
    let limit = page_limit(limit);
    let audit_details = caller.is_owner_scoped().then(|| {
        serde_json::json!({
            "operation": "list",
            "include_archived": filters.include_archived,
            "agent_id": filters.agent_id,
            "agent_version": filters.agent_version,
            "deployment_id": filters.deployment_id,
            "memory_store_id": filters.memory_store_id,
            "statuses": filters.statuses,
            "order": filters.order,
            "after_id": filters.after_id,
            "limit": limit,
        })
    });
    let access = caller.access();
    let rows = state
        .store
        .authorized_list_sessions(&access, &filters, limit + 1, audit_details.as_ref())
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let session_ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let mut resources_by_session = state
        .store
        .authorized_list_resources_for_sessions(&access, &session_ids)
        .await?;
    let data = rows
        .iter()
        .map(|row| {
            let resources = resources_by_session.remove(&row.id).unwrap_or_default();
            render::session(row, &resources)
        })
        .collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/sessions/{session_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(session_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let (row, resources) = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            let row = state
                .store
                .authorized_get_session(&access, &session_id)
                .await?;
            let resources = state
                .store
                .authorized_list_all_session_resources(&access, &row.id)
                .await?;
            (row, resources)
        }
        None => {
            let row = state
                .store
                .get_session(caller.workspace_id(), &session_id)
                .await?;
            let resources = state
                .store
                .list_all_session_resources(caller.workspace_id(), &row.id)
                .await?;
            (row, resources)
        }
    };
    Ok(Json(render::session(&row, &resources)))
}

/// `POST /v1/sessions/{session_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(session_id): Path<String>,
    ApiJson(request): ApiJson<UpdateSessionRequest>,
) -> ApiResult<Json<Value>> {
    let validated = request.validate()?;
    let update = StoreSessionUpdate {
        title: validated.title,
        metadata: validated.metadata,
        tools: validated.tools,
        mcp_servers: validated.mcp_servers,
    };
    let access = caller.access();
    let row = state
        .store
        .authorized_update_session(&access, &session_id, &update)
        .await?;
    let resources = state
        .store
        .authorized_list_all_session_resources(&access, &row.id)
        .await?;
    Ok(Json(render::session(&row, &resources)))
}

/// `POST /v1/sessions/{session_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(session_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_archive_session(&access, &session_id)
        .await?;
    let resources = state
        .store
        .authorized_list_all_session_resources(&access, &row.id)
        .await?;
    Ok(Json(render::session(&row, &resources)))
}

/// `DELETE /v1/sessions/{session_id}`
pub(crate) async fn delete(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(session_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let id = state
        .store
        .authorized_delete_session(&access, &session_id)
        .await?;
    Ok(Json(serde_json::json!({
        "type": "session_deleted",
        "id": id,
    })))
}
