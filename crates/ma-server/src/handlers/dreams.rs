// SPDX-License-Identifier: Apache-2.0

//! Dream create/list/get/cancel/archive endpoints.

use axum::Json;
use axum::extract::{Path, State};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateDreamRequest, DreamError, DreamInput, DreamListResponse, DreamModelConfig, DreamOutput,
    DreamResponse, DreamStatus, DreamType, DreamUsage,
};
use ma_domain::authorization::ResourceType;
use ma_store::dreams::{DreamListFilters, DreamRow, NewDream};
use serde_json::json;

use crate::authz::{PrivacyRead, PrivacyWrite};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{
    decode_composite_cursor, page_limit, parse_bool_param, parse_timestamp_param,
    split_composite_page,
};
use crate::state::AppState;

fn invalid(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn render_dream(row: &DreamRow) -> ApiResult<DreamResponse> {
    let stored_error = |message: &str| ApiFailure(ApiError::Api(message.to_owned()));
    let status = DreamStatus::parse(&row.status)
        .ok_or_else(|| stored_error("stored dream status is invalid"))?;
    let inputs = serde_json::from_value::<Vec<DreamInput>>(row.inputs.clone())
        .map_err(|_| stored_error("stored dream inputs are invalid"))?;
    let outputs = serde_json::from_value::<Vec<DreamOutput>>(row.outputs.clone())
        .map_err(|_| stored_error("stored dream outputs are invalid"))?;
    let model = serde_json::from_value::<DreamModelConfig>(row.model.clone())
        .map_err(|_| stored_error("stored dream model is invalid"))?;
    let usage = serde_json::from_value::<DreamUsage>(row.usage.clone())
        .map_err(|_| stored_error("stored dream usage is invalid"))?;
    let error = row
        .error
        .as_ref()
        .map(|value| {
            serde_json::from_value::<DreamError>(value.clone())
                .map_err(|_| stored_error("stored dream error is invalid"))
        })
        .transpose()?;
    Ok(DreamResponse {
        kind: DreamType::Dream,
        id: row.id.clone(),
        inputs,
        outputs,
        status,
        created_at: format_timestamp(row.created_at),
        ended_at: row.ended_at.map(format_timestamp),
        archived_at: row.archived_at.map(format_timestamp),
        error,
        model,
        instructions: row.instructions.clone(),
        session_id: row.session_id.clone(),
        usage,
    })
}

/// Collects the resource references a Dream request points at, in request order.
pub(crate) fn dream_input_references(inputs: &[DreamInput]) -> Vec<(ResourceType, String)> {
    let mut references = Vec::new();
    for input in inputs {
        match input {
            DreamInput::MemoryStore { memory_store_id } => {
                references.push((ResourceType::MemoryStore, memory_store_id.clone()));
            }
            DreamInput::Sessions { session_ids } => references.extend(
                session_ids
                    .iter()
                    .map(|session_id| (ResourceType::Session, session_id.clone())),
            ),
        }
    }
    references
}

/// `POST /v1/dreams`
pub(crate) async fn create(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    ApiJson(request): ApiJson<CreateDreamRequest>,
) -> ApiResult<Json<DreamResponse>> {
    let validated = request.validate()?;
    let references = dream_input_references(&validated.inputs);
    let references: Vec<(ResourceType, &str)> = references
        .iter()
        .map(|(resource_type, id)| (*resource_type, id.as_str()))
        .collect();
    let inputs = serde_json::to_value(&validated.inputs)
        .map_err(|_| ApiFailure(ApiError::Api("failed to encode dream inputs".to_owned())))?;
    let model = serde_json::to_value(&validated.model)
        .map_err(|_| ApiFailure(ApiError::Api("failed to encode dream model".to_owned())))?;
    let input = NewDream {
        inputs,
        model,
        instructions: validated.instructions,
    };
    let access = caller.access();
    let row = state
        .store
        .authorized_create_dream(
            &access,
            &new_id(IdPrefix::Dream),
            &input,
            &references,
            caller.attribution(),
        )
        .await?;
    Ok(Json(render_dream(&row)?))
}

/// `GET /v1/dreams`
pub(crate) async fn list(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<DreamListResponse>> {
    let mut limit = None;
    let mut page = None;
    let mut filters = DreamListFilters::default();
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<u32>().map_err(|_| invalid("invalid limit"))?;
                if parsed == 0 {
                    return Err(invalid("limit must be at least 1"));
                }
                limit = Some(parsed);
            }
            "page" => page = Some(value),
            "beta" => {}
            "include_archived" => {
                filters.include_archived = parse_bool_param(&value, "include_archived")?;
            }
            "statuses[]" => {
                if value.is_empty() {
                    continue;
                }
                if DreamStatus::parse(&value).is_none() {
                    return Err(invalid(format!("invalid status filter {value:?}")));
                }
                filters.statuses.push(value);
            }
            "created_at[gt]" => filters.created_gt = Some(parse_timestamp_param(&value)?),
            "created_at[lt]" => filters.created_lt = Some(parse_timestamp_param(&value)?),
            other => return Err(invalid(format!("unknown query parameter {other:?}"))),
        }
    }
    let limit = page_limit(limit);
    let (after_created_at, after_id) = decode_composite_cursor(page.as_deref())?;
    filters.after_created_at = after_created_at;
    filters.after_id = after_id;
    let audit_details = caller.is_owner_scoped().then(|| {
        json!({
            "operation": "list",
            "include_archived": filters.include_archived,
            "statuses": filters.statuses,
            "created_gt": filters.created_gt.map(format_timestamp),
            "created_lt": filters.created_lt.map(format_timestamp),
            "after_created_at": filters.after_created_at.map(format_timestamp),
            "after_id": filters.after_id,
            "limit": limit,
        })
    });
    let access = caller.access();
    let rows = state
        .store
        .authorized_list_dreams(&access, &filters, limit + 1, audit_details.as_ref())
        .await?;
    let (rows, next_page) =
        split_composite_page(rows, limit, |row| (row.created_at, row.id.as_str()));
    let data = rows
        .iter()
        .map(render_dream)
        .collect::<ApiResult<Vec<_>>>()?;
    Ok(Json(DreamListResponse { data, next_page }))
}

/// `GET /v1/dreams/{dream_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    Path(dream_id): Path<String>,
) -> ApiResult<Json<DreamResponse>> {
    let access = caller.access();
    let row = state.store.authorized_get_dream(&access, &dream_id).await?;
    Ok(Json(render_dream(&row)?))
}

/// `POST /v1/dreams/{dream_id}/cancel`
pub(crate) async fn cancel(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(dream_id): Path<String>,
) -> ApiResult<Json<DreamResponse>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_cancel_dream(&access, &dream_id)
        .await?;
    Ok(Json(render_dream(&row)?))
}

/// `POST /v1/dreams/{dream_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(dream_id): Path<String>,
) -> ApiResult<Json<DreamResponse>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_archive_dream(&access, &dream_id)
        .await?;
    Ok(Json(render_dream(&row)?))
}
