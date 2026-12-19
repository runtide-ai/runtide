// SPDX-License-Identifier: Apache-2.0

//! Dream create/list/get/cancel/archive endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateDreamRequest, DreamError, DreamInput, DreamListResponse, DreamModelConfig, DreamOutput,
    DreamResponse, DreamStatus, DreamType, DreamUsage,
};
use ma_domain::AuthContext;
use ma_store::dreams::{DreamListFilters, DreamRow, NewDream};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{
    actor, decode_composite_cursor, page_limit, parse_bool_param, parse_timestamp_param,
    require_read, require_write, split_composite_page,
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

async fn validate_dream_references(
    state: &AppState,
    workspace_id: &str,
    inputs: &[DreamInput],
) -> ApiResult<()> {
    for input in inputs {
        match input {
            DreamInput::MemoryStore { memory_store_id } => {
                let row = state
                    .store
                    .get_memory_store(workspace_id, memory_store_id)
                    .await?;
                if row.archived_at.is_some() {
                    return Err(invalid(format!(
                        "memory store {memory_store_id} is archived"
                    )));
                }
            }
            DreamInput::Sessions { session_ids } => {
                for session_id in session_ids {
                    let _ = state.store.get_session(workspace_id, session_id).await?;
                }
            }
        }
    }
    Ok(())
}

/// `POST /v1/dreams`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateDreamRequest>,
) -> ApiResult<Json<DreamResponse>> {
    require_write(&context)?;
    let validated = request.validate()?;
    let workspace_id = context.workspace_id.as_str();
    validate_dream_references(&state, workspace_id, &validated.inputs).await?;
    let inputs = serde_json::to_value(&validated.inputs)
        .map_err(|_| ApiFailure(ApiError::Api("failed to encode dream inputs".to_owned())))?;
    let model = serde_json::to_value(&validated.model)
        .map_err(|_| ApiFailure(ApiError::Api("failed to encode dream model".to_owned())))?;
    let input = NewDream {
        inputs,
        model,
        instructions: validated.instructions,
    };
    let row = state
        .store
        .create_dream(
            &new_id(IdPrefix::Dream),
            workspace_id,
            &input,
            &actor(&context),
        )
        .await?;
    Ok(Json(render_dream(&row)?))
}

/// `GET /v1/dreams`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<DreamListResponse>> {
    require_read(&context)?;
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
    let rows = state
        .store
        .list_dreams(context.workspace_id.as_str(), &filters, limit + 1)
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
    Extension(context): Extension<AuthContext>,
    Path(dream_id): Path<String>,
) -> ApiResult<Json<DreamResponse>> {
    require_read(&context)?;
    let row = state
        .store
        .get_dream(context.workspace_id.as_str(), &dream_id)
        .await?;
    Ok(Json(render_dream(&row)?))
}

/// `POST /v1/dreams/{dream_id}/cancel`
pub(crate) async fn cancel(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(dream_id): Path<String>,
) -> ApiResult<Json<DreamResponse>> {
    require_write(&context)?;
    let row = state
        .store
        .cancel_dream(context.workspace_id.as_str(), &dream_id, &actor(&context))
        .await?;
    Ok(Json(render_dream(&row)?))
}

/// `POST /v1/dreams/{dream_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(dream_id): Path<String>,
) -> ApiResult<Json<DreamResponse>> {
    require_write(&context)?;
    let row = state
        .store
        .archive_dream(context.workspace_id.as_str(), &dream_id, &actor(&context))
        .await?;
    Ok(Json(render_dream(&row)?))
}
