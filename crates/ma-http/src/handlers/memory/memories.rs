// SPDX-License-Identifier: Apache-2.0

//! Memory and memory-version endpoints.

use axum::Json;
use axum::extract::{Path, State};
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateMemoryRequest, UpdateMemoryRequest, validate_content_sha256, validate_memory_path_prefix,
};
use serde_json::{Value, json};

use super::params::{
    DeleteMemoryParams, MemoryListParams, MemoryVersionListParams, MemoryViewParams,
    apply_memory_view, memory_list_limit, parse_memory_list_view, parse_memory_view,
};
use crate::authz::{ScopedRead, ScopedWrite};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiQuery};
use crate::handlers::{list_body, parse_timestamp_param, split_page};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

/// `POST /v1/memory_stores/{memory_store_id}/memories`
pub(crate) async fn create_memory(
    State(state): State<AppState>,
    ScopedWrite(caller): ScopedWrite,
    Path(store_id): Path<String>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
    ApiJson(request): ApiJson<CreateMemoryRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let view = parse_memory_view(params.view.as_deref())?;
    let fence = caller.fence();
    let memory_id = new_id(IdPrefix::Memory);
    let version_id = new_id(IdPrefix::MemoryVersion);
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_create_memory(
                    &access,
                    &memory_id,
                    &version_id,
                    &store_id,
                    &request.path,
                    &request.content,
                    fence.as_ref(),
                )
                .await?
        }
        None => {
            state
                .store
                .create_memory(
                    &memory_id,
                    &version_id,
                    caller.workspace_id(),
                    &store_id,
                    &request.path,
                    &request.content,
                    &caller.actor(),
                    fence.as_ref(),
                )
                .await?
        }
    };
    Ok(Json(apply_memory_view(render::memory(&row), view)))
}

/// `GET /v1/memory_stores/{memory_store_id}/memories`
pub(crate) async fn list_memories(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(store_id): Path<String>,
    ApiQuery(params): ApiQuery<MemoryListParams>,
) -> ApiResult<Json<Value>> {
    if params.depth.is_some() {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "depth filters are not supported".to_owned(),
        )));
    }
    if let Some(prefix) = params.path_prefix.as_deref() {
        validate_memory_path_prefix(prefix)?;
    }
    let view = parse_memory_list_view(params.view.as_deref())?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = memory_list_limit(params.limit, view);
    let rows = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_list_memories(
                    &access,
                    &store_id,
                    params.path_prefix.as_deref(),
                    after.as_deref(),
                    limit + 1,
                )
                .await?
        }
        None => {
            state
                .store
                .list_memories(
                    caller.workspace_id(),
                    &store_id,
                    params.path_prefix.as_deref(),
                    after.as_deref(),
                    limit + 1,
                )
                .await?
        }
    };
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows
        .iter()
        .map(|row| apply_memory_view(render::memory(row), view))
        .collect();
    Ok(Json(list_body(data, next_page)))
}

/// `GET /v1/memory_stores/{memory_store_id}/memories/{memory_id}`
pub(crate) async fn get_memory(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path((store_id, memory_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
) -> ApiResult<Json<Value>> {
    let view = parse_memory_view(params.view.as_deref())?;
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_get_memory(&access, &store_id, &memory_id)
                .await?
        }
        None => {
            state
                .store
                .get_memory(caller.workspace_id(), &store_id, &memory_id)
                .await?
        }
    };
    Ok(Json(apply_memory_view(render::memory(&row), view)))
}

/// `POST /v1/memory_stores/{memory_store_id}/memories/{memory_id}`
pub(crate) async fn update_memory(
    State(state): State<AppState>,
    ScopedWrite(caller): ScopedWrite,
    Path((store_id, memory_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
    ApiJson(request): ApiJson<UpdateMemoryRequest>,
) -> ApiResult<Json<Value>> {
    let view = parse_memory_view(params.view.as_deref())?;
    let precondition = request.validate()?;
    let fence = caller.fence();
    let version_id = new_id(IdPrefix::MemoryVersion);
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_update_memory(
                    &access,
                    &store_id,
                    &memory_id,
                    &version_id,
                    request.content,
                    request.path,
                    precondition,
                    fence.as_ref(),
                )
                .await?
        }
        None => {
            state
                .store
                .update_memory(
                    caller.workspace_id(),
                    &store_id,
                    &memory_id,
                    &version_id,
                    request.content,
                    request.path,
                    precondition,
                    &caller.actor(),
                    fence.as_ref(),
                )
                .await?
        }
    };
    Ok(Json(apply_memory_view(render::memory(&row), view)))
}

/// `DELETE /v1/memory_stores/{memory_store_id}/memories/{memory_id}`
pub(crate) async fn delete_memory(
    State(state): State<AppState>,
    ScopedWrite(caller): ScopedWrite,
    Path((store_id, memory_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<DeleteMemoryParams>,
) -> ApiResult<Json<Value>> {
    if let Some(expected) = params.expected_content_sha256.as_deref() {
        validate_content_sha256(expected)?;
    }
    let fence = caller.fence();
    let version_id = new_id(IdPrefix::MemoryVersion);
    let id = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_delete_memory(
                    &access,
                    &store_id,
                    &memory_id,
                    &version_id,
                    params.expected_content_sha256.as_deref(),
                    fence.as_ref(),
                )
                .await?
        }
        None => {
            state
                .store
                .delete_memory(
                    caller.workspace_id(),
                    &store_id,
                    &memory_id,
                    &version_id,
                    params.expected_content_sha256.as_deref(),
                    &caller.actor(),
                    fence.as_ref(),
                )
                .await?
        }
    };
    Ok(Json(json!({ "type": "memory_deleted", "id": id })))
}

/// `GET /v1/memory_stores/{memory_store_id}/memory_versions`
pub(crate) async fn list_versions(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(store_id): Path<String>,
    ApiQuery(params): ApiQuery<MemoryVersionListParams>,
) -> ApiResult<Json<Value>> {
    let view = parse_memory_list_view(params.view.as_deref())?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = memory_list_limit(params.limit, view);
    let created_gte = params
        .created_at_gte
        .as_deref()
        .map(parse_timestamp_param)
        .transpose()?;
    let created_lte = params
        .created_at_lte
        .as_deref()
        .map(parse_timestamp_param)
        .transpose()?;
    let rows = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_list_memory_versions(
                    &access,
                    &store_id,
                    params.memory_id.as_deref(),
                    after.as_deref(),
                    created_gte,
                    created_lte,
                    limit + 1,
                )
                .await?
        }
        None => {
            state
                .store
                .list_memory_versions(
                    caller.workspace_id(),
                    &store_id,
                    params.memory_id.as_deref(),
                    after.as_deref(),
                    created_gte,
                    created_lte,
                    limit + 1,
                )
                .await?
        }
    };
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows
        .iter()
        .map(|row| apply_memory_view(render::memory_version(row), view))
        .collect();
    Ok(Json(list_body(data, next_page)))
}

/// `GET /v1/memory_stores/{memory_store_id}/memory_versions/{memory_version_id}`
pub(crate) async fn get_version(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path((store_id, version_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
) -> ApiResult<Json<Value>> {
    let view = parse_memory_view(params.view.as_deref())?;
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_get_memory_version(&access, &store_id, &version_id)
                .await?
        }
        None => {
            state
                .store
                .get_memory_version(caller.workspace_id(), &store_id, &version_id)
                .await?
        }
    };
    Ok(Json(apply_memory_view(render::memory_version(&row), view)))
}

/// `POST /v1/memory_stores/{memory_store_id}/memory_versions/{memory_version_id}/redact`
pub(crate) async fn redact_version(
    State(state): State<AppState>,
    ScopedWrite(caller): ScopedWrite,
    Path((store_id, version_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let fence = caller.fence();
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_redact_memory_version(&access, &store_id, &version_id, fence.as_ref())
                .await?
        }
        None => {
            state
                .store
                .redact_memory_version(
                    caller.workspace_id(),
                    &store_id,
                    &version_id,
                    &caller.actor(),
                    fence.as_ref(),
                )
                .await?
        }
    };
    Ok(Json(render::memory_version(&row)))
}
