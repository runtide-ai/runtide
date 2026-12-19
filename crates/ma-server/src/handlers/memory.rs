// SPDX-License-Identifier: Apache-2.0

//! Memory store, memory, and version endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateMemoryRequest, CreateMemoryStoreRequest, ListParams, UpdateMemoryRequest,
    UpdateMemoryStoreRequest, validate_content_sha256, validate_memory_path_prefix,
};
use ma_domain::AuthContext;
use ma_store::memory::MemoryStoreUpdate;
use ma_store::work::SessionFence;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiQuery};
use crate::handlers::{
    actor, list_body, page_limit, parse_timestamp_param, require_read, require_write, split_page,
};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryListParams {
    limit: Option<u32>,
    page: Option<String>,
    path_prefix: Option<String>,
    depth: Option<i32>,
    view: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryVersionListParams {
    limit: Option<u32>,
    page: Option<String>,
    memory_id: Option<String>,
    view: Option<String>,
    #[serde(default, rename = "created_at[gte]")]
    created_at_gte: Option<String>,
    #[serde(default, rename = "created_at[lte]")]
    created_at_lte: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryViewParams {
    view: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeleteMemoryParams {
    expected_content_sha256: Option<String>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemoryView {
    Basic,
    Full,
}

fn parse_memory_view(view: Option<&str>) -> ApiResult<MemoryView> {
    match view {
        None | Some("full") => Ok(MemoryView::Full),
        Some("basic") => Ok(MemoryView::Basic),
        Some(other) => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "view must be basic or full, got {other:?}"
        )))),
    }
}

fn apply_memory_view(mut value: Value, view: MemoryView) -> Value {
    if view == MemoryView::Basic
        && let Some(object) = value.as_object_mut()
    {
        object.insert("content".to_owned(), Value::Null);
    }
    value
}

/// `POST /v1/memory_stores`
pub(crate) async fn create_store(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateMemoryStoreRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let metadata = Value::Object(request.metadata);
    let row = state
        .store
        .create_memory_store(
            &new_id(IdPrefix::MemoryStore),
            context.workspace_id.as_str(),
            &request.name,
            &request.description,
            &metadata,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `GET /v1/memory_stores`
pub(crate) async fn list_stores(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiQuery(params): ApiQuery<ListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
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
    let rows = state
        .store
        .list_memory_stores(
            context.workspace_id.as_str(),
            params.include_archived.unwrap_or(false),
            after.as_deref(),
            created_gte,
            created_lte,
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::memory_store).collect();
    Ok(Json(list_body(data, next_page)))
}

/// `GET /v1/memory_stores/{memory_store_id}`
pub(crate) async fn get_store(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_memory_store(context.workspace_id.as_str(), &store_id)
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `POST /v1/memory_stores/{memory_store_id}`
pub(crate) async fn update_store(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
    ApiJson(request): ApiJson<UpdateMemoryStoreRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let update = MemoryStoreUpdate {
        name: request.name,
        description: request.description,
        metadata: request.metadata,
    };
    let row = state
        .store
        .update_memory_store(
            context.workspace_id.as_str(),
            &store_id,
            update,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `POST /v1/memory_stores/{memory_store_id}/archive`
pub(crate) async fn archive_store(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .archive_memory_store(context.workspace_id.as_str(), &store_id, &actor(&context))
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `DELETE /v1/memory_stores/{memory_store_id}`
pub(crate) async fn delete_store(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let id = state
        .store
        .delete_memory_store(context.workspace_id.as_str(), &store_id, &actor(&context))
        .await?;
    Ok(Json(json!({ "type": "memory_store_deleted", "id": id })))
}

/// `POST /v1/memory_stores/{memory_store_id}/memories`
pub(crate) async fn create_memory(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
    ApiJson(request): ApiJson<CreateMemoryRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let view = parse_memory_view(params.view.as_deref())?;
    let fence = SessionFence::from_auth(&context);
    let row = state
        .store
        .create_memory(
            &new_id(IdPrefix::Memory),
            &new_id(IdPrefix::MemoryVersion),
            context.workspace_id.as_str(),
            &store_id,
            &request.path,
            &request.content,
            &actor(&context),
            fence.as_ref(),
        )
        .await?;
    Ok(Json(apply_memory_view(render::memory(&row), view)))
}

/// `GET /v1/memory_stores/{memory_store_id}/memories`
pub(crate) async fn list_memories(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
    ApiQuery(params): ApiQuery<MemoryListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    if params.depth.is_some() {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "depth filters are not supported".to_owned(),
        )));
    }
    if let Some(prefix) = params.path_prefix.as_deref() {
        validate_memory_path_prefix(prefix)?;
    }
    let view = parse_memory_view(params.view.as_deref())?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
    let rows = state
        .store
        .list_memories(
            context.workspace_id.as_str(),
            &store_id,
            params.path_prefix.as_deref(),
            after.as_deref(),
            limit + 1,
        )
        .await?;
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
    Extension(context): Extension<AuthContext>,
    Path((store_id, memory_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let view = parse_memory_view(params.view.as_deref())?;
    let row = state
        .store
        .get_memory(context.workspace_id.as_str(), &store_id, &memory_id)
        .await?;
    Ok(Json(apply_memory_view(render::memory(&row), view)))
}

/// `POST /v1/memory_stores/{memory_store_id}/memories/{memory_id}`
pub(crate) async fn update_memory(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((store_id, memory_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
    ApiJson(request): ApiJson<UpdateMemoryRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let view = parse_memory_view(params.view.as_deref())?;
    let precondition = request.validate()?;
    let fence = SessionFence::from_auth(&context);
    let row = state
        .store
        .update_memory(
            context.workspace_id.as_str(),
            &store_id,
            &memory_id,
            &new_id(IdPrefix::MemoryVersion),
            request.content,
            request.path,
            precondition,
            &actor(&context),
            fence.as_ref(),
        )
        .await?;
    Ok(Json(apply_memory_view(render::memory(&row), view)))
}

/// `DELETE /v1/memory_stores/{memory_store_id}/memories/{memory_id}`
pub(crate) async fn delete_memory(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((store_id, memory_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<DeleteMemoryParams>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    if let Some(expected) = params.expected_content_sha256.as_deref() {
        validate_content_sha256(expected)?;
    }
    let fence = SessionFence::from_auth(&context);
    let id = state
        .store
        .delete_memory(
            context.workspace_id.as_str(),
            &store_id,
            &memory_id,
            &new_id(IdPrefix::MemoryVersion),
            params.expected_content_sha256.as_deref(),
            &actor(&context),
            fence.as_ref(),
        )
        .await?;
    Ok(Json(json!({ "type": "memory_deleted", "id": id })))
}

/// `GET /v1/memory_stores/{memory_store_id}/memory_versions`
pub(crate) async fn list_versions(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(store_id): Path<String>,
    ApiQuery(params): ApiQuery<MemoryVersionListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let view = parse_memory_view(params.view.as_deref())?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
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
    let rows = state
        .store
        .list_memory_versions(
            context.workspace_id.as_str(),
            &store_id,
            params.memory_id.as_deref(),
            after.as_deref(),
            created_gte,
            created_lte,
            limit + 1,
        )
        .await?;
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
    Extension(context): Extension<AuthContext>,
    Path((store_id, version_id)): Path<(String, String)>,
    ApiQuery(params): ApiQuery<MemoryViewParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let view = parse_memory_view(params.view.as_deref())?;
    let row = state
        .store
        .get_memory_version(context.workspace_id.as_str(), &store_id, &version_id)
        .await?;
    Ok(Json(apply_memory_view(render::memory_version(&row), view)))
}

/// `POST /v1/memory_stores/{memory_store_id}/memory_versions/{memory_version_id}/redact`
pub(crate) async fn redact_version(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((store_id, version_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let fence = SessionFence::from_auth(&context);
    let row = state
        .store
        .redact_memory_version(
            context.workspace_id.as_str(),
            &store_id,
            &version_id,
            &actor(&context),
            fence.as_ref(),
        )
        .await?;
    Ok(Json(render::memory_version(&row)))
}
