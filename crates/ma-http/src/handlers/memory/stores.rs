// SPDX-License-Identifier: Apache-2.0

//! Memory store get, update, archive, and delete endpoints.

use axum::Json;
use axum::extract::{Path, State};
use ma_api::resources::UpdateMemoryStoreRequest;
use ma_store::memory::MemoryStoreUpdate;
use serde_json::{Value, json};

use crate::authz::{PrivacyWrite, ScopedRead};
use crate::error::ApiResult;
use crate::extract::ApiJson;
use crate::render;
use crate::state::AppState;

/// `GET /v1/memory_stores/{memory_store_id}`
pub(crate) async fn get_store(
    State(state): State<AppState>,
    ScopedRead(caller): ScopedRead,
    Path(store_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let row = match caller.privacy() {
        Some(privacy) => {
            let access = privacy.resource_access();
            state
                .store
                .authorized_get_memory_store(&access, &store_id)
                .await?
        }
        None => {
            state
                .store
                .get_memory_store(caller.workspace_id(), &store_id)
                .await?
        }
    };
    Ok(Json(render::memory_store(&row)))
}

/// `POST /v1/memory_stores/{memory_store_id}`
pub(crate) async fn update_store(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(store_id): Path<String>,
    ApiJson(request): ApiJson<UpdateMemoryStoreRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let update = MemoryStoreUpdate {
        name: request.name,
        description: request.description,
        metadata: request.metadata,
    };
    let access = caller.access();
    let row = state
        .store
        .authorized_update_memory_store(&access, &store_id, update)
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `POST /v1/memory_stores/{memory_store_id}/archive`
pub(crate) async fn archive_store(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(store_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_archive_memory_store(&access, &store_id)
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `DELETE /v1/memory_stores/{memory_store_id}`
pub(crate) async fn delete_store(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(store_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let id = state
        .store
        .authorized_delete_memory_store(&access, &store_id)
        .await?;
    Ok(Json(json!({ "type": "memory_store_deleted", "id": id })))
}
