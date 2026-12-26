// SPDX-License-Identifier: Apache-2.0

//! Memory store, memory, and version endpoints.

use axum::Json;
use axum::extract::State;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{CreateMemoryStoreRequest, ListParams};
use serde_json::{Value, json};

use crate::authz::{PrivacyRead, PrivacyWrite};
use crate::error::ApiResult;
use crate::extract::{ApiJson, ApiQuery};
use crate::handlers::{list_body, page_limit, parse_timestamp_param, split_page};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

mod memories;
mod params;
mod stores;

pub(crate) use memories::{
    create_memory, delete_memory, get_memory, get_version, list_memories, list_versions,
    redact_version, update_memory,
};
pub(crate) use stores::{archive_store, delete_store, get_store, update_store};

/// `POST /v1/memory_stores`
pub(crate) async fn create_store(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    ApiJson(request): ApiJson<CreateMemoryStoreRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let metadata = Value::Object(request.metadata);
    let row = state
        .store
        .create_memory_store(
            &new_id(IdPrefix::MemoryStore),
            caller.workspace_id(),
            &request.name,
            &request.description,
            &metadata,
            caller.attribution(),
        )
        .await?;
    Ok(Json(render::memory_store(&row)))
}

/// `GET /v1/memory_stores`
pub(crate) async fn list_stores(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    ApiQuery(params): ApiQuery<ListParams>,
) -> ApiResult<Json<Value>> {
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
    let include_archived = params.include_archived.unwrap_or(false);
    let audit_details = caller.is_owner_scoped().then(|| {
        json!({
            "operation": "list",
            "include_archived": include_archived,
            "after_id": after,
            "created_gte": created_gte.map(ma_api::format_timestamp),
            "created_lte": created_lte.map(ma_api::format_timestamp),
            "limit": limit,
        })
    });
    let access = caller.access();
    let rows = state
        .store
        .authorized_list_memory_stores(
            &access,
            include_archived,
            after.as_deref(),
            created_gte,
            created_lte,
            limit + 1,
            audit_details.as_ref(),
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::memory_store).collect();
    Ok(Json(list_body(data, next_page)))
}
