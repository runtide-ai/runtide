// SPDX-License-Identifier: Apache-2.0

//! Session resource attach/list/get/update/delete endpoints.

use axum::Json;
use axum::extract::{Path, State};
use ma_api::sessions::{SessionResourceParams, UpdateSessionResourceRequest};
use ma_store::sessions::SessionResourceInput;
use serde_json::{Value, json};

use crate::authz::{PrivacyRead, PrivacyWrite};
use crate::error::ApiResult;
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{list_body_nullable_next, parse_limit_page, split_page};
use crate::render;
use crate::state::AppState;

/// Converts validated wire resource params into store input.
pub(crate) fn to_store_input(params: &SessionResourceParams) -> SessionResourceInput {
    SessionResourceInput {
        kind: params.kind.clone(),
        file_id: params.file_id.clone(),
        mount_path: params.mount_path.clone(),
        memory_store_id: params.memory_store_id.clone(),
        access: params.access.clone(),
        instructions: params.instructions.clone(),
        url: params.url.clone(),
        authorization_token: params.authorization_token.clone(),
        checkout: params.checkout.clone(),
    }
}

/// `GET /v1/sessions/{session_id}/resources`
pub(crate) async fn list(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    Path(session_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let (limit, after) = parse_limit_page(&query)?;
    let access = caller.access();
    let rows = state
        .store
        .authorized_list_session_resources(&access, &session_id, after.as_deref(), limit + 1)
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::session_resource).collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `POST /v1/sessions/{session_id}/resources`
pub(crate) async fn add(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(session_id): Path<String>,
    ApiJson(params): ApiJson<SessionResourceParams>,
) -> ApiResult<Json<Value>> {
    params.validate()?;
    let input = to_store_input(&params);
    let access = caller.access();
    let row = state
        .store
        .authorized_add_session_resource(&access, &session_id, &input, state.kms.as_ref())
        .await?;
    Ok(Json(render::session_resource(&row)))
}

/// `GET /v1/sessions/{session_id}/resources/{resource_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    Path((session_id, resource_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_get_session_resource(&access, &session_id, &resource_id)
        .await?;
    Ok(Json(render::session_resource(&row)))
}

/// `POST /v1/sessions/{session_id}/resources/{resource_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path((session_id, resource_id)): Path<(String, String)>,
    ApiJson(request): ApiJson<UpdateSessionResourceRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let access = caller.access();
    let row = state
        .store
        .authorized_update_session_resource_token(
            &access,
            &session_id,
            &resource_id,
            &request.authorization_token,
            state.kms.as_ref(),
        )
        .await?;
    Ok(Json(render::session_resource(&row)))
}

/// `DELETE /v1/sessions/{session_id}/resources/{resource_id}`
pub(crate) async fn delete(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path((session_id, resource_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let id = state
        .store
        .authorized_delete_session_resource(&access, &session_id, &resource_id)
        .await?;
    Ok(Json(json!({
        "type": "session_resource_deleted",
        "id": id,
    })))
}
