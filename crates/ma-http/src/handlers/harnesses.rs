// SPDX-License-Identifier: Apache-2.0

//! Administrative endpoints for inspecting registered harnesses and binding
//! workspace defaults or agent-pinned harness versions (ADR 0036).

use axum::extract::{Extension, Path, State};
use axum::routing::get;
use axum::{Json, Router};
use ma_api::ApiError;
use ma_domain::AuthContext;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiJson;
use crate::handlers::{actor, require_admin};
use crate::state::AppState;

/// Registers the `/v1/runtide/admin/*` harness management routes.
pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/runtide/admin/harnesses", get(list_harnesses))
        .route(
            "/runtide/admin/workspaces/harness",
            get(get_workspace_harness).put(update_workspace_harness),
        )
        .route(
            "/runtide/admin/agents/{agent_id}/harness",
            get(get_agent_harness).put(update_agent_harness),
        )
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetHarnessRequest {
    harness_id: String,
    #[serde(default = "default_harness_version")]
    harness_version: i32,
}

const fn default_harness_version() -> i32 {
    1
}

/// `GET /v1/runtide/admin/harnesses`
async fn list_harnesses(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let descriptors = state.harnesses.list_descriptors();
    Ok(Json(json!({ "data": descriptors })))
}

/// `GET /v1/runtide/admin/workspaces/harness`
async fn get_workspace_harness(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let binding = state
        .store
        .get_workspace_default_harness(context.workspace_id.as_str())
        .await?;
    Ok(Json(json!({
        "type": "workspace_harness",
        "workspace_id": context.workspace_id.as_str(),
        "harness_id": binding.harness_id,
        "harness_version": binding.harness_version,
    })))
}

/// `PUT /v1/runtide/admin/workspaces/harness`
async fn update_workspace_harness(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<SetHarnessRequest>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let harness_id = request.harness_id.trim();
    if request.harness_version <= 0 {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "harness_version must be positive".to_owned(),
        )));
    }
    state
        .harnesses
        .resolve(harness_id, request.harness_version)
        .map_err(|error| ApiFailure(ApiError::InvalidRequest(error.to_string())))?;
    let binding = state
        .store
        .set_workspace_default_harness(
            context.workspace_id.as_str(),
            harness_id,
            request.harness_version,
            &actor(&context),
        )
        .await?;
    Ok(Json(json!({
        "type": "workspace_harness",
        "workspace_id": context.workspace_id.as_str(),
        "harness_id": binding.harness_id,
        "harness_version": binding.harness_version,
    })))
}

/// `GET /v1/runtide/admin/agents/{agent_id}/harness`
async fn get_agent_harness(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(agent_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let binding = state
        .store
        .get_agent_harness(context.workspace_id.as_str(), &agent_id)
        .await?;
    Ok(Json(json!({
        "type": "agent_harness",
        "agent_id": binding.agent_id,
        "agent_version": binding.agent_version,
        "harness_id": binding.harness_id,
        "harness_version": binding.harness_version,
    })))
}

/// `PUT /v1/runtide/admin/agents/{agent_id}/harness`
async fn update_agent_harness(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(agent_id): Path<String>,
    ApiJson(request): ApiJson<SetHarnessRequest>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let harness_id = request.harness_id.trim();
    if request.harness_version <= 0 {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "harness_version must be positive".to_owned(),
        )));
    }
    let driver = state
        .harnesses
        .resolve(harness_id, request.harness_version)
        .map_err(|error| ApiFailure(ApiError::InvalidRequest(error.to_string())))?;
    let capabilities = driver.descriptor().capabilities;
    let binding = state
        .store
        .set_agent_harness(
            context.workspace_id.as_str(),
            &agent_id,
            harness_id,
            request.harness_version,
            &actor(&context),
            |config| capabilities.validate_agent_snapshot(config),
        )
        .await?;
    Ok(Json(json!({
        "type": "agent_harness",
        "agent_id": binding.agent_id,
        "agent_version": binding.agent_version,
        "harness_id": binding.harness_id,
        "harness_version": binding.harness_version,
    })))
}
