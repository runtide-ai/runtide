// SPDX-License-Identifier: Apache-2.0

//! Environment endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{CreateEnvironmentRequest, ListParams, UpdateEnvironmentRequest};
use ma_domain::AuthContext;
use ma_store::attribution::ResourceAttribution;
use ma_store::environments::EnvironmentUpdate;
use serde_json::{Value, json};

use crate::error::ApiResult;
use crate::extract::{ApiJson, ApiQuery};
use crate::handlers::{
    actor, bounded_page_limit, list_body_nullable_next, require_read, require_write, split_page,
};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

/// `POST /v1/environments`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateEnvironmentRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let config = request.validate()?;
    let metadata = request
        .metadata
        .map(Value::Object)
        .unwrap_or_else(|| json!({}));
    let scope = request.scope.as_deref().unwrap_or("organization");
    let row = state
        .store
        .create_environment(
            &new_id(IdPrefix::Environment),
            context.workspace_id.as_str(),
            &request.name,
            request.description.as_deref().unwrap_or(""),
            &config,
            &metadata,
            scope,
            ResourceAttribution::from_context(&context),
        )
        .await?;
    Ok(Json(render::environment(&row)))
}

/// `GET /v1/environments`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiQuery(params): ApiQuery<ListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = bounded_page_limit(params.limit, 20, 1000)?;
    let rows = state
        .store
        .list_environments(
            context.workspace_id.as_str(),
            params.include_archived.unwrap_or(false),
            after.as_deref(),
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::environment).collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/environments/{environment_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_environment(context.workspace_id.as_str(), &environment_id)
        .await?;
    Ok(Json(render::environment(&row)))
}

/// `POST /v1/environments/{environment_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    ApiJson(request): ApiJson<UpdateEnvironmentRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let config = request.validate()?;
    let update = EnvironmentUpdate {
        name: request.name,
        description: request.description,
        config,
        metadata: request.metadata.present.then_some(request.metadata.value),
        scope: request.scope,
    };
    let row = state
        .store
        .update_environment(
            context.workspace_id.as_str(),
            &environment_id,
            update,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::environment(&row)))
}

/// `POST /v1/environments/{environment_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .archive_environment(
            context.workspace_id.as_str(),
            &environment_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::environment(&row)))
}

/// `DELETE /v1/environments/{environment_id}`
pub(crate) async fn delete(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let id = state
        .store
        .delete_environment(
            context.workspace_id.as_str(),
            &environment_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(json!({ "type": "environment_deleted", "id": id })))
}
