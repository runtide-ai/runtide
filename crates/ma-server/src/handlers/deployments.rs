// SPDX-License-Identifier: Apache-2.0

//! Deployment endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{CreateDeploymentRequest, UpdateDeploymentRequest, parse_deployment_agent};
use ma_api::sessions::SessionResourceParams;
use ma_domain::AuthContext;
use ma_store::deployments::{
    DeploymentListFilters, DeploymentResourceSecretInput, DeploymentUpdate, NewDeployment,
};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{
    actor, list_body_nullable_next, page_limit, parse_timestamp_param, require_read, require_write,
};
use crate::middleware::{decode_cursor, encode_page_cursor};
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

fn invalid(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn cursor_timestamp(value: OffsetDateTime) -> String {
    value
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

fn decode_composite_cursor(
    page: Option<&str>,
) -> Result<(Option<OffsetDateTime>, Option<String>), ApiFailure> {
    let Some(raw) = decode_cursor(page)? else {
        return Ok((None, None));
    };
    let Some((timestamp, id)) = raw.split_once('|') else {
        return Err(invalid("invalid page cursor"));
    };
    if id.is_empty() {
        return Err(invalid("invalid page cursor"));
    }
    let created_at =
        OffsetDateTime::parse(timestamp, &Rfc3339).map_err(|_| invalid("invalid page cursor"))?;
    Ok((Some(created_at), Some(id.to_owned())))
}

fn split_deployment_page<T>(
    mut rows: Vec<T>,
    limit: i64,
    key_of: impl Fn(&T) -> (OffsetDateTime, &str),
) -> (Vec<T>, Option<String>) {
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        let next = rows.last().map(|row| {
            let (created_at, id) = key_of(row);
            encode_page_cursor(&format!("{}|{id}", cursor_timestamp(created_at)))
        });
        (rows, next)
    } else {
        (rows, None)
    }
}

fn to_secret_inputs(pairs: Vec<(i32, String)>) -> Vec<DeploymentResourceSecretInput> {
    pairs
        .into_iter()
        .map(|(resource_index, token)| DeploymentResourceSecretInput {
            resource_index,
            token,
        })
        .collect()
}

async fn resolve_agent(
    state: &AppState,
    workspace_id: &str,
    selector: &ma_api::resources::DeploymentAgentSelector,
) -> ApiResult<(String, i32)> {
    let record = match selector.version {
        Some(version) => {
            state
                .store
                .get_agent_version(workspace_id, &selector.id, version)
                .await?
        }
        None => state.store.get_agent(workspace_id, &selector.id).await?,
    };
    if record.archived_at.is_some() {
        return Err(invalid("agent is archived"));
    }
    Ok((record.id, record.version))
}

async fn validate_environment(
    state: &AppState,
    workspace_id: &str,
    environment_id: &str,
) -> ApiResult<()> {
    let row = state
        .store
        .get_environment(workspace_id, environment_id)
        .await?;
    if row.archived_at.is_some() {
        return Err(invalid("environment is archived"));
    }
    Ok(())
}

async fn validate_vaults(
    state: &AppState,
    workspace_id: &str,
    vault_ids: &[String],
) -> ApiResult<()> {
    for vault_id in vault_ids {
        let row = state.store.get_vault(workspace_id, vault_id).await?;
        if row.archived_at.is_some() {
            return Err(invalid(format!("vault {vault_id} is archived")));
        }
    }
    Ok(())
}

async fn validate_resource_dependencies(
    state: &AppState,
    workspace_id: &str,
    resources: &[SessionResourceParams],
) -> ApiResult<()> {
    for resource in resources {
        match resource.kind.as_str() {
            "file" => {
                let file_id = resource
                    .file_id
                    .as_deref()
                    .ok_or_else(|| invalid("file_id is required"))?;
                let _ = state.store.get_file(workspace_id, file_id).await?;
            }
            "memory_store" => {
                let store_id = resource
                    .memory_store_id
                    .as_deref()
                    .ok_or_else(|| invalid("memory_store_id is required"))?;
                let row = state.store.get_memory_store(workspace_id, store_id).await?;
                if row.archived_at.is_some() {
                    return Err(invalid(format!("memory store {store_id} is archived")));
                }
            }
            "github_repository" => {}
            other => return Err(invalid(format!("resource type {other:?} is not supported"))),
        }
    }
    Ok(())
}

/// `POST /v1/deployments`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateDeploymentRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let workspace_id = context.workspace_id.as_str();
    let selector = parse_deployment_agent(&request.agent)?;
    let (agent_id, agent_version) = resolve_agent(&state, workspace_id, &selector).await?;
    validate_environment(&state, workspace_id, &request.environment_id).await?;
    validate_vaults(&state, workspace_id, &request.vault_ids).await?;
    validate_resource_dependencies(&state, workspace_id, &request.resources).await?;
    let input = NewDeployment {
        name: request.name.clone(),
        description: request.description.clone(),
        agent_id,
        agent_version,
        environment_id: request.environment_id.clone(),
        vault_ids: request.vault_ids.clone(),
        initial_events: Value::Array(request.initial_events.clone()),
        resources: Value::Array(request.resource_configs()),
        metadata: Value::Object(request.metadata.clone()),
        schedule: request
            .schedule
            .as_ref()
            .map(|schedule| (schedule.expression.clone(), schedule.timezone.clone())),
        resource_secrets: to_secret_inputs(request.resource_secrets()),
    };
    let row = state
        .store
        .create_deployment(
            &new_id(IdPrefix::Deployment),
            workspace_id,
            &input,
            state.kms.as_ref(),
            &actor(&context),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `GET /v1/deployments`
pub(crate) async fn list(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let mut limit = None;
    let mut page = None;
    let mut filters = DeploymentListFilters::default();
    let mut status_seen = false;
    let mut include_archived_seen = false;
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<u32>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest("invalid limit".to_owned()))
                })?;
                if parsed == 0 {
                    return Err(invalid("limit must be at least 1"));
                }
                limit = Some(parsed);
            }
            "page" => page = Some(value),
            "beta" => {}
            "agent_id" => filters.agent_id = Some(value),
            "status" => {
                if !matches!(value.as_str(), "active" | "paused") {
                    return Err(invalid("status must be active or paused"));
                }
                filters.status = Some(value);
                status_seen = true;
            }
            "created_at[gte]" => filters.created_gte = Some(parse_timestamp_param(&value)?),
            "created_at[lte]" => filters.created_lte = Some(parse_timestamp_param(&value)?),
            "include_archived" => {
                filters.include_archived = parse_bool(&value, "include_archived")?;
                include_archived_seen = true;
            }
            other => {
                return Err(invalid(format!("unknown query parameter {other:?}")));
            }
        }
    }
    if status_seen && include_archived_seen {
        return Err(invalid("status and include_archived cannot be combined"));
    }
    let limit = page_limit(limit);
    let (after_created_at, after_id) = decode_composite_cursor(page.as_deref())?;
    filters.after_created_at = after_created_at;
    filters.after_id = after_id;
    let rows = state
        .store
        .list_deployments(context.workspace_id.as_str(), &filters, limit + 1)
        .await?;
    let (rows, next_page) =
        split_deployment_page(rows, limit, |row| (row.created_at, row.id.as_str()));
    let data = rows.iter().map(render::deployment).collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/deployments/{deployment_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_deployment(context.workspace_id.as_str(), &deployment_id)
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(deployment_id): Path<String>,
    ApiJson(request): ApiJson<UpdateDeploymentRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let workspace_id = context.workspace_id.as_str();
    let mut update = DeploymentUpdate::default();
    if request.name.present {
        update.name = request.name.value.clone();
    }
    if request.description.present {
        update.description = Some(request.description.value.clone());
    }
    if request.agent.present {
        let value = request
            .agent
            .value
            .as_ref()
            .ok_or_else(|| invalid("agent must not be null"))?;
        let selector = parse_deployment_agent(value)?;
        update.agent = Some(resolve_agent(&state, workspace_id, &selector).await?);
    }
    if request.environment_id.present {
        let environment_id = request
            .environment_id
            .value
            .as_deref()
            .ok_or_else(|| invalid("environment_id must not be null"))?;
        validate_environment(&state, workspace_id, environment_id).await?;
        update.environment_id = Some(environment_id.to_owned());
    }
    if request.vault_ids.present {
        match &request.vault_ids.value {
            Some(vault_ids) => {
                validate_vaults(&state, workspace_id, vault_ids).await?;
                update.vault_ids = Some(vault_ids.clone());
            }
            None => update.vault_ids = Some(Vec::new()),
        }
    }
    if request.initial_events.present {
        let events = request
            .initial_events
            .value
            .as_ref()
            .ok_or_else(|| invalid("initial_events must not be null"))?;
        update.initial_events = Some(Value::Array(events.clone()));
    }
    if request.resources.present {
        match &request.resources.value {
            Some(resources) => {
                validate_resource_dependencies(&state, workspace_id, resources).await?;
                update.resources = Some((
                    Value::Array(request.resource_configs().unwrap_or_default()),
                    to_secret_inputs(request.resource_secrets()),
                ));
            }
            None => update.resources = Some((json!([]), Vec::new())),
        }
    }
    if request.metadata.present {
        update.metadata = Some(request.metadata.value.clone());
    }
    if request.schedule.present {
        update.schedule = Some(
            request
                .schedule
                .value
                .as_ref()
                .map(|schedule| (schedule.expression.clone(), schedule.timezone.clone())),
        );
    }
    let row = state
        .store
        .update_deployment(
            workspace_id,
            &deployment_id,
            &update,
            state.kms.as_ref(),
            &actor(&context),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .archive_deployment(
            context.workspace_id.as_str(),
            &deployment_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/pause`
pub(crate) async fn pause(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .pause_deployment(
            context.workspace_id.as_str(),
            &deployment_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/unpause`
pub(crate) async fn unpause(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .unpause_deployment(
            context.workspace_id.as_str(),
            &deployment_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/run`
pub(crate) async fn run(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let workspace_id = context.workspace_id.as_str();
    let deployment = state
        .store
        .get_deployment(workspace_id, &deployment_id)
        .await?;
    if deployment.archived_at.is_some() || deployment.status != "active" {
        return Err(ApiFailure(ApiError::Conflict(format!(
            "Deployment {deployment_id} is not active"
        ))));
    }
    let run_id = new_id(IdPrefix::DeploymentRun);
    let pending = state
        .store
        .begin_manual_deployment_run(workspace_id, &deployment_id, &run_id, deployment.revision)
        .await?;
    let finalized = crate::deployments::execute_deployment_run(
        &state.store,
        state.kms.as_ref(),
        workspace_id,
        &deployment,
        &pending,
        &actor(&context),
    )
    .await?;
    Ok(Json(render::deployment_run(&finalized)))
}
