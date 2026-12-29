// SPDX-License-Identifier: Apache-2.0

//! Deployment endpoints.

use axum::Json;
use axum::extract::{Path, State};
use ma_api::ApiError;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{CreateDeploymentRequest, UpdateDeploymentRequest, parse_deployment_agent};
use ma_store::deployments::{DeploymentListFilters, DeploymentUpdate, NewDeployment};
use serde_json::{Value, json};

use crate::authz::{PrivacyRead, PrivacyWrite};
use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::session_resources::to_store_input;
use crate::handlers::{list_body_nullable_next, page_limit, parse_timestamp_param};
use crate::render;
use crate::state::AppState;

mod support;

use support::{
    decode_composite_cursor, invalid, parse_bool, resolve_agent, split_deployment_page,
    to_secret_inputs, validate_environment, validate_vaults,
};

/// `POST /v1/deployments`
pub(crate) async fn create(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    ApiJson(request): ApiJson<CreateDeploymentRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let workspace_id = caller.workspace_id();
    let selector = parse_deployment_agent(&request.agent)?;
    let (agent_id, agent_version) = resolve_agent(&state, workspace_id, &selector).await?;
    validate_environment(&state, workspace_id, &request.environment_id).await?;
    validate_vaults(&state, workspace_id, &request.vault_ids).await?;
    let resource_inputs: Vec<_> = request.resources.iter().map(to_store_input).collect();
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
    let access = caller.access();
    let row = state
        .store
        .authorized_create_deployment(
            &access,
            &new_id(IdPrefix::Deployment),
            &input,
            &resource_inputs,
            state.kms.as_ref(),
            caller.attribution(),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `GET /v1/deployments`
pub(crate) async fn list(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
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
    let audit_details = json!({
        "operation": "list",
        "include_archived": filters.include_archived,
        "agent_id": filters.agent_id,
        "status": filters.status,
        "created_gte": filters.created_gte.map(ma_api::format_timestamp),
        "created_lte": filters.created_lte.map(ma_api::format_timestamp),
        "after_created_at": filters.after_created_at.map(ma_api::format_timestamp),
        "after_id": filters.after_id,
        "limit": limit,
    });
    let access = caller.access();
    let rows = state
        .store
        .authorized_list_deployments(&access, &filters, limit + 1, Some(&audit_details))
        .await?;
    let (rows, next_page) =
        split_deployment_page(rows, limit, |row| (row.created_at, row.id.as_str()));
    let data = rows.iter().map(render::deployment).collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/deployments/{deployment_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_get_deployment(&access, &deployment_id)
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(deployment_id): Path<String>,
    ApiJson(request): ApiJson<UpdateDeploymentRequest>,
) -> ApiResult<Json<Value>> {
    request.validate()?;
    let workspace_id = caller.workspace_id();
    let mut update = DeploymentUpdate::default();
    let mut resource_targets = Vec::new();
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
                resource_targets = resources.iter().map(to_store_input).collect();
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
    let access = caller.access();
    let row = state
        .store
        .authorized_update_deployment(
            &access,
            &deployment_id,
            &update,
            &resource_targets,
            state.kms.as_ref(),
        )
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_archive_deployment(&access, &deployment_id)
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/pause`
pub(crate) async fn pause(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_pause_deployment(&access, &deployment_id)
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/unpause`
pub(crate) async fn unpause(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_unpause_deployment(&access, &deployment_id)
        .await?;
    Ok(Json(render::deployment(&row)))
}

/// `POST /v1/deployments/{deployment_id}/run`
pub(crate) async fn run(
    State(state): State<AppState>,
    PrivacyWrite(caller): PrivacyWrite,
    Path(deployment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let workspace_id = caller.workspace_id().to_owned();
    let run_id = new_id(IdPrefix::DeploymentRun);
    let access = caller.access();
    let (deployment, pending) = state
        .store
        .authorized_begin_manual_deployment_run(&access, &deployment_id, &run_id)
        .await?;
    let actor = caller.actor().to_owned();
    let store = state.store.clone();
    let kms = state.kms.clone();
    // The run has already been admitted and may create a billed session, so execution
    // must not be cancelled when the client disconnects before finalization.
    let task = tokio::spawn(async move {
        crate::deployments::execute_deployment_run(
            &store,
            kms.as_ref(),
            &workspace_id,
            &deployment,
            &pending,
            &actor,
        )
        .await
    });
    let execution = task.await.map_err(|error| {
        tracing::error!(run_id = %run_id, error = %error, "deployment run task failed");
        ApiFailure(ApiError::Api("internal server error".to_owned()))
    })??;
    Ok(Json(render::deployment_run(&execution.run)))
}
