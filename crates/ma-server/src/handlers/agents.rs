// SPDX-License-Identifier: Apache-2.0

//! Agent endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{CreateAgentRequest, ListParams, UpdateAgentRequest, normalize_model};
use ma_domain::AuthContext;
use ma_store::agents::AgentUpdate;
use ma_store::attribution::ResourceAttribution;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiQuery};
use crate::handlers::{
    actor, list_body, page_limit, parse_timestamp_param, require_read, require_write, split_page,
};
use crate::middleware::decode_cursor;
use crate::middleware::encode_page_cursor;
use crate::render;
use crate::state::AppState;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentGetParams {
    version: Option<i32>,
    #[serde(default, rename = "beta")]
    _beta: Option<String>,
}

fn validate_agent_harness_config(
    harnesses: &ma_harness::registry::HarnessRegistry,
    harness_id: &str,
    harness_version: i32,
    config: &Value,
) -> Result<(), String> {
    let driver = harnesses
        .resolve(harness_id, harness_version)
        .map_err(|error| error.to_string())?;
    driver
        .descriptor()
        .capabilities
        .validate_agent_snapshot(config)
}

/// `POST /v1/agents`
pub(crate) async fn create(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateAgentRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let model = normalize_model(&request.model)?;
    let config = json!({
        "name": request.name,
        "description": request.description,
        "model": model,
        "system": request.system,
        "tools": request.tools,
        "mcp_servers": request.mcp_servers,
        "skills": request.skills,
        "metadata": Value::Object(request.metadata),
        "multiagent": request.multiagent.unwrap_or(Value::Null),
        "execution_identity": {"type": "service_account"},
    });
    let harnesses = &state.harnesses;
    let record = state
        .store
        .create_agent_with_harness_check(
            &new_id(IdPrefix::Agent),
            context.workspace_id.as_str(),
            &config,
            ResourceAttribution::from_context(&context),
            |harness_id, harness_version, cfg| {
                validate_agent_harness_config(harnesses, harness_id, harness_version, cfg)
            },
        )
        .await?;
    Ok(Json(render::agent(&record)))
}

/// `GET /v1/agents`
pub(crate) async fn list(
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
        .list_agents(
            context.workspace_id.as_str(),
            params.include_archived.unwrap_or(false),
            after.as_deref(),
            created_gte,
            created_lte,
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::agent).collect();
    Ok(Json(list_body(data, next_page)))
}

/// `GET /v1/agents/{agent_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(agent_id): Path<String>,
    ApiQuery(params): ApiQuery<AgentGetParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let record = match params.version {
        Some(version) => {
            if version < 1 {
                return Err(ApiFailure(ma_api::ApiError::InvalidRequest(
                    "version must be >= 1".to_owned(),
                )));
            }
            state
                .store
                .get_agent_version(context.workspace_id.as_str(), &agent_id, version)
                .await?
        }
        None => {
            state
                .store
                .get_agent(context.workspace_id.as_str(), &agent_id)
                .await?
        }
    };
    Ok(Json(render::agent(&record)))
}

/// `POST /v1/agents/{agent_id}`
pub(crate) async fn update(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(agent_id): Path<String>,
    ApiJson(request): ApiJson<UpdateAgentRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let model = request
        .model
        .value
        .as_ref()
        .map(normalize_model)
        .transpose()?;
    let update = AgentUpdate {
        name: request.name.value,
        description: request
            .description
            .present
            .then_some(request.description.value),
        model,
        system: request.system.present.then_some(request.system.value),
        tools: request.tools.present.then_some(request.tools.value),
        mcp_servers: request
            .mcp_servers
            .present
            .then_some(request.mcp_servers.value),
        skills: request.skills.present.then_some(request.skills.value),
        metadata: request.metadata.present.then_some(request.metadata.value),
        multiagent: request
            .multiagent
            .present
            .then_some(request.multiagent.value),
    };
    let harnesses = &state.harnesses;
    let record = state
        .store
        .update_agent_with_harness_check(
            context.workspace_id.as_str(),
            &agent_id,
            request.version,
            update,
            &actor(&context),
            |harness_id, harness_version, cfg| {
                validate_agent_harness_config(harnesses, harness_id, harness_version, cfg)
            },
        )
        .await?;
    Ok(Json(render::agent(&record)))
}

/// `POST /v1/agents/{agent_id}/archive`
pub(crate) async fn archive(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(agent_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let record = state
        .store
        .archive_agent(context.workspace_id.as_str(), &agent_id, &actor(&context))
        .await?;
    Ok(Json(render::agent(&record)))
}

/// `GET /v1/agents/{agent_id}/versions`
pub(crate) async fn list_versions(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(agent_id): Path<String>,
    ApiQuery(params): ApiQuery<ListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let after_version = match decode_cursor(params.page.as_deref())? {
        None => None,
        Some(raw) => Some(raw.parse::<i32>().map_err(|_| {
            ApiFailure(ma_api::ApiError::InvalidRequest(
                "invalid page cursor".to_owned(),
            ))
        })?),
    };
    let limit = page_limit(params.limit);
    let mut rows = state
        .store
        .list_agent_versions(
            context.workspace_id.as_str(),
            &agent_id,
            after_version,
            limit + 1,
        )
        .await?;
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let next_page = if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        rows.last()
            .map(|record| encode_page_cursor(&record.version.to_string()))
    } else {
        None
    };
    let data = rows.iter().map(render::agent).collect();
    Ok(Json(list_body(data, next_page)))
}
