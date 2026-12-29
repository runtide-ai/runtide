// SPDX-License-Identifier: Apache-2.0

//! Administrative workspace and credential-management endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::work::{CreateApiKeyRequest, CreateEnvironmentKeyRequest, UpdateWorkspaceRequest};
use ma_domain::identity::{Permission, Role};
use ma_domain::{AuthContext, ErrorCode, Scope};
use ma_store::principal::{NewPrincipal, PrincipalRecord, PrincipalRoleRecord};
use ma_store::usage::{UsageTotals, WorkspaceLimits, WorkspaceLimitsUpdate};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiRawQuery};
use crate::handlers::{
    actor, actor_authority, parse_timestamp_param, require_admin, require_permission,
};
use crate::render;
use crate::state::AppState;

fn parse_optional_json<T: serde::de::DeserializeOwned + Default>(
    bytes: &axum::body::Bytes,
) -> ApiResult<T> {
    if bytes.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(bytes)
        .map_err(|error| ApiFailure(ApiError::InvalidRequest(error.to_string())))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreatePrincipalRequest {
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    identity_provider: Option<String>,
    #[serde(default)]
    external_subject: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GrantRoleRequest {
    role: String,
}

fn parse_role(raw: &str) -> ApiResult<Role> {
    Role::parse(raw).ok_or_else(|| {
        ApiFailure(ApiError::InvalidRequest(format!(
            "unknown role {raw:?}; expected owner, admin, developer, or viewer"
        )))
    })
}

fn issuer_matches(configured: &str, provider: &str) -> bool {
    configured.strip_suffix('/').unwrap_or(configured)
        == provider.strip_suffix('/').unwrap_or(provider)
}

fn principal_json(row: &PrincipalRecord) -> Value {
    json!({
        "type": "principal",
        "id": row.id,
        "organization_id": row.organization_id,
        "workspace_id": row.workspace_id,
        "kind": row.kind,
        "display_name": row.display_name,
        "identity_provider": row.identity_provider,
        "external_subject": row.external_subject,
        "disabled_at": row.disabled_at.map(format_timestamp),
        "created_at": format_timestamp(row.created_at),
        "roles": row.roles,
    })
}

fn principal_role_json(row: &PrincipalRoleRecord) -> Value {
    json!({
        "type": "principal_role",
        "principal_id": row.principal_id,
        "workspace_id": row.workspace_id,
        "role": row.role,
        "created_at": format_timestamp(row.created_at),
    })
}

async fn create_principal_for(
    state: &AppState,
    context: &AuthContext,
    body: &axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    require_permission(context, Permission::PrincipalManage)?;
    let request: CreatePrincipalRequest = parse_optional_json(body)?;
    let kind = request
        .kind
        .as_deref()
        .unwrap_or("service_account")
        .to_owned();
    if kind == "user" {
        return Err(ApiFailure(ApiError::invalid_for_code(
            ErrorCode::HumanPrincipalViaInvitationRequired.as_str(),
            "human principals must be created through workspace creation or invitation acceptance",
        )));
    }
    let mut identity_provider = request.identity_provider.as_deref();
    if let Some(provider) = request
        .identity_provider
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        match state.oidc_issuer.as_deref() {
            Some(configured) if issuer_matches(configured, provider) => {
                identity_provider = Some(configured);
            }
            Some(_) => {
                return Err(ApiFailure(ApiError::InvalidRequest(
                    "identity_provider must match the configured OIDC issuer".to_owned(),
                )));
            }
            None => {
                return Err(ApiFailure(ApiError::InvalidRequest(
                    "identity mapping requires OIDC authentication to be configured".to_owned(),
                )));
            }
        }
    }
    let display_name = request.display_name.unwrap_or_default();
    let role = match request.role.as_deref() {
        Some(raw) => Some(parse_role(raw)?),
        None => None,
    };
    if role == Some(Role::Owner) {
        require_permission(context, Permission::AssignOwner)?;
    }
    let principal_id = new_id(IdPrefix::Principal);
    let row = state
        .store
        .create_principal(
            context.workspace_id.as_str(),
            &principal_id,
            NewPrincipal {
                kind: &kind,
                display_name: &display_name,
                identity_provider,
                external_subject: request.external_subject.as_deref(),
                role,
            },
            &actor_authority(context),
        )
        .await?;
    Ok(Json(principal_json(&row)))
}

fn resolve_scopes(scopes: Option<Vec<String>>, admin: bool) -> ApiResult<Vec<Scope>> {
    let scope_names = scopes.unwrap_or_else(|| {
        let mut defaults = vec!["workspace_read".to_owned(), "workspace_write".to_owned()];
        if admin {
            defaults.push("workspace_admin".to_owned());
        }
        defaults
    });
    if scope_names.is_empty() {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "scopes must contain at least one scope".to_owned(),
        )));
    }
    let mut parsed = Vec::with_capacity(scope_names.len());
    for name in &scope_names {
        let scope = Scope::parse(name).ok_or_else(|| {
            ApiFailure(ApiError::InvalidRequest(format!("unknown scope {name:?}")))
        })?;
        if matches!(scope, Scope::SessionClaimed | Scope::EnvironmentWork) {
            return Err(ApiFailure(ApiError::InvalidRequest(format!(
                "scope {name:?} cannot be assigned to a workspace API key"
            ))));
        }
        if !parsed.contains(&scope) {
            parsed.push(scope);
        }
    }
    Ok(parsed)
}

/// `GET /v1/runtide/admin/api_keys`
pub(crate) async fn list_current_api_keys(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let rows = state
        .store
        .list_api_keys(context.workspace_id.as_str())
        .await?;
    Ok(Json(serde_json::json!({
        "data": rows.iter().map(api_key_json).collect::<Vec<_>>(),
    })))
}

/// `POST /v1/runtide/admin/api_keys`
pub(crate) async fn create_current_api_key(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let request: CreateApiKeyRequest = parse_optional_json(&body)?;
    let scopes = resolve_scopes(request.scopes, request.admin.unwrap_or(false))?;
    let issued = state
        .store
        .create_api_key(
            context.workspace_id.as_str(),
            &new_id(IdPrefix::ApiKey),
            &scopes,
            &actor_authority(&context),
        )
        .await?;
    Ok(Json(issued_api_key_json(
        context.workspace_id.as_str(),
        &issued,
    )))
}

/// `DELETE /v1/runtide/admin/api_keys/{key_id}`
pub(crate) async fn revoke_current_api_key(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(key_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let row = state
        .store
        .revoke_api_key(
            context.workspace_id.as_str(),
            &key_id,
            &actor(&context),
            context.allows(Permission::AssignOwner),
        )
        .await?;
    Ok(Json(api_key_json(&row)))
}

/// `GET /v1/runtide/admin/workspaces`
pub(crate) async fn get_current_workspace(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let row = state
        .store
        .get_workspace(context.workspace_id.as_str())
        .await?;
    Ok(Json(render::workspace(&row)))
}

/// `PATCH /v1/runtide/admin/workspaces`
pub(crate) async fn update_current_workspace(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<UpdateWorkspaceRequest>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let row = state
        .store
        .update_workspace_name(
            context.workspace_id.as_str(),
            &request.name,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::workspace(&row)))
}

/// `POST /v1/runtide/admin/workspaces/archive`
pub(crate) async fn archive_current_workspace(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::AssignOwner)?;
    let row = state
        .store
        .archive_workspace(context.workspace_id.as_str(), &actor(&context))
        .await?;
    Ok(Json(render::workspace(&row)))
}

/// `GET /v1/runtide/admin/environments/{environment_id}/keys`
pub(crate) async fn list_environment_keys(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let rows = state
        .store
        .list_environment_keys(context.workspace_id.as_str(), &environment_id)
        .await?;
    Ok(Json(serde_json::json!({
        "data": rows.iter().map(render::environment_key).collect::<Vec<_>>(),
    })))
}

/// `POST /v1/runtide/admin/environments/{environment_id}/keys`
pub(crate) async fn create_environment_key(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(environment_id): Path<String>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let _: CreateEnvironmentKeyRequest = parse_optional_json(&body)?;
    let issued = state
        .store
        .create_environment_key(
            context.workspace_id.as_str(),
            &environment_id,
            &new_id(IdPrefix::EnvironmentKey),
            &actor(&context),
        )
        .await?;
    Ok(Json(render::issued_environment_key(
        context.workspace_id.as_str(),
        &environment_id,
        &issued,
    )))
}

/// `DELETE /v1/runtide/admin/environments/{environment_id}/keys/{key_id}`
pub(crate) async fn revoke_environment_key(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((environment_id, key_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let row = state
        .store
        .revoke_environment_key(
            context.workspace_id.as_str(),
            &environment_id,
            &key_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::environment_key(&row)))
}

fn issued_api_key_json(workspace_id: &str, issued: &ma_store::identity::IssuedKey) -> Value {
    let mut value = render::issued_api_key(workspace_id, issued);
    if let (Some(principal_id), Some(object)) = (&issued.principal_id, value.as_object_mut()) {
        object.insert(
            "principal_id".to_owned(),
            Value::String(principal_id.clone()),
        );
    }
    value
}

fn api_key_json(row: &ma_store::identity::ApiKeyRow) -> Value {
    let mut value = render::api_key(row);
    if let (Some(principal_id), Some(object)) = (&row.principal_id, value.as_object_mut()) {
        object.insert(
            "principal_id".to_owned(),
            Value::String(principal_id.clone()),
        );
    }
    value
}

fn parse_principal_kind_query(query: &[(String, String)]) -> ApiResult<Option<String>> {
    let mut kind = None;
    for (key, value) in query {
        match key.as_str() {
            "kind" => {
                if kind.is_some() {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "duplicate query parameter \"kind\"".to_owned(),
                    )));
                }
                if !matches!(value.as_str(), "user" | "service_account" | "system") {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "kind must be one of user, service_account, or system".to_owned(),
                    )));
                }
                kind = Some(value.clone());
            }
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    Ok(kind)
}

/// `GET /v1/runtide/admin/principals?kind=<user|service_account|system>`
pub(crate) async fn list_principals(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::PrincipalManage)?;
    let kind = parse_principal_kind_query(&query)?;
    let rows = state
        .store
        .list_principals(context.workspace_id.as_str(), kind.as_deref())
        .await?;
    Ok(Json(json!({
        "data": rows.iter().map(principal_json).collect::<Vec<_>>(),
    })))
}

/// `POST /v1/runtide/admin/principals`
pub(crate) async fn create_principal(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    create_principal_for(&state, &context, &body).await
}

/// `DELETE /v1/runtide/admin/principals/{principal_id}` (irreversible disable)
pub(crate) async fn disable_principal(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::PrincipalManage)?;
    let workspace_id = context.workspace_id.as_str();
    let row = state
        .store
        .disable_principal(workspace_id, &principal_id, &actor_authority(&context))
        .await?;
    Ok(Json(principal_json(&row)))
}

/// `GET /v1/runtide/admin/principals/{principal_id}/roles`
pub(crate) async fn list_principal_roles(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::PrincipalManage)?;
    let rows = state
        .store
        .list_principal_roles(context.workspace_id.as_str(), &principal_id)
        .await?;
    Ok(Json(json!({
        "data": rows.iter().map(principal_role_json).collect::<Vec<_>>(),
    })))
}

/// `POST /v1/runtide/admin/principals/{principal_id}/roles`
pub(crate) async fn grant_principal_role(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<String>,
    ApiJson(request): ApiJson<GrantRoleRequest>,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::RoleManage)?;
    let role = parse_role(&request.role)?;
    if role == Role::Owner {
        require_permission(&context, Permission::AssignOwner)?;
    }
    let row = state
        .store
        .grant_principal_role(
            context.workspace_id.as_str(),
            &principal_id,
            role,
            &actor_authority(&context),
        )
        .await?;
    Ok(Json(principal_role_json(&row)))
}

/// `DELETE /v1/runtide/admin/principals/{principal_id}/roles/{role}`
pub(crate) async fn revoke_principal_role(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((principal_id, role)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::RoleManage)?;
    let role = parse_role(&role)?;
    if role == Role::Owner {
        require_permission(&context, Permission::AssignOwner)?;
    }
    let row = state
        .store
        .revoke_principal_role(
            context.workspace_id.as_str(),
            &principal_id,
            role,
            &actor_authority(&context),
        )
        .await?;
    Ok(Json(principal_role_json(&row)))
}

/// `POST /v1/runtide/admin/principals/{principal_id}/api_keys`
pub(crate) async fn create_principal_api_key(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<String>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::PrincipalManage)?;
    let request: CreateApiKeyRequest = parse_optional_json(&body)?;
    let scopes = resolve_scopes(request.scopes, request.admin.unwrap_or(false))?;
    let issued = state
        .store
        .create_api_key_for_principal(
            context.workspace_id.as_str(),
            &principal_id,
            &new_id(IdPrefix::ApiKey),
            &scopes,
            &actor_authority(&context),
        )
        .await?;
    Ok(Json(issued_api_key_json(
        context.workspace_id.as_str(),
        &issued,
    )))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateLimitsRequest {
    #[serde(default)]
    requests_per_minute: Option<i32>,
    #[serde(default)]
    monthly_token_budget: Option<i64>,
    #[serde(default)]
    max_active_sessions: Option<i32>,
    #[serde(default)]
    max_active_workers: Option<i32>,
}

fn workspace_limits_json(workspace_id: &str, row: Option<&WorkspaceLimits>) -> Value {
    json!({
        "type": "workspace_limits",
        "workspace_id": workspace_id,
        "requests_per_minute": row.and_then(|limits| limits.requests_per_minute),
        "monthly_token_budget": row.and_then(|limits| limits.monthly_token_budget),
        "max_active_sessions": row.and_then(|limits| limits.max_active_sessions),
        "max_active_workers": row.and_then(|limits| limits.max_active_workers),
        "updated_at": row.map(|limits| format_timestamp(limits.updated_at)),
    })
}

async fn read_limits(state: &AppState, workspace_id: &str) -> ApiResult<Json<Value>> {
    let row = state.store.get_workspace_limits(workspace_id).await?;
    Ok(Json(workspace_limits_json(workspace_id, row.as_ref())))
}

async fn write_limits(
    state: &AppState,
    workspace_id: &str,
    body: &axum::body::Bytes,
    actor: &str,
) -> ApiResult<Json<Value>> {
    let request: UpdateLimitsRequest = parse_optional_json(body)?;
    let row = state
        .store
        .set_workspace_limits(
            workspace_id,
            WorkspaceLimitsUpdate {
                requests_per_minute: request.requests_per_minute,
                monthly_token_budget: request.monthly_token_budget,
                max_active_sessions: request.max_active_sessions,
                max_active_workers: request.max_active_workers,
            },
            actor,
        )
        .await?;
    Ok(Json(workspace_limits_json(workspace_id, Some(&row))))
}

/// `GET /v1/runtide/admin/limits`
pub(crate) async fn get_current_limits(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    read_limits(&state, context.workspace_id.as_str()).await
}

/// `PUT /v1/runtide/admin/limits` (full-row replacement; omitted fields clear to null)
pub(crate) async fn update_current_limits(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    write_limits(
        &state,
        context.workspace_id.as_str(),
        &body,
        &actor(&context),
    )
    .await
}

fn totals_fields(totals: &UsageTotals) -> serde_json::Map<String, Value> {
    let mut map = serde_json::Map::new();
    map.insert("requests".to_owned(), json!(totals.requests));
    map.insert("input_tokens".to_owned(), json!(totals.input_tokens));
    map.insert("output_tokens".to_owned(), json!(totals.output_tokens));
    map.insert(
        "cache_read_input_tokens".to_owned(),
        json!(totals.cache_read_input_tokens),
    );
    map.insert(
        "cache_creation_input_tokens".to_owned(),
        json!(totals.cache_creation_input_tokens),
    );
    map.insert("total_tokens".to_owned(), json!(totals.total_tokens()));
    map.insert("cost_micros".to_owned(), json!(totals.cost_micros));
    map
}

/// `GET /v1/runtide/admin/usage`
pub(crate) async fn get_usage_report(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let mut from = None;
    let mut to = None;
    for (key, value) in &query {
        match key.as_str() {
            "from" => {
                if from.is_some() {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "duplicate query parameter \"from\"".to_owned(),
                    )));
                }
                from = Some(parse_timestamp_param(value)?);
            }
            "to" => {
                if to.is_some() {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "duplicate query parameter \"to\"".to_owned(),
                    )));
                }
                to = Some(parse_timestamp_param(value)?);
            }
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    if let (Some(from), Some(to)) = (from, to)
        && from >= to
    {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "from must be earlier than to".to_owned(),
        )));
    }
    let report = state
        .store
        .usage_cost_report(context.workspace_id.as_str(), from, to)
        .await?;
    let by_model: Vec<Value> = report
        .by_model
        .iter()
        .map(|row| {
            let mut object = totals_fields(&row.totals);
            object.insert("provider_id".to_owned(), json!(row.provider_id));
            object.insert("model".to_owned(), json!(row.model));
            Value::Object(object)
        })
        .collect();
    let by_session: Vec<Value> = report
        .by_session
        .iter()
        .map(|row| {
            let mut object = totals_fields(&row.totals);
            object.insert("session_id".to_owned(), json!(row.session_id));
            Value::Object(object)
        })
        .collect();
    let by_day: Vec<Value> = report
        .by_day
        .iter()
        .map(|row| {
            let mut object = totals_fields(&row.totals);
            object.insert("date".to_owned(), json!(row.date));
            Value::Object(object)
        })
        .collect();
    Ok(Json(json!({
        "type": "usage_report",
        "workspace_id": context.workspace_id.as_str(),
        "from": from.map(format_timestamp),
        "to": to.map(format_timestamp),
        "totals": Value::Object(totals_fields(&report.totals)),
        "by_model": by_model,
        "by_session": by_session,
        "by_day": by_day,
    })))
}
