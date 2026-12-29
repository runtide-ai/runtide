// SPDX-License-Identifier: Apache-2.0

//! Vault and credential endpoints.

use axum::Json;
use axum::extract::{Extension, Path, State};
use axum::http::header::CACHE_CONTROL;
use axum::response::{IntoResponse, Response};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::resources::{
    CreateCredentialRequest, CreateVaultRequest, ListParams, UpdateCredentialRequest,
    UpdateVaultRequest,
};
use ma_domain::AuthContext;
use ma_store::vaults::{CredentialUpdate, VaultUpdate, public_oauth_refresh};
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::{ApiJson, ApiQuery};
use crate::handlers::{
    actor, list_body, page_limit, require_credential_rotate, require_read, require_write,
    split_page,
};
use crate::mcp_oauth::{
    CapturedHttpResponse, McpOAuthService, OAuthCredentialState, RefreshOutcome,
};
use crate::middleware::decode_cursor;
use crate::render;
use crate::state::AppState;

fn split_auth(auth: &Value) -> ApiResult<(String, Value, Value)> {
    let object = auth.as_object().ok_or_else(|| {
        ApiFailure(ApiError::InvalidRequest(
            "auth must be an object".to_owned(),
        ))
    })?;
    let auth_type = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ApiFailure(ApiError::InvalidRequest(
                "auth.type must be a string".to_owned(),
            ))
        })?
        .to_owned();
    match auth_type.as_str() {
        "static_bearer" => {
            let public = json!({
                "type": "static_bearer",
                "mcp_server_url": object.get("mcp_server_url").cloned().unwrap_or(Value::Null),
            });
            Ok((auth_type, public, auth.clone()))
        }
        "mcp_oauth" => {
            let mut public = json!({
                "type": "mcp_oauth",
                "mcp_server_url": object.get("mcp_server_url").cloned().unwrap_or(Value::Null),
            });
            if let Some(expires_at) = object.get("expires_at")
                && !expires_at.is_null()
            {
                public["expires_at"] = expires_at.clone();
            }
            if let Some(refresh) = object.get("refresh").and_then(public_oauth_refresh) {
                public["refresh"] = refresh;
            }
            Ok((auth_type, public, auth.clone()))
        }
        "environment_variable" => {
            let injection = object.get("injection_location").and_then(Value::as_object);
            let header = injection
                .and_then(|map| map.get("header"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let body = injection
                .and_then(|map| map.get("body"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let resolved = json!({ "header": header, "body": body });
            let mut secret = object.clone();
            secret.insert("injection_location".to_owned(), resolved.clone());
            let public = json!({
                "type": "environment_variable",
                "secret_name": object.get("secret_name").cloned().unwrap_or(Value::Null),
                "networking": object.get("networking").cloned().unwrap_or(Value::Null),
                "injection_location": resolved,
            });
            Ok((auth_type, public, Value::Object(secret)))
        }
        other => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "auth.type {other:?} is not supported"
        )))),
    }
}

/// `POST /v1/vaults`
pub(crate) async fn create_vault(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateVaultRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let metadata = Value::Object(request.metadata);
    let row = state
        .store
        .create_vault(
            &new_id(IdPrefix::Vault),
            context.workspace_id.as_str(),
            &request.display_name,
            &metadata,
            ma_store::attribution::ResourceAttribution::from_context(&context),
        )
        .await?;
    Ok(Json(render::vault(&row)))
}

/// `GET /v1/vaults`
pub(crate) async fn list_vaults(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiQuery(params): ApiQuery<ListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
    let rows = state
        .store
        .list_vaults(
            context.workspace_id.as_str(),
            params.include_archived.unwrap_or(false),
            after.as_deref(),
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::vault).collect();
    Ok(Json(list_body(data, next_page)))
}

/// `GET /v1/vaults/{vault_id}`
pub(crate) async fn get_vault(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vault_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_vault(context.workspace_id.as_str(), &vault_id)
        .await?;
    Ok(Json(render::vault(&row)))
}

/// `POST /v1/vaults/{vault_id}`
pub(crate) async fn update_vault(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vault_id): Path<String>,
    ApiJson(request): ApiJson<UpdateVaultRequest>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    request.validate()?;
    let update = VaultUpdate {
        display_name: request.display_name,
        metadata: request.metadata,
    };
    let row = state
        .store
        .update_vault(
            context.workspace_id.as_str(),
            &vault_id,
            update,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::vault(&row)))
}

/// `POST /v1/vaults/{vault_id}/archive`
pub(crate) async fn archive_vault(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vault_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let row = state
        .store
        .archive_vault(context.workspace_id.as_str(), &vault_id, &actor(&context))
        .await?;
    Ok(Json(render::vault(&row)))
}

/// `DELETE /v1/vaults/{vault_id}`
pub(crate) async fn delete_vault(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vault_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_write(&context)?;
    let id = state
        .store
        .delete_vault(context.workspace_id.as_str(), &vault_id, &actor(&context))
        .await?;
    Ok(Json(json!({ "type": "vault_deleted", "id": id })))
}

/// `POST /v1/vaults/{vault_id}/credentials`
pub(crate) async fn create_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vault_id): Path<String>,
    ApiJson(request): ApiJson<CreateCredentialRequest>,
) -> ApiResult<Json<Value>> {
    require_credential_rotate(&context)?;
    request.validate()?;
    let (auth_type, auth_public, secret) = split_auth(&request.auth)?;
    let metadata = Value::Object(request.metadata);
    let row = state
        .store
        .create_credential(
            &new_id(IdPrefix::Credential),
            context.workspace_id.as_str(),
            &vault_id,
            request.display_name.as_deref(),
            &metadata,
            &auth_type,
            &auth_public,
            &secret,
            state.kms.as_ref(),
            &actor(&context),
        )
        .await?;
    Ok(Json(render::credential(&row)))
}

/// `GET /v1/vaults/{vault_id}/credentials`
pub(crate) async fn list_credentials(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(vault_id): Path<String>,
    ApiQuery(params): ApiQuery<ListParams>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let after = decode_cursor(params.page.as_deref())?;
    let limit = page_limit(params.limit);
    let rows = state
        .store
        .list_credentials(
            context.workspace_id.as_str(),
            &vault_id,
            params.include_archived.unwrap_or(false),
            after.as_deref(),
            limit + 1,
        )
        .await?;
    let (rows, next_page) = split_page(rows, limit, |row| row.id.as_str());
    let data = rows.iter().map(render::credential).collect();
    Ok(Json(list_body(data, next_page)))
}

/// `GET /v1/vaults/{vault_id}/credentials/{credential_id}`
pub(crate) async fn get_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((vault_id, credential_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_read(&context)?;
    let row = state
        .store
        .get_credential(context.workspace_id.as_str(), &vault_id, &credential_id)
        .await?;
    Ok(Json(render::credential(&row)))
}

/// `POST /v1/vaults/{vault_id}/credentials/{credential_id}`
pub(crate) async fn update_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((vault_id, credential_id)): Path<(String, String)>,
    ApiJson(request): ApiJson<UpdateCredentialRequest>,
) -> ApiResult<Json<Value>> {
    require_credential_rotate(&context)?;
    request.validate()?;
    let update = CredentialUpdate {
        display_name: request.display_name,
        metadata: request.metadata,
        auth: request.auth,
    };
    let row = state
        .store
        .update_credential(
            context.workspace_id.as_str(),
            &vault_id,
            &credential_id,
            update,
            state.kms.as_ref(),
            &actor(&context),
        )
        .await?;
    Ok(Json(render::credential(&row)))
}

/// `DELETE /v1/vaults/{vault_id}/credentials/{credential_id}`
pub(crate) async fn delete_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((vault_id, credential_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_credential_rotate(&context)?;
    let id = state
        .store
        .delete_credential(
            context.workspace_id.as_str(),
            &vault_id,
            &credential_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(
        json!({ "type": "vault_credential_deleted", "id": id }),
    ))
}

/// `POST /v1/vaults/{vault_id}/credentials/{credential_id}/archive`
pub(crate) async fn archive_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((vault_id, credential_id)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    require_credential_rotate(&context)?;
    let row = state
        .store
        .archive_credential(
            context.workspace_id.as_str(),
            &vault_id,
            &credential_id,
            &actor(&context),
        )
        .await?;
    Ok(Json(render::credential(&row)))
}

/// `POST /v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate`
pub(crate) async fn validate_credential(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path((vault_id, credential_id)): Path<(String, String)>,
) -> ApiResult<Response> {
    require_credential_rotate(&context)?;
    let Some(credential) = state
        .store
        .load_active_credential(context.workspace_id.as_str(), &vault_id, &credential_id)
        .await?
    else {
        return Err(ApiFailure(ApiError::NotFound(
            "resource not found".to_owned(),
        )));
    };
    if credential.auth_type != "mcp_oauth" {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "credential is not mcp_oauth".to_owned(),
        )));
    }
    let secret = state
        .store
        .decrypt_credential_secret(
            context.workspace_id.as_str(),
            &credential,
            state.kms.as_ref(),
        )
        .await?;
    let auth_state = OAuthCredentialState::parse(&credential.auth_public, &secret);
    let mcp_server_url = credential
        .auth_public
        .get("mcp_server_url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let config = &state.oauth_runtime;
    let service = McpOAuthService::new(
        state.store.clone(),
        state.kms.clone(),
        config.production,
        config.allowed_hosts.clone(),
        config.timeout,
    );
    let secrets = auth_state.scrub_secrets();
    let parts = probe_and_refresh(
        &service,
        context.workspace_id.as_str(),
        &vault_id,
        &credential_id,
        &mcp_server_url,
        &auth_state,
        &secrets,
        &actor(&context),
    )
    .await?;
    let body = json!({
        "type": "vault_credential_validation",
        "credential_id": credential_id,
        "vault_id": vault_id,
        "status": parts.status,
        "validated_at": format_timestamp(time::OffsetDateTime::now_utc()),
        "has_refresh_token": auth_state.has_refresh_token(),
        "mcp_probe": parts.mcp_probe,
        "refresh": parts.refresh,
    });
    let mut response = Json(body).into_response();
    response.headers_mut().insert(
        CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

struct ValidationParts {
    status: &'static str,
    mcp_probe: Option<Value>,
    refresh: Option<Value>,
}

fn probe_json(capture: Option<CapturedHttpResponse>) -> Value {
    json!({
        "method": "initialize",
        "http_response": capture.map(|response| response.to_json()),
    })
}

fn refresh_json(status: &str, capture: Option<CapturedHttpResponse>) -> Value {
    json!({
        "status": status,
        "http_response": capture.map(|response| response.to_json()),
    })
}

#[allow(clippy::too_many_arguments)]
async fn probe_and_refresh(
    service: &McpOAuthService,
    workspace_id: &str,
    vault_id: &str,
    credential_id: &str,
    mcp_server_url: &str,
    auth: &OAuthCredentialState,
    secrets: &[String],
    actor: &str,
) -> ApiResult<ValidationParts> {
    let Some(first) = service
        .probe_mcp_initialize(mcp_server_url, auth.access_token.as_deref(), secrets)
        .await
    else {
        return Ok(ValidationParts {
            status: "unknown",
            mcp_probe: Some(probe_json(None)),
            refresh: None,
        });
    };
    if (200..300).contains(&first.status_code) {
        return Ok(ValidationParts {
            status: "valid",
            mcp_probe: None,
            refresh: None,
        });
    }
    if first.status_code != 401 && first.status_code != 403 {
        return Ok(ValidationParts {
            status: "unknown",
            mcp_probe: Some(probe_json(Some(first))),
            refresh: None,
        });
    }
    let rejected = Some(probe_json(Some(first)));
    let outcome = service
        .refresh_credential(
            workspace_id,
            vault_id,
            credential_id,
            auth.access_token.as_deref(),
            auth.expires_at,
            actor,
        )
        .await?;
    match outcome {
        RefreshOutcome::Succeeded { access_token, .. } => {
            let mut second_secrets = secrets.to_vec();
            second_secrets.push(access_token.clone());
            let refresh = Some(refresh_json("succeeded", None));
            let second = service
                .probe_mcp_initialize(mcp_server_url, Some(&access_token), &second_secrets)
                .await;
            match second {
                None => Ok(ValidationParts {
                    status: "unknown",
                    mcp_probe: Some(probe_json(None)),
                    refresh,
                }),
                Some(capture) if (200..300).contains(&capture.status_code) => Ok(ValidationParts {
                    status: "valid",
                    mcp_probe: None,
                    refresh,
                }),
                Some(capture) if capture.status_code == 401 || capture.status_code == 403 => {
                    Ok(ValidationParts {
                        status: "invalid",
                        mcp_probe: Some(probe_json(Some(capture))),
                        refresh,
                    })
                }
                Some(capture) => Ok(ValidationParts {
                    status: "unknown",
                    mcp_probe: Some(probe_json(Some(capture))),
                    refresh,
                }),
            }
        }
        RefreshOutcome::NoRefreshToken { .. } => Ok(ValidationParts {
            status: "invalid",
            mcp_probe: rejected,
            refresh: Some(refresh_json("no_refresh_token", None)),
        }),
        RefreshOutcome::Failed { http_response } => Ok(ValidationParts {
            status: "invalid",
            mcp_probe: rejected,
            refresh: Some(refresh_json("failed", http_response)),
        }),
        RefreshOutcome::ConnectError { http_response } => Ok(ValidationParts {
            status: "unknown",
            mcp_probe: rejected,
            refresh: Some(refresh_json("connect_error", http_response)),
        }),
        RefreshOutcome::Conflict => Err(ApiFailure(ApiError::Conflict(
            "credential was rotated concurrently".to_owned(),
        ))),
        RefreshOutcome::NotFound => Err(ApiFailure(ApiError::NotFound(
            "resource not found".to_owned(),
        ))),
    }
}
