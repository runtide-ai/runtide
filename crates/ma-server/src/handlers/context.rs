// SPDX-License-Identifier: Apache-2.0

//! `GET /v1/runtide/context` effective caller context.

use axum::Json;
use axum::extract::{Extension, State};
use ma_api::format_timestamp;
use ma_domain::identity::{Permission, Role};
use ma_domain::{Principal, Scope};
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::middleware::ContextAuth;
use crate::middleware::human_auth::archived;
use crate::state::AppState;

fn workspace_json(workspace: &ma_store::identity::WorkspaceRow) -> Value {
    json!({
        "id": workspace.id,
        "name": workspace.name,
        "archived_at": workspace.archived_at.map(format_timestamp),
    })
}

fn principal_json(access: &ma_store::membership::WorkspaceAccess) -> Value {
    json!({
        "id": access.principal_id,
        "kind": access.principal_kind,
        "display_name": access.principal_display_name,
        "roles": access.roles,
    })
}

fn capabilities_json(role: Option<Role>, admin_scope: bool, archived: bool) -> Value {
    let manage = |permission: Permission| {
        !archived && admin_scope && role.is_some_and(|role| role.allows(permission))
    };
    json!({
        "manage_members": manage(Permission::PrincipalManage),
        "manage_workspace": manage(Permission::WorkspaceAdmin),
    })
}

/// `GET /v1/runtide/context`
pub(crate) async fn get_context(
    State(state): State<AppState>,
    Extension(auth): Extension<ContextAuth>,
) -> ApiResult<Json<Value>> {
    match auth {
        ContextAuth::Oidc { user, access: None } => Ok(Json(json!({
            "type": "context",
            "auth_source": user.auth_source.as_str(),
            "user": {
                "id": user.user_id,
                "display_name": user.display_name,
                "email": user.email,
            },
            "workspace": Value::Null,
            "principal": Value::Null,
            "capabilities": capabilities_json(None, false, false),
        }))),
        ContextAuth::Oidc {
            user,
            access: Some(access),
        } => {
            let archived = access.workspace.archived_at.is_some();
            let role = Role::highest(&access.roles);
            Ok(Json(json!({
                "type": "context",
                "auth_source": user.auth_source.as_str(),
                "user": {
                    "id": user.user_id,
                    "display_name": user.display_name,
                    "email": user.email,
                },
                "workspace": workspace_json(&access.workspace),
                "principal": principal_json(&access),
                "capabilities": capabilities_json(role, true, archived),
            })))
        }
        ContextAuth::WorkspaceApiKey(context) => {
            let workspace_id = context.workspace_id.as_str().to_owned();
            let principal_id = match &context.principal {
                Principal::ApiKey { principal_id, .. } => principal_id.clone(),
                _ => None,
            };
            let access = state
                .store
                .get_workspace_access_for_principal(&workspace_id, principal_id.as_deref())
                .await?
                .ok_or_else(|| {
                    ApiFailure(ma_api::ApiError::Permission(
                        "credential principal is no longer active".to_owned(),
                    ))
                })?;
            if access.workspace.archived_at.is_some() {
                return Err(ApiFailure(archived()));
            }
            let role = Role::highest(&access.roles);
            let admin_scope = context.has_scope(Scope::WorkspaceAdmin);
            Ok(Json(json!({
                "type": "context",
                "auth_source": context_auth_source(&context),
                "user": Value::Null,
                "workspace": workspace_json(&access.workspace),
                "principal": principal_json(&access),
                "capabilities": capabilities_json(role, admin_scope, false),
            })))
        }
    }
}

fn context_auth_source(context: &ma_domain::AuthContext) -> &'static str {
    match context.principal {
        Principal::ApiKey { .. } => "workspace_api_key",
        _ => "oidc",
    }
}
