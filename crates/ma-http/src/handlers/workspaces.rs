// SPDX-License-Identifier: Apache-2.0

//! User-level Workspace listing/creation and invitation lookup/accept.

use axum::Json;
use axum::extract::{Extension, State};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::UserAuthContext;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiJson;
use crate::render;
use crate::state::AppState;

const MAX_INVITATION_TOKEN_CHARS: usize = 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateWorkspaceRequest {
    name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InvitationTokenRequest {
    token: String,
}

fn validate_invitation_token(token: &str) -> ApiResult<()> {
    if token.is_empty() || token.chars().count() > MAX_INVITATION_TOKEN_CHARS {
        return Err(ApiFailure(ApiError::InvalidRequest(format!(
            "token must be 1-{MAX_INVITATION_TOKEN_CHARS} characters"
        ))));
    }
    Ok(())
}

fn workspace_membership_json(row: &ma_store::membership::UserWorkspaceMembership) -> Value {
    json!({
        "type": "workspace",
        "id": row.workspace_id,
        "name": row.workspace_name,
        "archived_at": row.archived_at.map(format_timestamp),
        "role": row.role,
        "created_at": format_timestamp(row.created_at),
        "joined_at": format_timestamp(row.joined_at),
    })
}

/// `GET /v1/runtide/workspaces`
pub(crate) async fn list_workspaces(
    State(state): State<AppState>,
    Extension(user): Extension<UserAuthContext>,
) -> ApiResult<Json<Value>> {
    let rows = state.store.list_user_workspaces(&user.user_id).await?;
    Ok(Json(json!({
        "data": rows.iter().map(workspace_membership_json).collect::<Vec<_>>(),
    })))
}

/// `POST /v1/runtide/workspaces`
pub(crate) async fn create_workspace(
    State(state): State<AppState>,
    Extension(user): Extension<UserAuthContext>,
    ApiJson(request): ApiJson<CreateWorkspaceRequest>,
) -> ApiResult<Json<Value>> {
    let workspace_id = new_id(IdPrefix::Workspace);
    let row = state
        .store
        .create_workspace(
            &workspace_id,
            &request.name,
            &user.user_id,
            &user.issuer,
            &user.subject,
            &user.display_name,
        )
        .await?;
    Ok(Json(render::workspace(&row)))
}

/// `POST /v1/runtide/invitations/lookup`
pub(crate) async fn lookup_invitation(
    State(state): State<AppState>,
    Extension(user): Extension<UserAuthContext>,
    ApiJson(request): ApiJson<InvitationTokenRequest>,
) -> ApiResult<Json<Value>> {
    validate_invitation_token(&request.token)?;
    let lookup = state
        .store
        .lookup_invitation(&user.user_id, &request.token)
        .await?;
    Ok(Json(json!({
        "type": "invitation_lookup",
        "invitation_id": lookup.invitation_id,
        "workspace_id": lookup.workspace_id,
        "workspace_name": lookup.workspace_name,
        "role": lookup.role,
        "expires_at": format_timestamp(lookup.expires_at),
        "state": lookup.state.as_str(),
    })))
}

/// `POST /v1/runtide/invitations/accept`
pub(crate) async fn accept_invitation(
    State(state): State<AppState>,
    Extension(user): Extension<UserAuthContext>,
    ApiJson(request): ApiJson<InvitationTokenRequest>,
) -> ApiResult<Json<Value>> {
    validate_invitation_token(&request.token)?;
    let accepted = state.store.accept_invitation(&user, &request.token).await?;
    Ok(Json(json!({
        "type": "invitation_accept",
        "workspace_id": accepted.workspace_id,
        "workspace_name": accepted.workspace_name,
        "role": accepted.role,
        "principal_id": accepted.principal_id,
    })))
}
