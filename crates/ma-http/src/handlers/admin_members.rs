// SPDX-License-Identifier: Apache-2.0

//! Current-Workspace member and invitation administration.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::format_timestamp;
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::AuthContext;
use ma_domain::identity::Permission;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::ApiResult;
use crate::extract::ApiJson;
use crate::handlers::{actor_authority, require_admin, require_permission};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateInvitationRequest {
    role: String,
}

fn member_json(member: &ma_store::identity_global::WorkspaceMember) -> Value {
    json!({
        "type": "workspace_member",
        "user_id": member.user_id,
        "principal_id": member.principal_id,
        "display_name": member.display_name,
        "email": member.email,
        "roles": member.roles,
        "status": member.status,
        "created_at": format_timestamp(member.created_at),
        "joined_at": format_timestamp(member.joined_at),
    })
}

fn invitation_json(row: &ma_store::invitation::WorkspaceInvitationSummary) -> Value {
    json!({
        "type": "invitation",
        "id": row.id,
        "workspace_id": row.workspace_id,
        "role": row.role,
        "created_by_display_name": row.created_by_display_name,
        "expires_at": format_timestamp(row.expires_at),
        "created_at": format_timestamp(row.created_at),
        "status": row.status,
        "revoked_at": row.revoked_at.map(format_timestamp),
    })
}

/// `GET /v1/runtide/admin/members`
pub(crate) async fn list_members(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let authority = actor_authority(&context);
    let members = state
        .store
        .list_workspace_members_for_authority(&authority)
        .await?;
    Ok(Json(json!({
        "data": members.iter().map(member_json).collect::<Vec<_>>(),
    })))
}

/// `DELETE /v1/runtide/admin/members/{principal_id}`
pub(crate) async fn remove_member(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(principal_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_permission(&context, Permission::PrincipalManage)?;
    let authority = actor_authority(&context);
    let removed = state
        .store
        .remove_workspace_member(&authority, &principal_id)
        .await?;
    Ok(Json(json!({
        "type": "workspace_member",
        "user_id": removed.user_id,
        "principal_id": removed.principal_id,
        "roles": removed.roles,
        "status": "removed",
        "removed_at": format_timestamp(removed.removed_at),
    })))
}

/// `GET /v1/runtide/admin/invitations`
pub(crate) async fn list_invitations(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let authority = actor_authority(&context);
    let rows = state.store.list_invitations(&authority).await?;
    Ok(Json(json!({
        "data": rows.iter().map(invitation_json).collect::<Vec<_>>(),
    })))
}

/// `POST /v1/runtide/admin/invitations`
pub(crate) async fn create_invitation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiJson(request): ApiJson<CreateInvitationRequest>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let authority = actor_authority(&context);
    let invitation_id = new_id(IdPrefix::Invitation);
    let issued = state
        .store
        .create_invitation(&authority, &invitation_id, &request.role)
        .await?;
    Ok(Json(json!({
        "type": "invitation",
        "id": issued.id,
        "workspace_id": issued.workspace_id,
        "role": issued.role,
        "expires_at": format_timestamp(issued.expires_at),
        "created_at": format_timestamp(issued.created_at),
        "token": issued.token,
    })))
}

/// `DELETE /v1/runtide/admin/invitations/{invitation_id}`
pub(crate) async fn revoke_invitation(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(invitation_id): Path<String>,
) -> ApiResult<Json<Value>> {
    require_admin(&context)?;
    let authority = actor_authority(&context);
    let row = state
        .store
        .revoke_invitation(&authority, &invitation_id)
        .await?;
    Ok(Json(invitation_json(&row)))
}
