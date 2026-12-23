// SPDX-License-Identifier: Apache-2.0

//! Shared human OIDC authentication, workspace selection/assertion,
//! active-membership resolution, and archive gating.

use axum::http::HeaderMap;
use ma_api::ApiError;
use ma_domain::identity::Role;
use ma_domain::{
    AuthContext, AuthSource, Binding, ErrorCode, Principal, UserAuthContext, WorkspaceId,
};
use ma_store::membership::WorkspaceAccess;

use crate::error::store_error;
use crate::state::AppState;

use super::oidc::{OidcClaims, OidcVerifier};

pub(super) fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn selection_required() -> ApiError {
    ApiError::invalid_for_code(
        ErrorCode::WorkspaceSelectionRequired.as_str(),
        "workspace selection is required",
    )
}

pub(crate) fn not_accessible() -> ApiError {
    ApiError::permission_for_code(
        ErrorCode::WorkspaceNotAccessible.as_str(),
        "workspace is not accessible",
    )
}

pub(crate) fn archived() -> ApiError {
    ApiError::permission_for_code(
        ErrorCode::WorkspaceArchived.as_str(),
        "workspace is archived",
    )
}

/// Resolves the human OIDC Workspace selection. `x-runtide-workspace-id` is a
/// non-authorizing selector that overrides the optional verified workspace
/// claim; `anthropic-workspace-id` is only an assertion and never creates a
/// selection. Selection is validated against membership by the caller.
pub(super) fn human_workspace_selection(
    headers: &HeaderMap,
    default_claim: Option<&str>,
) -> Result<Option<String>, ApiError> {
    let selector = header_value(headers, "x-runtide-workspace-id").map(str::to_owned);
    let selected = selector.or_else(|| default_claim.map(str::to_owned));
    if let Some(assertion) = header_value(headers, "anthropic-workspace-id") {
        match selected.as_deref() {
            Some(workspace_id) if workspace_id == assertion => {}
            Some(_) => return Err(not_accessible()),
            None => return Err(selection_required()),
        }
    }
    Ok(selected)
}

/// Verifies an OIDC bearer and resolves or creates only the global user and
/// identity mapping. No Workspace, principal, membership, or viewer is created.
pub(super) async fn verify_oidc_user(
    state: &AppState,
    verifier: &OidcVerifier,
    token: &str,
) -> Result<(OidcClaims, UserAuthContext), ApiError> {
    let claims = verifier.verify(token).await.map_err(|error| {
        tracing::debug!(%error, "OIDC bearer token verification failed");
        ApiError::Authentication("invalid bearer token".to_owned())
    })?;
    let issuer = ma_store::identity_global::normalize_oidc_issuer(&claims.issuer)
        .map_err(|_| ApiError::Authentication("invalid bearer token".to_owned()))?;
    let subject = ma_store::identity_global::normalize_oidc_subject(&claims.subject)
        .map_err(|_| ApiError::Authentication("invalid bearer token".to_owned()))?;
    let display = claims.display_name.as_deref().unwrap_or(&subject);
    let resolved = state
        .store
        .resolve_oidc_identity(&issuer, &subject, display)
        .await
        .map_err(store_error)?;
    let user = UserAuthContext {
        user_id: resolved.user_id,
        issuer,
        subject,
        display_name: resolved.display_name,
        email: claims.email.clone(),
        auth_source: AuthSource::Oidc,
    };
    Ok((claims, user))
}

/// Resolves an active human membership (including archived Workspaces).
/// Unknown, non-member, removed, and disabled memberships share one coded
/// `workspace_not_accessible` error.
pub(super) async fn resolve_active_human_access(
    state: &AppState,
    workspace_id: &str,
    user_id: &str,
) -> Result<WorkspaceAccess, ApiError> {
    state
        .store
        .get_active_human_workspace_access(workspace_id, user_id)
        .await
        .map_err(store_error)?
        .ok_or_else(not_accessible)
}

pub(super) fn effective_role(access: &WorkspaceAccess) -> Result<Role, ApiError> {
    Role::highest(&access.roles)
        .ok_or_else(|| ApiError::Permission("workspace membership has no role".to_owned()))
}

/// Rejects data/admin access to an archived Workspace after credential and
/// membership validation. Context/list read-only exceptions handle archive
/// state explicitly and do not call this helper.
///
/// API-key requests resolve the Workspace archive state with this one read;
/// membership-based callers already carry `WorkspaceAccess.workspace.archived_at`
/// and reuse it instead of issuing a second Workspace query.
pub(super) async fn ensure_workspace_not_archived(
    state: &AppState,
    workspace_id: &str,
) -> Result<(), ApiError> {
    let workspace = state
        .store
        .get_workspace(workspace_id)
        .await
        .map_err(store_error)?;
    if workspace.archived_at.is_some() {
        return Err(archived());
    }
    Ok(())
}

fn authorize_membership_archive(access: &WorkspaceAccess) -> Result<(), ApiError> {
    if access.workspace.archived_at.is_some() {
        return Err(archived());
    }
    Ok(())
}

/// Workspace-selected human OIDC authentication: verify the global identity,
/// resolve the selector/default claim, require active membership, then apply
/// the archived-Workspace gate.
pub(super) async fn authenticate_oidc(
    state: &AppState,
    verifier: &OidcVerifier,
    headers: &HeaderMap,
    token: &str,
) -> Result<AuthContext, ApiError> {
    let (claims, user) = verify_oidc_user(state, verifier, token).await?;
    let workspace_id = human_workspace_selection(headers, claims.workspace_id.as_deref())?
        .ok_or_else(selection_required)?;
    let access = resolve_active_human_access(state, &workspace_id, &user.user_id).await?;
    authorize_membership_archive(&access)?;
    let role = effective_role(&access)?;
    let scopes = role.scopes();
    Ok(AuthContext {
        workspace_id: WorkspaceId::new(access.workspace.id),
        principal: Principal::Oidc {
            id: access.principal_id,
            identity_provider: user.issuer,
            external_subject: user.subject,
            role,
        },
        scopes,
        binding: Binding::Workspace,
    })
}
