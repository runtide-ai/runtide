// SPDX-License-Identifier: Apache-2.0

//! Workspace API-key authentication and fixed-binding header verification.

use axum::http::HeaderMap;
use ma_api::ApiError;
use ma_domain::AuthContext;

use crate::authz::AuthenticatedRequest;
use crate::error::store_error;
use crate::state::AppState;

/// Verifies the optional fixed-binding `anthropic-workspace-id` assertion.
pub(super) fn verify_workspace_header(
    headers: &HeaderMap,
    workspace_id: &str,
) -> Result<(), ApiError> {
    if let Some(header) = headers.get("anthropic-workspace-id") {
        let requested = header.to_str().unwrap_or("");
        if requested != workspace_id {
            return Err(ApiError::NotFound("workspace not found".to_owned()));
        }
    }
    Ok(())
}

/// Authenticates a workspace API key and returns its context, Workspace archive
/// state, and same-request authorization facts from one database query.
pub(super) async fn authenticate_workspace_key_record(
    state: &AppState,
    headers: &HeaderMap,
    presented: &str,
) -> Result<AuthenticatedRequest, ApiError> {
    if !presented.starts_with("ma_key_") {
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    let authenticated = state
        .store
        .authenticate_api_key(presented)
        .await
        .map_err(store_error)?
        .ok_or_else(|| ApiError::Authentication("invalid API key".to_owned()))?;
    verify_workspace_header(headers, authenticated.context.workspace_id.as_str())?;
    Ok(AuthenticatedRequest::workspace_api_key(authenticated))
}

/// Authenticates a workspace API key and returns its auth context.
pub(super) async fn authenticate_workspace_key(
    state: &AppState,
    headers: &HeaderMap,
    presented: &str,
) -> Result<AuthContext, ApiError> {
    authenticate_workspace_key_record(state, headers, presented)
        .await
        .map(|authenticated| authenticated.auth)
}
