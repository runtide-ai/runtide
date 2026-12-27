// SPDX-License-Identifier: Apache-2.0

//! User-level and context authentication lanes plus their request pipelines.

use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::header::RETRY_AFTER;
use axum::http::{HeaderMap, HeaderValue};
use axum::middleware::Next;
use axum::response::Response;
use ma_api::ApiError;
use ma_domain::{AuthContext, ErrorCode, UserAuthContext};
use ma_store::membership::WorkspaceAccess;

use crate::error::{error_response, store_error};
use crate::state::AppState;

use super::api_path::ApiPath;
use super::auth::{
    authenticate_workspace_key, is_jwt_candidate, parse_idempotency_key, presented_key,
    well_formed_credential,
};
use super::human_auth::{human_workspace_selection, resolve_active_human_access, verify_oidc_user};
use super::oidc::OidcVerifier;

/// Credential context attached to `GET /v1/runtide/context`.
#[derive(Debug, Clone)]
pub(crate) enum ContextAuth {
    /// Verified OIDC user with an optional validated Workspace membership.
    Oidc {
        user: UserAuthContext,
        access: Option<WorkspaceAccess>,
    },
    /// Workspace API key fixed to its Workspace.
    WorkspaceApiKey(AuthContext),
}

/// Route family selected by the identity lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdentityLane {
    /// OIDC-only user-level routes with no Workspace selection.
    User,
    /// Context route accepting OIDC or Workspace API key.
    Context,
}

/// Classifies the new Runtide identity routes.
pub(crate) fn lane_for(method: &str, api: &ApiPath<'_>) -> Option<IdentityLane> {
    let segments = api.segments();
    match segments {
        ["runtide", "workspaces"] if matches!(method, "GET" | "POST") => Some(IdentityLane::User),
        ["runtide", "invitations", "lookup" | "accept"] if method == "POST" => {
            Some(IdentityLane::User)
        }
        ["runtide", "context"] if method == "GET" => Some(IdentityLane::Context),
        _ => None,
    }
}

fn rejects_idempotency_key(method: &str, api: &ApiPath<'_>) -> bool {
    if lane_for(method, api) == Some(IdentityLane::User) {
        return true;
    }
    method == "POST" && api.segments() == ["runtide", "admin", "invitations"]
}

/// Rejects `Idempotency-Key` with the coded error on user-level routes and
/// secret-issuance invitation creation before body processing.
pub(crate) fn reject_unsupported_idempotency(
    headers: &HeaderMap,
    method: &str,
    api: &ApiPath<'_>,
) -> Result<(), ApiError> {
    if !rejects_idempotency_key(method, api) {
        return Ok(());
    }
    let key = parse_idempotency_key(headers)?;
    if key.is_some() {
        return Err(ApiError::invalid_for_code(
            ErrorCode::IdempotencyNotSupported.as_str(),
            "Idempotency-Key is not supported on this route",
        ));
    }
    Ok(())
}

fn retry_after_response(mut response: Response, retry_after_seconds: i64) -> Response {
    if let Ok(value) = HeaderValue::from_str(&retry_after_seconds.to_string()) {
        response.headers_mut().insert(RETRY_AFTER, value);
    }
    response
}

async fn verify_user(
    state: &AppState,
    oidc: Option<&OidcVerifier>,
    presented: &super::auth::PresentedKey,
) -> Result<(UserAuthContext, super::OidcClaims), ApiError> {
    if !presented.from_bearer
        || !is_jwt_candidate(&presented.value)
        || !well_formed_credential(&presented.value)
    {
        return Err(ApiError::Authentication("invalid bearer token".to_owned()));
    }
    let verifier =
        oidc.ok_or_else(|| ApiError::Authentication("invalid bearer token".to_owned()))?;
    let (claims, user) = verify_oidc_user(state, verifier, &presented.value).await?;
    Ok((user, claims))
}

async fn authenticate_user_level(
    state: &AppState,
    oidc: Option<&OidcVerifier>,
    headers: &HeaderMap,
) -> Result<UserAuthContext, ApiError> {
    let presented = presented_key(headers)
        .ok_or_else(|| ApiError::Authentication("missing API key".to_owned()))?;
    if !well_formed_credential(&presented.value) {
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    if presented.value.starts_with("ma_key_")
        || presented.value.starts_with("ma_env_")
        || presented.value.starts_with("ma_st_")
    {
        return Err(ApiError::permission_for_code(
            ErrorCode::HumanIdentityRequired.as_str(),
            "human OIDC identity is required on this route",
        ));
    }
    let (user, _) = verify_user(state, oidc, &presented).await?;
    Ok(user)
}

async fn authenticate_context(
    state: &AppState,
    oidc: Option<&OidcVerifier>,
    headers: &HeaderMap,
) -> Result<ContextAuth, ApiError> {
    let presented = presented_key(headers)
        .ok_or_else(|| ApiError::Authentication("missing API key".to_owned()))?;
    if !well_formed_credential(&presented.value) {
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    if presented.value.starts_with("ma_key_") {
        let context = authenticate_workspace_key(state, headers, &presented.value).await?;
        return Ok(ContextAuth::WorkspaceApiKey(context));
    }
    if presented.value.starts_with("ma_env_") || presented.value.starts_with("ma_st_") {
        return Err(ApiError::permission_for_code(
            ErrorCode::ContextCredentialRequired.as_str(),
            "context requires an OIDC bearer or workspace API key",
        ));
    }
    let (user, claims) = verify_user(state, oidc, &presented).await?;
    let selected = human_workspace_selection(headers, claims.workspace_id.as_deref())?;
    let access = match selected {
        Some(workspace_id) => {
            Some(resolve_active_human_access(state, &workspace_id, &user.user_id).await?)
        }
        None => None,
    };
    Ok(ContextAuth::Oidc { user, access })
}

async fn enforce_workspace_rate_limit(
    state: &AppState,
    workspace_id: &str,
) -> Result<(), Response> {
    match state.store.check_rate_limit(workspace_id).await {
        Ok(decision) if decision.allowed => Ok(()),
        Ok(decision) => {
            let mut response = error_response(&ApiError::RateLimit(
                "workspace request rate limit exceeded".to_owned(),
            ));
            if let Some(seconds) = decision.retry_after_seconds {
                response = retry_after_response(response, seconds);
            }
            Err(response)
        }
        Err(error) => Err(error_response(&store_error(error))),
    }
}

fn enforce_user_rate_limit(state: &AppState, user_id: &str) -> Result<(), Response> {
    state
        .auth_limiter
        .check_user(user_id)
        .map_err(|retry_after_seconds| {
            retry_after_response(
                error_response(&ApiError::rate_limit_for_code(
                    ErrorCode::UserRateLimited.as_str(),
                    "user request rate limit exceeded",
                )),
                i64::from(retry_after_seconds),
            )
        })
}

async fn body_or_error(state: &AppState, body: Body) -> Result<axum::body::Bytes, Response> {
    to_bytes(body, state.max_body_bytes).await.map_err(|_| {
        error_response(&ApiError::RequestTooLarge(
            "request body exceeds the configured limit".to_owned(),
        ))
    })
}

async fn run_user(
    state: AppState,
    parts: axum::http::request::Parts,
    body: Body,
    oidc: Option<Arc<OidcVerifier>>,
    next: Next,
    permit: tokio::sync::OwnedSemaphorePermit,
    api: &ApiPath<'_>,
) -> Response {
    let user = match authenticate_user_level(&state, oidc.as_deref(), &parts.headers).await {
        Ok(user) => user,
        Err(error) => return error_response(&error),
    };
    drop(permit);
    if let Some(error) = state.isolation_guard.protected_request_error() {
        return error_response(&error);
    }
    if let Err(response) = enforce_user_rate_limit(&state, &user.user_id) {
        return response;
    }
    if let Err(error) = reject_unsupported_idempotency(&parts.headers, parts.method.as_str(), api) {
        return error_response(&error);
    }
    let bytes = match body_or_error(&state, body).await {
        Ok(bytes) => bytes,
        Err(response) => return response,
    };
    let mut request = axum::http::Request::from_parts(parts, Body::from(bytes));
    request.extensions_mut().insert(user);
    next.run(request).await
}

async fn finish_context_request(
    state: &AppState,
    parts: axum::http::request::Parts,
    body: Body,
    auth: ContextAuth,
    next: Next,
) -> Response {
    let bytes = match body_or_error(state, body).await {
        Ok(bytes) => bytes,
        Err(response) => return response,
    };
    let mut request = axum::http::Request::from_parts(parts, Body::from(bytes));
    request.extensions_mut().insert(auth);
    next.run(request).await
}

async fn run_context(
    state: AppState,
    parts: axum::http::request::Parts,
    body: Body,
    oidc: Option<Arc<OidcVerifier>>,
    next: Next,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Response {
    let auth = match authenticate_context(&state, oidc.as_deref(), &parts.headers).await {
        Ok(auth) => auth,
        Err(error) => return error_response(&error),
    };
    drop(permit);
    if let Some(error) = state.isolation_guard.protected_request_error() {
        return error_response(&error);
    }
    let workspace_id = match &auth {
        ContextAuth::Oidc {
            access: Some(access),
            ..
        } => Some(access.workspace.id.clone()),
        ContextAuth::Oidc { access: None, user } => {
            if let Err(response) = enforce_user_rate_limit(&state, &user.user_id) {
                return response;
            }
            None
        }
        ContextAuth::WorkspaceApiKey(context) => Some(context.workspace_id.as_str().to_owned()),
    };
    if let Some(workspace_id) = workspace_id {
        if let Err(response) = enforce_workspace_rate_limit(&state, &workspace_id).await {
            return response;
        }
        ma_store::rls::with_workspace_context(
            workspace_id,
            finish_context_request(&state, parts, body, auth, next),
        )
        .await
    } else {
        finish_context_request(&state, parts, body, auth, next).await
    }
}

/// Runs the identity lane pipeline for a classified route.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    state: AppState,
    parts: axum::http::request::Parts,
    body: Body,
    oidc: Option<Arc<OidcVerifier>>,
    next: Next,
    lane: IdentityLane,
    permit: tokio::sync::OwnedSemaphorePermit,
    api: &ApiPath<'_>,
) -> Response {
    match lane {
        IdentityLane::User => run_user(state, parts, body, oidc, next, permit, api).await,
        IdentityLane::Context => run_context(state, parts, body, oidc, next, permit).await,
    }
}
