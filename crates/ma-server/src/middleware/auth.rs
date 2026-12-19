// SPDX-License-Identifier: Apache-2.0

//! Authentication, authorization, header validation, and idempotency helpers.

use axum::http::HeaderMap;
use axum::http::header::AUTHORIZATION;
use base64::Engine;
use ma_api::{
    AGENT_MEMORY_BETA, ApiError, DREAMING_BETA, MANAGED_AGENTS_BETA, MCP_TUNNELS_BETA,
    SUPPORTED_ANTHROPIC_VERSION,
};
use ma_domain::identity::Permission;
use ma_domain::{AuthContext, Scope};
use ma_store::work::SessionTokenAuth;
use time::OffsetDateTime;

use crate::error::store_error;
use crate::state::AppState;

use super::oidc::{OidcVerifier, authenticate_oidc};

const ADMIN_PREFIX: &str = "/v1/runtide/admin";
const MAX_IDEMPOTENCY_KEY_BYTES: usize = 255;

pub(super) fn is_admin_path(path: &str) -> bool {
    path.starts_with(ADMIN_PREFIX) || path.starts_with("/runtide/admin")
}

/// Returns the resource id for the worker-only Git credential route.
pub(super) fn worker_git_credential_resource(path: &str) -> Option<&str> {
    let segments = api_segments(path);
    match segments.as_slice() {
        [
            "runtide",
            "session-resources",
            resource_id,
            "git-credential",
        ] if !resource_id.is_empty() => Some(resource_id),
        _ => None,
    }
}

pub(super) fn parse_idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let Some(value) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let message = format!(
        "Idempotency-Key must be 1-{MAX_IDEMPOTENCY_KEY_BYTES} characters from A-Z, a-z, 0-9, and -._~:"
    );
    let text = value
        .to_str()
        .map_err(|_| ApiError::InvalidRequest(message.clone()))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > MAX_IDEMPOTENCY_KEY_BYTES
        || !trimmed.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b':')
        })
    {
        return Err(ApiError::InvalidRequest(message));
    }
    Ok(Some(trimmed.to_owned()))
}

fn admin_route_permission(segments: &[&str]) -> Permission {
    match segments.get(2..) {
        Some(["audit_log", ..]) | Some(["workspaces", _, "audit_log", ..]) => Permission::AuditRead,
        Some(["principals", ..])
        | Some(["service_accounts", ..])
        | Some(["workspaces", _, "principals", ..]) => Permission::PrincipalManage,
        _ => Permission::WorkspaceAdmin,
    }
}

pub(super) fn authorize_idempotent_write(
    context: &AuthContext,
    path: &str,
) -> Result<(), ApiError> {
    if is_admin_path(path) {
        let permission = admin_route_permission(&api_segments(path));
        if context.has_scope(Scope::WorkspaceAdmin) && context.allows(permission) {
            return Ok(());
        }
        return Err(ApiError::Permission(
            "credential lacks workspace admin scope".to_owned(),
        ));
    }
    if context.has_scope(Scope::WorkspaceWrite) && context.allows(Permission::ResourceWrite) {
        return Ok(());
    }
    if context.has_scope(Scope::EnvironmentWork) && work_access(path).is_some() {
        return Ok(());
    }
    if matches!(context.principal, ma_domain::Principal::SessionClaim { .. })
        && context.has_scope(Scope::SessionClaimed)
    {
        return Ok(());
    }
    Err(ApiError::Permission(
        "credential lacks workspace write scope".to_owned(),
    ))
}

/// Enforces role-based permissions for admin and workspace route families.
pub(crate) fn authorize_rbac(
    context: &AuthContext,
    method: &str,
    path: &str,
) -> Result<(), ApiError> {
    let segments = api_segments(path);
    if segments.first() == Some(&"runtide") && segments.get(1) == Some(&"admin") {
        if !context.has_scope(Scope::WorkspaceAdmin) {
            return Err(ApiError::Permission(
                "credential lacks workspace admin scope".to_owned(),
            ));
        }
        let permission = admin_route_permission(&segments);
        if !context.allows(permission) {
            return Err(ApiError::Permission(
                "credential role does not allow this admin operation".to_owned(),
            ));
        }
        return Ok(());
    }
    let permission = if matches!(method, "GET" | "HEAD") {
        Permission::ResourceRead
    } else {
        Permission::ResourceWrite
    };
    if !context.allows(permission) {
        return Err(ApiError::Permission(
            "credential role does not allow this operation".to_owned(),
        ));
    }
    Ok(())
}

pub(super) async fn audit_admin_failure(
    state: &AppState,
    context: &AuthContext,
    method: &str,
    path: &str,
) {
    let mut connection = match state.store.scoped_conn(context.workspace_id.as_str()).await {
        Ok(connection) => connection,
        Err(error) => {
            tracing::warn!(%error, "failed to acquire connection for admin failure audit");
            return;
        }
    };
    let action = format!("admin.request.failed:{method}");
    if let Err(error) = state
        .store
        .append_audit(
            &mut connection,
            context.workspace_id.as_str(),
            &crate::handlers::actor(context),
            &action,
            Some("http"),
            Some(path),
            "failure",
            None,
        )
        .await
    {
        tracing::warn!(%error, "failed to write admin failure audit record");
        return;
    }
    if let Err(error) = connection.finish().await {
        tracing::warn!(%error, "failed to commit admin failure audit record");
    }
}

pub(super) fn validate_headers(headers: &HeaderMap, path: &str) -> Result<(), ApiError> {
    let is_admin = path.starts_with(ADMIN_PREFIX) || path.starts_with("/runtide/admin");
    if is_admin || worker_git_credential_resource(path).is_some() {
        return Ok(());
    }
    let beta_values: Vec<&str> = headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    let has_beta = |expected: &str| {
        beta_values
            .iter()
            .any(|beta| beta.split(',').any(|part| part.trim() == expected))
    };
    let route_path = path.strip_prefix("/v1").unwrap_or(path);
    let tunnel_path = route_path == "/tunnels" || route_path.starts_with("/tunnels/");
    let dream_path = route_path == "/dreams" || route_path.starts_with("/dreams/");
    let profile_path = route_path == "/user_profiles" || route_path.starts_with("/user_profiles/");
    let complete_path = route_path == "/complete";
    let optional_beta = route_path == "/files"
        || route_path.starts_with("/files/")
        || route_path == "/skills"
        || route_path.starts_with("/skills/")
        || route_path == "/models"
        || route_path.starts_with("/models/")
        || profile_path
        || complete_path;
    let memory_path = route_path == "/memory_stores" || route_path.starts_with("/memory_stores/");
    if tunnel_path {
        if !has_beta(MCP_TUNNELS_BETA) {
            return Err(ApiError::InvalidRequest(format!(
                "anthropic-beta must include {MCP_TUNNELS_BETA}"
            )));
        }
    } else if dream_path {
        if !has_beta(DREAMING_BETA) && !has_beta(MANAGED_AGENTS_BETA) {
            return Err(ApiError::InvalidRequest(format!(
                "anthropic-beta must include {DREAMING_BETA} or {MANAGED_AGENTS_BETA}"
            )));
        }
    } else if optional_beta {
        // The official SDK sends these beta resources without an anthropic-beta header by default.
    } else if memory_path {
        if !has_beta(MANAGED_AGENTS_BETA) && !has_beta(AGENT_MEMORY_BETA) {
            return Err(ApiError::InvalidRequest(format!(
                "anthropic-beta must include {MANAGED_AGENTS_BETA} or {AGENT_MEMORY_BETA}"
            )));
        }
    } else if !has_beta(MANAGED_AGENTS_BETA) {
        return Err(ApiError::InvalidRequest(format!(
            "anthropic-beta must include {MANAGED_AGENTS_BETA}"
        )));
    }
    if let Some(version) = headers.get("anthropic-version") {
        let value = version.to_str().unwrap_or("");
        if !ma_api::is_supported_anthropic_version(value) {
            return Err(ApiError::InvalidRequest(format!(
                "unsupported anthropic-version; expected {SUPPORTED_ANTHROPIC_VERSION} or {}",
                ma_api::PINNED_SDK_ANTHROPIC_VERSION
            )));
        }
    }
    Ok(())
}

struct PresentedKey {
    value: String,
    from_bearer: bool,
}

fn presented_key(headers: &HeaderMap) -> Option<PresentedKey> {
    if let Some(value) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return Some(PresentedKey {
                value: trimmed.to_owned(),
                from_bearer: false,
            });
        }
    }
    headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| PresentedKey {
            value: value.to_owned(),
            from_bearer: true,
        })
}

fn verify_workspace_header(headers: &HeaderMap, workspace_id: &str) -> Result<(), ApiError> {
    if let Some(header) = headers.get("anthropic-workspace-id") {
        let requested = header.to_str().unwrap_or("");
        if requested != workspace_id {
            return Err(ApiError::NotFound("workspace not found".to_owned()));
        }
    }
    Ok(())
}

async fn authenticate_workspace_key(
    state: &AppState,
    headers: &HeaderMap,
    presented: &str,
) -> Result<AuthContext, ApiError> {
    if !presented.starts_with("ma_key_") {
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    let context = state
        .store
        .authenticate_api_key(presented)
        .await
        .map_err(store_error)?
        .ok_or_else(|| ApiError::Authentication("invalid API key".to_owned()))?;
    verify_workspace_header(headers, context.workspace_id.as_str())?;
    Ok(context)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkAccess {
    WorkspaceItem,
    EnvService,
    EnvServiceOrSession,
}

fn api_segments(path: &str) -> Vec<&str> {
    let mut segments: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    if segments.first() == Some(&"v1") {
        segments.remove(0);
    }
    segments
}

fn work_access(path: &str) -> Option<(&str, WorkAccess)> {
    let segments = api_segments(path);
    if segments.len() < 3 || segments[0] != "environments" || segments[2] != "work" {
        return None;
    }
    let rest = &segments[3..];
    let access = match rest {
        [] | ["stats"] | ["poll"] | [_, "ack"] => WorkAccess::EnvService,
        [_, "heartbeat"] | [_, "stop"] => WorkAccess::EnvServiceOrSession,
        [_] => WorkAccess::WorkspaceItem,
        _ => WorkAccess::EnvService,
    };
    Some((segments[1], access))
}

fn work_id_from_path(path: &str) -> Option<&str> {
    let segments = api_segments(path);
    if segments.len() >= 4 && segments[0] == "environments" && segments[2] == "work" {
        Some(segments[3])
    } else {
        None
    }
}

fn is_heartbeat_path(path: &str) -> bool {
    api_segments(path).last() == Some(&"heartbeat")
}

pub(super) fn is_secret_issuance_path(path: &str, method: &str) -> bool {
    if method != "POST" {
        return false;
    }
    let segments = api_segments(path);
    matches!(
        segments.as_slice(),
        ["runtide", "admin", "api_keys"]
            | ["runtide", "admin", "workspaces", _, "api-keys"]
            | ["runtide", "admin", "environments", _, "keys"]
            | ["runtide", "admin", "principals", _, "api_keys"]
            | ["runtide", "session-resources", _, "git-credential"]
            | ["tunnels", _, "reveal_token"]
            | ["tunnels", _, "rotate_token"]
            | ["user_profiles", _, "enrollment_url"]
    )
}

pub(super) fn well_formed_credential(value: &str) -> bool {
    for prefix in ["ma_key_", "ma_env_", "ma_st_"] {
        if let Some(suffix) = value.strip_prefix(prefix) {
            return suffix.len() == 43
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
        }
    }
    is_jwt_candidate(value)
}

#[allow(clippy::too_many_lines)]
pub(super) async fn authenticate(
    state: &AppState,
    headers: &HeaderMap,
    method: &str,
    path: &str,
    oidc: Option<&OidcVerifier>,
) -> Result<AuthContext, ApiError> {
    let presented = presented_key(headers)
        .ok_or_else(|| ApiError::Authentication("missing API key".to_owned()))?;
    let value = presented.value.as_str();
    if !well_formed_credential(value) {
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    if worker_git_credential_resource(path).is_some() {
        if presented.from_bearer && value.starts_with("ma_st_") {
            let token = state
                .store
                .authenticate_session_token_scoped(value)
                .await
                .map_err(store_error)?
                .ok_or_else(|| ApiError::Authentication("invalid session token".to_owned()))?;
            verify_workspace_header(headers, &token.workspace_id)?;
            return authorize_session_token(state, token, method, path).await;
        }
        return Err(ApiError::Permission(
            "session token is required on this route".to_owned(),
        ));
    }
    let is_admin = path.starts_with(ADMIN_PREFIX) || path.starts_with("/runtide/admin");
    if is_admin {
        if value.starts_with("ma_key_") {
            return authenticate_workspace_key(state, headers, value).await;
        }
        if presented.from_bearer {
            if let Some(verifier) = oidc
                && is_jwt_candidate(value)
            {
                return authenticate_oidc(state, verifier, headers, value).await;
            }
            if value.starts_with("ma_env_")
                && let Some(context) = state
                    .store
                    .authenticate_environment_key(value)
                    .await
                    .map_err(store_error)?
            {
                verify_workspace_header(headers, context.workspace_id.as_str())?;
                return Err(ApiError::Permission(
                    "credential is not allowed on admin routes".to_owned(),
                ));
            }
            if value.starts_with("ma_st_")
                && state
                    .store
                    .authenticate_session_token_scoped(value)
                    .await
                    .map_err(store_error)?
                    .is_some()
            {
                return Err(ApiError::Permission(
                    "credential is not allowed on admin routes".to_owned(),
                ));
            }
        }
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    if presented.from_bearer
        && let Some(verifier) = oidc
        && !value.starts_with("ma_env_")
        && !value.starts_with("ma_st_")
        && is_jwt_candidate(value)
    {
        let context = authenticate_oidc(state, verifier, headers, value).await?;
        if let Some((_environment_id, access)) = work_access(path)
            && access != WorkAccess::WorkspaceItem
        {
            return Err(ApiError::Permission(
                "OIDC credentials cannot access environment work routes".to_owned(),
            ));
        }
        return Ok(context);
    }
    if presented.from_bearer && value.starts_with("ma_st_") {
        let token = state
            .store
            .authenticate_session_token_scoped(value)
            .await
            .map_err(store_error)?
            .ok_or_else(|| ApiError::Authentication("invalid session token".to_owned()))?;
        verify_workspace_header(headers, &token.workspace_id)?;
        if let Some((environment_id, access)) = work_access(path)
            && access == WorkAccess::EnvServiceOrSession
        {
            let work_id = work_id_from_path(path).unwrap_or("");
            if token.work_id != work_id || token.work_environment_id != environment_id {
                return Err(ApiError::NotFound("work not found".to_owned()));
            }
            let now = OffsetDateTime::now_utc();
            let is_heartbeat = is_heartbeat_path(path);
            let is_stop = api_segments(path).last() == Some(&"stop");
            let allowed = if is_heartbeat {
                token.session_heartbeat_allowed(now)
            } else if is_stop {
                token.session_stop_allowed(now)
            } else {
                token.session_access_allowed(now)
            };
            if !allowed {
                return Err(if is_heartbeat {
                    ApiError::HeartbeatPreconditionFailed(
                        "session token is no longer active".to_owned(),
                    )
                } else {
                    ApiError::PreconditionFailed("session token is no longer active".to_owned())
                });
            }
            return Ok(token.into_auth_context());
        }
        return authorize_session_token(state, token, method, path).await;
    }
    if presented.from_bearer && value.starts_with("ma_env_") {
        let context = state
            .store
            .authenticate_environment_key(value)
            .await
            .map_err(store_error)?
            .ok_or_else(|| ApiError::Authentication("invalid environment key".to_owned()))?;
        verify_workspace_header(headers, context.workspace_id.as_str())?;
        let Some((environment_id, access)) = work_access(path) else {
            return Err(ApiError::Permission(
                "environment key cannot access this route".to_owned(),
            ));
        };
        if access == WorkAccess::WorkspaceItem {
            return Err(ApiError::Permission(
                "environment key cannot access workspace work routes".to_owned(),
            ));
        }
        let bound = match &context.binding {
            ma_domain::Binding::Environment { environment_id } => environment_id.as_str(),
            _ => "",
        };
        if bound != environment_id {
            return Err(ApiError::Permission(
                "environment key cannot access this environment".to_owned(),
            ));
        }
        return Ok(context);
    }
    if value.starts_with("ma_env_") || value.starts_with("ma_st_") {
        if !presented.from_bearer {
            let valid_env = state
                .store
                .authenticate_environment_key(value)
                .await
                .map_err(store_error)?
                .is_some();
            let valid_session = if valid_env {
                true
            } else {
                state
                    .store
                    .authenticate_session_token_scoped(value)
                    .await
                    .map_err(store_error)?
                    .is_some()
            };
            if valid_env || valid_session {
                return Err(ApiError::Permission(
                    "credential is not allowed on this route".to_owned(),
                ));
            }
        }
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    if let Some((_environment_id, access)) = work_access(path)
        && access != WorkAccess::WorkspaceItem
    {
        if value.starts_with("ma_key_") {
            let _ = authenticate_workspace_key(state, headers, value).await?;
            return Err(ApiError::Permission(
                "workspace API key cannot access environment work routes".to_owned(),
            ));
        }
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    if !value.starts_with("ma_key_") {
        return Err(ApiError::Authentication("invalid API key".to_owned()));
    }
    authenticate_workspace_key(state, headers, value).await
}

fn is_jwt_candidate(value: &str) -> bool {
    value.split('.').count() == 3
}

fn session_stale_error() -> ApiError {
    ApiError::PreconditionFailed("session token is no longer active".to_owned())
}

fn session_denied_error() -> ApiError {
    ApiError::Permission("session token cannot access this route".to_owned())
}

async fn authorize_session_token(
    state: &AppState,
    token: SessionTokenAuth,
    method: &str,
    path: &str,
) -> Result<AuthContext, ApiError> {
    let workspace_id = token.workspace_id.clone();
    ma_store::rls::with_workspace_context(
        workspace_id,
        authorize_session_token_inner(state, token, method, path),
    )
    .await
}

async fn authorize_session_token_inner(
    state: &AppState,
    token: SessionTokenAuth,
    method: &str,
    path: &str,
) -> Result<AuthContext, ApiError> {
    let segments = api_segments(path);
    if segments.is_empty() {
        return Err(session_denied_error());
    }
    let now = OffsetDateTime::now_utc();
    match segments[0] {
        "runtide" if worker_git_credential_resource(path).is_some() => {
            if method != "POST" {
                return Err(session_denied_error());
            }
            if !token.session_access_allowed(now) {
                return Err(session_stale_error());
            }
            Ok(token.into_auth_context())
        }
        "sessions" if segments.len() >= 2 => {
            if segments[1] != token.session_id {
                return Err(ApiError::NotFound("session not found".to_owned()));
            }
            let allowed = match segments.as_slice() {
                ["sessions", _] => method == "GET",
                ["sessions", _, "events"] => matches!(method, "GET" | "POST"),
                ["sessions", _, "events", "stream"] => method == "GET",
                ["sessions", _, "threads"] => method == "GET",
                ["sessions", _, "threads", _] => method == "GET",
                ["sessions", _, "threads", _, "events"] => method == "GET",
                ["sessions", _, "threads", _, "stream"] => method == "GET",
                _ => false,
            };
            if !allowed {
                return Err(session_denied_error());
            }
            if !token.session_access_allowed(now) {
                return Err(session_stale_error());
            }
            Ok(token.into_auth_context())
        }
        "files" if segments.len() >= 2 => {
            let allowed = match segments.as_slice() {
                ["files", _] => method == "GET",
                ["files", _, "content"] => method == "GET",
                _ => false,
            };
            if !allowed {
                return Err(session_denied_error());
            }
            if !token.session_access_allowed(now) {
                return Err(session_stale_error());
            }
            let file_id = segments[1];
            let attached = state
                .store
                .session_has_file(&token.workspace_id, &token.session_id, file_id)
                .await
                .map_err(store_error)?;
            if !attached {
                return Err(ApiError::NotFound("file not found".to_owned()));
            }
            Ok(token.into_auth_context())
        }
        "skills" if segments.len() >= 2 => {
            let (version, allowed) = match segments.as_slice() {
                ["skills", _] => (None, method == "GET"),
                ["skills", _, "versions"] => (None, method == "GET"),
                ["skills", _, "versions", version] => (Some(*version), method == "GET"),
                ["skills", _, "versions", version, "content"] => (Some(*version), method == "GET"),
                _ => (None, false),
            };
            if !allowed {
                return Err(session_denied_error());
            }
            if !token.session_access_allowed(now) {
                return Err(session_stale_error());
            }
            let skill_id = segments[1];
            let resolved_version = match version {
                Some(value) => Some(
                    state
                        .store
                        .get_skill_version(&token.workspace_id, skill_id, value)
                        .await
                        .map_err(store_error)?,
                ),
                None => None,
            };
            let declared = state
                .store
                .session_declares_skill(
                    &token.workspace_id,
                    &token.session_id,
                    skill_id,
                    resolved_version.as_ref(),
                )
                .await
                .map_err(store_error)?;
            if !declared {
                return Err(ApiError::NotFound("skill not found".to_owned()));
            }
            Ok(token.into_auth_context())
        }
        "memory_stores" if segments.len() >= 2 => {
            let (allowed, write) = match segments.as_slice() {
                ["memory_stores", _] => (method == "GET", false),
                ["memory_stores", _, "memories"] => match method {
                    "GET" => (true, false),
                    "POST" => (true, true),
                    _ => (false, false),
                },
                ["memory_stores", _, "memories", _] => match method {
                    "GET" => (true, false),
                    "POST" | "DELETE" => (true, true),
                    _ => (false, false),
                },
                ["memory_stores", _, "memory_versions"] => (method == "GET", false),
                ["memory_stores", _, "memory_versions", _] => (method == "GET", false),
                ["memory_stores", _, "memory_versions", _, "redact"] => (method == "POST", true),
                _ => (false, false),
            };
            if !allowed {
                return Err(session_denied_error());
            }
            if !token.session_memory_access_allowed(now) {
                return Err(session_stale_error());
            }
            let store_id = segments[1];
            let access = state
                .store
                .session_memory_access(&token.workspace_id, &token.session_id, store_id)
                .await
                .map_err(store_error)?;
            let Some(access) = access else {
                return Err(ApiError::NotFound("memory store not found".to_owned()));
            };
            if write && access != "read_write" {
                return Err(ApiError::Permission(
                    "session token lacks write access to this memory store".to_owned(),
                ));
            }
            Ok(token.into_auth_context())
        }
        _ => Err(session_denied_error()),
    }
}
fn encode_cursor(value: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value)
}

/// Decodes an opaque page cursor.
pub(crate) fn decode_cursor(cursor: Option<&str>) -> Result<Option<String>, ApiError> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    if cursor.is_empty() {
        return Ok(None);
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| ApiError::InvalidRequest("invalid page cursor".to_owned()))?;
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| ApiError::InvalidRequest("invalid page cursor".to_owned()))
}

/// Encodes an opaque page cursor from a resource ID.
pub(crate) fn encode_page_cursor(id: &str) -> String {
    encode_cursor(id)
}

#[cfg(test)]
pub(super) fn extract_api_key(headers: &HeaderMap) -> Option<String> {
    presented_key(headers).map(|key| key.value)
}
