// SPDX-License-Identifier: Apache-2.0

//! HTTP handlers for the control-plane API surface.

pub(crate) mod admin;
pub(crate) mod admin_members;
pub(crate) mod admin_prices;
pub(crate) mod agents;
pub(crate) mod audit;
pub(crate) mod complete;
pub(crate) mod context;
pub(crate) mod deployment_runs;
pub(crate) mod deployments;
pub(crate) mod dreams;
pub(crate) mod environments;
pub(crate) mod files;
pub(crate) mod git_credential;
pub(crate) mod harnesses;
pub(crate) mod launcher;
pub(crate) mod memory;
pub(crate) mod models;
pub(crate) mod runtime_settings;
pub(crate) mod session_effective_tools;
pub(crate) mod session_events;
pub(crate) mod session_resources;
pub(crate) mod session_threads;
pub(crate) mod sessions;
pub(crate) mod sharing;
pub(crate) mod skills;
pub(crate) mod sse;
pub(crate) mod tunnels;
pub(crate) mod user_profiles;
pub(crate) mod vaults;
pub(crate) mod work;
pub(crate) mod worker_launch;
pub(crate) mod workspaces;

use ma_api::ApiError;
use ma_api::pagination::PageLimit;
use ma_domain::identity::Permission;
use ma_domain::{AuthContext, Principal, Scope};
use ma_store::authority::ActorAuthority;
use serde_json::Value;

use crate::error::ApiFailure;
use crate::middleware::encode_page_cursor;

/// Builds explicit store authority from an authenticated Workspace context.
pub(crate) fn actor_authority(context: &AuthContext) -> ActorAuthority {
    ActorAuthority::from_context(context)
}

/// Builds an audit actor label from the authenticated principal.
pub(crate) fn actor(context: &AuthContext) -> String {
    match &context.principal {
        Principal::ApiKey { id, .. } => format!("api_key:{id}"),
        Principal::Oidc {
            id,
            identity_provider,
            ..
        } => format!("oidc:{id}:{identity_provider}"),
        Principal::EnvironmentKey { id } => format!("environment_key:{id}"),
        Principal::SessionClaim { work_id } => format!("session_claim:{work_id}"),
    }
}

fn is_session_claim(context: &AuthContext) -> bool {
    matches!(context.principal, Principal::SessionClaim { .. })
        && context.has_scope(Scope::SessionClaimed)
}

/// Rejects callers lacking `WorkspaceRead` or the matching role permission.
pub(crate) fn require_read(context: &AuthContext) -> Result<(), ApiFailure> {
    if (context.has_scope(Scope::WorkspaceRead) || is_session_claim(context))
        && context.allows(Permission::ResourceRead)
    {
        Ok(())
    } else {
        Err(ApiFailure(ApiError::Permission(
            "credential lacks workspace read scope".to_owned(),
        )))
    }
}

/// Rejects callers lacking `WorkspaceWrite` or the matching role permission.
pub(crate) fn require_write(context: &AuthContext) -> Result<(), ApiFailure> {
    if (context.has_scope(Scope::WorkspaceWrite) || is_session_claim(context))
        && context.allows(Permission::ResourceWrite)
    {
        Ok(())
    } else {
        Err(ApiFailure(ApiError::Permission(
            "credential lacks workspace write scope".to_owned(),
        )))
    }
}

/// Rejects callers lacking `WorkspaceAdmin` or an admin/owner role.
pub(crate) fn require_admin(context: &AuthContext) -> Result<(), ApiFailure> {
    require_permission(context, Permission::WorkspaceAdmin)
}

/// Rejects callers lacking `WorkspaceAdmin` scope or the role `permission`.
pub(crate) fn require_permission(
    context: &AuthContext,
    permission: Permission,
) -> Result<(), ApiFailure> {
    if !context.has_scope(Scope::WorkspaceAdmin) {
        return Err(ApiFailure(ApiError::Permission(
            "credential lacks workspace admin scope".to_owned(),
        )));
    }
    if !context.allows(permission) {
        return Err(ApiFailure(ApiError::Permission(
            "credential role does not allow this operation".to_owned(),
        )));
    }
    Ok(())
}

/// Rejects callers that cannot rotate or manage credential secrets.
pub(crate) fn require_credential_rotate(context: &AuthContext) -> Result<(), ApiFailure> {
    require_permission(context, Permission::CredentialRotate)
}

/// Clamps a caller-supplied page size to the standard 1..=100 range, defaulting to 20.
pub(crate) fn page_limit(limit: Option<u32>) -> i64 {
    PageLimit::STANDARD.clamp(limit)
}

/// Resolves a page size against an endpoint's declared bounds, rejecting
/// out-of-range values with `400 invalid_request_error`.
pub(crate) fn bounded_page_limit(
    limit: Option<u32>,
    default: u32,
    max: u32,
) -> Result<i64, ApiFailure> {
    match limit {
        None => Ok(i64::from(default)),
        Some(0) => Err(ApiFailure(ApiError::InvalidRequest(
            "limit must be at least 1".to_owned(),
        ))),
        Some(limit) if limit > max => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "limit must be at most {max}"
        )))),
        Some(limit) => Ok(i64::from(limit)),
    }
}

/// Parses and clamps a raw `limit` query value against endpoint-specific bounds.
pub(crate) fn parse_limit_value(value: &str, bounds: PageLimit) -> Result<i64, ApiFailure> {
    bounds.parse(value).map_err(ApiFailure)
}

/// Truncates `rows` to `limit` and reports whether an extra row was present.
fn truncate_page<T>(rows: &mut Vec<T>, limit: i64) -> bool {
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        true
    } else {
        false
    }
}

/// Splits a `limit + 1` result set into a page and an optional next cursor.
pub(crate) fn split_page<T>(
    mut rows: Vec<T>,
    limit: i64,
    id_of: impl Fn(&T) -> &str,
) -> (Vec<T>, Option<String>) {
    if truncate_page(&mut rows, limit) {
        let next = rows.last().map(|row| encode_page_cursor(id_of(row)));
        (rows, next)
    } else {
        (rows, None)
    }
}

/// Splits a `limit + 1` result set into a page and a cursor built from the last row.
pub(crate) fn split_page_owned<T>(
    mut rows: Vec<T>,
    limit: i64,
    id_of: impl Fn(&T) -> String,
) -> (Vec<T>, Option<String>) {
    if truncate_page(&mut rows, limit) {
        let next = rows.last().map(|row| encode_page_cursor(&id_of(row)));
        (rows, next)
    } else {
        (rows, None)
    }
}

/// Builds a list envelope with `data` and an optional `next_page`.
pub(crate) fn list_body(data: Vec<Value>, next_page: Option<String>) -> Value {
    let mut body = serde_json::json!({ "data": data });
    if let (Some(next), Some(object)) = (next_page, body.as_object_mut()) {
        object.insert("next_page".to_owned(), Value::String(next));
    }
    body
}

/// Builds a list envelope with the required `has_more` and nullable `next_page`.
pub(crate) fn list_body_with_more(data: Vec<Value>, next_page: Option<String>) -> Value {
    let has_more = next_page.is_some();
    serde_json::json!({
        "data": data,
        "has_more": has_more,
        "next_page": next_page,
    })
}

/// Builds a list envelope whose schema requires `next_page` to always be present.
pub(crate) fn list_body_nullable_next(data: Vec<Value>, next_page: Option<String>) -> Value {
    serde_json::json!({
        "data": data,
        "next_page": next_page,
    })
}

/// Builds the sessions list envelope with both pinned pagination fields.
/// Backward pagination is not implemented, so `prev_page` is always `null`.
pub(crate) fn list_body_nullable_next_with_prev(
    data: Vec<Value>,
    next_page: Option<String>,
) -> Value {
    serde_json::json!({
        "data": data,
        "next_page": next_page,
        "prev_page": null,
    })
}

/// Parses a strict `limit` + `page` query pair into a limit and decoded cursor.
pub(crate) fn parse_limit_page(
    query: &[(String, String)],
) -> Result<(i64, Option<String>), ApiFailure> {
    parse_limit_page_with_bounds(query, PageLimit::STANDARD)
}

/// Parses a strict `limit` + `page` query pair with endpoint-specific limit bounds.
pub(crate) fn parse_limit_page_with_bounds(
    query: &[(String, String)],
    bounds: PageLimit,
) -> Result<(i64, Option<String>), ApiFailure> {
    let mut limit = None;
    let mut page = None;
    for (key, value) in query {
        match key.as_str() {
            "limit" => limit = Some(bounds.parse(value)?),
            "page" => page = Some(value.clone()),
            "beta" => {}
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    let after = crate::middleware::decode_cursor(page.as_deref())?;
    Ok((limit.unwrap_or(bounds.clamp(None)), after))
}

/// Parses a boolean query value accepting `true`/`false` and `1`/`0`.
pub(crate) fn parse_bool_param(value: &str, field: &str) -> Result<bool, ApiFailure> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "{field} must be a boolean"
        )))),
    }
}

/// Formats a timestamp for a composite pagination cursor.
pub(crate) fn cursor_timestamp(value: time::OffsetDateTime) -> String {
    value
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

/// Decodes a `created_at|id` composite pagination cursor.
pub(crate) fn decode_composite_cursor(
    page: Option<&str>,
) -> Result<(Option<time::OffsetDateTime>, Option<String>), ApiFailure> {
    let Some(raw) = crate::middleware::decode_cursor(page)? else {
        return Ok((None, None));
    };
    let Some((timestamp, id)) = raw.split_once('|') else {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "invalid page cursor".to_owned(),
        )));
    };
    if id.is_empty() {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "invalid page cursor".to_owned(),
        )));
    }
    let created_at =
        time::OffsetDateTime::parse(timestamp, &time::format_description::well_known::Rfc3339)
            .map_err(|_| ApiFailure(ApiError::InvalidRequest("invalid page cursor".to_owned())))?;
    Ok((Some(created_at), Some(id.to_owned())))
}

/// Splits a `limit + 1` composite-cursor result set into a page and next cursor.
pub(crate) fn split_composite_page<T>(
    mut rows: Vec<T>,
    limit: i64,
    key_of: impl Fn(&T) -> (time::OffsetDateTime, &str),
) -> (Vec<T>, Option<String>) {
    if truncate_page(&mut rows, limit) {
        let next = rows.last().map(|row| {
            let (created_at, id) = key_of(row);
            encode_page_cursor(&format!("{}|{id}", cursor_timestamp(created_at)))
        });
        (rows, next)
    } else {
        (rows, None)
    }
}

/// Parses an RFC 3339 query timestamp.
pub(crate) fn parse_timestamp_param(value: &str) -> Result<time::OffsetDateTime, ApiFailure> {
    time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).map_err(
        |_| {
            ApiFailure(ApiError::InvalidRequest(format!(
                "invalid timestamp {value:?}; expected RFC 3339"
            )))
        },
    )
}

/// Verifies downloaded bytes against stored size and SHA-256 metadata.
pub(crate) fn verify_blob(bytes: &[u8], size_bytes: i64, sha256: &str) -> Result<(), ApiFailure> {
    ma_runtime::blob_integrity::verify_blob(bytes, size_bytes, sha256)
        .map_err(|message| ApiFailure(ApiError::Api(message.to_owned())))
}
