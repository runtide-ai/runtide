// SPDX-License-Identifier: Apache-2.0

//! Administrative audit-log query endpoint.

use axum::Json;
use axum::extract::{Extension, Path, State};
use ma_api::ApiError;
use ma_api::format_timestamp;
use ma_domain::AuthContext;
use ma_domain::identity::Permission;
use ma_store::audit::{AuditQuery, AuditRecord};
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiRawQuery;
use crate::handlers::{parse_timestamp_param, require_permission};
use crate::middleware::{decode_cursor, encode_page_cursor};
use crate::state::AppState;

fn audit_record_json(row: &AuditRecord) -> Value {
    json!({
        "type": "audit_log_entry",
        "id": row.id,
        "workspace_id": row.workspace_id,
        "actor": row.actor,
        "action": row.action,
        "resource_type": row.resource_type,
        "resource_id": row.resource_id,
        "outcome": row.outcome,
        "request_id": row.request_id,
        "details": row.details,
        "created_at": format_timestamp(row.created_at),
    })
}

fn optional_filter(name: &str, value: &str) -> ApiResult<Option<String>> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ApiFailure(ApiError::InvalidRequest(format!(
            "query parameter {name:?} must not be empty"
        ))));
    }
    Ok(Some(trimmed.to_owned()))
}

async fn list_audit_for(
    state: &AppState,
    context: &AuthContext,
    workspace_id: &str,
    query: &[(String, String)],
) -> ApiResult<Json<Value>> {
    require_permission(context, Permission::AuditRead)?;
    if context.workspace_id.as_str() != workspace_id {
        return Err(ApiFailure(ApiError::NotFound(
            "workspace not found".to_owned(),
        )));
    }
    let mut limit: i64 = 20;
    let mut before_id = None;
    let mut action = None;
    let mut resource_type = None;
    let mut resource_id = None;
    let mut actor = None;
    let mut outcome = None;
    let mut from: Option<OffsetDateTime> = None;
    let mut to: Option<OffsetDateTime> = None;
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<u32>().map_err(|_| {
                    ApiFailure(ApiError::InvalidRequest("invalid limit".to_owned()))
                })?;
                if parsed == 0 {
                    return Err(ApiFailure(ApiError::InvalidRequest(
                        "limit must be at least 1".to_owned(),
                    )));
                }
                limit = i64::from(parsed.min(100));
            }
            "page" | "cursor" => {
                if let Some(cursor) = decode_cursor(Some(value))? {
                    let parsed = cursor.parse::<i64>().map_err(|_| {
                        ApiFailure(ApiError::InvalidRequest("invalid page cursor".to_owned()))
                    })?;
                    before_id = Some(parsed);
                }
            }
            "workspace_id" | "workspace" => {
                if value != workspace_id {
                    return Err(ApiFailure(ApiError::NotFound(
                        "workspace not found".to_owned(),
                    )));
                }
            }
            "action" => action = optional_filter("action", value)?,
            "resource_type" => resource_type = optional_filter("resource_type", value)?,
            "resource_id" => resource_id = optional_filter("resource_id", value)?,
            "actor" => actor = optional_filter("actor", value)?,
            "outcome" => outcome = optional_filter("outcome", value)?,
            "from" | "created_at[gte]" | "created_after" => {
                from = Some(parse_timestamp_param(value)?);
            }
            "created_at[gt]" => {
                from = Some(
                    parse_timestamp_param(value)?
                        .checked_add(time::Duration::microseconds(1))
                        .ok_or_else(|| {
                            ApiFailure(ApiError::InvalidRequest(
                                "timestamp out of range".to_owned(),
                            ))
                        })?,
                );
            }
            "to" | "created_at[lte]" | "created_before" => {
                to = Some(parse_timestamp_param(value)?);
            }
            "created_at[lt]" => {
                to = Some(
                    parse_timestamp_param(value)?
                        .checked_sub(time::Duration::microseconds(1))
                        .ok_or_else(|| {
                            ApiFailure(ApiError::InvalidRequest(
                                "timestamp out of range".to_owned(),
                            ))
                        })?,
                );
            }
            "beta" => {}
            other => {
                return Err(ApiFailure(ApiError::InvalidRequest(format!(
                    "unknown query parameter {other:?}"
                ))));
            }
        }
    }
    if let (Some(from), Some(to)) = (from, to)
        && from > to
    {
        return Err(ApiFailure(ApiError::InvalidRequest(
            "from must not be later than to".to_owned(),
        )));
    }
    let rows = state
        .store
        .list_audit_log(&AuditQuery {
            workspace_id: workspace_id.to_owned(),
            action,
            resource_type,
            resource_id,
            actor,
            outcome,
            from,
            to,
            before_id,
            limit: limit + 1,
        })
        .await?;
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    let has_more = rows.len() > limit_usize;
    let mut rows = rows;
    if has_more {
        rows.truncate(limit_usize);
    }
    let next_page = if has_more {
        rows.last()
            .map(|row| encode_page_cursor(&row.id.to_string()))
    } else {
        None
    };
    let data: Vec<Value> = rows.iter().map(audit_record_json).collect();
    Ok(Json(json!({
        "data": data,
        "has_more": has_more,
        "next_page": next_page,
    })))
}

/// `GET /v1/runtide/admin/audit_log`
pub(crate) async fn list_current_audit_log(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let workspace_id = context.workspace_id.as_str().to_owned();
    list_audit_for(&state, &context, &workspace_id, &query).await
}

/// `GET /v1/runtide/admin/workspaces/{workspace_id}/audit_log`
pub(crate) async fn list_workspace_audit_log(
    State(state): State<AppState>,
    Extension(context): Extension<AuthContext>,
    Path(workspace_id): Path<String>,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    list_audit_for(&state, &context, &workspace_id, &query).await
}
