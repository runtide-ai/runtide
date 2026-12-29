// SPDX-License-Identifier: Apache-2.0

//! Deployment run list and get endpoints.

use axum::Json;
use axum::extract::{Path, State};
use ma_api::{ApiError, format_timestamp};
use ma_store::deployments::{DeploymentRunListFilters, DeploymentRunRow};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::authz::PrivacyRead;
use crate::error::{ApiFailure, ApiResult};
use crate::extract::ApiRawQuery;
use crate::handlers::{list_body_nullable_next, parse_timestamp_param};
use crate::middleware::{decode_cursor, encode_page_cursor};
use crate::render;
use crate::state::AppState;

const MAX_RUN_PAGE_SIZE: u32 = 1000;

fn invalid(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::InvalidRequest(message.into()))
}

fn parse_bool(value: &str, field: &str) -> Result<bool, ApiFailure> {
    match value {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(invalid(format!("{field} must be a boolean"))),
    }
}

fn cursor_timestamp(value: OffsetDateTime) -> String {
    value
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

fn decode_composite_cursor(
    page: Option<&str>,
) -> Result<(Option<OffsetDateTime>, Option<String>), ApiFailure> {
    let Some(raw) = decode_cursor(page)? else {
        return Ok((None, None));
    };
    let Some((timestamp, id)) = raw.split_once('|') else {
        return Err(invalid("invalid page cursor"));
    };
    if id.is_empty() {
        return Err(invalid("invalid page cursor"));
    }
    let created_at =
        OffsetDateTime::parse(timestamp, &Rfc3339).map_err(|_| invalid("invalid page cursor"))?;
    Ok((Some(created_at), Some(id.to_owned())))
}

fn split_run_page(
    mut rows: Vec<DeploymentRunRow>,
    limit: i64,
) -> (Vec<DeploymentRunRow>, Option<String>) {
    let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
    if rows.len() > limit_usize {
        rows.truncate(limit_usize);
        let next = rows.last().map(|row| {
            encode_page_cursor(&format!("{}|{}", cursor_timestamp(row.created_at), row.id))
        });
        (rows, next)
    } else {
        (rows, None)
    }
}

/// `GET /v1/deployment_runs`
pub(crate) async fn list(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    ApiRawQuery(query): ApiRawQuery,
) -> ApiResult<Json<Value>> {
    let mut limit = None;
    let mut page = None;
    let mut filters = DeploymentRunListFilters::default();
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                let parsed = value.parse::<u32>().map_err(|_| invalid("invalid limit"))?;
                if parsed == 0 {
                    return Err(invalid("limit must be at least 1"));
                }
                limit = Some(parsed);
            }
            "page" => page = Some(value),
            "beta" => {}
            "deployment_id" => filters.deployment_id = Some(value),
            "trigger_type" => {
                if !matches!(value.as_str(), "manual" | "schedule") {
                    return Err(invalid("trigger_type must be manual or schedule"));
                }
                filters.trigger_type = Some(value);
            }
            "has_error" => filters.has_error = Some(parse_bool(&value, "has_error")?),
            "created_at[gte]" => filters.created_gte = Some(parse_timestamp_param(&value)?),
            "created_at[gt]" => filters.created_gt = Some(parse_timestamp_param(&value)?),
            "created_at[lte]" => filters.created_lte = Some(parse_timestamp_param(&value)?),
            "created_at[lt]" => filters.created_lt = Some(parse_timestamp_param(&value)?),
            other => return Err(invalid(format!("unknown query parameter {other:?}"))),
        }
    }
    let limit = i64::from(limit.unwrap_or(20).clamp(1, MAX_RUN_PAGE_SIZE));
    let (after_created_at, after_id) = decode_composite_cursor(page.as_deref())?;
    filters.after_created_at = after_created_at;
    filters.after_id = after_id;
    let audit_details = json!({
        "operation": "deployment_run_list",
        "deployment_id": filters.deployment_id,
        "trigger_type": filters.trigger_type,
        "has_error": filters.has_error,
        "created_gte": filters.created_gte.map(format_timestamp),
        "created_gt": filters.created_gt.map(format_timestamp),
        "created_lte": filters.created_lte.map(format_timestamp),
        "created_lt": filters.created_lt.map(format_timestamp),
        "after_created_at": filters.after_created_at.map(format_timestamp),
        "after_id": filters.after_id,
        "limit": limit,
    });
    let access = caller.access();
    let rows = state
        .store
        .authorized_list_deployment_runs(&access, &filters, limit + 1, Some(&audit_details))
        .await?;
    let (rows, next_page) = split_run_page(rows, limit);
    let now = OffsetDateTime::now_utc();
    let data = rows
        .iter()
        .map(|row| render::deployment_run_at(row, now))
        .collect();
    Ok(Json(list_body_nullable_next(data, next_page)))
}

/// `GET /v1/deployment_runs/{deployment_run_id}`
pub(crate) async fn get(
    State(state): State<AppState>,
    PrivacyRead(caller): PrivacyRead,
    Path(deployment_run_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let access = caller.access();
    let row = state
        .store
        .authorized_get_deployment_run(&access, &deployment_run_id)
        .await?;
    let now = OffsetDateTime::now_utc();
    if row.session_id.is_none() && row.error.is_none() {
        let stale_before = now
            - time::Duration::seconds(crate::deployment_scheduler::STALE_DEPLOYMENT_RUN_SECONDS);
        if row.created_at > stale_before {
            return Err(ApiFailure(ApiError::Conflict(
                "deployment run is still in progress".to_owned(),
            )));
        }
    }
    Ok(Json(render::deployment_run_at(&row, now)))
}
