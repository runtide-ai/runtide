// SPDX-License-Identifier: Apache-2.0

//! Request parsing, cursor codec, response shapes, and error mapping for the
//! internal launcher API.

use std::collections::BTreeMap;

use axum::http::HeaderMap;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ma_api::ApiError;
use ma_api::launcher::{
    ClaimBatchResponse, ClaimedLaunchWire, ClaimsRequestBody, CredentialRequestBody,
    CredentialResponseWire, DEFAULT_CLAIM_LIMIT, DEFAULT_SNAPSHOT_LIMIT, MAX_CLAIM_LIMIT,
    MAX_SNAPSHOT_LIMIT, ReportRequestBody, ReportResponseWire, SnapshotResponseWire,
    SnapshotRowWire,
};
use ma_domain::LauncherReportEvent;
use ma_domain::worker_launch::{
    ERROR_CODE_MAX_BYTES, ERROR_MESSAGE_MAX_BYTES, LABEL_ENVIRONMENT_ID, LABEL_LAUNCH_REQUEST_ID,
    LABEL_PROFILE, LABEL_WORKSPACE_ID, LAUNCH_EVENT_INVALID, LAUNCH_NOT_FOUND,
    LAUNCH_STATE_CONFLICT, is_label_safe, is_valid_launch_id, truncate_utf8,
};
use ma_store::StoreError;
use ma_store::worker_launch::{
    ClaimedWorkerLaunch, IssuedWorkerLaunchCredential, WorkerLaunchClaimBatch,
    WorkerLaunchReportResult, WorkerLaunchSnapshot, WorkerLaunchSnapshotCursor,
    WorkerLaunchSnapshotRow,
};
use serde::de::DeserializeOwned;
use time::OffsetDateTime;

use crate::error::ApiFailure;

pub(super) struct ClaimsRequest {
    pub limit: i64,
    pub lease_owner: Option<String>,
}

pub(super) struct ReportRequest {
    pub lease_token: String,
    pub event: LauncherReportEvent,
    pub worker_id: Option<String>,
    pub provider_ref: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

pub(super) struct CredentialRequest {
    pub lease_token: String,
    pub worker_id: Option<String>,
    pub rotate: bool,
}

fn invalid_event(message: impl Into<String>) -> ApiFailure {
    ApiFailure(ApiError::invalid_for_code(
        LAUNCH_EVENT_INVALID,
        message.into(),
    ))
}

fn parse_body<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiFailure> {
    let value: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|_| invalid_event("malformed or invalid JSON body"))?;
    if !value.is_object() {
        return Err(invalid_event("malformed or invalid JSON body"));
    }
    serde_json::from_value(value).map_err(|_| invalid_event("malformed or invalid JSON body"))
}

fn require_non_empty(value: String, field: &'static str) -> Result<String, ApiFailure> {
    if value.trim().is_empty() {
        return Err(invalid_event(format!("{field} must be non-empty")));
    }
    Ok(value)
}

fn validate_optional_label(
    value: Option<String>,
    field: &'static str,
) -> Result<Option<String>, ApiFailure> {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if !is_label_safe(&value) {
        return Err(invalid_event(format!(
            "{field} must match ^[A-Za-z0-9._-]{{1,128}}$"
        )));
    }
    Ok(Some(value))
}

pub(super) fn parse_claims_body(bytes: &[u8]) -> Result<ClaimsRequest, ApiFailure> {
    let raw = if bytes.iter().all(u8::is_ascii_whitespace) {
        ClaimsRequestBody::default()
    } else {
        parse_body(bytes)?
    };
    let limit = raw
        .limit
        .unwrap_or(DEFAULT_CLAIM_LIMIT)
        .clamp(1, MAX_CLAIM_LIMIT);
    let lease_owner = validate_optional_label(raw.lease_owner, "lease_owner")?;
    Ok(ClaimsRequest { limit, lease_owner })
}

pub(super) fn header_lease_owner(headers: &HeaderMap) -> Result<Option<String>, ApiFailure> {
    let Some(value) = headers
        .get("x-launcher-id")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    if !is_label_safe(value) {
        return Err(invalid_event(
            "x-launcher-id must match ^[A-Za-z0-9._-]{1,128}$",
        ));
    }
    Ok(Some(value.to_owned()))
}

pub(super) fn parse_report_body(bytes: &[u8]) -> Result<ReportRequest, ApiFailure> {
    let raw: ReportRequestBody = parse_body(bytes)?;
    let lease_token = require_non_empty(raw.lease_token, "lease_token")?;
    let event_raw = require_non_empty(raw.event, "event")?;
    let event = LauncherReportEvent::parse(&event_raw)
        .ok_or_else(|| invalid_event("unrecognized report event"))?;
    let worker_id = validate_optional_label(raw.worker_id, "worker_id")?;
    let provider_ref = validate_optional_label(raw.provider_ref, "provider_ref")?;
    let error_code = raw
        .error_code
        .filter(|value| !value.is_empty())
        .map(|value| truncate_utf8(&value, ERROR_CODE_MAX_BYTES).to_owned());
    let error_message = raw
        .error_message
        .map(|value| truncate_utf8(&value, ERROR_MESSAGE_MAX_BYTES).to_owned());
    Ok(ReportRequest {
        lease_token,
        event,
        worker_id,
        provider_ref,
        error_code,
        error_message,
    })
}

pub(super) fn parse_credentials_body(bytes: &[u8]) -> Result<CredentialRequest, ApiFailure> {
    let raw: CredentialRequestBody = parse_body(bytes)?;
    let lease_token = require_non_empty(raw.lease_token, "lease_token")?;
    let worker_id = validate_optional_label(raw.worker_id, "worker_id")?;
    Ok(CredentialRequest {
        lease_token,
        worker_id,
        rotate: raw.rotate.unwrap_or(false),
    })
}

pub(super) fn encode_snapshot_cursor(cursor: &WorkerLaunchSnapshotCursor) -> String {
    let payload = format!(
        "{}|{}",
        cursor.requested_at.unix_timestamp_nanos(),
        cursor.id
    );
    URL_SAFE_NO_PAD.encode(payload.as_bytes())
}

fn decode_snapshot_cursor(raw: &str) -> Option<WorkerLaunchSnapshotCursor> {
    if raw.len() > 512 {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD.decode(raw).ok()?;
    let text = String::from_utf8(bytes).ok()?;
    let (nanos, id) = text.split_once('|')?;
    let nanos: i128 = nanos.parse().ok()?;
    let requested_at = OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()?;
    if !is_valid_launch_id(id) {
        return None;
    }
    Some(WorkerLaunchSnapshotCursor {
        requested_at,
        id: id.to_owned(),
    })
}

pub(super) fn parse_snapshot_query(
    query: &[(String, String)],
) -> Result<(i64, Option<WorkerLaunchSnapshotCursor>), ApiFailure> {
    let mut limit = DEFAULT_SNAPSHOT_LIMIT;
    let mut cursor = None;
    let mut limit_seen = false;
    let mut cursor_seen = false;
    for (key, value) in query {
        match key.as_str() {
            "limit" => {
                if limit_seen {
                    return Err(invalid_event("duplicate limit query parameter"));
                }
                limit_seen = true;
                let parsed = value
                    .parse::<i64>()
                    .map_err(|_| invalid_event("limit must be an integer"))?;
                limit = parsed.clamp(1, MAX_SNAPSHOT_LIMIT);
            }
            "cursor" => {
                if cursor_seen {
                    return Err(invalid_event("duplicate cursor query parameter"));
                }
                cursor_seen = true;
                if !value.is_empty() {
                    cursor = Some(
                        decode_snapshot_cursor(value)
                            .ok_or_else(|| invalid_event("invalid snapshot cursor"))?,
                    );
                }
            }
            other => {
                return Err(invalid_event(format!("unknown query parameter {other:?}")));
            }
        }
    }
    Ok((limit, cursor))
}

fn claim_wire(item: &ClaimedWorkerLaunch) -> ClaimedLaunchWire {
    let launch = &item.launch;
    let labels = BTreeMap::from([
        (LABEL_WORKSPACE_ID.to_owned(), launch.workspace_id.clone()),
        (
            LABEL_ENVIRONMENT_ID.to_owned(),
            launch.environment_id.clone(),
        ),
        (
            LABEL_LAUNCH_REQUEST_ID.to_owned(),
            launch.launch_request_id.clone(),
        ),
        (LABEL_PROFILE.to_owned(), launch.profile.clone()),
    ]);
    ClaimedLaunchWire {
        launch_request_id: launch.launch_request_id.clone(),
        workspace_id: launch.workspace_id.clone(),
        environment_id: launch.environment_id.clone(),
        revision: launch.revision,
        profile: launch.profile.clone(),
        state: launch.state.as_str().to_owned(),
        cleanup_only: item.cleanup_only,
        worker_id: launch.worker_id.clone(),
        provider_ref: launch.provider_ref.clone(),
        lease_token: item.lease_token.clone(),
        lease_owner: launch.lease_owner.clone(),
        lease_generation: launch.lease_generation,
        lease_ttl_seconds: item.lease_ttl_seconds,
        lease_expires_at: launch.lease_expires_at,
        next_attempt_at: launch.next_attempt_at,
        attempt_count: launch.attempt_count,
        consecutive_failures: launch.consecutive_failures,
        last_error_code: launch.last_error_code.clone(),
        last_error_message: launch.last_error_message.clone(),
        credential_active: item.credential_active,
        labels,
    }
}

pub(super) fn claims_response(batch: &WorkerLaunchClaimBatch) -> ClaimBatchResponse {
    ClaimBatchResponse {
        launches: batch.launches.iter().map(claim_wire).collect(),
        queue_depth: batch.queue_depth,
        global_active: batch.global_active,
        global_cap: batch.global_cap,
    }
}

pub(super) fn report_response(result: &WorkerLaunchReportResult) -> ReportResponseWire {
    let launch = &result.launch;
    ReportResponseWire {
        state: launch.state.as_str().to_owned(),
        attempt_count: launch.attempt_count,
        consecutive_failures: launch.consecutive_failures,
        next_attempt_at: launch.next_attempt_at,
        lease_ttl_seconds: result.lease_ttl_seconds,
        lease_expires_at: launch.lease_expires_at,
        lease_generation: launch.lease_generation,
        cleanup_required: launch.cleanup_required,
        last_error_code: launch.last_error_code.clone(),
        last_error_message: launch.last_error_message.clone(),
    }
}

pub(super) fn credential_response(issued: IssuedWorkerLaunchCredential) -> CredentialResponseWire {
    CredentialResponseWire {
        launch_request_id: issued.launch_request_id,
        credential_id: issued.credential_id,
        environment_key: issued.environment_key,
        environment_id: issued.environment_id,
        revoked_credential_id: issued.revoked_credential_id,
        issued_at: issued.issued_at,
    }
}

fn snapshot_row_wire(row: WorkerLaunchSnapshotRow) -> SnapshotRowWire {
    let labels = BTreeMap::from([
        (
            LABEL_LAUNCH_REQUEST_ID.to_owned(),
            row.launch_request_id.clone(),
        ),
        (LABEL_ENVIRONMENT_ID.to_owned(), row.environment_id.clone()),
    ]);
    SnapshotRowWire {
        launch_request_id: row.launch_request_id,
        workspace_id: row.workspace_id,
        environment_id: row.environment_id,
        revision: row.revision,
        profile: row.profile,
        state: row.state.as_str().to_owned(),
        is_current: row.is_current,
        desired_state: row.desired_state.as_str().to_owned(),
        effective_desired_state: row.effective_desired_state.as_str().to_owned(),
        state_gate: row.state_gate,
        cleanup_required: row.cleanup_required,
        blocked_by_launch_id: row.blocked_by_launch_id,
        worker_id: row.worker_id,
        provider_ref: row.provider_ref,
        labels,
        next_attempt_at: row.next_attempt_at,
        lease_expires_at: row.lease_expires_at,
        credential_active: row.credential_active,
        presence_last_seen_at: row.presence_last_seen_at,
        requested_at: row.requested_at,
        updated_at: row.updated_at,
    }
}

pub(super) fn snapshot_response(snapshot: WorkerLaunchSnapshot) -> SnapshotResponseWire {
    SnapshotResponseWire {
        launches: snapshot
            .launches
            .into_iter()
            .map(snapshot_row_wire)
            .collect(),
        next_cursor: snapshot.next_cursor.as_ref().map(encode_snapshot_cursor),
        server_time: snapshot.server_time,
    }
}

pub(super) fn map_launcher_store_error(error: StoreError) -> ApiFailure {
    match error {
        StoreError::NotFound => ApiFailure(
            ApiError::NotFound("launch request not found".to_owned())
                .with_error_code(LAUNCH_NOT_FOUND),
        ),
        StoreError::InvalidCoded { code, message } => {
            ApiFailure(ApiError::invalid_for_code(code, message))
        }
        StoreError::ConflictCoded { code, message } => {
            ApiFailure(ApiError::conflict_for_code(code, message))
        }
        StoreError::Invalid(message) => invalid_event(message),
        StoreError::Conflict(message) => {
            ApiFailure(ApiError::conflict_for_code(LAUNCH_STATE_CONFLICT, message))
        }
        other => ApiFailure::from(other),
    }
}
