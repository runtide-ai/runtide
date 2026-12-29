// SPDX-License-Identifier: Apache-2.0

//! Idempotent write execution, response buffering, and replay reconstruction.

use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::StatusCode;
use axum::http::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use ma_api::ApiError;
use ma_domain::{AuthContext, Principal};
use ma_store::idempotency::{IdempotencyClaim, IdempotencyLease, request_hash};
use serde_json::Value;

use crate::authz::RequestAccess;
use crate::error::{error_response, store_error};
use crate::state::AppState;

use super::auth::{audit_admin_failure, is_admin_path};

#[allow(clippy::too_many_arguments)]
pub(super) async fn write(
    state: AppState,
    auth: AuthContext,
    request_access: RequestAccess,
    mut request: Request,
    next: Next,
    key: String,
    method: String,
    path: &str,
    query: String,
    bytes: Bytes,
) -> Response {
    let workspace_id = auth.workspace_id.as_str().to_owned();
    let principal_key = principal_key(&auth.principal);
    let hash = request_hash(&method, path, &query, &bytes);
    let mut lease = match claim_lease(
        &state,
        &workspace_id,
        &principal_key,
        &key,
        &method,
        path,
        &hash,
    )
    .await
    {
        ClaimAction::Lease(lease) => lease,
        ClaimAction::Respond(response) => return response,
    };
    request.extensions_mut().insert(auth.clone());
    request.extensions_mut().insert(request_access);
    let response = lease.drive(next.run(request)).await;
    let status = response.status();
    if is_admin_path(path) && !status.is_success() {
        audit_admin_failure(&state, &auth, &method, path).await;
    }
    if status.as_u16() >= 500 {
        discard_lease(lease).await;
        return response;
    }
    let buffered = match buffer_json_response(response).await {
        Ok(buffered) => buffered,
        Err(error) => {
            discard_lease(lease).await;
            return error_response(&error);
        }
    };
    finalize_response(&mut lease, &hash, status, buffered).await
}

enum ClaimAction {
    Lease(IdempotencyLease),
    Respond(Response),
}

/// Derives the stable idempotency scope key for an authenticated principal.
pub(super) fn principal_key(principal: &Principal) -> String {
    match principal {
        Principal::ApiKey {
            id, principal_id, ..
        } => principal_id.as_deref().map_or_else(
            || format!("api_key:{id}"),
            |principal_id| format!("principal:{principal_id}"),
        ),
        Principal::Oidc { id, .. } => format!("principal:{id}"),
        Principal::EnvironmentKey { id } => format!("environment_key:{id}"),
        Principal::SessionClaim { work_id } => format!("session_claim:{work_id}"),
    }
}

async fn claim_lease(
    state: &AppState,
    workspace_id: &str,
    principal_key: &str,
    key: &str,
    method: &str,
    path: &str,
    hash: &[u8],
) -> ClaimAction {
    match state
        .store
        .claim_idempotency(workspace_id, principal_key, key, method, path, hash)
        .await
    {
        Ok(IdempotencyClaim::Replay(record)) => ClaimAction::Respond(stored_response(
            record.status_code,
            &record.response_body,
            &record.response_headers,
        )),
        Ok(IdempotencyClaim::Mismatch) => ClaimAction::Respond(error_response(
            &ApiError::Conflict("idempotency key reused with a different request".to_owned()),
        )),
        Ok(IdempotencyClaim::Claimed(lease)) => ClaimAction::Lease(lease),
        Err(error) => ClaimAction::Respond(error_response(&store_error(error))),
    }
}

pub(super) struct BufferedJsonResponse {
    pub(super) parts: axum::http::response::Parts,
    pub(super) bytes: Bytes,
    pub(super) json: Value,
}

/// A bodyless status whose response is stored and replayed as `null`.
fn is_no_content_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT | StatusCode::NOT_MODIFIED
    )
}

pub(super) async fn buffer_json_response(
    response: Response,
) -> Result<BufferedJsonResponse, ApiError> {
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 16 * 1024 * 1024).await.map_err(|error| {
        tracing::error!(%error, "failed to buffer idempotent response body");
        ApiError::Api("idempotent response could not be stored".to_owned())
    })?;
    let json = if bytes.is_empty() && is_no_content_status(parts.status) {
        Value::Null
    } else {
        serde_json::from_slice::<Value>(&bytes).map_err(|error| {
            tracing::error!(%error, "idempotent response body is not JSON");
            ApiError::Api("idempotent response could not be stored".to_owned())
        })?
    };
    Ok(BufferedJsonResponse { parts, bytes, json })
}

async fn finalize_response(
    lease: &mut IdempotencyLease,
    hash: &[u8],
    status: StatusCode,
    buffered: BufferedJsonResponse,
) -> Response {
    let headers = storable_headers(&buffered.parts.headers);
    match lease
        .finalize(hash, status.as_u16(), &buffered.json, &headers)
        .await
    {
        Ok(true) => Response::from_parts(buffered.parts, Body::from(buffered.bytes)),
        Ok(false) => {
            tracing::error!("idempotency claim was lost before the response was stored");
            error_response(&ApiError::Api(
                "failed to persist idempotent response".to_owned(),
            ))
        }
        Err(error) => {
            tracing::error!(%error, "failed to persist idempotent response");
            error_response(&ApiError::Api(
                "failed to persist idempotent response".to_owned(),
            ))
        }
    }
}

async fn discard_lease(lease: IdempotencyLease) {
    match lease.release().await {
        Ok(true) => {}
        Ok(false) => tracing::warn!("idempotency claim was no longer owned when releasing"),
        Err(error) => tracing::warn!(%error, "failed to release idempotency claim"),
    }
}

fn is_replayable_header(name: &str) -> bool {
    matches!(name, "retry-after" | "warning" | "content-type")
        || name.starts_with("anthropic-")
        || name.starts_with("runtide-")
}

/// Extracts response headers safe to replay from a stored idempotent response.
pub(super) fn storable_headers(headers: &HeaderMap) -> Value {
    let mut stored = serde_json::Map::new();
    for (name, value) in headers {
        let name = name.as_str();
        if !is_replayable_header(name) {
            continue;
        }
        let Ok(value) = value.to_str() else {
            continue;
        };
        stored.insert(name.to_owned(), Value::String(value.to_owned()));
    }
    Value::Object(stored)
}

pub(super) fn stored_response(status_code: i16, body: &Value, headers: &Value) -> Response {
    let status = u16::try_from(status_code)
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = if is_no_content_status(status) {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = status;
        response
    } else {
        let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
        (
            status,
            [(CONTENT_TYPE, "application/json")],
            Body::from(bytes),
        )
            .into_response()
    };
    if let Some(stored) = headers.as_object() {
        for (name, value) in stored {
            if !is_replayable_header(name) {
                continue;
            }
            let Some(value) = value.as_str() else {
                continue;
            };
            let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) else {
                continue;
            };
            let Ok(header_value) = HeaderValue::from_str(value) else {
                continue;
            };
            response.headers_mut().insert(header_name, header_value);
        }
    }
    response
}
