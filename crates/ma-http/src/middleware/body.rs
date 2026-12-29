// SPDX-License-Identifier: Apache-2.0

//! Bounded request-body reading: size cap plus wall-clock deadline.

use std::time::Duration;

use axum::body::{Body, Bytes, to_bytes};
use axum::response::Response;
use ma_api::{ApiError, ErrorKind};

use crate::error::error_response;
use crate::state::AppState;

/// Reads a request body within the configured size cap and wall-clock deadline.
///
/// A body that exceeds its deadline returns `408 request_timeout`; a body that
/// exceeds the size cap (or fails to read for another reason) keeps the
/// existing `413 request_too_large` mapping. Only request-body reads are
/// bounded, so SSE response streaming is unaffected.
pub(crate) async fn read_body(state: &AppState, body: Body) -> Result<Bytes, Response> {
    read_body_error(state, body)
        .await
        .map_err(|error| error_response(&error))
}

pub(crate) async fn read_body_error(state: &AppState, body: Body) -> Result<Bytes, ApiError> {
    read_body_error_with_limits(body, state.max_body_bytes, state.request_body_timeout).await
}

pub(crate) async fn read_body_error_with_limits(
    body: Body,
    max_body_bytes: usize,
    deadline: Duration,
) -> Result<Bytes, ApiError> {
    match tokio::time::timeout(deadline, to_bytes(body, max_body_bytes)).await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(_)) => Err(ApiError::RequestTooLarge(
            "request body exceeds the configured limit".to_owned(),
        )),
        Err(_) => Err(ApiError::Coded {
            status: 408,
            kind: ErrorKind::InvalidRequest,
            message: "request body exceeded the configured deadline".to_owned(),
            code: "request_timeout",
        }),
    }
}

mod tests;
