// SPDX-License-Identifier: Apache-2.0

//! Shared middleware response helpers.

use axum::http::HeaderValue;
use axum::http::header::{CACHE_CONTROL, PRAGMA, RETRY_AFTER};
use axum::response::Response;
use ma_api::ApiError;

use crate::error::error_response;

pub(super) fn rate_limited_response(retry_after_seconds: u32) -> Response {
    let mut response = error_response(&ApiError::RateLimit(
        "request rate limit exceeded".to_owned(),
    ));
    if let Ok(value) = HeaderValue::from_str(&retry_after_seconds.to_string()) {
        response.headers_mut().insert(RETRY_AFTER, value);
    }
    response
}

pub(super) fn apply_no_store(response: &mut Response) {
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert(PRAGMA, HeaderValue::from_static("no-cache"));
}
