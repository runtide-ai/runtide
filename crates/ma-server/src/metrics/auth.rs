// SPDX-License-Identifier: Apache-2.0

//! Authorization helper for the `/metrics` endpoint.

/// Returns whether a `/metrics` request is authorized for the optional token.
///
/// When `token` is `None` or empty, metrics are open. Otherwise the request
/// must present `Authorization: Bearer <token>`.
#[must_use]
pub fn metrics_authorized(authorization: Option<&str>, token: Option<&str>) -> bool {
    let Some(token) = token.filter(|value| !value.trim().is_empty()) else {
        return true;
    };
    let Some(authorization) = authorization else {
        return false;
    };
    let Some(provided) = authorization
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return false;
    };
    constant_time_eq(token.as_bytes(), provided.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}
