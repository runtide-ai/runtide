// SPDX-License-Identifier: Apache-2.0

//! Cursor-paginated list envelopes and page-size bounds.

use serde::{Deserialize, Serialize};

use crate::ApiError;

/// Bounds for a cursor-paginated endpoint's `limit` query parameter.
///
/// Each endpoint declares its own documented range. Omitting `limit` resolves
/// to `default`, values above `max` clamp to `max`, and zero or non-numeric
/// values are rejected as `400 invalid_request_error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageLimit {
    default: u32,
    max: u32,
}

impl PageLimit {
    /// Standard collection bounds: default `20`, maximum `100`.
    pub const STANDARD: Self = Self {
        default: 20,
        max: 100,
    };

    /// Environment work-queue bounds: default `20`, maximum `1000`.
    pub const WORK: Self = Self {
        default: 20,
        max: 1000,
    };

    /// Resolves an optional parsed `limit` to this endpoint's clamped page size.
    pub fn clamp(self, limit: Option<u32>) -> i64 {
        i64::from(limit.unwrap_or(self.default).clamp(1, self.max))
    }

    /// Parses a raw `limit` query value and clamps it to this endpoint's bounds.
    pub fn parse(self, value: &str) -> Result<i64, ApiError> {
        let parsed = value
            .parse::<u32>()
            .map_err(|_| ApiError::InvalidRequest("invalid limit".to_owned()))?;
        if parsed == 0 {
            return Err(ApiError::InvalidRequest(
                "limit must be at least 1".to_owned(),
            ));
        }
        Ok(self.clamp(Some(parsed)))
    }
}

/// List envelope shared by every collection endpoint.
///
/// `next_page` is omitted when there are no further pages; clients treat a
/// missing or `null` value as the end of the collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListResponse<T> {
    /// Items in the current page.
    pub data: Vec<T>,
    /// Opaque cursor for the next page, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page: Option<String>,
}

impl<T> ListResponse<T> {
    /// Builds a page from its items and optional next cursor.
    pub const fn new(data: Vec<T>, next_page: Option<String>) -> Self {
        Self { data, next_page }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_page_is_omitted_when_absent() {
        let page = ListResponse::new(vec!["agent_1"], None);
        let json = serde_json::to_value(&page).expect("serialize page");
        assert_eq!(json, serde_json::json!({ "data": ["agent_1"] }));
    }

    #[test]
    fn next_page_round_trips_when_present() {
        let page = ListResponse::new(vec!["agent_1".to_owned()], Some("cursor_2".to_owned()));
        let json = serde_json::to_string(&page).expect("serialize page");
        let decoded: ListResponse<String> = serde_json::from_str(&json).expect("deserialize page");
        assert_eq!(decoded, page);
    }

    #[test]
    fn missing_next_page_deserializes_as_none() {
        let decoded: ListResponse<String> =
            serde_json::from_str(r#"{"data":[]}"#).expect("deserialize page");
        assert_eq!(decoded.next_page, None);
        assert!(decoded.data.is_empty());
    }
}
