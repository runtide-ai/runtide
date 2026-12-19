// SPDX-License-Identifier: Apache-2.0

//! Cursor-paginated list envelopes.

use serde::{Deserialize, Serialize};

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
