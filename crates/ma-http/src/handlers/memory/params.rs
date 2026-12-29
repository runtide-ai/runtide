// SPDX-License-Identifier: Apache-2.0

//! Query parameter types and view projection for memory endpoints.

use ma_api::ApiError;
use serde::Deserialize;
use serde_json::Value;

use crate::error::ApiFailure;

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryListParams {
    pub(crate) limit: Option<u32>,
    pub(crate) page: Option<String>,
    pub(crate) path_prefix: Option<String>,
    pub(crate) depth: Option<i32>,
    pub(crate) view: Option<String>,
    #[serde(default, rename = "beta")]
    pub(crate) _beta: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryVersionListParams {
    pub(crate) limit: Option<u32>,
    pub(crate) page: Option<String>,
    pub(crate) memory_id: Option<String>,
    pub(crate) view: Option<String>,
    #[serde(default, rename = "created_at[gte]")]
    pub(crate) created_at_gte: Option<String>,
    #[serde(default, rename = "created_at[lte]")]
    pub(crate) created_at_lte: Option<String>,
    #[serde(default, rename = "beta")]
    pub(crate) _beta: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemoryViewParams {
    pub(crate) view: Option<String>,
    #[serde(default, rename = "beta")]
    pub(crate) _beta: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeleteMemoryParams {
    pub(crate) expected_content_sha256: Option<String>,
    #[serde(default, rename = "beta")]
    pub(crate) _beta: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemoryView {
    Basic,
    Full,
}

/// Maximum page size for `view=full` list reads.
const FULL_VIEW_LIST_LIMIT_MAX: i64 = 20;

pub(crate) fn parse_memory_view(view: Option<&str>) -> Result<MemoryView, ApiFailure> {
    match view {
        None | Some("full") => Ok(MemoryView::Full),
        Some("basic") => Ok(MemoryView::Basic),
        Some(other) => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "view must be basic or full, got {other:?}"
        )))),
    }
}

/// Parses `view` for list routes, where the pinned contract defaults to `basic`.
pub(crate) fn parse_memory_list_view(view: Option<&str>) -> Result<MemoryView, ApiFailure> {
    match view {
        None => Ok(MemoryView::Basic),
        Some(view) => parse_memory_view(Some(view)),
    }
}

/// Resolves the page size for list routes, capping `view=full` reads at 20.
pub(crate) fn memory_list_limit(limit: Option<u32>, view: MemoryView) -> i64 {
    let limit = crate::handlers::page_limit(limit);
    match view {
        MemoryView::Basic => limit,
        MemoryView::Full => limit.min(FULL_VIEW_LIST_LIMIT_MAX),
    }
}

pub(crate) fn apply_memory_view(mut value: Value, view: MemoryView) -> Value {
    if view == MemoryView::Basic
        && let Some(object) = value.as_object_mut()
    {
        object.insert("content".to_owned(), Value::Null);
    }
    value
}
