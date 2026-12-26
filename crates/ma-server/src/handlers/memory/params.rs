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

pub(crate) fn parse_memory_view(view: Option<&str>) -> Result<MemoryView, ApiFailure> {
    match view {
        None | Some("full") => Ok(MemoryView::Full),
        Some("basic") => Ok(MemoryView::Basic),
        Some(other) => Err(ApiFailure(ApiError::InvalidRequest(format!(
            "view must be basic or full, got {other:?}"
        )))),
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
