// SPDX-License-Identifier: Apache-2.0

//! Shared constants, timestamp formatting, list parameters, and validation helpers.

use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use time::OffsetDateTime;
use time::macros::format_description;

use crate::error::ApiError;

/// Beta header value required on Managed Agents endpoints.
pub const MANAGED_AGENTS_BETA: &str = "managed-agents-2026-04-01";
/// Beta header value accepted on memory-store endpoints by the official SDK.
pub const AGENT_MEMORY_BETA: &str = "agent-memory-2026-07-22";
/// Beta header value required on Dreams endpoints by the official SDK.
pub const DREAMING_BETA: &str = "dreaming-2026-04-21";
/// Beta header value required on Tunnels endpoints.
pub const MCP_TUNNELS_BETA: &str = "mcp-tunnels-2026-06-22";

/// Legacy accepted `anthropic-version` value.
pub const SUPPORTED_ANTHROPIC_VERSION: &str = "2023-06-01";
/// Default `anthropic-version` emitted by the pinned official SDK (1.21.0).
pub const PINNED_SDK_ANTHROPIC_VERSION: &str = "2026-10-21";

/// Returns whether an `anthropic-version` header value is accepted.
#[must_use]
pub fn is_supported_anthropic_version(value: &str) -> bool {
    matches!(
        value,
        SUPPORTED_ANTHROPIC_VERSION | PINNED_SDK_ANTHROPIC_VERSION
    )
}

const TIMESTAMP_FORMAT: &[time::format_description::FormatItem<'static>] =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");

/// Formats a timestamp as RFC 3339 UTC with millisecond precision.
#[must_use]
pub fn format_timestamp(timestamp: OffsetDateTime) -> String {
    timestamp
        .to_offset(time::UtcOffset::UTC)
        .format(TIMESTAMP_FORMAT)
        .unwrap_or_else(|_| "1970-01-01T00:00:00.000Z".to_owned())
}

fn deserialize_limit<'de, D>(deserializer: D) -> Result<Option<u32>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<u32>::deserialize(deserializer)?;
    if value == Some(0) {
        return Err(serde::de::Error::custom("limit must be at least 1"));
    }
    Ok(value)
}

/// Common list query parameters.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListParams {
    /// Maximum number of items to return.
    #[serde(default, deserialize_with = "deserialize_limit")]
    pub limit: Option<u32>,
    /// Opaque page cursor.
    #[serde(default)]
    pub page: Option<String>,
    /// Whether archived resources are included.
    #[serde(default)]
    pub include_archived: Option<bool>,
    /// Beta query flag accepted by the official SDK (`?beta=true`).
    #[serde(default, rename = "beta")]
    pub beta: Option<String>,
    /// Lower bound on `created_at` (RFC 3339).
    #[serde(default, rename = "created_at[gte]")]
    pub created_at_gte: Option<String>,
    /// Upper bound on `created_at` (RFC 3339).
    #[serde(default, rename = "created_at[lte]")]
    pub created_at_lte: Option<String>,
}

pub(super) fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::InvalidRequest(message.into())
}

pub(super) fn require_object<'a>(
    value: &'a Value,
    field: &str,
) -> Result<&'a Map<String, Value>, ApiError> {
    value
        .as_object()
        .ok_or_else(|| invalid(format!("{field} must be an object")))
}

pub(super) fn require_string(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
) -> Result<String, ApiError> {
    object
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("{path}.{field} must be a string")))
}

pub(super) fn require_non_empty(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
) -> Result<String, ApiError> {
    let value = require_string(object, field, path)?;
    if value.is_empty() {
        return Err(invalid(format!("{path}.{field} must not be empty")));
    }
    Ok(value)
}

pub(super) fn reject_unknown_keys(
    object: &Map<String, Value>,
    allowed: &[&str],
    path: &str,
) -> Result<(), ApiError> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid(format!("{path}.{key} is not supported")));
        }
    }
    Ok(())
}

const MAX_METADATA_PAIRS: usize = 16;
const MAX_METADATA_KEY_CHARS: usize = 64;
const MAX_METADATA_VALUE_CHARS: usize = 512;

pub(super) fn validate_metadata(
    metadata: &Map<String, Value>,
    path: &str,
    allow_null: bool,
) -> Result<(), ApiError> {
    if metadata.len() > MAX_METADATA_PAIRS {
        return Err(invalid(format!(
            "{path} must contain at most {MAX_METADATA_PAIRS} pairs"
        )));
    }
    for (key, value) in metadata {
        if key.is_empty() || key.chars().count() > MAX_METADATA_KEY_CHARS {
            return Err(invalid(format!(
                "{path} keys must be 1-{MAX_METADATA_KEY_CHARS} characters"
            )));
        }
        match value {
            Value::String(text) if text.chars().count() <= MAX_METADATA_VALUE_CHARS => {}
            Value::Null if allow_null => {}
            _ => {
                return Err(invalid(format!(
                    "{path}.{key} must be a string of at most {MAX_METADATA_VALUE_CHARS} characters or null"
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn deserialize_null_default_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

pub(super) fn require_limited_string(
    object: &Map<String, Value>,
    field: &str,
    path: &str,
    max_chars: usize,
    required: bool,
) -> Result<(), ApiError> {
    match object.get(field) {
        None if !required => Ok(()),
        None => Err(invalid(format!("{path}.{field} is required"))),
        Some(Value::Null) => Err(invalid(format!("{path}.{field} must be a string"))),
        Some(Value::String(text)) if !text.is_empty() && text.chars().count() <= max_chars => {
            Ok(())
        }
        Some(Value::String(_)) => Err(invalid(format!(
            "{path}.{field} must be 1-{max_chars} characters"
        ))),
        Some(_) => Err(invalid(format!("{path}.{field} must be a string"))),
    }
}

/// Validates an optional `execution_identity` object.
///
/// Accepts omitted, `null`, or `{"type": "service_account"}`; rejects cloud-only
/// identities such as `aws_role` with a stable `invalid_request_error`.
pub fn validate_execution_identity(value: Option<&Value>, path: &str) -> Result<(), ApiError> {
    let Some(value) = value else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    if kind != "service_account" {
        return Err(invalid(format!("{path}.type {kind:?} is not supported")));
    }
    reject_unknown_keys(object, &["type"], path)
}

/// Validates an optional `async_tools` configuration object.
///
/// Accepts omitted, `null`, or `{"type": "disabled"}`; rejects `"enabled"` with a
/// stable `invalid_request_error` until async tool execution is supported.
pub fn validate_async_tools(value: Option<&Value>, path: &str) -> Result<(), ApiError> {
    let Some(value) = value else {
        return Ok(());
    };
    if value.is_null() {
        return Ok(());
    }
    let object = require_object(value, path)?;
    let kind = require_non_empty(object, "type", path)?;
    if kind != "disabled" {
        return Err(invalid(format!("{path}.type {kind:?} is not supported")));
    }
    reject_unknown_keys(object, &["type"], path)
}
