// SPDX-License-Identifier: Apache-2.0

//! Wire requests for self-hosted work items and admin credential routes.

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;

/// Maximum metadata pairs on a work item.
pub const MAX_WORK_METADATA_PAIRS: usize = 16;
/// Maximum metadata key length.
pub const MAX_WORK_METADATA_KEY: usize = 64;
/// Maximum metadata value length.
pub const MAX_WORK_METADATA_VALUE: usize = 512;

/// Work metadata update request.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkUpdateRequest {
    /// Metadata patch; required by the schema.
    #[serde(default)]
    pub metadata: Option<Map<String, Value>>,
}

impl WorkUpdateRequest {
    /// Validates and returns the metadata patch.
    pub fn validate(self) -> Result<Map<String, Value>, ApiError> {
        let metadata = self
            .metadata
            .ok_or_else(|| ApiError::InvalidRequest("metadata is required".to_owned()))?;
        if metadata.len() > MAX_WORK_METADATA_PAIRS {
            return Err(ApiError::InvalidRequest(format!(
                "metadata must contain at most {MAX_WORK_METADATA_PAIRS} pairs"
            )));
        }
        for (key, value) in &metadata {
            if key.is_empty() || key.chars().count() > MAX_WORK_METADATA_KEY {
                return Err(ApiError::InvalidRequest(format!(
                    "metadata keys must be 1-{MAX_WORK_METADATA_KEY} characters"
                )));
            }
            match value {
                Value::Null => {}
                Value::String(text) => {
                    if text.chars().count() > MAX_WORK_METADATA_VALUE {
                        return Err(ApiError::InvalidRequest(format!(
                            "metadata values must be at most {MAX_WORK_METADATA_VALUE} characters"
                        )));
                    }
                }
                _ => {
                    return Err(ApiError::InvalidRequest(
                        "metadata values must be strings or null".to_owned(),
                    ));
                }
            }
        }
        Ok(metadata)
    }
}

/// Work stop request.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkStopRequest {
    /// Force immediate stop without graceful shutdown.
    #[serde(default)]
    pub force: bool,
}

/// Admin create API key request.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateApiKeyRequest {
    /// Optional human-readable name (currently informational).
    #[serde(default)]
    pub name: Option<String>,
    /// Granted scopes; defaults to workspace read + write.
    #[serde(default)]
    pub scopes: Option<Vec<String>>,
    /// Convenience flag adding workspace_admin to the default scopes.
    #[serde(default)]
    pub admin: Option<bool>,
}

/// Admin workspace rename request.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateWorkspaceRequest {
    /// New workspace name.
    pub name: String,
}

/// Admin create environment key request; body is optional/empty.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateEnvironmentKeyRequest {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn work_update_requires_metadata() {
        let request: WorkUpdateRequest = serde_json::from_value(json!({})).expect("parse");
        assert!(request.validate().is_err());
    }

    #[test]
    fn work_update_accepts_string_and_null_values() {
        let request: WorkUpdateRequest =
            serde_json::from_value(json!({"metadata": {"a": "b", "c": null}})).expect("parse");
        assert_eq!(request.validate().expect("valid").len(), 2);
    }

    #[test]
    fn work_update_rejects_non_string_values() {
        let request: WorkUpdateRequest =
            serde_json::from_value(json!({"metadata": {"a": 1}})).expect("parse");
        assert!(request.validate().is_err());
    }
}
