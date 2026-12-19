// SPDX-License-Identifier: Apache-2.0

//! Environment request bodies and validation rules.

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;
use crate::sessions::Present;

use super::common::{
    invalid, reject_unknown_keys, require_non_empty, require_object, validate_metadata,
};

/// Request body for creating an environment.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateEnvironmentRequest {
    /// Environment name.
    pub name: String,
    /// Environment configuration; defaults to `self_hosted`.
    #[serde(default)]
    pub config: Option<Value>,
    /// Optional description.
    #[serde(default)]
    pub description: Option<String>,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: Option<Map<String, Value>>,
    /// Visible scope label.
    #[serde(default)]
    pub scope: Option<String>,
}

impl CreateEnvironmentRequest {
    /// Validates the request and returns the normalized self-hosted config.
    pub fn validate(&self) -> Result<Value, ApiError> {
        if self.name.trim().is_empty() || self.name.chars().count() > 256 {
            return Err(invalid("name must be 1-256 characters"));
        }
        if let Some(description) = &self.description
            && description.chars().count() > 1024
        {
            return Err(invalid("description must be at most 1024 characters"));
        }
        if let Some(metadata) = &self.metadata {
            validate_metadata(metadata, "metadata", false)?;
        }
        if let Some(scope) = &self.scope
            && !matches!(scope.as_str(), "organization" | "account")
        {
            return Err(invalid("scope must be organization or account"));
        }
        validate_environment_config(self.config.as_ref())
    }
}

/// Request body for updating an environment.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateEnvironmentRequest {
    /// New name.
    #[serde(default)]
    pub name: Option<String>,
    /// New configuration.
    #[serde(default)]
    pub config: Option<Value>,
    /// New description.
    #[serde(default)]
    pub description: Option<String>,
    /// Metadata patch; `null` clears all.
    #[serde(default)]
    pub metadata: Present<Map<String, Value>>,
    /// New scope label.
    #[serde(default)]
    pub scope: Option<String>,
}

impl UpdateEnvironmentRequest {
    /// Validates provided fields; returns the normalized config when present.
    pub fn validate(&self) -> Result<Option<Value>, ApiError> {
        if let Some(name) = &self.name
            && (name.trim().is_empty() || name.chars().count() > 256)
        {
            return Err(invalid("name must be 1-256 characters"));
        }
        if let Some(description) = &self.description
            && description.chars().count() > 1024
        {
            return Err(invalid("description must be at most 1024 characters"));
        }
        if let Some(scope) = &self.scope
            && !matches!(scope.as_str(), "organization" | "account")
        {
            return Err(invalid("scope must be organization or account"));
        }
        if let Some(metadata) = &self.metadata.value {
            validate_metadata(metadata, "metadata", true)?;
        }
        match &self.config {
            Some(config) => Ok(Some(validate_environment_config(Some(config))?)),
            None => Ok(None),
        }
    }
}

/// Validates an environment config; only `self_hosted` is supported.
pub fn validate_environment_config(config: Option<&Value>) -> Result<Value, ApiError> {
    let Some(value) = config.filter(|value| !value.is_null()) else {
        return Ok(serde_json::json!({ "type": "self_hosted" }));
    };
    let object = require_object(value, "config")?;
    let kind = require_non_empty(object, "type", "config")?;
    match kind.as_str() {
        "self_hosted" => {
            reject_unknown_keys(object, &["type"], "config")?;
            Ok(serde_json::json!({ "type": "self_hosted" }))
        }
        "cloud" => Err(invalid("cloud environments are not supported")),
        other => Err(invalid(format!("config.type {other:?} is not supported"))),
    }
}
