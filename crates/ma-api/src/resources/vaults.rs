// SPDX-License-Identifier: Apache-2.0

//! Vault request bodies and validation rules.

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;

use super::common::{invalid, validate_metadata};

/// Request body for creating a vault.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateVaultRequest {
    /// Vault display name.
    pub display_name: String,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

impl CreateVaultRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if self.display_name.trim().is_empty() || self.display_name.len() > 255 {
            return Err(invalid("display_name must be 1-255 characters"));
        }
        validate_metadata(&self.metadata, "metadata", false)?;
        Ok(())
    }
}

/// Request body for updating a vault.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateVaultRequest {
    /// New display name.
    #[serde(default)]
    pub display_name: Option<String>,
    /// New metadata.
    #[serde(default)]
    pub metadata: Option<Map<String, Value>>,
}

impl UpdateVaultRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if let Some(name) = &self.display_name
            && (name.trim().is_empty() || name.len() > 255)
        {
            return Err(invalid("display_name must be 1-255 characters"));
        }
        if let Some(metadata) = &self.metadata {
            validate_metadata(metadata, "metadata", true)?;
        }
        Ok(())
    }
}
