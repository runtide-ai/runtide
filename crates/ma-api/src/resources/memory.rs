// SPDX-License-Identifier: Apache-2.0

//! Memory store, memory content, and path validation rules.

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;

use super::common::{invalid, require_non_empty, require_object, validate_metadata};

/// Request body for creating a memory store.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateMemoryStoreRequest {
    /// Store name.
    pub name: String,
    /// Optional description.
    #[serde(default)]
    pub description: String,
    /// Free-form metadata.
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

impl CreateMemoryStoreRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if self.name.trim().is_empty() || self.name.len() > 255 {
            return Err(invalid("name must be 1-255 characters"));
        }
        if self.description.chars().count() > 1024 {
            return Err(invalid("description must be at most 1024 characters"));
        }
        validate_metadata(&self.metadata, "metadata", false)?;
        Ok(())
    }
}

/// Request body for updating a memory store.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateMemoryStoreRequest {
    /// New name.
    #[serde(default)]
    pub name: Option<String>,
    /// New description.
    #[serde(default)]
    pub description: Option<String>,
    /// New metadata.
    #[serde(default)]
    pub metadata: Option<Map<String, Value>>,
}

impl UpdateMemoryStoreRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        if let Some(name) = &self.name
            && (name.trim().is_empty() || name.len() > 255)
        {
            return Err(invalid("name must be 1-255 characters"));
        }
        if let Some(description) = &self.description
            && description.chars().count() > 1024
        {
            return Err(invalid("description must be at most 1024 characters"));
        }
        if let Some(metadata) = &self.metadata {
            validate_metadata(metadata, "metadata", true)?;
        }
        Ok(())
    }
}

/// Maximum memory content size in bytes.
pub const MAX_MEMORY_CONTENT_BYTES: usize = 102_400;

fn is_unicode_format(character: char) -> bool {
    matches!(
        character as u32,
        0x00AD
            | 0x0600..=0x0605
            | 0x061C
            | 0x06DD
            | 0x070F
            | 0x0890..=0x0891
            | 0x08E2
            | 0x180E
            | 0x200B..=0x200F
            | 0x202A..=0x202E
            | 0x2060..=0x2064
            | 0x2066..=0x206F
            | 0xFEFF
            | 0xFFF9..=0xFFFB
            | 0x110BD
            | 0x110CD
            | 0x13430..=0x1343F
            | 0x1BCA0..=0x1BCA3
            | 0x1D173..=0x1D17A
            | 0xE0001
            | 0xE0020..=0xE007F
    )
}

fn validate_unicode_memory_text(value: &str, field: &str) -> Result<(), ApiError> {
    if value.chars().any(char::is_control) || value.chars().any(is_unicode_format) {
        return Err(invalid(format!(
            "{field} must not contain control or format characters"
        )));
    }
    if !unicode_normalization::is_nfc(value) {
        return Err(invalid(format!("{field} must be Unicode NFC")));
    }
    Ok(())
}

/// Validates a memory path.
pub fn validate_memory_path(path: &str) -> Result<(), ApiError> {
    if !path.starts_with('/') || path.len() < 2 || path.len() > 1024 {
        return Err(invalid("path must start with / and be 2-1024 bytes"));
    }
    if path.ends_with('/') || path.contains("//") {
        return Err(invalid("path must not contain empty segments"));
    }
    for segment in path.trim_start_matches('/').split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(invalid("path must not contain ., .., or empty segments"));
        }
    }
    validate_unicode_memory_text(path, "path")?;
    Ok(())
}

/// Validates a memory list `path_prefix` filter.
pub fn validate_memory_path_prefix(prefix: &str) -> Result<(), ApiError> {
    if !prefix.starts_with('/') || !prefix.ends_with('/') || prefix.len() > 1024 {
        return Err(invalid(
            "path_prefix must start and end with / and be at most 1024 bytes",
        ));
    }
    if prefix.contains("//") {
        return Err(invalid("path_prefix must not contain empty segments"));
    }
    let inner = prefix.trim_matches('/');
    if !inner.is_empty() {
        for segment in inner.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(invalid(
                    "path_prefix must not contain ., .., or empty segments",
                ));
            }
        }
    }
    validate_unicode_memory_text(prefix, "path_prefix")?;
    Ok(())
}

/// Validates a 64-character lowercase hexadecimal SHA-256 precondition value.
pub fn validate_content_sha256(hash: &str) -> Result<(), ApiError> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(invalid(
            "content_sha256 must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

/// Request body for creating a memory.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateMemoryRequest {
    /// Memory path.
    pub path: String,
    /// Memory content.
    pub content: String,
}

impl CreateMemoryRequest {
    /// Validates the request.
    pub fn validate(&self) -> Result<(), ApiError> {
        validate_memory_path(&self.path)?;
        if self.content.len() > MAX_MEMORY_CONTENT_BYTES {
            return Err(invalid("content exceeds 102400 bytes"));
        }
        Ok(())
    }
}

/// Request body for updating a memory.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateMemoryRequest {
    /// New content.
    #[serde(default)]
    pub content: Option<String>,
    /// New path (rename).
    #[serde(default)]
    pub path: Option<String>,
    /// Optional optimistic-concurrency precondition.
    #[serde(default)]
    pub precondition: Option<Value>,
}

impl UpdateMemoryRequest {
    /// Validates the request and returns the expected content hash, if any.
    pub fn validate(&self) -> Result<Option<String>, ApiError> {
        if self.content.is_none() && self.path.is_none() {
            return Err(invalid("at least one of content or path is required"));
        }
        if let Some(content) = &self.content
            && content.len() > MAX_MEMORY_CONTENT_BYTES
        {
            return Err(invalid("content exceeds 102400 bytes"));
        }
        if let Some(path) = &self.path {
            validate_memory_path(path)?;
        }
        let Some(precondition) = &self.precondition else {
            return Ok(None);
        };
        let object = require_object(precondition, "precondition")?;
        let kind = require_non_empty(object, "type", "precondition")?;
        if kind != "content_sha256" {
            return Err(invalid(format!(
                "precondition.type {kind:?} is not supported"
            )));
        }
        let hash = require_non_empty(object, "content_sha256", "precondition")?;
        validate_content_sha256(&hash)?;
        Ok(Some(hash))
    }
}
