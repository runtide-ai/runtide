// SPDX-License-Identifier: Apache-2.0

//! Session resource attachment parameters and their discriminated validation.

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::error::ApiError;

use super::{invalid, reject_unknown_keys, require_non_empty, require_object};

/// Validated session resource parameters.
#[derive(Clone, Deserialize)]
pub struct SessionResourceParams {
    /// Resource type: `file`, `memory_store`, or `github_repository`.
    #[serde(rename = "type")]
    pub kind: String,
    /// File ID for `file` resources.
    #[serde(default)]
    pub file_id: Option<String>,
    /// Optional mount path.
    #[serde(default)]
    pub mount_path: Option<String>,
    /// Memory store ID for `memory_store` resources.
    #[serde(default)]
    pub memory_store_id: Option<String>,
    /// Access mode for memory stores.
    #[serde(default)]
    pub access: Option<String>,
    /// Per-attachment instructions for memory stores.
    #[serde(default)]
    pub instructions: Option<String>,
    /// GitHub repository URL.
    #[serde(default)]
    pub url: Option<String>,
    /// Write-only GitHub authorization token.
    #[serde(default)]
    pub authorization_token: Option<String>,
    /// Optional branch or commit checkout.
    #[serde(default)]
    pub checkout: Option<Value>,
    /// Extra unknown fields captured so unsupported resource types fail with a
    /// clear `resource type ... is not supported` message while supported types
    /// still reject unknown keys.
    #[serde(flatten, default)]
    pub extra: Map<String, Value>,
}

impl std::fmt::Debug for SessionResourceParams {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SessionResourceParams")
            .field("kind", &self.kind)
            .field("file_id", &self.file_id)
            .field("mount_path", &self.mount_path)
            .field("memory_store_id", &self.memory_store_id)
            .field("access", &self.access)
            .field("instructions", &self.instructions)
            .field("url", &self.url)
            .field(
                "authorization_token",
                &self.authorization_token.as_ref().map(|_| "<redacted>"),
            )
            .field("checkout", &self.checkout)
            .finish()
    }
}

fn canonical_mount_key(mount_path: &str) -> String {
    let stripped = if mount_path == "/workspace" || mount_path.starts_with("/workspace/") {
        mount_path.strip_prefix("/workspace").unwrap_or(mount_path)
    } else {
        mount_path
    };
    stripped.trim_matches('/').to_lowercase()
}

fn is_reserved_mount_root(key: &str) -> bool {
    key.split('/').next().is_some_and(|segment| {
        segment.eq_ignore_ascii_case("skills") || segment.eq_ignore_ascii_case(".tmp")
    })
}

fn validate_mount_path(mount_path: &str) -> Result<(), ApiError> {
    if mount_path.is_empty() || mount_path.chars().count() > 4096 {
        return Err(invalid("mount_path must be 1-4096 characters"));
    }
    if mount_path == "/"
        || !mount_path.starts_with('/')
        || mount_path.ends_with('/')
        || mount_path.contains('\0')
        || mount_path
            .split('/')
            .skip(1)
            .any(|segment| segment.is_empty() || segment.ends_with('.'))
    {
        return Err(invalid(
            "mount_path must be an absolute non-root path without empty, traversal, or trailing-dot segments",
        ));
    }
    let key = canonical_mount_key(mount_path);
    if key.is_empty() {
        return Err(invalid("mount_path must not resolve to the workspace root"));
    }
    if is_reserved_mount_root(&key) {
        return Err(invalid(
            "mount_path must not use a reserved internal directory",
        ));
    }
    Ok(())
}

pub(super) fn validate_github_url(url: &str) -> Result<(), ApiError> {
    let parsed =
        url::Url::parse(url).map_err(|_| invalid("url must be a valid HTTPS repository URL"))?;
    if parsed.scheme() != "https" {
        return Err(invalid("url must use https"));
    }
    let authority = url
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or_default();
    if authority.is_empty()
        || authority.starts_with(['/', '?', '#'])
        || parsed.host_str().is_none_or(str::is_empty)
    {
        return Err(invalid("url must include a valid host"));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(invalid("url must not contain embedded credentials"));
    }
    if parsed.fragment().is_some() {
        return Err(invalid("url must not contain a fragment"));
    }
    Ok(())
}

impl SessionResourceParams {
    /// Validates the resource parameters against its discriminated shape.
    pub fn validate(&self) -> Result<(), ApiError> {
        if !matches!(
            self.kind.as_str(),
            "file" | "memory_store" | "github_repository"
        ) {
            return Err(invalid(format!(
                "resource type {:?} is not supported",
                self.kind
            )));
        }
        if let Some(key) = self.extra.keys().next() {
            return Err(invalid(format!(
                "unknown field {key:?} for {} resource",
                self.kind
            )));
        }
        match self.kind.as_str() {
            "file" => {
                if self.memory_store_id.is_some()
                    || self.access.is_some()
                    || self.instructions.is_some()
                    || self.url.is_some()
                    || self.authorization_token.is_some()
                    || self.checkout.is_some()
                {
                    return Err(invalid("unsupported field for file resource"));
                }
                let file_id = self
                    .file_id
                    .as_deref()
                    .ok_or_else(|| invalid("file_id is required"))?;
                if file_id.is_empty() || file_id.len() > 128 {
                    return Err(invalid("file_id must be 1-128 characters"));
                }
                if let Some(mount_path) = &self.mount_path {
                    validate_mount_path(mount_path)?;
                }
                Ok(())
            }
            "memory_store" => {
                if self.file_id.is_some()
                    || self.mount_path.is_some()
                    || self.url.is_some()
                    || self.authorization_token.is_some()
                    || self.checkout.is_some()
                {
                    return Err(invalid("unsupported field for memory_store resource"));
                }
                let store_id = self
                    .memory_store_id
                    .as_deref()
                    .ok_or_else(|| invalid("memory_store_id is required"))?;
                if store_id.is_empty() {
                    return Err(invalid("memory_store_id must not be empty"));
                }
                if let Some(access) = &self.access
                    && !matches!(access.as_str(), "read_write" | "read_only")
                {
                    return Err(invalid("access must be read_write or read_only"));
                }
                if let Some(instructions) = &self.instructions
                    && instructions.len() > 4096
                {
                    return Err(invalid("instructions must be at most 4096 characters"));
                }
                Ok(())
            }
            "github_repository" => {
                if self.file_id.is_some()
                    || self.memory_store_id.is_some()
                    || self.access.is_some()
                    || self.instructions.is_some()
                {
                    return Err(invalid("unsupported field for github_repository resource"));
                }
                let url = self
                    .url
                    .as_deref()
                    .ok_or_else(|| invalid("url is required"))?;
                if url.is_empty() || url.len() > 2048 {
                    return Err(invalid("url must be 1-2048 characters"));
                }
                validate_github_url(url)?;
                let token = self
                    .authorization_token
                    .as_deref()
                    .ok_or_else(|| invalid("authorization_token is required"))?;
                if token.is_empty() || token.len() > 4096 {
                    return Err(invalid("authorization_token must be 1-4096 characters"));
                }
                if let Some(mount_path) = &self.mount_path {
                    validate_mount_path(mount_path)?;
                }
                if let Some(checkout) = &self.checkout {
                    validate_checkout(checkout)?;
                }
                Ok(())
            }
            other => Err(invalid(format!("resource type {other:?} is not supported"))),
        }
    }
}

fn validate_checkout(checkout: &Value) -> Result<(), ApiError> {
    let object = require_object(checkout, "checkout")?;
    let kind = require_non_empty(object, "type", "checkout")?;
    match kind.as_str() {
        "branch" => {
            reject_unknown_keys(object, &["type", "name"], "checkout")?;
            let name = require_non_empty(object, "name", "checkout")?;
            if name.len() > 255
                || name.starts_with('-')
                || name.ends_with('/')
                || name.ends_with('.')
                || name.contains("..")
                || name.bytes().any(|byte| {
                    !(byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'/'))
                })
            {
                return Err(invalid("checkout.name must be a valid Git branch name"));
            }
            Ok(())
        }
        "commit" => {
            reject_unknown_keys(object, &["type", "sha"], "checkout")?;
            let sha = require_non_empty(object, "sha", "checkout")?;
            if !(7..=64).contains(&sha.len())
                || !sha
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
            {
                return Err(invalid(
                    "checkout.sha must be 7-64 lowercase hexadecimal characters",
                ));
            }
            Ok(())
        }
        other => Err(invalid(format!("checkout.type {other:?} is not supported"))),
    }
}
