// SPDX-License-Identifier: Apache-2.0

//! Launcher bearer credential loading and validation.
//!
//! The launcher credential is plaintext `ma_lau_...` material read once from
//! an operator-provisioned regular file with mode `0600` or stricter. It is
//! kept only in memory and sent only in the `Authorization` header.

use std::fmt;
use std::path::Path;

use secrecy::{ExposeSecret, SecretString};
use thiserror::Error;

const PLAINTEXT_PREFIX: &str = "ma_lau_";
const PLAINTEXT_SUFFIX_LEN: usize = 43;

/// Launcher credential loading and format errors.
#[derive(Debug, Error)]
pub enum CredentialError {
    /// The credential file could not be inspected or read.
    #[error("credential file {path:?} is unavailable: {reason}")]
    Read {
        /// Configured file path.
        path: String,
        /// Secret-free reason.
        reason: String,
    },
    /// The credential file is a symlink, not a regular file, or has an unsafe mode.
    #[error("credential file {path:?} is rejected: {reason}")]
    Permissions {
        /// Configured file path.
        path: String,
        /// Secret-free reason.
        reason: String,
    },
    /// The file content is empty, malformed, or contains multiple credentials.
    #[error("credential file {path:?} is invalid: {reason}")]
    Format {
        /// Configured file path.
        path: String,
        /// Secret-free reason.
        reason: String,
    },
}

/// One validated launcher bearer credential.
#[derive(Clone)]
pub struct LauncherCredential {
    value: SecretString,
}

impl fmt::Debug for LauncherCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LauncherCredential")
            .field("value", &"<redacted>")
            .finish()
    }
}

impl LauncherCredential {
    /// Validates and wraps one plaintext `ma_lau_...` credential.
    pub fn from_plaintext(value: &str) -> Result<Self, String> {
        let trimmed = value.trim();
        let Some(suffix) = trimmed.strip_prefix(PLAINTEXT_PREFIX) else {
            return Err("credential must be a plaintext ma_lau_... value".to_owned());
        };
        if suffix.len() != PLAINTEXT_SUFFIX_LEN
            || !suffix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(
                "credential must be ma_lau_ followed by 43 url-safe base64 characters".to_owned(),
            );
        }
        Ok(Self {
            value: SecretString::from(trimmed.to_owned()),
        })
    }

    /// Exposes the credential only for the Authorization header.
    pub(crate) fn expose(&self) -> &str {
        self.value.expose_secret()
    }
}

fn inspect_reason(error: &std::io::Error) -> String {
    use std::io::ErrorKind;
    match error.kind() {
        ErrorKind::PermissionDenied => "permission denied".to_owned(),
        ErrorKind::NotFound => "file not found".to_owned(),
        _ => "could not read credential file".to_owned(),
    }
}

/// Checks that a path is a regular, non-symlink file with mode `0600` or stricter.
pub async fn validate_credential_file_permissions(path: &str) -> Result<(), CredentialError> {
    let metadata =
        tokio::fs::symlink_metadata(path)
            .await
            .map_err(|error| CredentialError::Read {
                path: path.to_owned(),
                reason: inspect_reason(&error),
            })?;
    if metadata.file_type().is_symlink() {
        return Err(CredentialError::Permissions {
            path: path.to_owned(),
            reason: "must not be a symlink".to_owned(),
        });
    }
    if !metadata.is_file() {
        return Err(CredentialError::Permissions {
            path: path.to_owned(),
            reason: "must be a regular file".to_owned(),
        });
    }
    check_mode(path, metadata_mode(&metadata))
}

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

#[cfg(unix)]
fn metadata_mode(metadata: &std::fs::Metadata) -> u32 {
    metadata.permissions().mode()
}

#[cfg(not(unix))]
fn metadata_mode(_metadata: &std::fs::Metadata) -> u32 {
    0
}

fn check_mode(path: &str, mode: u32) -> Result<(), CredentialError> {
    if mode & 0o077 != 0 {
        return Err(CredentialError::Permissions {
            path: path.to_owned(),
            reason: "must not be accessible by group or others (mode 0600 or stricter)".to_owned(),
        });
    }
    Ok(())
}

/// Loads and validates a launcher credential from a file.
pub async fn load_credential_file(path: &Path) -> Result<LauncherCredential, CredentialError> {
    let path_text = path.to_string_lossy().into_owned();
    validate_credential_file_permissions(&path_text).await?;
    let metadata =
        tokio::fs::symlink_metadata(path)
            .await
            .map_err(|error| CredentialError::Read {
                path: path_text.clone(),
                reason: inspect_reason(&error),
            })?;
    check_mode(&path_text, metadata_mode(&metadata))?;
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|error| CredentialError::Read {
            path: path_text.clone(),
            reason: inspect_reason(&error),
        })?;
    let opened = file
        .metadata()
        .await
        .map_err(|error| CredentialError::Read {
            path: path_text.clone(),
            reason: inspect_reason(&error),
        })?;
    if !opened.is_file() {
        return Err(CredentialError::Permissions {
            path: path_text,
            reason: "must be a regular file".to_owned(),
        });
    }
    check_mode(&path_text, metadata_mode(&opened))?;
    let mut contents = String::new();
    let mut file = file;
    tokio::io::AsyncReadExt::read_to_string(&mut file, &mut contents)
        .await
        .map_err(|error| CredentialError::Read {
            path: path_text.clone(),
            reason: inspect_reason(&error),
        })?;
    parse_credential_text(&contents).map_err(|reason| CredentialError::Format {
        path: path_text,
        reason,
    })
}

/// Parses a launcher credential file containing exactly one non-empty line.
pub fn parse_credential_text(contents: &str) -> Result<LauncherCredential, String> {
    let mut lines = contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty());
    let Some(first) = lines.next() else {
        return Err("credential file contains no credentials".to_owned());
    };
    if lines.next().is_some() {
        return Err("credential file must contain exactly one credential".to_owned());
    }
    LauncherCredential::from_plaintext(first)
}
