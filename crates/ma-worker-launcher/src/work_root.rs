// SPDX-License-Identifier: Apache-2.0

//! Per-launch work root layout and file handling.
//!
//! `<work_root>/<launch_request_id>/` holds `credential` (mode `0600`,
//! removed when the launch is terminal), `provider.json`, and `state.json`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use ma_api::format_timestamp;
use ma_domain::worker_launch::is_valid_launch_id;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::OffsetDateTime;

/// Provider resource metadata persisted for restart recovery and reaping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderFile {
    /// Provider-specific resource reference.
    pub provider_ref: String,
    /// Provider label key/value pairs.
    pub labels: BTreeMap<String, String>,
    /// Profile name that created the resource.
    pub profile: String,
    /// Stable worker id for the launch.
    pub worker_id: String,
}

/// Last known launch state persisted for diagnostics only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateFile {
    /// Last known server launch state.
    pub state: String,
    /// Timestamp of the observation.
    pub updated_at: String,
}

/// Work-root file errors.
#[derive(Debug, Error)]
pub enum WorkRootError {
    /// Filesystem operation failed.
    #[error("work root operation failed for {path:?}: {reason}")]
    Io {
        /// Affected path.
        path: PathBuf,
        /// Secret-free reason.
        reason: String,
    },
    /// A persisted metadata file could not be decoded.
    #[error("invalid work root metadata in {path:?}: {reason}")]
    Invalid {
        /// Affected path.
        path: PathBuf,
        /// Secret-free reason.
        reason: String,
    },
    /// The launch id is not safe as a path component.
    #[error("invalid launch request id: {0}")]
    InvalidLaunchId(String),
}

/// Validates a launch request id before using it as a path or URL segment.
pub fn validate_launch_id(launch_id: &str) -> Result<(), WorkRootError> {
    if !is_valid_launch_id(launch_id) {
        return Err(WorkRootError::InvalidLaunchId(
            launch_id.chars().take(64).collect(),
        ));
    }
    Ok(())
}

/// Returns the per-launch directory path.
pub fn launch_dir(work_root: &Path, launch_id: &str) -> Result<PathBuf, WorkRootError> {
    validate_launch_id(launch_id)?;
    Ok(work_root.join(launch_id))
}

/// Returns the per-launch credential path.
pub fn credential_path(work_root: &Path, launch_id: &str) -> Result<PathBuf, WorkRootError> {
    Ok(launch_dir(work_root, launch_id)?.join("credential"))
}

/// Returns the per-launch provider metadata path.
pub fn provider_path(work_root: &Path, launch_id: &str) -> Result<PathBuf, WorkRootError> {
    Ok(launch_dir(work_root, launch_id)?.join("provider.json"))
}

/// Returns the per-launch state metadata path.
pub fn state_path(work_root: &Path, launch_id: &str) -> Result<PathBuf, WorkRootError> {
    Ok(launch_dir(work_root, launch_id)?.join("state.json"))
}

fn io_error(path: &Path, error: std::io::Error) -> WorkRootError {
    WorkRootError::Io {
        path: path.to_path_buf(),
        reason: match error.kind() {
            std::io::ErrorKind::NotFound => "file not found".to_owned(),
            std::io::ErrorKind::PermissionDenied => "permission denied".to_owned(),
            _ => "I/O error".to_owned(),
        },
    }
}

async fn set_dir_mode_0700(path: &Path) -> Result<(), WorkRootError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .await
            .map_err(|error| io_error(path, error))?;
    }
    Ok(())
}

/// Creates the work root if needed and tightens it to mode `0700`.
pub async fn ensure_work_root(work_root: &Path) -> Result<(), WorkRootError> {
    match tokio::fs::symlink_metadata(work_root).await {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(WorkRootError::Invalid {
                    path: work_root.to_path_buf(),
                    reason: "work root must be a directory, not a symlink".to_owned(),
                });
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            tokio::fs::create_dir_all(work_root)
                .await
                .map_err(|error| io_error(work_root, error))?;
        }
        Err(error) => return Err(io_error(work_root, error)),
    }
    set_dir_mode_0700(work_root).await
}

/// Creates one per-launch directory with mode `0700`.
pub async fn ensure_launch_dir(
    work_root: &Path,
    launch_id: &str,
) -> Result<PathBuf, WorkRootError> {
    ensure_work_root(work_root).await?;
    let dir = launch_dir(work_root, launch_id)?;
    match tokio::fs::symlink_metadata(&dir).await {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(WorkRootError::Invalid {
                    path: dir,
                    reason: "launch directory must be a directory, not a symlink".to_owned(),
                });
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            tokio::fs::create_dir(&dir)
                .await
                .map_err(|error| io_error(&dir, error))?;
        }
        Err(error) => return Err(io_error(&dir, error)),
    }
    set_dir_mode_0700(&dir).await?;
    Ok(dir)
}

/// Writes a `0600` file by replacing any existing path first.
async fn write_private_file(path: &Path, contents: &[u8]) -> Result<(), WorkRootError> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_error(path, error)),
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options
        .open(path)
        .await
        .map_err(|error| io_error(path, error))?;
    tokio::io::AsyncWriteExt::write_all(&mut file, contents)
        .await
        .map_err(|error| io_error(path, error))?;
    tokio::io::AsyncWriteExt::flush(&mut file)
        .await
        .map_err(|error| io_error(path, error))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .await
            .map_err(|error| io_error(path, error))?;
    }
    Ok(())
}

/// Writes the per-launch environment credential file and returns its path.
pub async fn write_launch_credential(
    work_root: &Path,
    launch_id: &str,
    credential: &SecretString,
) -> Result<PathBuf, WorkRootError> {
    ensure_launch_dir(work_root, launch_id).await?;
    let path = credential_path(work_root, launch_id)?;
    write_private_file(&path, credential.expose_secret().as_bytes()).await?;
    Ok(path)
}

/// Removes a per-launch credential file if it exists.
pub async fn remove_launch_credential(work_root: &Path, launch_id: &str) {
    let Ok(path) = credential_path(work_root, launch_id) else {
        return;
    };
    match tokio::fs::remove_file(&path).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(%launch_id, %error, "failed to remove launch credential file");
        }
    }
}

/// Writes provider metadata for a launch.
pub async fn write_provider_file(
    work_root: &Path,
    launch_id: &str,
    file: &ProviderFile,
) -> Result<(), WorkRootError> {
    ensure_launch_dir(work_root, launch_id).await?;
    let path = provider_path(work_root, launch_id)?;
    let body = serde_json::to_vec(file).map_err(|error| WorkRootError::Invalid {
        path: path.clone(),
        reason: error.to_string(),
    })?;
    write_private_file(&path, &body).await
}

/// Reads provider metadata for a launch.
pub async fn read_provider_file(
    work_root: &Path,
    launch_id: &str,
) -> Result<Option<ProviderFile>, WorkRootError> {
    let path = provider_path(work_root, launch_id)?;
    let text = match tokio::fs::read_to_string(&path).await {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(&path, error)),
    };
    let file = serde_json::from_str(&text).map_err(|error| WorkRootError::Invalid {
        path,
        reason: error.to_string(),
    })?;
    Ok(Some(file))
}

/// Writes the informational per-launch state file.
pub async fn write_state_file(
    work_root: &Path,
    launch_id: &str,
    state: &str,
    now: OffsetDateTime,
) -> Result<(), WorkRootError> {
    ensure_launch_dir(work_root, launch_id).await?;
    let path = state_path(work_root, launch_id)?;
    let file = StateFile {
        state: state.to_owned(),
        updated_at: format_timestamp(now),
    };
    let body = serde_json::to_vec(&file).map_err(|error| WorkRootError::Invalid {
        path: path.clone(),
        reason: error.to_string(),
    })?;
    write_private_file(&path, &body).await
}

/// Removes one per-launch directory recursively, ignoring missing paths.
pub async fn remove_launch_dir(work_root: &Path, launch_id: &str) {
    let Ok(dir) = launch_dir(work_root, launch_id) else {
        return;
    };
    match tokio::fs::remove_dir_all(&dir).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(%launch_id, %error, "failed to remove launch work directory");
        }
    }
}

/// Removes every per-launch credential file under the work root.
pub async fn remove_all_credentials(work_root: &Path) -> usize {
    let mut removed = 0;
    let mut entries = match tokio::fs::read_dir(work_root).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(error) => {
            tracing::warn!(%error, "failed to list work root while removing credentials");
            return 0;
        }
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let is_dir = matches!(entry.file_type().await, Ok(file_type) if file_type.is_dir());
        if !is_dir {
            continue;
        }
        let path = entry.path().join("credential");
        match tokio::fs::remove_file(&path).await {
            Ok(()) => removed += 1,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(%error, "failed to remove launch credential file");
            }
        }
    }
    removed
}
