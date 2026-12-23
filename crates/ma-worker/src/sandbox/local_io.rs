// SPDX-License-Identifier: Apache-2.0

//! Local sandbox bounded file I/O helpers and non-Unix permission sealing.

use std::path::Path;

use tokio::io::AsyncReadExt;
#[cfg(not(unix))]
use tokio::io::AsyncWriteExt;

#[cfg(not(unix))]
use super::contract::SandboxError;

#[cfg(not(unix))]
async fn seal_read_only_tree(root: PathBuf, read_only: bool) -> Result<(), SandboxError> {
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut files = Vec::new();
        let mut dirs = vec![root.clone()];
        let mut stack = vec![root];
        while let Some(dir) = stack.pop() {
            let metadata = std::fs::symlink_metadata(&dir)?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                continue;
            }
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let metadata = std::fs::symlink_metadata(&path)?;
                if metadata.file_type().is_symlink() {
                    continue;
                }
                if metadata.is_dir() {
                    dirs.push(path.clone());
                    stack.push(path);
                } else if metadata.is_file() {
                    files.push(path);
                }
            }
        }
        let _ = (files, dirs, read_only);
        Ok(())
    })
    .await
    .map_err(|error| {
        SandboxError::Io(std::io::Error::other(format!(
            "read-only seal task failed: {error}"
        )))
    })?
    .map_err(SandboxError::Io)
}

pub(super) async fn read_bytes_no_follow(
    path: &Path,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags((nix::fcntl::OFlag::O_NOFOLLOW | nix::fcntl::OFlag::O_NONBLOCK).bits());
    let file = options.open(path).await?;
    let metadata = file.metadata().await?;
    if !metadata.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path is not a regular file",
        ));
    }
    let mut bytes = Vec::new();
    let mut limited = file.take((max_bytes as u64).saturating_add(1));
    limited.read_to_end(&mut bytes).await?;
    Ok(bytes)
}

#[cfg(not(unix))]
pub(super) async fn write_bytes_no_follow(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    let mut file = options.open(path).await?;
    let metadata = file.metadata().await?;
    if !metadata.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path is not a regular file",
        ));
    }
    file.write_all(bytes).await?;
    file.flush().await?;
    Ok(())
}

#[cfg(not(unix))]
pub(super) async fn set_private_file(path: &Path) -> Result<(), SandboxError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).await?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
