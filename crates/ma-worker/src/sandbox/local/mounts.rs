// SPDX-License-Identifier: Apache-2.0

//! Mount target and sandbox directory preparation for the local sandbox.

use std::path::{Component, Path, PathBuf};

use super::super::contract::SandboxError;
use super::super::local_io::read_bytes_no_follow;
use super::super::paths::normalize_logical_path;
use super::LocalSandbox;

impl LocalSandbox {
    /// Resolves and prepares the parent directory for a resource mount target.
    ///
    /// The target itself must not already exist. Returns the absolute target path
    /// and its path relative to the sandbox root.
    pub(crate) async fn prepare_mount_target(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        let (parts, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
        let target = self.path_for_parts(&parts);
        #[cfg(unix)]
        {
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            let display_for_task = display.clone();
            tokio::task::spawn_blocking(move || secure.prepare_target(&parts, &display_for_task))
                .await
                .map_err(|error| {
                    SandboxError::Io(std::io::Error::other(format!(
                        "mount target task failed: {error}"
                    )))
                })?
                .map_err(SandboxError::from)?;
        }
        #[cfg(not(unix))]
        {
            let (parent, file_name) = parts
                .split_last()
                .ok_or_else(|| SandboxError::InvalidPath("mount target is empty".to_owned()))?;
            let parent_path = self.path_for_parts(parent);
            tokio::fs::create_dir_all(&parent_path).await?;
            let canonical_parent = tokio::fs::canonicalize(&parent_path).await?;
            if !canonical_parent.starts_with(&self.root) {
                return Err(SandboxError::InvalidPath(format!(
                    "path escapes sandbox root: {raw}"
                )));
            }
            let target = canonical_parent.join(file_name);
            if tokio::fs::symlink_metadata(&target).await.is_ok() {
                return Err(SandboxError::InvalidPath(format!(
                    "mount target already exists: {raw}"
                )));
            }
            return Ok((target, display));
        }
        Ok((target, display))
    }

    /// Resolves an existing directory under the sandbox root, rejecting symlinks.
    pub(crate) async fn resolve_mount_root(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        self.resolve_or_create_dir(raw, false).await
    }

    /// Ensures a directory exists under the sandbox root without following symlinks.
    pub(crate) async fn ensure_mount_root(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        self.resolve_or_create_dir(raw, true).await
    }

    async fn resolve_or_create_dir(
        &self,
        raw: &str,
        create: bool,
    ) -> Result<(PathBuf, String), SandboxError> {
        let (parts, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
        #[cfg(unix)]
        {
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            let display_for_task = display.clone();
            let parts_for_task = parts.clone();
            let resolved = tokio::task::spawn_blocking(move || {
                secure.resolve_dir(&parts_for_task, &display_for_task, create)
            })
            .await
            .map_err(|error| {
                SandboxError::Io(std::io::Error::other(format!(
                    "directory resolution task failed: {error}"
                )))
            })?
            .map_err(SandboxError::from)?;
            Ok((resolved, display))
        }
        #[cfg(not(unix))]
        {
            let mut current = self.root.clone();
            for part in &parts {
                let next = current.join(part);
                match tokio::fs::symlink_metadata(&next).await {
                    Ok(metadata) => {
                        if metadata.file_type().is_symlink() {
                            return Err(SandboxError::InvalidPath(format!(
                                "path traverses symlink: {raw}"
                            )));
                        }
                        if !metadata.is_dir() {
                            return Err(SandboxError::InvalidPath(format!(
                                "path is not a directory: {raw}"
                            )));
                        }
                        current = tokio::fs::canonicalize(&next).await?;
                        if !current.starts_with(&self.root) {
                            return Err(SandboxError::InvalidPath(format!(
                                "path escapes sandbox root: {raw}"
                            )));
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound && create => {
                        tokio::fs::create_dir(&next).await?;
                        current = tokio::fs::canonicalize(&next).await?;
                        if !current.starts_with(&self.root) {
                            return Err(SandboxError::InvalidPath(format!(
                                "path escapes sandbox root: {raw}"
                            )));
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        return Err(SandboxError::InvalidPath(format!(
                            "directory does not exist: {raw}"
                        )));
                    }
                    Err(error) => return Err(SandboxError::Io(error)),
                }
            }
            Ok((current, display))
        }
    }

    /// Walks regular files beneath a memory mount root without following symlinks.
    ///
    /// Relative paths preserve literal backslashes and include `.git` directories.
    pub(crate) fn walk_memory_files(root: &Path, canonical_root: &Path) -> Vec<(String, PathBuf)> {
        let mut files = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(metadata) = std::fs::symlink_metadata(&path) else {
                    continue;
                };
                if metadata.file_type().is_symlink() {
                    continue;
                }
                if metadata.is_dir() {
                    stack.push(path);
                } else if metadata.is_file() {
                    let Ok(relative) = path.strip_prefix(canonical_root) else {
                        continue;
                    };
                    let mut parts = Vec::new();
                    let mut valid = true;
                    for component in relative.components() {
                        match component {
                            Component::Normal(segment) => match segment.to_str() {
                                Some(segment) if !segment.is_empty() => parts.push(segment),
                                _ => {
                                    valid = false;
                                    break;
                                }
                            },
                            _ => {
                                valid = false;
                                break;
                            }
                        }
                    }
                    if valid && !parts.is_empty() {
                        files.push((parts.join("/"), path));
                    }
                }
            }
        }
        files.sort_by(|left, right| left.0.cmp(&right.0));
        files
    }

    /// Reads a regular file with no-follow semantics.
    pub(crate) async fn read_file_no_follow(
        path: &Path,
        max_bytes: usize,
    ) -> std::io::Result<Vec<u8>> {
        read_bytes_no_follow(path, max_bytes).await
    }

    /// Removes a mount target inside the sandbox root.
    pub(crate) async fn remove_mount_target(&self, target: &Path) -> Result<(), SandboxError> {
        if !target.starts_with(&self.root) || target == self.root {
            return Err(SandboxError::InvalidPath(
                "mount target escapes sandbox root".to_owned(),
            ));
        }
        let relative = target.strip_prefix(&self.root).map_err(|_| {
            SandboxError::InvalidPath("mount target escapes sandbox root".to_owned())
        })?;
        let mut parts = Vec::new();
        for component in relative.components() {
            match component {
                Component::Normal(segment) => parts.push(segment.to_string_lossy().into_owned()),
                _ => {
                    return Err(SandboxError::InvalidPath(
                        "mount target escapes sandbox root".to_owned(),
                    ));
                }
            }
        }
        if parts.is_empty() {
            return Err(SandboxError::InvalidPath(
                "mount target escapes sandbox root".to_owned(),
            ));
        }
        let display = parts.join("/");
        #[cfg(unix)]
        {
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            let result = tokio::task::spawn_blocking(move || secure.remove_tree(&parts, &display))
                .await
                .map_err(|error| {
                    SandboxError::Io(std::io::Error::other(format!(
                        "mount cleanup task failed: {error}"
                    )))
                })?
                .map_err(SandboxError::from);
            match result {
                Err(SandboxError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                    Ok(())
                }
                other => other,
            }
        }
        #[cfg(not(unix))]
        {
            match tokio::fs::remove_dir_all(target).await {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(SandboxError::Io(error)),
            }
        }
    }

    /// Resolves a sandbox-relative or absolute logical path to an absolute path.
    pub(crate) fn resolve_logical_path(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        let (parts, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
        Ok((self.path_for_parts(&parts), display))
    }
}
