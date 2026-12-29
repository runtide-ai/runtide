// SPDX-License-Identifier: Apache-2.0

//! Descriptor-confined file read, write, edit, and search helpers for the local sandbox.

#[cfg(not(unix))]
use std::path::{Path, PathBuf};

#[cfg(unix)]
use super::super::fd::FsError;
#[cfg(not(unix))]
use super::super::local_io::{read_bytes_no_follow, set_private_file, write_bytes_no_follow};
use super::super::paths::{normalize_tool_path, normalize_tool_search_path};
use super::{EditOutcome, LocalSandbox};

impl LocalSandbox {
    /// Reads an existing file with descriptor-relative confinement.
    pub(in crate::sandbox) async fn read_existing(
        &self,
        raw: &str,
        max_bytes: usize,
    ) -> Result<(String, Vec<u8>), String> {
        let (parts, display) = normalize_tool_path(raw)?;
        #[cfg(unix)]
        {
            let secure = self.secure_handle()?;
            let display_for_task = display.clone();
            let bytes = tokio::task::spawn_blocking(move || {
                secure.read_file(&parts, &display_for_task, max_bytes)
            })
            .await
            .map_err(|error| format!("read task failed: {error}"))?
            .map_err(|error| error.to_string())?;
            Ok((display, bytes))
        }
        #[cfg(not(unix))]
        {
            let path = self.path_for_parts(&parts);
            let canonical = tokio::fs::canonicalize(&path)
                .await
                .map_err(|error| format!("{display}: {error}"))?;
            if !canonical.starts_with(&self.root) {
                return Err(format!("path escapes sandbox root: {raw}"));
            }
            let bytes = read_bytes_no_follow(&canonical, max_bytes)
                .await
                .map_err(|error| format!("{display}: {error}"))?;
            Ok((display, bytes))
        }
    }

    /// Writes an existing or new file with descriptor-relative confinement.
    pub(in crate::sandbox) async fn write_existing(
        &self,
        raw: &str,
        bytes: &[u8],
    ) -> Result<String, String> {
        if self.lexical_read_only(raw) {
            return Err(format!(
                "write denied: {raw} is under a read_only memory store mount"
            ));
        }
        let (parts, display) = normalize_tool_path(raw)?;
        #[cfg(unix)]
        {
            let read_only = self.read_only_snapshot()?;
            let secure = self.secure_handle()?;
            let display_for_task = display.clone();
            let bytes = bytes.to_vec();
            let result = tokio::task::spawn_blocking(move || {
                secure
                    .write_file(&parts, &display_for_task, &bytes, &read_only)
                    .map(|()| display_for_task)
            })
            .await
            .map_err(|error| format!("write task failed: {error}"))?;
            match result {
                Ok(display) => Ok(display),
                Err(FsError::InvalidPath(message)) => Err(message),
                Err(FsError::Io { display, error }) => {
                    Err(format!("failed to write {display}: {error}"))
                }
            }
        }
        #[cfg(not(unix))]
        {
            let path = self.path_for_parts(&parts);
            let parent = path.parent().map(Path::to_path_buf).unwrap_or_default();
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(&parent)
                    .await
                    .map_err(|error| format!("failed to write {display}: {error}"))?;
            }
            let canonical_parent = tokio::fs::canonicalize(&parent)
                .await
                .map_err(|error| format!("{display}: {error}"))?;
            if !canonical_parent.starts_with(&self.root) {
                return Err(format!("path escapes sandbox root: {raw}"));
            }
            let target = canonical_parent.join(
                path.file_name()
                    .ok_or_else(|| format!("path is required: {raw}"))?,
            );
            let existed = tokio::fs::symlink_metadata(&target).await.is_ok();
            if existed {
                let canonical = tokio::fs::canonicalize(&target)
                    .await
                    .map_err(|error| format!("{display}: {error}"))?;
                if !canonical.starts_with(&self.root) {
                    return Err(format!("path escapes sandbox root: {raw}"));
                }
                if self.canonical_read_only(&canonical) {
                    return Err(format!(
                        "write denied: {raw} is under a read_only memory store mount"
                    ));
                }
            }
            write_bytes_no_follow(&target, bytes)
                .await
                .map_err(|error| format!("failed to write {display}: {error}"))?;
            if !existed {
                let _ = set_private_file(&target).await;
            }
            Ok(display)
        }
    }

    /// Edits an existing file through a single descriptor-relative read/write handle.
    pub(in crate::sandbox) async fn edit_existing(
        &self,
        raw: &str,
        old_string: &str,
        new_string: &str,
        replace_all: bool,
        max_bytes: usize,
    ) -> Result<EditOutcome, String> {
        if self.lexical_read_only(raw) {
            return Err(format!(
                "write denied: {raw} is under a read_only memory store mount"
            ));
        }
        let (parts, display) = normalize_tool_path(raw)?;
        #[cfg(unix)]
        {
            let read_only = self.read_only_snapshot()?;
            let secure = self.secure_handle()?;
            let old_string = old_string.to_owned();
            let new_string = new_string.to_owned();
            tokio::task::spawn_blocking(move || {
                let file = secure
                    .open_read_write(&parts, &display, &read_only)
                    .map_err(|error| error.to_string())?;
                let mut bytes = Vec::new();
                {
                    let mut limited =
                        std::io::Read::take(&file, (max_bytes as u64).saturating_add(1));
                    std::io::Read::read_to_end(&mut limited, &mut bytes)
                        .map_err(|error| format!("failed to read {display}: {error}"))?;
                }
                drop(file);
                if bytes.len() > max_bytes {
                    return Ok(EditOutcome::TooLarge(display));
                }
                if bytes.contains(&0) {
                    return Ok(EditOutcome::Binary(display));
                }
                let content = match std::str::from_utf8(&bytes) {
                    Ok(content) => content,
                    Err(_) => return Ok(EditOutcome::NonUtf8(display)),
                };
                let matches = content.match_indices(&old_string).count();
                if matches == 0 {
                    return Ok(EditOutcome::NotFound(display));
                }
                if !replace_all && matches != 1 {
                    return Ok(EditOutcome::Ambiguous { display, matches });
                }
                let updated = if replace_all {
                    content.replace(&old_string, &new_string)
                } else {
                    content.replacen(&old_string, &new_string, 1)
                };
                secure
                    .replace_contents(&parts, &display, updated.as_bytes(), &read_only)
                    .map_err(|error| error.to_string())?;
                Ok(EditOutcome::Edited(display))
            })
            .await
            .map_err(|error| format!("edit task failed: {error}"))?
        }
        #[cfg(not(unix))]
        {
            let path = self.path_for_parts(&parts);
            let canonical = tokio::fs::canonicalize(&path)
                .await
                .map_err(|error| format!("{display}: {error}"))?;
            if !canonical.starts_with(&self.root) {
                return Err(format!("path escapes sandbox root: {raw}"));
            }
            if self.canonical_read_only(&canonical) {
                return Err(format!(
                    "write denied: {raw} is under a read_only memory store mount"
                ));
            }
            let mut bytes = read_bytes_no_follow(&canonical, max_bytes)
                .await
                .map_err(|error| format!("failed to read {display}: {error}"))?;
            if bytes.len() > max_bytes {
                return Ok(EditOutcome::TooLarge(display));
            }
            if bytes.contains(&0) {
                return Ok(EditOutcome::Binary(display));
            }
            let content = match std::str::from_utf8(&bytes) {
                Ok(content) => content.to_owned(),
                Err(_) => return Ok(EditOutcome::NonUtf8(display)),
            };
            let matches = content.match_indices(old_string).count();
            if matches == 0 {
                return Ok(EditOutcome::NotFound(display));
            }
            if !replace_all && matches != 1 {
                return Ok(EditOutcome::Ambiguous { display, matches });
            }
            let updated = if replace_all {
                content.replace(old_string, new_string)
            } else {
                content.replacen(old_string, new_string, 1)
            };
            bytes.clear();
            write_bytes_no_follow(&canonical, updated.as_bytes())
                .await
                .map_err(|error| format!("failed to write {display}: {error}"))?;
            Ok(EditOutcome::Edited(display))
        }
    }

    /// Lists files under a search path without following symlinks.
    pub(in crate::sandbox) async fn walk_search_files(
        &self,
        raw_search: &str,
    ) -> Result<Vec<(String, Vec<String>, std::fs::Metadata)>, String> {
        let (parts, display) = normalize_tool_search_path(raw_search)?;
        #[cfg(unix)]
        {
            let secure = self.secure_handle()?;
            let display_for_task = display.clone();
            tokio::task::spawn_blocking(move || secure.walk(&parts, &display_for_task))
                .await
                .map_err(|error| format!("search task failed: {error}"))?
                .map_err(|error| error.to_string())
        }
        #[cfg(not(unix))]
        {
            let search_path = if parts.is_empty() {
                self.root.clone()
            } else {
                let path = self.path_for_parts(&parts);
                let canonical = tokio::fs::canonicalize(&path)
                    .await
                    .map_err(|error| format!("{display}: {error}"))?;
                if !canonical.starts_with(&self.root) {
                    return Err(format!("path escapes sandbox root: {raw_search}"));
                }
                canonical
            };
            let canonical_root = self.root.clone();
            let mut files = Vec::new();
            match tokio::fs::metadata(&search_path).await {
                Ok(metadata) if metadata.is_file() => {
                    let relative = search_path
                        .strip_prefix(&canonical_root)
                        .unwrap_or(&search_path)
                        .to_string_lossy()
                        .replace('\\', "/");
                    let file_parts = relative.split('/').map(str::to_owned).collect();
                    files.push((relative, file_parts, metadata));
                }
                _ => {
                    for (relative, path, metadata) in
                        Self::walk_files_fallback(&search_path, &canonical_root)
                    {
                        let file_parts = relative.split('/').map(str::to_owned).collect();
                        let _ = path;
                        files.push((relative, file_parts, metadata));
                    }
                }
            }
            Ok(files)
        }
    }

    #[cfg(not(unix))]
    fn walk_files_fallback(
        root: &Path,
        canonical_root: &Path,
    ) -> Vec<(String, PathBuf, std::fs::Metadata)> {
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
                let name = entry.file_name();
                if metadata.is_dir() {
                    if name == ".git" {
                        continue;
                    }
                    stack.push(path);
                } else if metadata.is_file() {
                    let relative = path
                        .strip_prefix(canonical_root)
                        .unwrap_or(&path)
                        .to_string_lossy()
                        .replace('\\', "/");
                    files.push((relative, path, metadata));
                }
            }
        }
        files.sort_by(|left, right| left.0.cmp(&right.0));
        files
    }

    /// Reads a file identified by sandbox-relative parts (used by grep).
    pub(in crate::sandbox) async fn read_relative(
        &self,
        parts: &[String],
        display: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, String> {
        #[cfg(unix)]
        {
            let secure = self.secure_handle()?;
            let parts = parts.to_vec();
            let display = display.to_owned();
            let display_for_task = display.clone();
            tokio::task::spawn_blocking(move || {
                secure.read_file(&parts, &display_for_task, max_bytes)
            })
            .await
            .map_err(|error| format!("grep task failed: {error}"))?
            .map_err(|error| error.to_string())
        }
        #[cfg(not(unix))]
        {
            let _ = parts;
            let path = self.root.join(display);
            let canonical = tokio::fs::canonicalize(&path)
                .await
                .map_err(|error| format!("{display}: {error}"))?;
            if !canonical.starts_with(&self.root) {
                return Err(format!("path escapes sandbox root: {display}"));
            }
            read_bytes_no_follow(&canonical, max_bytes)
                .await
                .map_err(|error| error.to_string())
        }
    }
}
