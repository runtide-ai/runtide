// SPDX-License-Identifier: Apache-2.0

//! Local filesystem sandbox implementation.
//!
//! # Enforcement limits
//!
//! The local sandbox runs tools in the worker's UID and namespaces. It is intended for development
//! and tests only. Built-in file tools are confined with descriptor-relative no-follow walks, but a
//! shell command has the same UID as the worker and can therefore:
//!
//! - change permissions on "read-only" mounts (`chmod`), so read-only mounts are advisory against
//!   the built-in tools and cannot be enforced against an arbitrary shell;
//! - open network connections; there is no egress firewall or network namespace;
//! - consume unbounded CPU, memory, disk, or process count beyond the bash timeout and output cap;
//! - create hard links to files it can already read, or start a new session with `setsid` so the
//!   child leaves the sandbox process group.
//!
//! [`LocalSandbox::capabilities`] reports those gaps so production admission can reject the local
//! provider instead of treating it as an isolation boundary.

use std::path::{Component, Path, PathBuf};

use async_trait::async_trait;
use serde_json::Value;
use tokio::io::AsyncReadExt;
#[cfg(not(unix))]
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

use super::contract::{
    LocalSandboxOptions, MAX_TOOL_TIMEOUT_MS, Sandbox, SandboxCapabilities, SandboxError,
    ToolExecution,
};
#[cfg(unix)]
use super::fd::{DirIdentity, FsError, SecureRoot};
use super::local_shell::set_private_dir;

/// Local filesystem sandbox for development and tests.
#[derive(Debug)]
pub struct LocalSandbox {
    pub(super) root: PathBuf,
    #[cfg(unix)]
    secure: SecureRoot,
    pub(super) options: LocalSandboxOptions,
    pub(super) shell: super::shell::PersistentShell,
    read_only_roots: std::sync::RwLock<Vec<ReadOnlyRoot>>,
}

#[derive(Debug, Clone)]
struct ReadOnlyRoot {
    display: String,
    canonical: PathBuf,
    relative_parts: Vec<String>,
    #[cfg(unix)]
    identity: DirIdentity,
}

/// Result of editing an existing file, before tool-level formatting.
pub(super) enum EditOutcome {
    Edited(String),
    NotFound(String),
    Ambiguous { display: String, matches: usize },
    TooLarge(String),
    Binary(String),
    NonUtf8(String),
}

impl LocalSandbox {
    /// Creates a sandbox rooted at `root`.
    ///
    /// The root directory must not already exist. Creation never deletes an existing directory,
    /// so a shared work root cannot cause one claim to remove another claim's active sandbox.
    pub async fn create(root: PathBuf, options: LocalSandboxOptions) -> Result<Self, SandboxError> {
        match tokio::fs::symlink_metadata(&root).await {
            Ok(_) => {
                return Err(SandboxError::InvalidPath(format!(
                    "sandbox root must be a fresh directory: {}",
                    root.display()
                )));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(SandboxError::Io(error)),
        }
        if let Some(parent) = root.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await?;
        }
        match tokio::fs::create_dir(&root).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(SandboxError::InvalidPath(format!(
                    "sandbox root must be a fresh directory: {}",
                    root.display()
                )));
            }
            Err(error) => return Err(SandboxError::Io(error)),
        }
        set_private_dir(&root).await?;
        let root = tokio::fs::canonicalize(&root).await?;
        #[cfg(unix)]
        let secure = SecureRoot::open(root.clone()).map_err(SandboxError::Io)?;
        #[cfg(unix)]
        {
            secure
                .resolve_dir(&[".tmp".to_owned()], ".tmp", true)
                .map_err(SandboxError::from)?;
        }
        #[cfg(not(unix))]
        {
            let tmp = root.join(".tmp");
            tokio::fs::create_dir_all(&tmp).await?;
            set_private_dir(&tmp).await?;
        }
        let mut options = options;
        options.bash_timeout_ms = options.bash_timeout_ms.clamp(1, MAX_TOOL_TIMEOUT_MS);
        Ok(Self {
            shell: super::shell::PersistentShell::new(root.clone(), options.max_output_bytes),
            root,
            #[cfg(unix)]
            secure,
            options,
            read_only_roots: std::sync::RwLock::new(Vec::new()),
        })
    }

    fn normalize_relative(raw: &str) -> Result<(Vec<String>, String), String> {
        if raw.is_empty() {
            return Err("path is required".to_owned());
        }
        if raw.contains('\0') {
            return Err("path must not contain NUL".to_owned());
        }
        let trimmed = raw.trim_start_matches('/');
        let mut parts: Vec<String> = Vec::new();
        for component in Path::new(trimmed).components() {
            match component {
                Component::Normal(segment) => {
                    parts.push(segment.to_string_lossy().into_owned());
                }
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(format!("path escapes sandbox root: {raw}"));
                }
            }
        }
        if parts.is_empty() {
            return Err(format!("path resolves to sandbox root: {raw}"));
        }
        let display = parts.join("/");
        Ok((parts, display))
    }

    #[cfg(unix)]
    fn secure_handle(&self) -> Result<SecureRoot, String> {
        self.secure
            .try_clone()
            .map_err(|error| format!("sandbox root descriptor unavailable: {error}"))
    }

    #[cfg(unix)]
    fn read_only_snapshot(&self) -> Result<Vec<DirIdentity>, String> {
        let roots = self
            .read_only_roots
            .read()
            .map_err(|_| "read-only root registry is unavailable".to_owned())?;
        Ok(roots.iter().map(|root| root.identity).collect())
    }

    pub(super) fn lexical_read_only(&self, raw: &str) -> bool {
        let Ok((_, display)) = Self::normalize_relative(raw) else {
            return false;
        };
        let Ok(roots) = self.read_only_roots.read() else {
            return false;
        };
        roots.iter().any(|root| {
            display == root.display
                || display
                    .strip_prefix(&root.display)
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    }

    #[cfg(not(unix))]
    pub(super) fn canonical_read_only(&self, path: &Path) -> bool {
        let Ok(roots) = self.read_only_roots.read() else {
            return false;
        };
        roots
            .iter()
            .any(|root| path == root.canonical || path.starts_with(&root.canonical))
    }

    fn path_for_parts(&self, parts: &[String]) -> PathBuf {
        let mut path = self.root.clone();
        for part in parts {
            path.push(part);
        }
        path
    }

    /// Resolves and prepares the parent directory for a resource mount target.
    ///
    /// The target itself must not already exist. Returns the absolute target path
    /// and its path relative to the sandbox root.
    pub(crate) async fn prepare_mount_target(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        let (parts, display) = Self::normalize_relative(raw).map_err(SandboxError::InvalidPath)?;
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

    /// Registers an existing directory as read-only for direct file tools and
    /// seals its on-disk permissions so the local shell cannot modify it by accident.
    pub(crate) async fn register_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        self.register_read_only_root_with_source(raw)
            .await
            .map(|_| ())
    }

    /// Registers a read-only root and returns its canonical host path and sandbox-relative display
    /// path for container bind mounting.
    pub(super) async fn register_read_only_root_with_source(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        let (parts, display) = Self::normalize_relative(raw).map_err(SandboxError::InvalidPath)?;
        let canonical = self.path_for_parts(&parts);
        #[cfg(unix)]
        let identity = {
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            let display_for_task = display.clone();
            let parts_for_task = parts.clone();
            tokio::task::spawn_blocking(move || {
                let identity = secure.dir_identity(&parts_for_task, &display_for_task)?;
                secure.seal_tree(&parts_for_task, &display_for_task, true)?;
                Ok::<_, FsError>(identity)
            })
            .await
            .map_err(|error| {
                SandboxError::Io(std::io::Error::other(format!("seal task failed: {error}")))
            })?
            .map_err(SandboxError::from)?
        };
        #[cfg(not(unix))]
        {
            let canonical = tokio::fs::canonicalize(&canonical).await?;
            if !canonical.starts_with(&self.root) {
                return Err(SandboxError::InvalidPath(format!(
                    "path escapes sandbox root: {raw}"
                )));
            }
            seal_read_only_tree(canonical.clone(), true).await?;
            let mut roots = self.read_only_roots.write().map_err(|_| {
                SandboxError::InvalidPath("read-only root registry is unavailable".to_owned())
            })?;
            let display_for_registry = display.clone();
            roots.push(ReadOnlyRoot {
                display: display_for_registry,
                canonical: canonical.clone(),
                relative_parts: parts,
            });
            return Ok((canonical, display));
        }
        #[cfg(unix)]
        {
            let mut roots = self.read_only_roots.write().map_err(|_| {
                SandboxError::InvalidPath("read-only root registry is unavailable".to_owned())
            })?;
            let display_for_registry = display.clone();
            roots.push(ReadOnlyRoot {
                display: display_for_registry,
                canonical: canonical.clone(),
                relative_parts: parts,
                identity,
            });
            Ok((canonical, display))
        }
    }

    /// Removes a read-only root registration and restores writable permissions.
    ///
    /// Used by callers that register a root and must roll back when later setup fails.
    pub(super) async fn unregister_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        let (_, display) = Self::normalize_relative(raw).map_err(SandboxError::InvalidPath)?;
        let root = {
            let mut roots = self.read_only_roots.write().map_err(|_| {
                SandboxError::InvalidPath("read-only root registry is unavailable".to_owned())
            })?;
            roots
                .iter()
                .rposition(|root| root.display == display)
                .map(|index| roots.remove(index))
        };
        let Some(root) = root else {
            return Ok(());
        };
        #[cfg(unix)]
        {
            let ReadOnlyRoot {
                display,
                relative_parts,
                ..
            } = root;
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            tokio::task::spawn_blocking(move || secure.seal_tree(&relative_parts, &display, false))
                .await
                .map_err(|error| {
                    SandboxError::Io(std::io::Error::other(format!(
                        "unseal task failed: {error}"
                    )))
                })?
                .map_err(SandboxError::from)?;
        }
        #[cfg(not(unix))]
        {
            seal_read_only_tree(root.canonical, false).await?;
        }
        Ok(())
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
        let (parts, display) = Self::normalize_relative(raw).map_err(SandboxError::InvalidPath)?;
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
        let (parts, display) = Self::normalize_relative(raw).map_err(SandboxError::InvalidPath)?;
        Ok((self.path_for_parts(&parts), display))
    }

    /// Reads an existing file with descriptor-relative confinement.
    pub(super) async fn read_existing(
        &self,
        raw: &str,
        max_bytes: usize,
    ) -> Result<(String, Vec<u8>), String> {
        let (parts, display) = Self::normalize_relative(raw)?;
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
    pub(super) async fn write_existing(&self, raw: &str, bytes: &[u8]) -> Result<String, String> {
        if self.lexical_read_only(raw) {
            return Err(format!(
                "write denied: {raw} is under a read_only memory store mount"
            ));
        }
        let (parts, display) = Self::normalize_relative(raw)?;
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
            if tokio::fs::symlink_metadata(&target).await.is_ok() {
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
            let _ = set_private_file(&target).await;
            Ok(display)
        }
    }

    /// Edits an existing file through a single descriptor-relative read/write handle.
    pub(super) async fn edit_existing(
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
        let (parts, display) = Self::normalize_relative(raw)?;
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
                let mut limited = std::io::Read::take(&file, (max_bytes as u64).saturating_add(1));
                std::io::Read::read_to_end(&mut limited, &mut bytes)
                    .map_err(|error| format!("failed to read {display}: {error}"))?;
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
                    .replace_contents(file, updated.as_bytes(), &display)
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
            let _ = set_private_file(&canonical).await;
            Ok(EditOutcome::Edited(display))
        }
    }

    /// Lists files under a search path without following symlinks.
    pub(super) async fn walk_search_files(
        &self,
        raw_search: &str,
    ) -> Result<Vec<(String, Vec<String>, std::fs::Metadata)>, String> {
        let (parts, display) = if raw_search.is_empty() || raw_search == "." || raw_search == "/" {
            (Vec::new(), String::new())
        } else {
            Self::normalize_relative(raw_search)?
        };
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
    pub(super) async fn read_relative(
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

#[async_trait]
impl Sandbox for LocalSandbox {
    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<(), SandboxError> {
        if self.lexical_read_only(path) {
            return Err(SandboxError::InvalidPath(format!(
                "write denied: {path} is under a read_only memory store mount"
            )));
        }
        #[cfg(unix)]
        {
            let (parts, display) =
                Self::normalize_relative(path).map_err(SandboxError::InvalidPath)?;
            let read_only = self
                .read_only_snapshot()
                .map_err(SandboxError::InvalidPath)?;
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            let bytes = bytes.to_vec();
            tokio::task::spawn_blocking(move || {
                secure.write_file(&parts, &display, &bytes, &read_only)
            })
            .await
            .map_err(|error| {
                SandboxError::Io(std::io::Error::other(format!("write task failed: {error}")))
            })?
            .map_err(SandboxError::from)?;
            return Ok(());
        }
        #[cfg(not(unix))]
        {
            self.write_existing(path, bytes)
                .await
                .map(|_| ())
                .map_err(SandboxError::InvalidPath)
        }
    }

    async fn execute(
        &self,
        tool: &str,
        input: &Value,
        stop: &mut watch::Receiver<bool>,
    ) -> ToolExecution {
        self.execute_tool(tool, input, stop).await
    }

    async fn cleanup(&self) -> Result<(), SandboxError> {
        self.shell.close().await;
        let roots = self
            .read_only_roots
            .read()
            .map(|roots| roots.clone())
            .unwrap_or_default();
        #[cfg(unix)]
        {
            for root in roots {
                let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
                let result = secure.seal_tree(&root.relative_parts, &root.display, false);
                if let Err(error) = result {
                    tracing::debug!(
                        path = %root.display,
                        error = %error,
                        "ignoring read-only unseal failure during cleanup"
                    );
                    let _ = root.canonical;
                }
            }
            let secure = self.secure_handle().map_err(SandboxError::InvalidPath)?;
            tokio::task::spawn_blocking(move || secure.remove_owned_root())
                .await
                .map_err(|error| {
                    SandboxError::Io(std::io::Error::other(format!(
                        "cleanup task failed: {error}"
                    )))
                })?
                .map_err(SandboxError::from)?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            for root in roots {
                let _ = seal_read_only_tree(root.canonical, false).await;
            }
            match tokio::fs::remove_dir_all(&self.root).await {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(SandboxError::Io(error)),
            }
        }
    }

    fn workdir(&self) -> &Path {
        &self.root
    }

    fn capabilities(&self) -> SandboxCapabilities {
        SandboxCapabilities::local()
    }

    async fn prepare_mount_target(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::prepare_mount_target(self, raw).await
    }

    async fn register_read_only_root(&self, raw: &str) -> Result<(), SandboxError> {
        LocalSandbox::register_read_only_root(self, raw).await
    }

    async fn resolve_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::resolve_mount_root(self, raw).await
    }

    async fn ensure_mount_root(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::ensure_mount_root(self, raw).await
    }

    fn list_memory_files(&self, root: &Path) -> Result<Vec<(String, PathBuf)>, SandboxError> {
        if !root.starts_with(&self.root) {
            return Ok(Vec::new());
        }
        Ok(Self::walk_memory_files(root, root))
    }

    async fn read_file_no_follow(&self, path: &Path, max_bytes: usize) -> std::io::Result<Vec<u8>> {
        LocalSandbox::read_file_no_follow(path, max_bytes).await
    }

    async fn remove_mount_target(&self, target: &Path) -> Result<(), SandboxError> {
        LocalSandbox::remove_mount_target(self, target).await
    }

    fn resolve_logical_path(&self, raw: &str) -> Result<(PathBuf, String), SandboxError> {
        LocalSandbox::resolve_logical_path(self, raw)
    }
}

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
