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

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde_json::Value;
#[cfg(not(unix))]
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

use super::contract::{
    HYDRATION_MARKER_PATH, LocalSandboxOptions, MAX_TOOL_TIMEOUT_MS, Sandbox, SandboxBindingState,
    SandboxCapabilities, SandboxError, ToolExecution,
};
#[cfg(unix)]
use super::fd::{DirIdentity, SecureRoot};
#[cfg(not(unix))]
use super::local_io::seal_read_only_tree;
use super::local_shell::set_private_dir;
#[cfg(unix)]
use super::paths::normalize_tool_path;

mod io;
mod mounts;
mod readonly;

/// Local filesystem sandbox for development and tests.
#[derive(Debug)]
pub struct LocalSandbox {
    pub(super) root: PathBuf,
    instance_identity: String,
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
        let instance_identity = workdir_identity(&root).await?;
        let mut options = options;
        options.bash_timeout_ms = options.bash_timeout_ms.clamp(1, MAX_TOOL_TIMEOUT_MS);
        Ok(Self {
            shell: super::shell::PersistentShell::new(root.clone(), options.max_output_bytes),
            root,
            instance_identity,
            #[cfg(unix)]
            secure,
            options,
            read_only_roots: std::sync::RwLock::new(Vec::new()),
        })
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

    fn path_for_parts(&self, parts: &[String]) -> PathBuf {
        let mut path = self.root.clone();
        for part in parts {
            path.push(part);
        }
        path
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
            let (parts, display) = normalize_tool_path(path).map_err(SandboxError::InvalidPath)?;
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

    fn instance_identity(&self) -> Option<String> {
        Some(self.instance_identity.clone())
    }

    async fn verify_binding(&self) -> Result<SandboxBindingState, SandboxError> {
        let metadata = match tokio::fs::symlink_metadata(&self.root).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(SandboxBindingState::Missing);
            }
            Err(error) => return Err(SandboxError::Io(error)),
        };
        if !metadata.is_dir() {
            return Ok(SandboxBindingState::Missing);
        }
        let actual = identity_from_metadata(&metadata, &self.root);
        if actual != self.instance_identity {
            return Ok(SandboxBindingState::Replaced {
                expected: self.instance_identity.clone(),
                actual,
            });
        }
        let marker = self.root.join(HYDRATION_MARKER_PATH);
        match tokio::fs::symlink_metadata(&marker).await {
            Ok(metadata) if metadata.is_file() => Ok(SandboxBindingState::Ready {
                identity: self.instance_identity.clone(),
            }),
            Ok(_) => Ok(SandboxBindingState::Incomplete),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Ok(SandboxBindingState::Incomplete)
            }
            Err(error) => Err(SandboxError::Io(error)),
        }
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

async fn workdir_identity(root: &Path) -> Result<String, SandboxError> {
    let metadata = tokio::fs::symlink_metadata(root).await?;
    Ok(identity_from_metadata(&metadata, root))
}

#[cfg(unix)]
fn identity_from_metadata(metadata: &std::fs::Metadata, _root: &Path) -> String {
    use std::os::unix::fs::MetadataExt;
    format!("local:{}:{}", metadata.dev(), metadata.ino())
}

#[cfg(not(unix))]
fn identity_from_metadata(_metadata: &std::fs::Metadata, root: &Path) -> String {
    format!("local:{}", root.to_string_lossy())
}
