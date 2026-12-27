// SPDX-License-Identifier: Apache-2.0

//! Read-only root registry for the local sandbox.
//!
//! Tracks logical mounts that direct file tools must treat as read-only and seals their on-disk
//! permissions so the local shell cannot modify them by accident.

#[cfg(not(unix))]
use std::path::Path;
use std::path::PathBuf;

use super::super::contract::SandboxError;
#[cfg(unix)]
use super::super::fd::FsError;
#[cfg(not(unix))]
use super::super::local_io::seal_read_only_tree;
use super::super::paths::{normalize_logical_path, normalize_tool_path};
use super::{LocalSandbox, ReadOnlyRoot};

impl LocalSandbox {
    pub(in crate::sandbox) fn lexical_read_only(&self, raw: &str) -> bool {
        let Ok((_, display)) = normalize_tool_path(raw) else {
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
    pub(in crate::sandbox) fn canonical_read_only(&self, path: &Path) -> bool {
        let Ok(roots) = self.read_only_roots.read() else {
            return false;
        };
        roots
            .iter()
            .any(|root| path == root.canonical || path.starts_with(&root.canonical))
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
    pub(in crate::sandbox) async fn register_read_only_root_with_source(
        &self,
        raw: &str,
    ) -> Result<(PathBuf, String), SandboxError> {
        let (parts, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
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
    pub(in crate::sandbox) async fn unregister_read_only_root(
        &self,
        raw: &str,
    ) -> Result<(), SandboxError> {
        let (_, display) = normalize_logical_path(raw).map_err(SandboxError::InvalidPath)?;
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
}
