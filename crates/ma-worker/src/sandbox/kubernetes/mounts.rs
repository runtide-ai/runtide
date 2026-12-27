// SPDX-License-Identifier: Apache-2.0

//! Kubernetes Pod sandbox host-side identity, mirror root, and relative subPath helpers.

use std::path::{Path, PathBuf};

use super::super::contract::SandboxError;

#[cfg(unix)]
pub(super) fn runtime_user_ids(workdir: &Path) -> Result<(u32, u32), SandboxError> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(workdir)?;
    Ok((metadata.uid(), metadata.gid()))
}

#[cfg(not(unix))]
pub(super) fn runtime_user_ids(_workdir: &Path) -> Result<(u32, u32), SandboxError> {
    Err(SandboxError::Rejected(
        "kubernetes pod sandbox UID mapping requires a Unix host".to_owned(),
    ))
}

/// Returns a fresh mirror root directly beneath the shared work volume root.
pub(super) fn mirror_root(work_root: &Path) -> PathBuf {
    work_root.join(format!(".ma-worker-ro-{}", uuid::Uuid::now_v7().simple()))
}

/// Computes a validated Kubernetes `subPath` for `target` inside the shared volume `root`.
pub(super) fn relative_sub_path(root: &Path, target: &Path) -> Result<String, SandboxError> {
    let root = root.canonicalize().map_err(SandboxError::Io)?;
    let target = target.canonicalize().map_err(SandboxError::Io)?;
    let relative = target.strip_prefix(&root).map_err(|_| {
        SandboxError::Rejected(
            "sandbox workdir or mount mirror must live beneath the worker work_root".to_owned(),
        )
    })?;
    let text = relative
        .to_str()
        .ok_or_else(|| SandboxError::Rejected("sandbox subPath is not valid UTF-8".to_owned()))?;
    let valid = !text.is_empty()
        && !text.starts_with('/')
        && !text.contains('\\')
        && !text.chars().any(char::is_control)
        && text
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..");
    if !valid {
        return Err(SandboxError::Rejected(
            "sandbox subPath is not a safe relative path".to_owned(),
        ));
    }
    Ok(text.to_owned())
}
