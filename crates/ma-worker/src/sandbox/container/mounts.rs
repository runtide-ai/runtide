// SPDX-License-Identifier: Apache-2.0

//! Container-specific host-side sandbox identity and mirror root helpers.

use std::path::{Path, PathBuf};

use super::super::contract::SandboxError;

#[cfg(unix)]
pub(super) fn sandbox_runtime_user(workdir: &Path) -> Result<String, SandboxError> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(workdir)?;
    Ok(format!("{}:{}", metadata.uid(), metadata.gid()))
}

#[cfg(not(unix))]
pub(super) fn sandbox_runtime_user(_workdir: &Path) -> Result<String, SandboxError> {
    Err(SandboxError::Rejected(
        "container sandbox UID mapping requires a Unix host".to_owned(),
    ))
}

/// Returns a fresh mirror root beside the sandbox workdir.
pub(super) fn read_only_mirror_root(workdir: &Path) -> Result<PathBuf, SandboxError> {
    let parent = workdir.parent().ok_or_else(|| {
        SandboxError::InvalidPath("sandbox workdir has no parent directory".to_owned())
    })?;
    Ok(parent.join(format!(".ma-worker-ro-{}", uuid::Uuid::now_v7().simple())))
}
