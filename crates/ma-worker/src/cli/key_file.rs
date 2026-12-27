// SPDX-License-Identifier: Apache-2.0

//! Environment key file loading for the worker CLI.

use std::io::Read;
use std::path::Path;

use anyhow::{Context, bail};
use ma_domain::worker_contract::WORKER_FLAG_ENVIRONMENT_KEY_FILE;

pub(super) fn read_environment_key_file(path: &Path) -> anyhow::Result<String> {
    let metadata = std::fs::symlink_metadata(path)
        .with_context(|| format!("inspect {WORKER_FLAG_ENVIRONMENT_KEY_FILE} {path:?}"))?;
    if metadata.file_type().is_symlink() {
        bail!("{WORKER_FLAG_ENVIRONMENT_KEY_FILE} must not be a symlink: {path:?}");
    }
    if !metadata.is_file() {
        bail!("{WORKER_FLAG_ENVIRONMENT_KEY_FILE} must be a regular file: {path:?}");
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(nix::fcntl::OFlag::O_NOFOLLOW.bits());
    }
    let mut file = options
        .open(path)
        .with_context(|| format!("open {WORKER_FLAG_ENVIRONMENT_KEY_FILE} {path:?}"))?;
    let opened = file
        .metadata()
        .with_context(|| format!("inspect {WORKER_FLAG_ENVIRONMENT_KEY_FILE} {path:?}"))?;
    if !opened.is_file() {
        bail!("{WORKER_FLAG_ENVIRONMENT_KEY_FILE} must be a regular file: {path:?}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if !ma_domain::worker_contract::mode_allows_only_owner(opened.permissions().mode()) {
            bail!(
                "{WORKER_FLAG_ENVIRONMENT_KEY_FILE} must not be accessible by group or others (mode 0600 or stricter): {path:?}"
            );
        }
    }
    let mut value = String::new();
    file.read_to_string(&mut value)
        .with_context(|| format!("read {WORKER_FLAG_ENVIRONMENT_KEY_FILE} {path:?}"))?;
    Ok(value)
}
