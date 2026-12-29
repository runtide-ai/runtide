// SPDX-License-Identifier: Apache-2.0

//! Descriptor-relative atomic file replacement helpers for sandbox file writes.
//!
//! Content is written to a same-directory temporary file created with
//! `O_CREAT|O_EXCL|O_NOFOLLOW`, synced, and then `renameat` over the target so an
//! interrupted or failed write cannot truncate the existing file.

use std::ffi::CString;
use std::fs::{File, Permissions};
use std::io::Write;
use std::os::fd::BorrowedFd;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicU64, Ordering};

use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, openat, renameat};
use nix::sys::stat::{Mode, SFlag, fstatat};
use nix::unistd::{UnlinkatFlags, unlinkat};

use super::{FsError, map_file_error};

const TEMP_ATTEMPTS: u32 = 64;
const NEW_FILE_MODE: u32 = 0o600;
static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

pub(crate) struct TempEntry<'a> {
    parent: BorrowedFd<'a>,
    pub(crate) name: CString,
    pub(crate) armed: bool,
}

impl Drop for TempEntry<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = unlinkat(
                self.parent,
                self.name.as_c_str(),
                UnlinkatFlags::NoRemoveDir,
            );
        }
    }
}

fn inspect_target(
    parent: BorrowedFd<'_>,
    name: &str,
    display: &str,
) -> Result<Option<u32>, FsError> {
    match fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) => {
            let kind = SFlag::from_bits_truncate(stat.st_mode);
            if kind.contains(SFlag::S_IFLNK) {
                return Err(FsError::invalid(format!(
                    "path traverses symlink: {display}"
                )));
            }
            if !kind.contains(SFlag::S_IFREG) {
                return Err(FsError::invalid(format!(
                    "path is not a regular file: {display}"
                )));
            }
            // `st_mode` is `u32` on Linux and `u16` on macOS.
            #[cfg_attr(target_os = "linux", allow(clippy::useless_conversion))]
            let mode = u32::from(stat.st_mode);
            Ok(Some(mode & 0o7777))
        }
        Err(Errno::ENOENT) => Ok(None),
        Err(errno) => Err(map_file_error(display, errno)),
    }
}

pub(crate) fn create_temp<'a>(
    parent: BorrowedFd<'a>,
    display: &str,
) -> Result<(File, TempEntry<'a>), FsError> {
    for _ in 0..TEMP_ATTEMPTS {
        let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let name = format!(".runtide-tmp-{}-{id}", std::process::id());
        let c_name = CString::new(name)
            .map_err(|_| FsError::invalid(format!("invalid temp file name for {display}")))?;
        match openat(
            parent,
            c_name.as_c_str(),
            OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::S_IRUSR | Mode::S_IWUSR,
        ) {
            Ok(fd) => {
                let guard = TempEntry {
                    parent,
                    name: c_name,
                    armed: true,
                };
                return Ok((File::from(fd), guard));
            }
            Err(Errno::EEXIST) => continue,
            Err(errno) => return Err(map_file_error(display, errno)),
        }
    }
    Err(FsError::errno(display, Errno::EEXIST))
}

/// Atomically replaces `name` under `parent` with `bytes`.
///
/// When `create` is false the target must already exist. Existing file modes are
/// preserved; newly created files are explicitly narrowed to `0600`.
pub(super) fn write_atomic(
    parent: BorrowedFd<'_>,
    name: &str,
    bytes: &[u8],
    create: bool,
    display: &str,
) -> Result<(), FsError> {
    let existing_mode = inspect_target(parent, name, display)?;
    if existing_mode.is_none() && !create {
        return Err(map_file_error(display, Errno::ENOENT));
    }
    let target_mode = existing_mode.unwrap_or(NEW_FILE_MODE);
    let (mut file, mut guard) = create_temp(parent, display)?;
    file.write_all(bytes)
        .map_err(|error| FsError::io(display, error))?;
    file.flush().map_err(|error| FsError::io(display, error))?;
    file.set_permissions(Permissions::from_mode(target_mode))
        .map_err(|error| FsError::io(display, error))?;
    file.sync_all()
        .map_err(|error| FsError::io(display, error))?;
    drop(file);
    renameat(parent, guard.name.as_c_str(), parent, name)
        .map_err(|errno| map_file_error(display, errno))?;
    guard.armed = false;
    Ok(())
}
