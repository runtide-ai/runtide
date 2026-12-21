// SPDX-License-Identifier: Apache-2.0

//! Descriptor-relative filesystem operations rooted at the sandbox directory.
//!
//! Every lookup walks one path component at a time with `openat(O_NOFOLLOW)` and anchors the
//! traversal at a directory descriptor opened when the sandbox is created. Paths are never
//! canonicalized and reopened, so swapping an intermediate directory or replacing a mount target
//! with a symlink cannot redirect a read, write, edit, search, or removal outside the sandbox.

use std::fs::{File, Metadata, Permissions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::PathBuf;

use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, openat};
use nix::sys::stat::{Mode, SFlag, fstatat, mkdirat};
use nix::unistd::{UnlinkatFlags, unlinkat};

/// Failure while resolving or operating on a sandbox-relative path.
#[derive(Debug)]
pub(super) enum FsError {
    /// The path is invalid, traverses a symlink, or is otherwise rejected.
    InvalidPath(String),
    /// The underlying operating system rejected an operation.
    Io {
        /// Human-readable display path.
        display: String,
        /// Operating system error.
        error: io::Error,
    },
}

impl std::fmt::Display for FsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPath(message) => formatter.write_str(message),
            Self::Io { display, error } => write!(formatter, "{display}: {error}"),
        }
    }
}

impl FsError {
    fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidPath(message.into())
    }

    fn io(display: &str, error: io::Error) -> Self {
        Self::Io {
            display: display.to_owned(),
            error,
        }
    }

    fn errno(display: &str, errno: Errno) -> Self {
        Self::io(display, io::Error::from(errno))
    }
}

impl From<FsError> for super::contract::SandboxError {
    fn from(error: FsError) -> Self {
        match error {
            FsError::InvalidPath(message) => Self::InvalidPath(message),
            FsError::Io { error, .. } => Self::Io(error),
        }
    }
}

/// Stable identity of a directory used to enforce read-only mount roots by inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DirIdentity {
    dev: u64,
    ino: u64,
}

impl DirIdentity {
    /// Captures the device and inode of `metadata`.
    pub(super) fn from_metadata(metadata: &Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }
}

/// Directory descriptor anchored at the sandbox root.
#[derive(Debug)]
pub(super) struct SecureRoot {
    root: PathBuf,
    dir: File,
}

enum ParentDir<'a> {
    Root(&'a File),
    Owned(File),
}

impl AsFd for ParentDir<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Root(dir) => dir.as_fd(),
            Self::Owned(dir) => dir.as_fd(),
        }
    }
}

fn dir_flags() -> OFlag {
    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
}

fn file_read_flags() -> OFlag {
    OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC
}

fn open_dir_at<P: ?Sized + nix::NixPath>(
    parent: BorrowedFd<'_>,
    name: &P,
) -> Result<OwnedFd, Errno> {
    openat(parent, name, dir_flags(), Mode::empty())
}

fn map_dir_error(display: &str, errno: Errno) -> FsError {
    match errno {
        Errno::ELOOP => FsError::invalid(format!("path traverses symlink: {display}")),
        Errno::ENOTDIR => FsError::invalid(format!("parent is not a directory: {display}")),
        other => FsError::errno(display, other),
    }
}

fn map_file_error(display: &str, errno: Errno) -> FsError {
    match errno {
        Errno::ELOOP => FsError::invalid(format!("path traverses symlink: {display}")),
        Errno::ENOTDIR | Errno::EISDIR => {
            FsError::invalid(format!("path is not a regular file: {display}"))
        }
        other => FsError::errno(display, other),
    }
}

fn check_read_only(dir: &File, display: &str, read_only: &[DirIdentity]) -> Result<(), FsError> {
    if read_only.is_empty() {
        return Ok(());
    }
    let metadata = dir
        .metadata()
        .map_err(|error| FsError::io(display, error))?;
    if read_only.contains(&DirIdentity::from_metadata(&metadata)) {
        return Err(FsError::invalid(format!(
            "write denied: {display} is under a read_only memory store mount"
        )));
    }
    Ok(())
}

fn collect_entry_names(dir: &mut Dir) -> Vec<std::ffi::CString> {
    let mut names = Vec::new();
    for entry in dir.iter() {
        let Ok(entry) = entry else {
            continue;
        };
        let name = entry.file_name();
        if name == c"." || name == c".." {
            continue;
        }
        names.push(name.to_owned());
    }
    names
}

impl SecureRoot {
    /// Opens an anchored descriptor for an existing sandbox root directory.
    pub(super) fn open(root: PathBuf) -> io::Result<Self> {
        let fd = nix::fcntl::open(
            root.as_path(),
            dir_flags() | OFlag::O_NOFOLLOW,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        Ok(Self {
            root,
            dir: File::from(fd),
        })
    }

    /// Clones the root handle for use in a blocking worker task.
    pub(super) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            root: self.root.clone(),
            dir: self.dir.try_clone()?,
        })
    }

    fn open_parent(
        &self,
        parent_parts: &[String],
        display: &str,
        create: bool,
        read_only: &[DirIdentity],
        deny_read_only: bool,
    ) -> Result<ParentDir<'_>, FsError> {
        if deny_read_only {
            check_read_only(&self.dir, display, read_only)?;
        }
        let mut owned: Option<File> = None;
        for part in parent_parts {
            let opened = {
                let parent_fd = match owned.as_ref() {
                    Some(dir) => dir.as_fd(),
                    None => self.dir.as_fd(),
                };
                match open_dir_at(parent_fd, part.as_str()) {
                    Ok(fd) => Ok((File::from(fd), false)),
                    Err(Errno::ENOENT) if create => {
                        match mkdirat(parent_fd, part.as_str(), Mode::S_IRWXU) {
                            Ok(()) | Err(Errno::EEXIST) => {}
                            Err(errno) => return Err(map_dir_error(display, errno)),
                        }
                        match open_dir_at(parent_fd, part.as_str()) {
                            Ok(fd) => Ok((File::from(fd), true)),
                            Err(errno) => Err(map_dir_error(display, errno)),
                        }
                    }
                    Err(errno) => Err(map_dir_error(display, errno)),
                }
            }?;
            let (next, created) = opened;
            if created {
                next.set_permissions(Permissions::from_mode(0o700))
                    .map_err(|error| FsError::io(display, error))?;
            }
            if deny_read_only {
                check_read_only(&next, display, read_only)?;
            }
            owned = Some(next);
        }
        Ok(match owned {
            Some(dir) => ParentDir::Owned(dir),
            None => ParentDir::Root(&self.dir),
        })
    }

    fn open_dir_path(
        &self,
        parts: &[String],
        display: &str,
        create: bool,
        read_only: &[DirIdentity],
        deny_read_only: bool,
    ) -> Result<File, FsError> {
        let (name, parent_parts) = parts
            .split_last()
            .ok_or_else(|| FsError::invalid("path is required"))?;
        let parent = self.open_parent(parent_parts, display, create, read_only, deny_read_only)?;
        let opened = match open_dir_at(parent.as_fd(), name.as_str()) {
            Ok(fd) => Ok((File::from(fd), false)),
            Err(Errno::ENOENT) if create => {
                match mkdirat(parent.as_fd(), name.as_str(), Mode::S_IRWXU) {
                    Ok(()) | Err(Errno::EEXIST) => {}
                    Err(errno) => return Err(map_dir_error(display, errno)),
                }
                match open_dir_at(parent.as_fd(), name.as_str()) {
                    Ok(fd) => Ok((File::from(fd), true)),
                    Err(errno) => Err(map_dir_error(display, errno)),
                }
            }
            Err(Errno::ELOOP) => Err(FsError::invalid(format!(
                "path traverses symlink: {display}"
            ))),
            Err(Errno::ENOTDIR) => Err(FsError::invalid(format!(
                "path is not a directory: {display}"
            ))),
            Err(errno) => Err(FsError::errno(display, errno)),
        }?;
        let (dir, created) = opened;
        if created {
            dir.set_permissions(Permissions::from_mode(0o700))
                .map_err(|error| FsError::io(display, error))?;
        }
        if deny_read_only {
            check_read_only(&dir, display, read_only)?;
        }
        Ok(dir)
    }

    /// Validates that `parts` names an existing directory, optionally creating it.
    pub(super) fn resolve_dir(
        &self,
        parts: &[String],
        display: &str,
        create: bool,
    ) -> Result<PathBuf, FsError> {
        let dir = self.open_dir_path(parts, display, create, &[], false)?;
        drop(dir);
        let mut path = self.root.clone();
        for part in parts {
            path.push(part);
        }
        Ok(path)
    }

    /// Returns the identity of a directory path after no-follow validation.
    pub(super) fn dir_identity(
        &self,
        parts: &[String],
        display: &str,
    ) -> Result<DirIdentity, FsError> {
        let dir = self.open_dir_path(parts, display, false, &[], false)?;
        let metadata = dir
            .metadata()
            .map_err(|error| FsError::io(display, error))?;
        Ok(DirIdentity::from_metadata(&metadata))
    }

    /// Reads up to `max_bytes + 1` bytes from an existing regular file without following symlinks.
    pub(super) fn read_file(
        &self,
        parts: &[String],
        display: &str,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FsError> {
        let (name, parent_parts) = parts
            .split_last()
            .ok_or_else(|| FsError::invalid("path is required"))?;
        let parent = self.open_parent(parent_parts, display, false, &[], false)?;
        let fd = openat(
            parent.as_fd(),
            name.as_str(),
            file_read_flags(),
            Mode::empty(),
        )
        .map_err(|errno| map_file_error(display, errno))?;
        let file = File::from(fd);
        let metadata = file
            .metadata()
            .map_err(|error| FsError::io(display, error))?;
        if !metadata.is_file() {
            return Err(FsError::invalid(format!(
                "path is not a regular file: {display}"
            )));
        }
        let mut bytes = Vec::new();
        let mut limited = (&file).take((max_bytes as u64).saturating_add(1));
        limited
            .read_to_end(&mut bytes)
            .map_err(|error| FsError::io(display, error))?;
        Ok(bytes)
    }

    /// Writes bytes to `parts`, creating parent directories without following symlinks.
    pub(super) fn write_file(
        &self,
        parts: &[String],
        display: &str,
        bytes: &[u8],
        read_only: &[DirIdentity],
    ) -> Result<(), FsError> {
        let (name, parent_parts) = parts
            .split_last()
            .ok_or_else(|| FsError::invalid("path is required"))?;
        let parent = self.open_parent(parent_parts, display, true, read_only, true)?;
        let fd = openat(
            parent.as_fd(),
            name.as_str(),
            OFlag::O_WRONLY
                | OFlag::O_CREAT
                | OFlag::O_NOFOLLOW
                | OFlag::O_NONBLOCK
                | OFlag::O_CLOEXEC,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )
        .map_err(|errno| map_file_error(display, errno))?;
        let mut file = File::from(fd);
        let metadata = file
            .metadata()
            .map_err(|error| FsError::io(display, error))?;
        if !metadata.is_file() {
            return Err(FsError::invalid(format!(
                "path is not a regular file: {display}"
            )));
        }
        file.set_permissions(Permissions::from_mode(0o600))
            .map_err(|error| FsError::io(display, error))?;
        file.set_len(0)
            .map_err(|error| FsError::io(display, error))?;
        file.write_all(bytes)
            .map_err(|error| FsError::io(display, error))?;
        file.flush().map_err(|error| FsError::io(display, error))?;
        Ok(())
    }

    /// Opens an existing regular file for read/write without following symlinks.
    pub(super) fn open_read_write(
        &self,
        parts: &[String],
        display: &str,
        read_only: &[DirIdentity],
    ) -> Result<File, FsError> {
        let (name, parent_parts) = parts
            .split_last()
            .ok_or_else(|| FsError::invalid("path is required"))?;
        let parent = self.open_parent(parent_parts, display, false, read_only, true)?;
        let fd = openat(
            parent.as_fd(),
            name.as_str(),
            OFlag::O_RDWR | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(|errno| map_file_error(display, errno))?;
        let file = File::from(fd);
        let metadata = file
            .metadata()
            .map_err(|error| FsError::io(display, error))?;
        if !metadata.is_file() {
            return Err(FsError::invalid(format!(
                "path is not a regular file: {display}"
            )));
        }
        Ok(file)
    }

    /// Replaces the contents of an already opened regular file through the same descriptor.
    pub(super) fn replace_contents(
        &self,
        mut file: File,
        bytes: &[u8],
        display: &str,
    ) -> Result<(), FsError> {
        file.seek(SeekFrom::Start(0))
            .map_err(|error| FsError::io(display, error))?;
        file.set_len(0)
            .map_err(|error| FsError::io(display, error))?;
        file.write_all(bytes)
            .map_err(|error| FsError::io(display, error))?;
        file.flush().map_err(|error| FsError::io(display, error))?;
        file.set_permissions(Permissions::from_mode(0o600))
            .map_err(|error| FsError::io(display, error))?;
        Ok(())
    }

    /// Verifies that `parts` does not already exist, creating parent directories as needed.
    pub(super) fn prepare_target(&self, parts: &[String], display: &str) -> Result<(), FsError> {
        let (name, parent_parts) = parts
            .split_last()
            .ok_or_else(|| FsError::invalid("mount target is empty"))?;
        let parent = self.open_parent(parent_parts, display, true, &[], false)?;
        match fstatat(parent.as_fd(), name.as_str(), AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(_) => Err(FsError::invalid(format!(
                "mount target already exists: {display}"
            ))),
            Err(Errno::ENOENT) => Ok(()),
            Err(errno) => Err(FsError::errno(display, errno)),
        }
    }

    /// Walks regular files beneath `search_parts` without following symlinks.
    ///
    /// Returned names are relative to the sandbox root with path components and metadata.
    pub(super) fn walk(
        &self,
        search_parts: &[String],
        display: &str,
    ) -> Result<Vec<(String, Vec<String>, Metadata)>, FsError> {
        let Some((name, parent_parts)) = search_parts.split_last() else {
            let root = self
                .dir
                .try_clone()
                .map_err(|error| FsError::io(display, error))?;
            return self.walk_dir(root, Vec::new());
        };
        let parent = self.open_parent(parent_parts, display, false, &[], false)?;
        match open_dir_at(parent.as_fd(), name.as_str()) {
            Ok(fd) => self.walk_dir(File::from(fd), search_parts.to_vec()),
            Err(Errno::ELOOP) => Err(FsError::invalid(format!(
                "path traverses symlink: {display}"
            ))),
            Err(Errno::ENOTDIR) => {
                let fd = openat(
                    parent.as_fd(),
                    name.as_str(),
                    file_read_flags(),
                    Mode::empty(),
                )
                .map_err(|errno| map_file_error(display, errno))?;
                let file = File::from(fd);
                let metadata = file
                    .metadata()
                    .map_err(|error| FsError::io(display, error))?;
                if !metadata.is_file() {
                    return Err(FsError::invalid(format!(
                        "path is not a file or directory: {display}"
                    )));
                }
                Ok(vec![(display.to_owned(), search_parts.to_vec(), metadata)])
            }
            Err(Errno::ENOENT) => Err(FsError::io(
                display,
                io::Error::from(io::ErrorKind::NotFound),
            )),
            Err(errno) => Err(FsError::errno(display, errno)),
        }
    }

    fn walk_dir(
        &self,
        root_dir: File,
        base: Vec<String>,
    ) -> Result<Vec<(String, Vec<String>, Metadata)>, FsError> {
        let mut files = Vec::new();
        let mut stack = vec![(root_dir, base)];
        while let Some((dir_file, base)) = stack.pop() {
            let owned: OwnedFd = dir_file.into();
            let mut dir = Dir::from_fd(owned)
                .map_err(|errno| FsError::errno(&self.root.display().to_string(), errno))?;
            for name in collect_entry_names(&mut dir) {
                let text = name.to_string_lossy().into_owned();
                let mut child_parts = base.clone();
                child_parts.push(text.clone());
                match open_dir_at(dir.as_fd(), name.as_c_str()) {
                    Ok(fd) => {
                        if text != ".git" {
                            stack.push((File::from(fd), child_parts));
                        }
                    }
                    Err(_) => {
                        let Ok(fd) = openat(
                            dir.as_fd(),
                            name.as_c_str(),
                            file_read_flags(),
                            Mode::empty(),
                        ) else {
                            continue;
                        };
                        let file = File::from(fd);
                        let Ok(metadata) = file.metadata() else {
                            continue;
                        };
                        if metadata.is_file() {
                            files.push((child_parts.join("/"), child_parts, metadata));
                        }
                    }
                }
            }
        }
        files.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(files)
    }

    /// Recursively applies read-only or writable permissions beneath `parts` through descriptors.
    pub(super) fn seal_tree(
        &self,
        parts: &[String],
        display: &str,
        read_only: bool,
    ) -> Result<(), FsError> {
        let root = self.open_dir_path(parts, display, false, &[], false)?;
        let dir_mode = if read_only { 0o500 } else { 0o700 };
        let file_mode = if read_only { 0o400 } else { 0o600 };
        let mut stack = vec![root];
        while let Some(dir_file) = stack.pop() {
            dir_file
                .set_permissions(Permissions::from_mode(dir_mode))
                .map_err(|error| FsError::io(display, error))?;
            let owned: OwnedFd = dir_file.into();
            let mut dir = Dir::from_fd(owned).map_err(|errno| FsError::errno(display, errno))?;
            for name in collect_entry_names(&mut dir) {
                match open_dir_at(dir.as_fd(), name.as_c_str()) {
                    Ok(fd) => stack.push(File::from(fd)),
                    Err(_) => {
                        let Ok(fd) = openat(
                            dir.as_fd(),
                            name.as_c_str(),
                            file_read_flags(),
                            Mode::empty(),
                        ) else {
                            continue;
                        };
                        let file = File::from(fd);
                        let Ok(metadata) = file.metadata() else {
                            continue;
                        };
                        if metadata.is_file() {
                            file.set_permissions(Permissions::from_mode(file_mode))
                                .map_err(|error| FsError::io(display, error))?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Removes a path and any descendants inside the sandbox without following symlinks.
    pub(super) fn remove_tree(&self, parts: &[String], display: &str) -> Result<(), FsError> {
        let (name, parent_parts) = parts
            .split_last()
            .ok_or_else(|| FsError::invalid("mount target escapes sandbox root"))?;
        let parent = self.open_parent(parent_parts, display, false, &[], false)?;
        self.remove_entry_at(parent.as_fd(), name.as_str(), display, true)
    }

    fn remove_entry_at<P: ?Sized + nix::NixPath>(
        &self,
        parent: BorrowedFd<'_>,
        name: &P,
        display: &str,
        reject_symlink: bool,
    ) -> Result<(), FsError> {
        let stat = match fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(Errno::ENOENT) => return Ok(()),
            Err(errno) => return Err(FsError::errno(display, errno)),
        };
        let kind = SFlag::from_bits_truncate(stat.st_mode);
        if kind.contains(SFlag::S_IFLNK) {
            if reject_symlink {
                return Err(FsError::invalid(format!(
                    "path traverses symlink: {display}"
                )));
            }
            return match unlinkat(parent, name, UnlinkatFlags::NoRemoveDir) {
                Ok(()) | Err(Errno::ENOENT) => Ok(()),
                Err(errno) => Err(FsError::errno(display, errno)),
            };
        }
        if !kind.contains(SFlag::S_IFDIR) {
            return match unlinkat(parent, name, UnlinkatFlags::NoRemoveDir) {
                Ok(()) | Err(Errno::ENOENT) => Ok(()),
                Err(errno) => Err(FsError::errno(display, errno)),
            };
        }
        let fd = match openat(parent, name, dir_flags(), Mode::empty()) {
            Ok(fd) => fd,
            Err(Errno::ENOENT) => return Ok(()),
            Err(errno) => return Err(map_dir_error(display, errno)),
        };
        let dir_file = File::from(fd);
        dir_file
            .set_permissions(Permissions::from_mode(0o700))
            .map_err(|error| FsError::io(display, error))?;
        let owned: OwnedFd = dir_file.into();
        let mut dir = Dir::from_fd(owned).map_err(|errno| FsError::errno(display, errno))?;
        for child in collect_entry_names(&mut dir) {
            let child_text = child.to_string_lossy().into_owned();
            let child_display = format!("{display}/{child_text}");
            self.remove_entry_at(dir.as_fd(), child.as_c_str(), &child_display, false)?;
        }
        drop(dir);
        match unlinkat(parent, name, UnlinkatFlags::RemoveDir) {
            Ok(()) | Err(Errno::ENOENT) => Ok(()),
            Err(errno) => Err(FsError::errno(display, errno)),
        }
    }

    /// Removes the anchored root directory after clearing its contents.
    ///
    /// Contents are always removed through the root descriptor. The root path itself is removed
    /// only when it still refers to the same directory inode, so a replaced or symlinked path is
    /// never deleted.
    pub(super) fn remove_owned_root(&self) -> Result<(), FsError> {
        let display = self.root.display().to_string();
        match Dir::openat(&self.dir, c".", dir_flags(), Mode::empty()) {
            Ok(mut root) => {
                for name in collect_entry_names(&mut root) {
                    let text = name.to_string_lossy().into_owned();
                    self.remove_entry_at(root.as_fd(), name.as_c_str(), &text, false)?;
                }
            }
            // Some kernels refuse to reopen a directory that has already been unlinked; if the
            // path is gone too, cleanup is already complete.
            Err(Errno::ENOENT) => {}
            Err(errno) => return Err(FsError::errno(&display, errno)),
        }
        match std::fs::symlink_metadata(&self.root) {
            Ok(metadata) => {
                let path_identity = DirIdentity::from_metadata(&metadata);
                let fd_metadata = self
                    .dir
                    .metadata()
                    .map_err(|error| FsError::io(&display, error))?;
                let fd_identity = DirIdentity::from_metadata(&fd_metadata);
                if !metadata.is_dir() || path_identity != fd_identity {
                    return Err(FsError::invalid(
                        "sandbox root was replaced; refusing cleanup",
                    ));
                }
                std::fs::remove_dir(&self.root).map_err(|error| FsError::io(&display, error))?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(FsError::io(&display, error)),
        }
        Ok(())
    }
}
