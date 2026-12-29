// SPDX-License-Identifier: Apache-2.0

//! Shared skill directory sanitization and bundle validation for upload and worker extraction.

use std::collections::HashSet;

/// Maximum number of files accepted in one skill bundle archive.
pub const MAX_SKILL_BUNDLE_ENTRIES: usize = 512;
/// Maximum uncompressed bytes accepted for one skill bundle entry.
pub const MAX_SKILL_ENTRY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum summed uncompressed bytes accepted for one skill bundle.
pub const MAX_SKILL_UNCOMPRESSED_BYTES: usize = 64 * 1024 * 1024;
/// Maximum characters accepted for a skill display title.
pub const MAX_SKILL_DISPLAY_TITLE_CHARS: usize = 255;

/// Validation failure for an uploaded skill bundle layout.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SkillBundleError {
    /// A path is empty, absolute, traverses, uses backslashes, or contains control characters.
    #[error("invalid skill file path {0:?}")]
    InvalidPath(String),
    /// A file is not nested under a top-level directory.
    #[error("all skill files must be under one top-level directory")]
    MissingTopLevelDirectory,
    /// A path has no file name beneath its directory.
    #[error("skill file paths must have a directory and file name")]
    MissingFileName,
    /// Bundle files use more than one top-level directory.
    #[error("all skill files must share one top-level directory")]
    MultipleTopLevelDirectories,
    /// The bundle has no top-level `SKILL.md`.
    #[error("skill bundle must include SKILL.md at the top-level directory root")]
    MissingSkillMarkdown,
    /// The bundle exceeds [`MAX_SKILL_BUNDLE_ENTRIES`].
    #[error("skill bundle contains too many entries (maximum {MAX_SKILL_BUNDLE_ENTRIES})")]
    TooManyEntries,
    /// One entry exceeds [`MAX_SKILL_ENTRY_BYTES`].
    #[error("skill bundle entry is too large: {0:?}")]
    EntryTooLarge(String),
    /// The summed uncompressed size exceeds [`MAX_SKILL_UNCOMPRESSED_BYTES`].
    #[error("skill bundle is too large: {0:?}")]
    BundleTooLarge(String),
    /// Two entries resolve to the same case-insensitive bundle path.
    #[error("skill bundle contains duplicate paths: {0:?}")]
    DuplicatePath(String),
}

/// Validates skill bundle paths and sizes, returning the shared top-level directory.
///
/// Paths must share one top-level directory that contains `SKILL.md`; duplicate
/// case-insensitive paths after collapsing empty and `.` segments are rejected
/// with the same criterion the worker uses when extracting the archive.
pub fn validate_skill_bundle(files: &[(&str, usize)]) -> Result<String, SkillBundleError> {
    if files.len() > MAX_SKILL_BUNDLE_ENTRIES {
        return Err(SkillBundleError::TooManyEntries);
    }
    let mut directory: Option<String> = None;
    let mut has_skill_md = false;
    let mut seen_paths: HashSet<String> = HashSet::new();
    let mut total_bytes = 0usize;
    for (path, size) in files {
        if path.is_empty()
            || path.starts_with('/')
            || path.contains("..")
            || path.contains('\\')
            || path.chars().any(char::is_control)
        {
            return Err(SkillBundleError::InvalidPath((*path).to_owned()));
        }
        let (top, rest) = path
            .split_once('/')
            .ok_or(SkillBundleError::MissingTopLevelDirectory)?;
        if top.is_empty() || rest.is_empty() {
            return Err(SkillBundleError::MissingFileName);
        }
        let components: Vec<&str> = rest
            .split('/')
            .filter(|segment| !segment.is_empty() && *segment != ".")
            .collect();
        if components.is_empty() {
            return Err(SkillBundleError::MissingFileName);
        }
        match &directory {
            None => directory = Some(top.to_owned()),
            Some(existing) if existing != top => {
                return Err(SkillBundleError::MultipleTopLevelDirectories);
            }
            Some(_) => {}
        }
        let relative = components.join("/");
        if relative == "SKILL.md" {
            has_skill_md = true;
        }
        if *size > MAX_SKILL_ENTRY_BYTES {
            return Err(SkillBundleError::EntryTooLarge((*path).to_owned()));
        }
        total_bytes = total_bytes.saturating_add(*size);
        if total_bytes > MAX_SKILL_UNCOMPRESSED_BYTES {
            return Err(SkillBundleError::BundleTooLarge((*path).to_owned()));
        }
        if !seen_paths.insert(relative.to_lowercase()) {
            return Err(SkillBundleError::DuplicatePath((*path).to_owned()));
        }
    }
    if !has_skill_md {
        return Err(SkillBundleError::MissingSkillMarkdown);
    }
    Ok(directory.unwrap_or_default())
}
