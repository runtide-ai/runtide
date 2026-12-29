// SPDX-License-Identifier: Apache-2.0

//! Session resource path, slug, and id helpers.

use crate::StoreError;

use super::SessionResourceInput;

pub(super) fn slugify(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            out.push(ch.to_ascii_lowercase());
        } else if ch.is_whitespace() && !out.ends_with('-') {
            out.push('-');
        }
    }
    // Trim dot and hyphen separators so generated path segments are never
    // dot-only, trailing-dot, or empty traversal-like names.
    let trimmed = out.trim_matches(|ch| ch == '-' || ch == '.');
    if trimmed.is_empty() {
        "store".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub(super) fn repo_name(url: &str) -> String {
    let trimmed = url.trim_end_matches('/');
    let last = trimmed.rsplit('/').next().unwrap_or("repo");
    let name = last.strip_suffix(".git").unwrap_or(last);
    slugify(name)
}

/// Canonical mount key shared with worker sandbox normalization: strip `/workspace`, trim
/// slashes, and case-fold so overlap checks match the sandbox filesystem view.
pub(super) fn canonical_mount_key(mount_path: &str) -> String {
    let stripped = if mount_path == "/workspace" || mount_path.starts_with("/workspace/") {
        mount_path.strip_prefix("/workspace").unwrap_or(mount_path)
    } else {
        mount_path
    };
    stripped.trim_matches('/').to_lowercase()
}

fn is_reserved_mount_root(key: &str) -> bool {
    key.split('/').next().is_some_and(|segment| {
        segment.eq_ignore_ascii_case("skills") || segment.eq_ignore_ascii_case(".tmp")
    })
}

/// Validates a resource mount path with the same rules as the API boundary.
pub(super) fn validate_mount_path(mount_path: &str) -> Result<(), StoreError> {
    if mount_path.is_empty() || mount_path.chars().count() > 4096 {
        return Err(StoreError::Invalid(
            "mount_path must be 1-4096 characters".to_owned(),
        ));
    }
    if mount_path == "/"
        || !mount_path.starts_with('/')
        || mount_path.ends_with('/')
        || mount_path.contains('\0')
        || mount_path
            .split('/')
            .skip(1)
            .any(|segment| segment.is_empty() || segment.ends_with('.'))
    {
        return Err(StoreError::Invalid(
            "mount_path must be an absolute non-root path without empty, traversal, or trailing-dot segments"
                .to_owned(),
        ));
    }
    let key = canonical_mount_key(mount_path);
    if key.is_empty() {
        return Err(StoreError::Invalid(
            "mount_path must not resolve to the workspace root".to_owned(),
        ));
    }
    if is_reserved_mount_root(&key) {
        return Err(StoreError::Invalid(
            "mount_path must not use a reserved internal directory".to_owned(),
        ));
    }
    Ok(())
}

pub(super) fn resource_id_for(_input: &SessionResourceInput) -> String {
    format!("sesrsc_{}", uuid::Uuid::now_v7().simple())
}

pub(super) fn normalize_mount_path(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_owned()
    } else {
        trimmed.to_owned()
    }
}

pub(super) fn mount_paths_overlap(left: &str, right: &str) -> bool {
    let left = canonical_mount_key(left);
    let right = canonical_mount_key(right);
    if left.is_empty() || right.is_empty() {
        return true;
    }
    left == right
        || left
            .strip_prefix(&right)
            .is_some_and(|rest| rest.starts_with('/'))
        || right
            .strip_prefix(&left)
            .is_some_and(|rest| rest.starts_with('/'))
}
