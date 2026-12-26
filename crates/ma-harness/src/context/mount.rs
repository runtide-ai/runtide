// SPDX-License-Identifier: Apache-2.0

//! Model-facing display normalization for session resource mount paths.

/// Renders a session resource mount path under the canonical `/workspace` logical root.
///
/// API mount paths such as `/mnt/notes` become `/workspace/mnt/notes`, while paths already under
/// `/workspace` (for example `/workspace/repo`) are preserved without duplicating the prefix.
pub(super) fn display_mount_path(raw: &str) -> String {
    let trimmed = raw.trim();
    let relative = if trimmed == "/workspace" || trimmed.starts_with("/workspace/") {
        &trimmed["/workspace".len()..]
    } else {
        trimmed
    };
    let segments: Vec<&str> = relative
        .split('/')
        .filter(|segment| !segment.is_empty() && *segment != ".")
        .collect();
    if segments.is_empty() {
        "/workspace".to_owned()
    } else {
        format!("/workspace/{}", segments.join("/"))
    }
}
