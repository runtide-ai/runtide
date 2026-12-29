// SPDX-License-Identifier: Apache-2.0

//! Shared skill directory canonicalization used by upload validation, storage, and hydration.

use sha2::{Digest, Sha256};

/// Sanitizes a skill version directory into a safe workspace-relative path segment.
///
/// Allowed characters are ASCII alphanumeric, `-`, `_`, and `.`. Empty, `.`, and
/// `..` names map to `"skill"`. Any other replacement appends a short SHA-256
/// suffix derived from the raw directory so distinct raw names cannot collide
/// after sanitization.
#[must_use]
pub fn sanitize_skill_directory(segment: &str) -> String {
    let mut result = String::with_capacity(segment.len());
    for character in segment.chars() {
        if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
            result.push(character);
        } else {
            result.push('_');
        }
    }
    if result.is_empty() || result == "." || result == ".." {
        return "skill".to_owned();
    }
    if result != segment {
        let mut hasher = Sha256::new();
        hasher.update(segment.as_bytes());
        let digest = hex::encode(hasher.finalize());
        result.push('-');
        result.push_str(&digest[..8]);
    }
    result
}
