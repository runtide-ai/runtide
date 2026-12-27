// SPDX-License-Identifier: Apache-2.0

//! Shared content-digest helpers for addressing stored bytes by hash.

use sha2::{Digest, Sha256};

mod tests;

/// Returns the lowercase hex SHA-256 digest of `bytes`.
#[must_use]
pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}
