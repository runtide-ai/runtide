// SPDX-License-Identifier: Apache-2.0

//! Blob size and SHA-256 integrity verification shared by harness and HTTP code.

use ma_domain::sha256_hex;

/// Verifies downloaded bytes against stored size and SHA-256 metadata.
///
/// # Errors
///
/// Returns the stable error message when the stored blob does not match its
/// recorded metadata.
pub fn verify_blob(bytes: &[u8], size_bytes: i64, sha256: &str) -> Result<(), &'static str> {
    let actual_size = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
    let actual_sha = sha256_hex(bytes);
    if actual_size != size_bytes || actual_sha != sha256 {
        tracing::error!("stored blob failed integrity check");
        return Err("stored blob integrity check failed");
    }
    Ok(())
}
