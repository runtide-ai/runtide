// SPDX-License-Identifier: Apache-2.0

//! Key management trait and AES-256-GCM envelope encryption helpers.
//!
//! Providers live in submodules: `local` derives a KEK from a configured master
//! secret for development, `vault` wraps DEKs through HashiCorp Vault Transit,
//! and `crypto` holds the AES-256-GCM primitives both providers share.

use std::fmt;

use async_trait::async_trait;
use thiserror::Error;

mod crypto;
mod local;
mod vault;

pub use crypto::{field_aad, open, parse_key_hex, random_bytes, seal};
pub use local::LocalKms;
pub use vault::{VaultTransitConfig, VaultTransitKms};

#[cfg(test)]
mod tests;

/// Errors returned by cryptographic operations.
#[derive(Debug, Error)]
pub enum CryptoError {
    /// Encryption or decryption failed.
    #[error("crypto failure: {0}")]
    Failure(String),
    /// Randomness source failed.
    #[error("random source failed: {0}")]
    Random(String),
}

/// Key-encryption service wrapping workspace data encryption keys.
#[async_trait]
pub trait Kms: Send + Sync + fmt::Debug {
    /// Provider identifier recorded with wrapped workspace keys.
    fn provider_id(&self) -> &str {
        "local"
    }

    /// Key-encryption key identifier recorded with wrapped workspace keys.
    fn kek_id(&self) -> &str {
        "local"
    }

    /// Key-encryption key version recorded with wrapped workspace keys.
    fn kek_version(&self) -> &str {
        "v1"
    }

    /// Returns the effective KEK version for a specific wrapped DEK.
    ///
    /// Providers such as Vault Transit can return ciphertexts carrying the
    /// actual key version (`vault:vN:...`); the default uses `kek_version`.
    fn kek_version_for_wrapped(&self, _wrapped: &[u8]) -> String {
        self.kek_version().to_owned()
    }

    /// Returns a non-secret scope identifier for in-process DEK caching.
    ///
    /// Distinct KMS backends or master secrets should return distinct scopes so
    /// cached DEKs are never shared across incompatible KMS instances.
    fn cache_scope(&self) -> String {
        format!(
            "{}:{}:{}",
            self.provider_id(),
            self.kek_id(),
            self.kek_version()
        )
    }

    /// Wraps a plaintext 32-byte DEK for `workspace_id`.
    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError>;
    /// Unwraps a wrapped DEK for `workspace_id`.
    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError>;
}
