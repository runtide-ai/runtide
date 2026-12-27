// SPDX-License-Identifier: Apache-2.0

//! Development KMS provider deriving a KEK from a configured master secret.

use std::fmt;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::kms::{CryptoError, Kms, open, seal};

/// Development KMS deriving a KEK from a configured master secret.
///
/// Production deployments replace this with an external KMS implementation.
pub struct LocalKms {
    key: Zeroizing<[u8; 32]>,
}

impl fmt::Debug for LocalKms {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalKms")
            .field("key", &"<redacted>")
            .finish()
    }
}

impl LocalKms {
    /// Derives a KEK from `master_secret` via SHA-256.
    pub fn new(master_secret: &str) -> Self {
        Self {
            key: Zeroizing::new(Sha256::digest(master_secret.as_bytes()).into()),
        }
    }
}

#[async_trait]
impl Kms for LocalKms {
    fn provider_id(&self) -> &str {
        "local"
    }

    fn kek_id(&self) -> &str {
        "local"
    }

    fn kek_version(&self) -> &str {
        "v1"
    }

    fn cache_scope(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(b"runtide-local-kms-cache-scope:");
        hasher.update(*self.key);
        let digest = hasher.finalize();
        format!("local:{}", hex::encode(&digest[..8]))
    }

    async fn wrap_dek(&self, workspace_id: &str, dek: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let aad = format!("dek:{workspace_id}");
        let (nonce, ciphertext) = seal(&self.key, aad.as_bytes(), dek)?;
        let mut wrapped = nonce;
        wrapped.extend_from_slice(&ciphertext);
        Ok(wrapped)
    }

    async fn unwrap_dek(&self, workspace_id: &str, wrapped: &[u8]) -> Result<Vec<u8>, CryptoError> {
        if wrapped.len() <= 12 {
            return Err(CryptoError::Failure("wrapped DEK is truncated".to_owned()));
        }
        let (nonce, ciphertext) = wrapped.split_at(12);
        let aad = format!("dek:{workspace_id}");
        open(&self.key, aad.as_bytes(), nonce, ciphertext)
    }
}
