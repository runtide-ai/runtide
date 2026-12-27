// SPDX-License-Identifier: Apache-2.0

//! AES-256-GCM sealing helpers and key parsing for envelope encryption.

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};

use crate::kms::CryptoError;

/// Generates `len` cryptographically secure random bytes.
pub fn random_bytes(len: usize) -> Result<Vec<u8>, CryptoError> {
    let mut buffer = vec![0u8; len];
    getrandom::getrandom(&mut buffer).map_err(|error| CryptoError::Random(error.to_string()))?;
    Ok(buffer)
}

/// Encrypts `plaintext` with AES-256-GCM, returning `(nonce, ciphertext)`.
pub fn seal(
    key: &[u8; 32],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Vec<u8>, Vec<u8>), CryptoError> {
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|error| CryptoError::Failure(error.to_string()))?;
    let nonce = random_bytes(12)?;
    let ciphertext = cipher
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| CryptoError::Failure("encryption failed".to_owned()))?;
    Ok((nonce, ciphertext))
}

/// Decrypts `ciphertext` with AES-256-GCM using `nonce` and `aad`.
pub fn open(
    key: &[u8; 32],
    aad: &[u8],
    nonce: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    if nonce.len() != 12 {
        return Err(CryptoError::Failure("invalid nonce length".to_owned()));
    }
    let cipher =
        Aes256Gcm::new_from_slice(key).map_err(|error| CryptoError::Failure(error.to_string()))?;
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| CryptoError::Failure("decryption failed".to_owned()))
}

/// Builds the AAD binding a field to its workspace and record.
pub fn field_aad(workspace_id: &str, record_id: &str, field: &str) -> Vec<u8> {
    format!("{workspace_id}:{record_id}:{field}").into_bytes()
}

/// Returns a 32-byte key parsed from a 64-character hex secret.
pub fn parse_key_hex(value: &str) -> Result<[u8; 32], CryptoError> {
    let bytes = hex::decode(value.trim())
        .map_err(|error| CryptoError::Failure(format!("invalid hex key: {error}")))?;
    bytes
        .try_into()
        .map_err(|_| CryptoError::Failure("key must be 32 bytes".to_owned()))
}
