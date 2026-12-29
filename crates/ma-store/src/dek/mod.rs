// SPDX-License-Identifier: Apache-2.0

//! Multi-version workspace DEK storage, two-phase rotation, and bounded TTL zeroizing cache.
//!
//! Implements [ADR 0033](../../../docs/adr/0033-multiversion-dek-rotation-and-cache.md):
//! - `workspace_data_keys` remains the active workspace key pointer and metadata table.
//! - `workspace_data_key_versions` retains `active`, `decrypt_only`, and `retired` DEK versions.
//! - All KMS wrap/unwrap operations happen outside open PostgreSQL transactions.
//! - Batch re-encryption uses `FOR UPDATE SKIP LOCKED` and skips live OAuth refresh leases.

mod cache;
mod envelope;
mod keys;
mod reencrypt;
mod retirement;
mod rotation;
mod types;

pub(crate) use cache::DekCache;
pub use cache::{
    DEFAULT_DEK_CACHE_MAX_ENTRIES, DEFAULT_DEK_CACHE_TTL_SECONDS, MAX_DEK_CACHE_TTL_SECONDS,
};
pub(crate) use keys::{MAX_DEK_FENCE_RETRIES, dek_version_unusable};
pub use rotation::DEFAULT_REENCRYPT_BATCH_SIZE;
pub use types::{ActiveDek, DekReencryptionBatchReport, WorkspaceKeyVersionMetadata};
