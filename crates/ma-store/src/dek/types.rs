// SPDX-License-Identifier: Apache-2.0

//! Public DEK metadata/report types and private row projections used by the
//! multi-version DEK queries.

use std::fmt;

use sqlx::FromRow;
use time::OffsetDateTime;
use zeroize::Zeroizing;

use crate::WorkspaceKeyMetadata;

/// Unwrapped active workspace DEK paired with its monotonic version.
#[derive(Clone)]
pub struct ActiveDek {
    /// Monotonic DEK version recorded alongside newly sealed ciphertexts.
    pub version: i32,
    /// Unwrapped 256-bit AES-GCM key material, zeroized on drop.
    pub key: Zeroizing<[u8; 32]>,
}

impl fmt::Debug for ActiveDek {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActiveDek")
            .field("version", &self.version)
            .field("key", &"<redacted>")
            .finish()
    }
}

/// Stored metadata for one version in `workspace_data_key_versions`.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct WorkspaceKeyVersionMetadata {
    /// Owning workspace.
    pub workspace_id: String,
    /// Monotonic DEK version.
    pub dek_version: i32,
    /// Field-envelope encryption format version.
    pub encryption_version: i16,
    /// KEK identifier that wrapped this DEK.
    pub kek_id: String,
    /// KEK version that wrapped this DEK.
    pub kek_version: String,
    /// Lifecycle status (`active`, `decrypt_only`, `retired`).
    pub status: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
    /// Retirement timestamp when `status == "retired"`.
    pub retired_at: Option<OffsetDateTime>,
}

/// Summary returned by one bounded batch re-encryption pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DekReencryptionBatchReport {
    /// Target DEK version rows were re-encrypted onto.
    pub target_dek_version: i32,
    /// Credentials re-encrypted in this batch.
    pub credentials_reencrypted: u64,
    /// Session resources re-encrypted in this batch.
    pub session_resources_reencrypted: u64,
    /// Deployment resource secrets re-encrypted in this batch.
    pub deployment_secrets_reencrypted: u64,
    /// Tunnel connector tokens re-encrypted in this batch.
    pub tunnels_reencrypted: u64,
    /// Total rows across all four tables still referencing a prior DEK version.
    pub remaining_rows: i64,
}

impl DekReencryptionBatchReport {
    /// Total number of rows re-encrypted in this pass.
    #[must_use]
    pub const fn total_reencrypted(&self) -> u64 {
        self.credentials_reencrypted
            + self.session_resources_reencrypted
            + self.deployment_secrets_reencrypted
            + self.tunnels_reencrypted
    }
}

#[derive(Debug, Clone, FromRow)]
pub(super) struct WorkspaceDataKeyRow {
    pub(super) workspace_id: String,
    pub(super) wrapped_dek: Vec<u8>,
    pub(super) encryption_version: i16,
    pub(super) kek_id: String,
    pub(super) kek_version: String,
    pub(super) dek_version: i32,
    pub(super) status: String,
    pub(super) updated_at: OffsetDateTime,
}

impl From<WorkspaceDataKeyRow> for WorkspaceKeyMetadata {
    fn from(row: WorkspaceDataKeyRow) -> Self {
        Self {
            workspace_id: row.workspace_id,
            encryption_version: row.encryption_version,
            kek_id: row.kek_id,
            kek_version: row.kek_version,
            dek_version: row.dek_version,
            status: row.status,
            updated_at: row.updated_at,
        }
    }
}

#[derive(Debug, FromRow)]
pub(super) struct WorkspaceKeyVersionRow {
    pub(super) wrapped_dek: Vec<u8>,
    pub(super) encryption_version: i16,
    pub(super) status: String,
}

#[derive(Debug, FromRow)]
pub(super) struct EncryptedCredentialRow {
    pub(super) id: String,
    pub(super) secret_nonce: Vec<u8>,
    pub(super) secret_ciphertext: Vec<u8>,
    pub(super) secret_encryption_version: i16,
    pub(super) secret_dek_version: i32,
}

#[derive(Debug, FromRow)]
pub(super) struct EncryptedResourceRow {
    pub(super) id: String,
    pub(super) token_nonce: Vec<u8>,
    pub(super) token_ciphertext: Vec<u8>,
    pub(super) token_encryption_version: i16,
    pub(super) token_dek_version: i32,
}

#[derive(Debug, FromRow)]
pub(super) struct EncryptedDeploymentSecretRow {
    pub(super) deployment_id: String,
    pub(super) resource_index: i32,
    pub(super) token_nonce: Vec<u8>,
    pub(super) token_ciphertext: Vec<u8>,
    pub(super) token_encryption_version: i16,
    pub(super) token_dek_version: i32,
}

#[derive(Debug, FromRow)]
pub(super) struct EncryptedTunnelRow {
    pub(super) id: String,
    pub(super) token_nonce: Vec<u8>,
    pub(super) token_ciphertext: Vec<u8>,
    pub(super) token_encryption_version: i16,
    pub(super) token_dek_version: i32,
}
