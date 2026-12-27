// SPDX-License-Identifier: Apache-2.0

//! Two-phase workspace DEK rotation: KMS rewrap, activating `dek_version + 1`,
//! and driving bounded re-encryption batches to completion.

use super::envelope::{
    ensure_supported_encryption_version, generate_dek_zeroizing, unwrap_dek_zeroizing,
};
use super::types::WorkspaceDataKeyRow;
use crate::kms::Kms;
use crate::{Store, StoreError, WorkspaceKeyMetadata};

/// Default per-table batch size for [`Store::reencrypt_workspace_dek_batch`].
pub const DEFAULT_REENCRYPT_BATCH_SIZE: i64 = 100;

impl Store {
    /// Re-wraps the active workspace DEK with the current KMS KEK metadata.
    ///
    /// Performs KMS unwrap and wrap outside open database transactions and
    /// commits with a compare-and-swap on `(dek_version, wrapped_dek)`. Field
    /// ciphertext is untouched; the plaintext DEK is preserved.
    pub async fn rewrap_workspace_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<WorkspaceKeyMetadata, StoreError> {
        let current = self
            .load_data_key(workspace_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        ensure_supported_encryption_version(current.encryption_version)?;
        let dek = unwrap_dek_zeroizing(kms, workspace_id, &current.wrapped_dek).await?;
        let wrapped = kms.wrap_dek(workspace_id, &*dek).await?;
        let kek_id = kms.kek_id();
        let kek_version = kms.kek_version_for_wrapped(&wrapped);

        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let updated = sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "UPDATE workspace_data_keys \
             SET wrapped_dek = $4, kek_id = $5, kek_version = $6, updated_at = now() \
             WHERE workspace_id = $1 AND dek_version = $2 AND wrapped_dek = $3 \
             RETURNING workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                       dek_version, status, updated_at",
        )
        .bind(workspace_id)
        .bind(current.dek_version)
        .bind(&current.wrapped_dek)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            StoreError::Conflict(
                "workspace DEK changed concurrently during rewrap; retry".to_owned(),
            )
        })?;
        sqlx::query(
            "INSERT INTO workspace_data_key_versions \
             (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
              kek_version, status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, 'active', now(), now()) \
             ON CONFLICT (workspace_id, dek_version) DO UPDATE \
             SET wrapped_dek = EXCLUDED.wrapped_dek, \
                 kek_id = EXCLUDED.kek_id, \
                 kek_version = EXCLUDED.kek_version, \
                 updated_at = now()",
        )
        .bind(workspace_id)
        .bind(updated.dek_version)
        .bind(&wrapped)
        .bind(updated.encryption_version)
        .bind(kek_id)
        .bind(&kek_version)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(updated.into())
    }

    /// Phase 1 of DEK rotation: creates and activates `dek_version + 1`,
    /// demoting the prior active version to `decrypt_only`.
    ///
    /// Performs KMS wrapping outside any PostgreSQL transaction. Existing
    /// ciphertexts remain readable via their recorded `*_dek_version`.
    pub async fn begin_rotate_workspace_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<WorkspaceKeyMetadata, StoreError> {
        let new_dek = generate_dek_zeroizing()?;
        let wrapped = kms.wrap_dek(workspace_id, &*new_dek).await?;
        let kek_id = kms.kek_id();
        let kek_version = kms.kek_version_for_wrapped(&wrapped);

        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "SELECT workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                    dek_version, status, updated_at \
             FROM workspace_data_keys WHERE workspace_id = $1 FOR UPDATE",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        ensure_supported_encryption_version(current.encryption_version)?;

        // Ensure the prior active version exists in the version history table
        // before demoting it to decrypt_only.
        sqlx::query(
            "INSERT INTO workspace_data_key_versions \
             (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
              kek_version, status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, 'decrypt_only', now(), now()) \
             ON CONFLICT (workspace_id, dek_version) DO UPDATE \
             SET status = 'decrypt_only', updated_at = now()",
        )
        .bind(workspace_id)
        .bind(current.dek_version)
        .bind(&current.wrapped_dek)
        .bind(current.encryption_version)
        .bind(&current.kek_id)
        .bind(&current.kek_version)
        .execute(&mut *tx)
        .await?;

        let next_version = current
            .dek_version
            .checked_add(1)
            .ok_or_else(|| StoreError::Crypto("workspace DEK version overflow".to_owned()))?;

        sqlx::query(
            "INSERT INTO workspace_data_key_versions \
             (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
              kek_version, status, created_at, updated_at) \
             VALUES ($1, $2, $3, 1, $4, $5, 'active', now(), now())",
        )
        .bind(workspace_id)
        .bind(next_version)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .execute(&mut *tx)
        .await?;

        let updated = sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "UPDATE workspace_data_keys \
             SET wrapped_dek = $2, encryption_version = 1, kek_id = $3, kek_version = $4, \
                 dek_version = $5, status = 'active', updated_at = now() \
             WHERE workspace_id = $1 \
             RETURNING workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                       dek_version, status, updated_at",
        )
        .bind(workspace_id)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .bind(next_version)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;

        self.dek_cache.invalidate_active(workspace_id);
        self.dek_cache
            .insert_active(&kms.cache_scope(), workspace_id, next_version, new_dek);
        Ok(updated.into())
    }

    /// Rotates the workspace DEK by activating `dek_version + 1` and
    /// re-encrypting existing rows across all four encrypted tables in bounded
    /// `FOR UPDATE SKIP LOCKED` batches.
    ///
    /// Prior versions remain `decrypt_only` until explicitly retired via
    /// [`Store::retire_workspace_dek_version`].
    pub async fn rotate_workspace_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<WorkspaceKeyMetadata, StoreError> {
        let metadata = self.begin_rotate_workspace_dek(workspace_id, kms).await?;
        loop {
            let report = self
                .reencrypt_workspace_dek_batch(
                    workspace_id,
                    metadata.dek_version,
                    DEFAULT_REENCRYPT_BATCH_SIZE,
                    kms,
                )
                .await?;
            if report.remaining_rows == 0 || report.total_reencrypted() == 0 {
                break;
            }
        }
        Ok(metadata)
    }
}
