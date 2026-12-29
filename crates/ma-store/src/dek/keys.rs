// SPDX-License-Identifier: Apache-2.0

//! Active and versioned workspace DEK loading, creation, metadata queries, and
//! cache accessors.

use sqlx::{Postgres, Transaction};
use zeroize::Zeroizing;

use super::envelope::{
    ensure_supported_encryption_version, generate_dek_zeroizing, unwrap_dek_zeroizing,
};
use super::types::{
    ActiveDek, WorkspaceDataKeyRow, WorkspaceKeyVersionMetadata, WorkspaceKeyVersionRow,
};
use crate::kms::Kms;
use crate::{Store, StoreError, WorkspaceKeyMetadata};

/// Maximum number of active-DEK refresh attempts when a write fences a stale version.
pub(crate) const MAX_DEK_FENCE_RETRIES: usize = 3;

/// Typed conflict returned when a sealed write targets a retired or missing DEK version.
pub(crate) fn dek_version_unusable(dek_version: i32) -> StoreError {
    StoreError::Conflict(format!(
        "workspace DEK version {dek_version} was retired concurrently; retry the request"
    ))
}

impl Store {
    /// Locks the sealed DEK version row inside `tx` (`FOR KEY SHARE`) and verifies
    /// it is still usable for new ciphertext.
    ///
    /// Retirement locks the same row with `FOR UPDATE`, so a sealing write and
    /// retirement serialize: a write either blocks until retirement commits and
    /// then observes `retired`, or commits first and is visible to retirement's
    /// reference check. Returns `Ok(false)` when the version is retired or
    /// missing and invalidates this process's cache so callers can refresh to the
    /// current active DEK or return a typed conflict.
    pub(crate) async fn fence_dek_version_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        dek_version: i32,
    ) -> Result<bool, StoreError> {
        let status: Option<String> = sqlx::query_scalar(
            "SELECT status FROM workspace_data_key_versions \
             WHERE workspace_id = $1 AND dek_version = $2 FOR KEY SHARE",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_optional(&mut **tx)
        .await?;
        let usable = match status {
            Some(status) => status != "retired",
            None => {
                let fallback: Option<String> = sqlx::query_scalar(
                    "SELECT status FROM workspace_data_keys \
                     WHERE workspace_id = $1 AND dek_version = $2 FOR SHARE",
                )
                .bind(workspace_id)
                .bind(dek_version)
                .fetch_optional(&mut **tx)
                .await?;
                matches!(fallback.as_deref(), Some(status) if status != "retired")
            }
        };
        if !usable {
            self.dek_cache.invalidate_active(workspace_id);
            self.dek_cache.evict_version(workspace_id, dek_version);
        }
        Ok(usable)
    }

    /// Evicts cached DEK entries for `workspace_id` from this process's cache.
    pub fn invalidate_dek_cache(&self, workspace_id: &str) {
        self.dek_cache.invalidate_workspace(workspace_id);
    }

    /// Loads or creates the active workspace DEK and its monotonic version.
    ///
    /// Performs KMS wrap/unwrap outside open database transactions and uses the
    /// bounded TTL zeroizing cache on repeated calls.
    pub async fn get_or_create_active_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<ActiveDek, StoreError> {
        let scope = kms.cache_scope();
        if let Some(cached) = self.dek_cache.get_active(&scope, workspace_id) {
            return Ok(cached);
        }
        if let Some(row) = self.load_data_key(workspace_id).await? {
            ensure_supported_encryption_version(row.encryption_version)?;
            let key = unwrap_dek_zeroizing(kms, workspace_id, &row.wrapped_dek).await?;
            self.dek_cache
                .insert_active(&scope, workspace_id, row.dek_version, key.clone());
            return Ok(ActiveDek {
                version: row.dek_version,
                key,
            });
        }

        let candidate = generate_dek_zeroizing()?;
        let wrapped = kms.wrap_dek(workspace_id, &*candidate).await?;
        let kek_id = kms.kek_id();
        let kek_version = kms.kek_version_for_wrapped(&wrapped);

        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let inserted: Option<i32> = sqlx::query_scalar(
            "INSERT INTO workspace_data_keys \
             (workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
              dek_version, status, updated_at) \
             VALUES ($1, $2, 1, $3, $4, 1, 'active', now()) \
             ON CONFLICT (workspace_id) DO NOTHING \
             RETURNING dek_version",
        )
        .bind(workspace_id)
        .bind(&wrapped)
        .bind(kek_id)
        .bind(&kek_version)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(dek_version) = inserted {
            sqlx::query(
                "INSERT INTO workspace_data_key_versions \
                 (workspace_id, dek_version, wrapped_dek, encryption_version, kek_id, \
                  kek_version, status, created_at, updated_at) \
                 VALUES ($1, $2, $3, 1, $4, $5, 'active', now(), now()) \
                 ON CONFLICT (workspace_id, dek_version) DO NOTHING",
            )
            .bind(workspace_id)
            .bind(dek_version)
            .bind(&wrapped)
            .bind(kek_id)
            .bind(&kek_version)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            self.dek_cache
                .insert_active(&scope, workspace_id, dek_version, candidate.clone());
            return Ok(ActiveDek {
                version: dek_version,
                key: candidate,
            });
        }
        tx.commit().await?;

        let row = self.load_data_key(workspace_id).await?.ok_or_else(|| {
            StoreError::Crypto("workspace data key missing after creation".to_owned())
        })?;
        ensure_supported_encryption_version(row.encryption_version)?;
        let key = unwrap_dek_zeroizing(kms, workspace_id, &row.wrapped_dek).await?;
        self.dek_cache
            .insert_active(&scope, workspace_id, row.dek_version, key.clone());
        Ok(ActiveDek {
            version: row.dek_version,
            key,
        })
    }

    /// Loads and unwraps a specific workspace DEK version (`active` or `decrypt_only`).
    ///
    /// Fails closed when the version does not exist or has been retired.
    pub async fn get_dek_version(
        &self,
        workspace_id: &str,
        dek_version: i32,
        kms: &dyn Kms,
    ) -> Result<Zeroizing<[u8; 32]>, StoreError> {
        if dek_version < 1 {
            return Err(StoreError::Crypto(format!(
                "invalid DEK version {dek_version}"
            )));
        }
        let scope = kms.cache_scope();
        if let Some(cached) = self
            .dek_cache
            .get_version(&scope, workspace_id, dek_version)
        {
            return Ok(cached);
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row: Option<WorkspaceKeyVersionRow> = sqlx::query_as(
            "SELECT wrapped_dek, encryption_version, status \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 AND dek_version = $2",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_optional(&mut *conn)
        .await?;
        let row = match row {
            Some(row) => row,
            None => {
                // Backward-compatible fallback if a pre-0022 row was inserted
                // directly into workspace_data_keys without a versions row.
                let fallback = self.load_data_key(workspace_id).await?;
                match fallback {
                    Some(active) if active.dek_version == dek_version => WorkspaceKeyVersionRow {
                        wrapped_dek: active.wrapped_dek,
                        encryption_version: active.encryption_version,
                        status: active.status,
                    },
                    _ => return Err(StoreError::NotFound),
                }
            }
        };
        if row.status == "retired" {
            return Err(StoreError::Crypto(format!(
                "workspace DEK version {dek_version} is retired"
            )));
        }
        ensure_supported_encryption_version(row.encryption_version)?;
        let key = unwrap_dek_zeroizing(kms, workspace_id, &row.wrapped_dek).await?;
        self.dek_cache
            .insert_version(&scope, workspace_id, dek_version, key.clone());
        Ok(key)
    }

    /// Returns a cached DEK version if already present in process memory.
    pub(crate) fn get_cached_dek_version(
        &self,
        workspace_id: &str,
        dek_version: i32,
        kms: &dyn Kms,
    ) -> Option<Zeroizing<[u8; 32]>> {
        self.dek_cache
            .get_version(&kms.cache_scope(), workspace_id, dek_version)
    }

    /// Loads or creates the active workspace data encryption key, unwrapped.
    pub async fn get_or_create_dek(
        &self,
        workspace_id: &str,
        kms: &dyn Kms,
    ) -> Result<[u8; 32], StoreError> {
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        Ok(*active.key)
    }

    /// Returns stored metadata for the active workspace data key without unwrapping it.
    pub async fn workspace_key_metadata(
        &self,
        workspace_id: &str,
    ) -> Result<Option<WorkspaceKeyMetadata>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, WorkspaceKeyMetadata>(
            "SELECT workspace_id, encryption_version, kek_id, kek_version, \
                    dek_version, status, updated_at \
             FROM workspace_data_keys WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Lists all recorded DEK versions for `workspace_id`, newest first.
    pub async fn list_workspace_key_versions(
        &self,
        workspace_id: &str,
    ) -> Result<Vec<WorkspaceKeyVersionMetadata>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, WorkspaceKeyVersionMetadata>(
            "SELECT workspace_id, dek_version, encryption_version, kek_id, kek_version, \
                    status, created_at, updated_at, retired_at \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 \
             ORDER BY dek_version DESC",
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    pub(super) async fn load_data_key(
        &self,
        workspace_id: &str,
    ) -> Result<Option<WorkspaceDataKeyRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, WorkspaceDataKeyRow>(
            "SELECT workspace_id, wrapped_dek, encryption_version, kek_id, kek_version, \
                    dek_version, status, updated_at \
             FROM workspace_data_keys WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }
}
