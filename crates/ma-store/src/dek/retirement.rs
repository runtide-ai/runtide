// SPDX-License-Identifier: Apache-2.0

//! Phase 3 of DEK rotation: explicit retirement of unreferenced non-active
//! workspace DEK versions.

use super::cache::DEK_RETIRE_CACHE_DRAIN_FACTOR;
use super::types::WorkspaceKeyVersionMetadata;
use crate::{Store, StoreError};

impl Store {
    /// Phase 3 of DEK rotation: explicitly retires a non-active `dek_version`
    /// once zero encrypted rows across all four tables reference it.
    pub async fn retire_workspace_dek_version(
        &self,
        workspace_id: &str,
        dek_version: i32,
    ) -> Result<WorkspaceKeyVersionMetadata, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, WorkspaceKeyVersionMetadata>(
            "SELECT workspace_id, dek_version, encryption_version, kek_id, kek_version, \
                    status, created_at, updated_at, retired_at \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 AND dek_version = $2 \
             FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;

        if current.status == "active" {
            return Err(StoreError::Conflict(
                "active workspace DEK version cannot be retired".to_owned(),
            ));
        }
        if current.status == "retired" {
            tx.commit().await?;
            self.dek_cache.evict_version(workspace_id, dek_version);
            return Ok(current);
        }

        let referenced =
            Self::dek_version_is_referenced_tx(&mut tx, workspace_id, dek_version).await?;
        if referenced {
            return Err(StoreError::Conflict(format!(
                "workspace DEK version {dek_version} is still referenced by encrypted rows"
            )));
        }

        let drain_seconds = i64::try_from(
            self.dek_cache
                .ttl()
                .as_secs()
                .saturating_mul(DEK_RETIRE_CACHE_DRAIN_FACTOR),
        )
        .unwrap_or(i64::MAX);
        let drained: bool = sqlx::query_scalar(
            "SELECT updated_at <= now() - ($3::bigint * interval '1 second') \
             FROM workspace_data_key_versions \
             WHERE workspace_id = $1 AND dek_version = $2",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .bind(drain_seconds)
        .fetch_one(&mut *tx)
        .await?;
        if !drained {
            return Err(StoreError::Conflict(format!(
                "workspace DEK version {dek_version} was demoted too recently for \
                 cross-replica cache drain; retry after {drain_seconds} seconds"
            )));
        }

        let retired = sqlx::query_as::<_, WorkspaceKeyVersionMetadata>(
            "UPDATE workspace_data_key_versions \
             SET status = 'retired', retired_at = now(), updated_at = now() \
             WHERE workspace_id = $1 AND dek_version = $2 \
             RETURNING workspace_id, dek_version, encryption_version, kek_id, kek_version, \
                       status, created_at, updated_at, retired_at",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        self.dek_cache.evict_version(workspace_id, dek_version);
        Ok(retired)
    }

    async fn dek_version_is_referenced_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        workspace_id: &str,
        dek_version: i32,
    ) -> Result<bool, StoreError> {
        let referenced: bool = sqlx::query_scalar(
            "SELECT
                 EXISTS (
                     SELECT 1 FROM credentials
                     WHERE workspace_id = $1 AND secret_dek_version = $2
                 )
                 OR EXISTS (
                     SELECT 1 FROM session_resources
                     WHERE workspace_id = $1
                       AND token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL
                       AND token_dek_version = $2
                 )
                 OR EXISTS (
                     SELECT 1 FROM deployment_resource_secrets
                     WHERE workspace_id = $1 AND token_dek_version = $2
                 )
                 OR EXISTS (
                     SELECT 1 FROM tunnels
                     WHERE workspace_id = $1 AND token_dek_version = $2
                 )",
        )
        .bind(workspace_id)
        .bind(dek_version)
        .fetch_one(&mut **tx)
        .await?;
        Ok(referenced)
    }
}
