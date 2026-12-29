// SPDX-License-Identifier: Apache-2.0

//! Bounded batch re-encryption of field envelopes onto the target DEK version
//! using `FOR UPDATE SKIP LOCKED` and skipping live OAuth refresh leases.

use std::collections::HashMap;

use zeroize::Zeroizing;

use super::envelope::ensure_supported_encryption_version;
use super::types::{
    DekReencryptionBatchReport, EncryptedCredentialRow, EncryptedDeploymentSecretRow,
    EncryptedResourceRow, EncryptedTunnelRow,
};
use crate::Store;
use crate::StoreError;
use crate::dek::dek_version_unusable;
use crate::kms::{Kms, field_aad, open, seal};

impl Store {
    /// Phase 2 of DEK rotation: re-encrypts up to `batch_size` rows per
    /// encrypted table onto `target_dek_version` using `FOR UPDATE SKIP LOCKED`.
    ///
    /// Pre-loads all non-retired DEK versions outside database transactions so
    /// zero KMS network calls occur while holding row locks. Credentials with a
    /// live OAuth refresh lease are skipped so in-flight refreshes are never
    /// blocked or overwritten.
    pub async fn reencrypt_workspace_dek_batch(
        &self,
        workspace_id: &str,
        target_dek_version: i32,
        batch_size: i64,
        kms: &dyn Kms,
    ) -> Result<DekReencryptionBatchReport, StoreError> {
        if batch_size <= 0 {
            return Err(StoreError::Invalid(
                "re-encryption batch_size must be positive".to_owned(),
            ));
        }
        let target_dek = self
            .get_dek_version(workspace_id, target_dek_version, kms)
            .await?;
        let versions = self.list_workspace_key_versions(workspace_id).await?;
        let mut keys: HashMap<i32, Zeroizing<[u8; 32]>> = HashMap::new();
        keys.insert(target_dek_version, target_dek.clone());
        for version in versions {
            if version.status != "retired" && !keys.contains_key(&version.dek_version) {
                let dek = self
                    .get_dek_version(workspace_id, version.dek_version, kms)
                    .await?;
                keys.insert(version.dek_version, dek);
            }
        }

        let credentials_reencrypted = self
            .reencrypt_credentials_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;
        let session_resources_reencrypted = self
            .reencrypt_session_resources_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;
        let deployment_secrets_reencrypted = self
            .reencrypt_deployment_secrets_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;
        let tunnels_reencrypted = self
            .reencrypt_tunnels_batch(
                workspace_id,
                target_dek_version,
                &target_dek,
                &keys,
                batch_size,
            )
            .await?;

        let remaining_rows = self
            .count_rows_not_on_dek_version(workspace_id, target_dek_version)
            .await?;

        Ok(DekReencryptionBatchReport {
            target_dek_version,
            credentials_reencrypted,
            session_resources_reencrypted,
            deployment_secrets_reencrypted,
            tunnels_reencrypted,
            remaining_rows,
        })
    }

    async fn reencrypt_credentials_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        if !self
            .fence_dek_version_tx(&mut tx, workspace_id, target_version)
            .await?
        {
            return Err(dek_version_unusable(target_version));
        }
        let rows = sqlx::query_as::<_, EncryptedCredentialRow>(
            "SELECT id, secret_nonce, secret_ciphertext, secret_encryption_version, \
                    secret_dek_version \
             FROM credentials \
             WHERE workspace_id = $1 AND secret_dek_version <> $2 \
               AND (oauth_refresh_lease_expires_at IS NULL \
                    OR oauth_refresh_lease_expires_at <= now()) \
             ORDER BY id \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.secret_encryption_version)?;
            let Some(old_dek) = keys.get(&row.secret_dek_version) else {
                continue;
            };
            let aad = field_aad(workspace_id, &row.id, "auth");
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.secret_nonce,
                &row.secret_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE credentials \
                 SET secret_nonce = $3, secret_ciphertext = $4, secret_dek_version = $5 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(&row.id)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn reencrypt_session_resources_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        if !self
            .fence_dek_version_tx(&mut tx, workspace_id, target_version)
            .await?
        {
            return Err(dek_version_unusable(target_version));
        }
        let rows = sqlx::query_as::<_, EncryptedResourceRow>(
            "SELECT id, token_nonce, token_ciphertext, token_encryption_version, \
                    token_dek_version \
             FROM session_resources \
             WHERE workspace_id = $1 \
               AND token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL \
               AND token_dek_version <> $2 \
             ORDER BY id \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.token_encryption_version)?;
            let Some(old_dek) = keys.get(&row.token_dek_version) else {
                continue;
            };
            let aad = field_aad(workspace_id, &row.id, "github_token");
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.token_nonce,
                &row.token_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE session_resources \
                 SET token_nonce = $3, token_ciphertext = $4, token_dek_version = $5 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(&row.id)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn reencrypt_deployment_secrets_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        if !self
            .fence_dek_version_tx(&mut tx, workspace_id, target_version)
            .await?
        {
            return Err(dek_version_unusable(target_version));
        }
        let rows = sqlx::query_as::<_, EncryptedDeploymentSecretRow>(
            "SELECT deployment_id, resource_index, token_nonce, token_ciphertext, \
                    token_encryption_version, token_dek_version \
             FROM deployment_resource_secrets \
             WHERE workspace_id = $1 AND token_dek_version <> $2 \
             ORDER BY deployment_id, resource_index \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.token_encryption_version)?;
            let Some(old_dek) = keys.get(&row.token_dek_version) else {
                continue;
            };
            let aad = field_aad(
                workspace_id,
                &row.deployment_id,
                &format!("deployment_github_token:{}", row.resource_index),
            );
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.token_nonce,
                &row.token_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE deployment_resource_secrets \
                 SET token_nonce = $4, token_ciphertext = $5, token_dek_version = $6 \
                 WHERE workspace_id = $1 AND deployment_id = $2 AND resource_index = $3",
            )
            .bind(workspace_id)
            .bind(&row.deployment_id)
            .bind(row.resource_index)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn reencrypt_tunnels_batch(
        &self,
        workspace_id: &str,
        target_version: i32,
        target_dek: &Zeroizing<[u8; 32]>,
        keys: &HashMap<i32, Zeroizing<[u8; 32]>>,
        batch_size: i64,
    ) -> Result<u64, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        if !self
            .fence_dek_version_tx(&mut tx, workspace_id, target_version)
            .await?
        {
            return Err(dek_version_unusable(target_version));
        }
        let rows = sqlx::query_as::<_, EncryptedTunnelRow>(
            "SELECT id, token_nonce, token_ciphertext, token_encryption_version, \
                    token_dek_version \
             FROM tunnels \
             WHERE workspace_id = $1 AND token_dek_version <> $2 \
             ORDER BY id \
             LIMIT $3 \
             FOR UPDATE SKIP LOCKED",
        )
        .bind(workspace_id)
        .bind(target_version)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        let mut updated = 0u64;
        for row in rows {
            ensure_supported_encryption_version(row.token_encryption_version)?;
            let Some(old_dek) = keys.get(&row.token_dek_version) else {
                continue;
            };
            let aad = field_aad(workspace_id, &row.id, "tunnel_token");
            let plaintext = Zeroizing::new(open(
                old_dek,
                &aad,
                &row.token_nonce,
                &row.token_ciphertext,
            )?);
            let (nonce, ciphertext) = seal(target_dek, &aad, &plaintext)?;
            sqlx::query(
                "UPDATE tunnels \
                 SET token_nonce = $3, token_ciphertext = $4, token_dek_version = $5 \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(&row.id)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(target_version)
            .execute(&mut *tx)
            .await?;
            updated += 1;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn count_rows_not_on_dek_version(
        &self,
        workspace_id: &str,
        target_version: i32,
    ) -> Result<i64, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let count: i64 = sqlx::query_scalar(
            "SELECT (
                 (SELECT count(*) FROM credentials
                  WHERE workspace_id = $1 AND secret_dek_version <> $2) +
                 (SELECT count(*) FROM session_resources
                  WHERE workspace_id = $1
                    AND token_nonce IS NOT NULL AND token_ciphertext IS NOT NULL
                    AND token_dek_version <> $2) +
                 (SELECT count(*) FROM deployment_resource_secrets
                  WHERE workspace_id = $1 AND token_dek_version <> $2) +
                 (SELECT count(*) FROM tunnels
                  WHERE workspace_id = $1 AND token_dek_version <> $2)
             )::bigint",
        )
        .bind(workspace_id)
        .bind(target_version)
        .fetch_one(&mut *conn)
        .await?;
        Ok(count)
    }
}
