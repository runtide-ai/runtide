// SPDX-License-Identifier: Apache-2.0

//! Credential CRUD and credential secret decryption.

use serde_json::Value;
use zeroize::Zeroizing;

use super::auth::merge_auth_update;
use super::oauth::lease_is_live;
use super::{
    CREDENTIAL_COLUMNS, CREDENTIAL_COLUMNS_C, CredentialRow, CredentialUpdate,
    update_supersedes_refresh_lease,
};
use crate::dek::{MAX_DEK_FENCE_RETRIES, dek_version_unusable};
use crate::kms::{Kms, field_aad, open, seal};
use crate::{Store, StoreError};

fn clear_refresh_lease(
    current: &CredentialRow,
    auth_update: Option<&Value>,
) -> Result<bool, StoreError> {
    let Some(auth_update) = auth_update else {
        return Ok(false);
    };
    if current.auth_type != "mcp_oauth" || !lease_is_live(current) {
        return Ok(false);
    }
    if update_supersedes_refresh_lease(auth_update) {
        Ok(true)
    } else {
        Err(StoreError::Conflict(
            "credential is being refreshed; retry after the in-flight refresh completes".to_owned(),
        ))
    }
}

fn merge_credential_metadata(
    current: &Value,
    patch: Option<&serde_json::Map<String, Value>>,
) -> Result<Value, StoreError> {
    let Some(patch) = patch else {
        return Ok(current.clone());
    };
    let merged = crate::merge_metadata(current, patch);
    if merged.as_object().is_some_and(|object| object.len() > 16) {
        return Err(StoreError::Invalid(
            "metadata must contain at most 16 pairs".to_owned(),
        ));
    }
    Ok(merged)
}

impl Store {
    /// Creates a credential with an encrypted secret payload.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_credential(
        &self,
        id: &str,
        workspace_id: &str,
        vault_id: &str,
        display_name: Option<&str>,
        metadata: &Value,
        auth_type: &str,
        auth_public: &Value,
        secret_plaintext: &Value,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<CredentialRow, StoreError> {
        if metadata.as_object().is_some_and(|object| object.len() > 16) {
            return Err(StoreError::Invalid(
                "metadata must contain at most 16 pairs".to_owned(),
            ));
        }
        let secret_bytes = Zeroizing::new(
            serde_json::to_vec(secret_plaintext)
                .map_err(|error| StoreError::Invalid(error.to_string()))?,
        );
        let aad = field_aad(workspace_id, id, "auth");
        let mut fence_attempts = 0usize;
        loop {
            let active = self.get_or_create_active_dek(workspace_id, kms).await?;
            let (nonce, ciphertext) = seal(&active.key, &aad, &secret_bytes)?;
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
            if !self
                .fence_dek_version_tx(&mut tx, workspace_id, active.version)
                .await?
            {
                tx.rollback().await?;
                fence_attempts += 1;
                if fence_attempts >= MAX_DEK_FENCE_RETRIES {
                    return Err(dek_version_unusable(active.version));
                }
                continue;
            }
            self.ensure_vault_active(&mut tx, workspace_id, vault_id)
                .await?;
            let row = sqlx::query_as::<_, CredentialRow>(&format!(
                "INSERT INTO credentials \
                 (id, workspace_id, vault_id, display_name, metadata, auth_type, auth_public, \
                  secret_nonce, secret_ciphertext, secret_dek_version) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                 RETURNING {CREDENTIAL_COLUMNS}"
            ))
            .bind(id)
            .bind(workspace_id)
            .bind(vault_id)
            .bind(display_name)
            .bind(metadata)
            .bind(auth_type)
            .bind(auth_public)
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(active.version)
            .fetch_one(&mut *tx)
            .await?;
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "credential.create",
                Some("credential"),
                Some(id),
                "success",
                None,
            )
            .await?;
            tx.commit().await?;
            return Ok(row);
        }
    }

    /// Fetches a credential.
    pub async fn get_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
    ) -> Result<CredentialRow, StoreError> {
        let _ = self.get_vault(workspace_id, vault_id).await?;
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, CredentialRow>(&format!(
            "SELECT {CREDENTIAL_COLUMNS} \
             FROM credentials \
             WHERE workspace_id = $1 AND vault_id = $2 AND id = $3"
        ))
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists credentials in a vault.
    pub async fn list_credentials(
        &self,
        workspace_id: &str,
        vault_id: &str,
        include_archived: bool,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<CredentialRow>, StoreError> {
        let _ = self.get_vault(workspace_id, vault_id).await?;
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, CredentialRow>(&format!(
            "SELECT {CREDENTIAL_COLUMNS} \
             FROM credentials \
             WHERE workspace_id = $1 AND vault_id = $2 \
               AND ($3 OR archived_at IS NULL) \
               AND ($4::text IS NULL OR id > $4) \
             ORDER BY id ASC LIMIT $5"
        ))
        .bind(workspace_id)
        .bind(vault_id)
        .bind(include_archived)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Updates a credential, merging auth updates into the encrypted secret.
    pub async fn update_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        update: CredentialUpdate,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<CredentialRow, StoreError> {
        let mut active_dek = if update.auth.is_some() {
            Some(self.get_or_create_active_dek(workspace_id, kms).await?)
        } else {
            None
        };
        let mut prefetched_old_dek: Option<(i32, Zeroizing<[u8; 32]>)> = None;
        let mut fence_attempts = 0usize;
        loop {
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
            if let Some(active) = active_dek.as_ref()
                && !self
                    .fence_dek_version_tx(&mut tx, workspace_id, active.version)
                    .await?
            {
                tx.rollback().await?;
                fence_attempts += 1;
                if fence_attempts >= MAX_DEK_FENCE_RETRIES {
                    return Err(dek_version_unusable(active.version));
                }
                active_dek = Some(self.get_or_create_active_dek(workspace_id, kms).await?);
                continue;
            }
            self.ensure_vault_active(&mut tx, workspace_id, vault_id)
                .await?;
            let current = sqlx::query_as::<_, CredentialRow>(&format!(
                "SELECT {CREDENTIAL_COLUMNS} \
                 FROM credentials \
                 WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 FOR UPDATE"
            ))
            .bind(workspace_id)
            .bind(vault_id)
            .bind(credential_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound)?;
            if current.archived_at.is_some() {
                return Err(StoreError::Conflict("credential is archived".to_owned()));
            }
            let clear_lease = clear_refresh_lease(&current, update.auth.as_ref())?;

            let mut public = current.auth_public.as_object().cloned().unwrap_or_default();
            let aad = field_aad(workspace_id, credential_id, "auth");
            let (nonce, ciphertext, dek_version) = if let Some(auth_update) = &update.auth {
                let active = active_dek.as_ref().ok_or_else(|| {
                    StoreError::Crypto("workspace data key unavailable".to_owned())
                })?;
                let read_key = if current.secret_dek_version == active.version {
                    active.key.clone()
                } else if let Some((ver, key)) = &prefetched_old_dek
                    && *ver == current.secret_dek_version
                {
                    key.clone()
                } else if let Some(cached) =
                    self.get_cached_dek_version(workspace_id, current.secret_dek_version, kms)
                {
                    cached
                } else {
                    let needed_version = current.secret_dek_version;
                    drop(tx);
                    let loaded = self
                        .get_dek_version(workspace_id, needed_version, kms)
                        .await?;
                    prefetched_old_dek = Some((needed_version, loaded));
                    continue;
                };
                let secret_plain = Zeroizing::new(
                    open(
                        &read_key,
                        &aad,
                        &current.secret_nonce,
                        &current.secret_ciphertext,
                    )
                    .map_err(|error| StoreError::Crypto(error.to_string()))?,
                );
                let secret_value: Value = serde_json::from_slice(&secret_plain)
                    .map_err(|error| StoreError::Invalid(error.to_string()))?;
                let mut secret = secret_value.as_object().cloned().ok_or_else(|| {
                    StoreError::Crypto("stored credential is not an object".to_owned())
                })?;
                merge_auth_update(&current.auth_type, &mut public, &mut secret, auth_update)?;
                let bytes = Zeroizing::new(
                    serde_json::to_vec(&Value::Object(secret))
                        .map_err(|error| StoreError::Invalid(error.to_string()))?,
                );
                let (nonce, ciphertext) = seal(&active.key, &aad, &bytes)?;
                (nonce, ciphertext, active.version)
            } else {
                (
                    current.secret_nonce.clone(),
                    current.secret_ciphertext.clone(),
                    current.secret_dek_version,
                )
            };
            let metadata = merge_credential_metadata(&current.metadata, update.metadata.as_ref())?;
            let row = sqlx::query_as::<_, CredentialRow>(&format!(
                "UPDATE credentials \
                 SET display_name = $4, metadata = $5, auth_public = $6, \
                     secret_nonce = $7, secret_ciphertext = $8, secret_dek_version = $9, \
                     updated_at = now(), \
                     oauth_refresh_lease_owner = CASE WHEN $10 THEN NULL \
                         ELSE oauth_refresh_lease_owner END, \
                     oauth_refresh_lease_expires_at = CASE WHEN $10 THEN NULL \
                         ELSE oauth_refresh_lease_expires_at END \
                 WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 \
                 RETURNING {CREDENTIAL_COLUMNS}"
            ))
            .bind(workspace_id)
            .bind(vault_id)
            .bind(credential_id)
            .bind(
                update
                    .display_name
                    .as_deref()
                    .or(current.display_name.as_deref()),
            )
            .bind(metadata)
            .bind(Value::Object(public))
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(dek_version)
            .bind(clear_lease)
            .fetch_one(&mut *tx)
            .await?;
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "credential.update",
                Some("credential"),
                Some(credential_id),
                "success",
                None,
            )
            .await?;
            tx.commit().await?;
            return Ok(row);
        }
    }

    /// Deletes a credential.
    pub async fn delete_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        actor: &str,
    ) -> Result<String, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM credentials \
             WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 RETURNING id",
        )
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .fetch_optional(&mut *tx)
        .await?;
        if deleted.is_none() {
            return Err(StoreError::NotFound);
        }
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "credential.delete",
            Some("credential"),
            Some(credential_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(credential_id.to_owned())
    }

    /// Archives a credential.
    pub async fn archive_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        actor: &str,
    ) -> Result<CredentialRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, CredentialRow>(&format!(
            "UPDATE credentials \
             SET archived_at = COALESCE(archived_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 \
             RETURNING {CREDENTIAL_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "credential.archive",
            Some("credential"),
            Some(credential_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Decrypts a credential's secret payload.
    pub async fn decrypt_credential_secret(
        &self,
        workspace_id: &str,
        credential: &CredentialRow,
        kms: &dyn Kms,
    ) -> Result<Value, StoreError> {
        let dek = self
            .get_dek_version(workspace_id, credential.secret_dek_version, kms)
            .await?;
        let aad = field_aad(workspace_id, &credential.id, "auth");
        let plain = Zeroizing::new(
            open(
                &dek,
                &aad,
                &credential.secret_nonce,
                &credential.secret_ciphertext,
            )
            .map_err(|error| StoreError::Crypto(error.to_string()))?,
        );
        serde_json::from_slice(&plain).map_err(|error| StoreError::Crypto(error.to_string()))
    }

    /// Loads an active credential whose vault and record are both unarchived.
    pub async fn load_active_credential(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
    ) -> Result<Option<CredentialRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, CredentialRow>(&format!(
            "SELECT {CREDENTIAL_COLUMNS_C} \
             FROM credentials c \
             JOIN vaults v ON v.id = c.vault_id AND v.workspace_id = c.workspace_id \
             WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
               AND c.archived_at IS NULL AND v.archived_at IS NULL"
        ))
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Checks whether a credential exists and holds a refresh configuration.
    pub async fn credential_has_refresh(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        kms: &dyn Kms,
    ) -> Result<bool, StoreError> {
        let credential = self
            .get_credential(workspace_id, vault_id, credential_id)
            .await?;
        let secret = self
            .decrypt_credential_secret(workspace_id, &credential, kms)
            .await?;
        Ok(secret.get("refresh").is_some_and(|value| !value.is_null()))
    }
}
