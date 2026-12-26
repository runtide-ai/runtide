// SPDX-License-Identifier: Apache-2.0

//! Vaults and envelope-encrypted credentials.
use crate::kms::{Kms, field_aad, open, seal};
use crate::{Store, StoreError};
use serde_json::{Map, Value};
use sqlx::FromRow;
use time::OffsetDateTime;
use zeroize::Zeroizing;

const CREDENTIAL_COLUMNS: &str = "id, workspace_id, vault_id, display_name, metadata, auth_type, \
    auth_public, secret_nonce, secret_ciphertext, secret_dek_version, archived_at, \
    oauth_refresh_lease_owner, oauth_refresh_lease_expires_at, created_at, updated_at";
const CREDENTIAL_COLUMNS_C: &str = "c.id, c.workspace_id, c.vault_id, c.display_name, c.metadata, \
    c.auth_type, c.auth_public, c.secret_nonce, c.secret_ciphertext, c.secret_dek_version, \
    c.archived_at, c.oauth_refresh_lease_owner, c.oauth_refresh_lease_expires_at, \
    c.created_at, c.updated_at";

/// Stored vault.
#[derive(Debug, Clone, FromRow)]
pub struct VaultRow {
    /// Vault identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Display name.
    pub display_name: String,
    /// Free-form metadata.
    pub metadata: Value,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Stored credential with encrypted secret payload.
#[derive(Debug, Clone, FromRow)]
pub struct CredentialRow {
    /// Credential identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Parent vault identifier.
    pub vault_id: String,
    /// Optional display name.
    pub display_name: Option<String>,
    /// Free-form metadata.
    pub metadata: Value,
    /// Authentication type.
    pub auth_type: String,
    /// Non-secret response projection.
    pub auth_public: Value,
    /// AES-GCM nonce.
    pub secret_nonce: Vec<u8>,
    /// AES-GCM ciphertext of the full auth payload.
    pub secret_ciphertext: Vec<u8>,
    /// Workspace DEK version used to seal `secret_ciphertext`.
    pub secret_dek_version: i32,
    /// Owner of the active OAuth refresh lease, if any.
    pub oauth_refresh_lease_owner: Option<String>,
    /// Expiry of the active OAuth refresh lease, if any.
    pub oauth_refresh_lease_expires_at: Option<OffsetDateTime>,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Mutable vault fields.
#[derive(Debug, Clone, Default)]
pub struct VaultUpdate {
    /// New display name.
    pub display_name: Option<String>,
    /// New metadata.
    pub metadata: Option<Map<String, Value>>,
}

/// Active credential resolved for an MCP server request.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedMcpCredential {
    /// Credential identifier.
    pub credential_id: String,
    /// Owning vault identifier.
    pub vault_id: String,
    /// Authentication type (`static_bearer` or `mcp_oauth`).
    pub auth_type: String,
    /// Configured MCP server URL binding.
    pub mcp_server_url: String,
    /// Bearer token material. Never log or serialize this value.
    pub bearer_token: String,
    /// Access-token expiry when one is configured.
    pub expires_at: Option<OffsetDateTime>,
    /// Whether the credential carries an OAuth refresh configuration.
    pub refreshable: bool,
}

impl std::fmt::Debug for ResolvedMcpCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ResolvedMcpCredential")
            .field("credential_id", &self.credential_id)
            .field("vault_id", &self.vault_id)
            .field("auth_type", &self.auth_type)
            .field("mcp_server_url", &self.mcp_server_url)
            .field("bearer_token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("refreshable", &self.refreshable)
            .finish()
    }
}

/// Rotated OAuth token values to persist after one refresh exchange.
#[derive(Clone)]
pub struct RotatedOAuthToken {
    /// Fresh access token.
    pub access_token: String,
    /// Rotated refresh token, or `None` to keep the stored one.
    pub refresh_token: Option<String>,
    /// Fresh expiry, or `None` when the token endpoint omitted `expires_in`.
    pub expires_at: Option<OffsetDateTime>,
}

impl std::fmt::Debug for RotatedOAuthToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RotatedOAuthToken")
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Outcome of committing a rotated OAuth token.
#[derive(Debug, Clone)]
pub enum CommitRotatedOutcome {
    /// The rotation was persisted.
    Committed(Box<CredentialRow>),
    /// The lease owner or secret compare-and-swap no longer matched.
    Conflict,
    /// The credential or its vault is no longer active.
    NotFound,
}

/// Mutable credential fields.
#[derive(Debug, Clone, Default)]
pub struct CredentialUpdate {
    /// New display name.
    pub display_name: Option<String>,
    /// New metadata.
    pub metadata: Option<Map<String, Value>>,
    /// Auth update payload.
    pub auth: Option<Value>,
}

impl Store {
    /// Creates a vault.
    pub async fn create_vault(
        &self,
        id: &str,
        workspace_id: &str,
        display_name: &str,
        metadata: &Value,
        actor: impl Into<crate::attribution::ResourceAttribution>,
    ) -> Result<VaultRow, StoreError> {
        if metadata.as_object().is_some_and(|object| object.len() > 16) {
            return Err(StoreError::Invalid(
                "metadata must contain at most 16 pairs".to_owned(),
            ));
        }
        let attribution: crate::attribution::ResourceAttribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, VaultRow>(
            "INSERT INTO vaults (id, workspace_id, display_name, metadata, created_by_principal_id) \
             VALUES ($1, $2, $3, $4, $5) \
             RETURNING id, workspace_id, display_name, metadata, archived_at, \
                       created_at, updated_at",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(display_name)
        .bind(metadata)
        .bind(attribution.created_by_principal_id())
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            &attribution.audit_actor,
            "vault.create",
            Some("vault"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches a vault.
    pub async fn get_vault(&self, workspace_id: &str, id: &str) -> Result<VaultRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, VaultRow>(
            "SELECT id, workspace_id, display_name, metadata, archived_at, \
                    created_at, updated_at \
             FROM vaults WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists vaults ordered by identifier.
    pub async fn list_vaults(
        &self,
        workspace_id: &str,
        include_archived: bool,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<VaultRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, VaultRow>(
            "SELECT id, workspace_id, display_name, metadata, archived_at, \
                    created_at, updated_at \
             FROM vaults \
             WHERE workspace_id = $1 \
               AND ($2 OR archived_at IS NULL) \
               AND ($3::text IS NULL OR id > $3) \
             ORDER BY id ASC LIMIT $4",
        )
        .bind(workspace_id)
        .bind(include_archived)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Updates a vault.
    pub async fn update_vault(
        &self,
        workspace_id: &str,
        id: &str,
        update: VaultUpdate,
        actor: &str,
    ) -> Result<VaultRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = sqlx::query_as::<_, VaultRow>(
            "SELECT id, workspace_id, display_name, metadata, archived_at, \
                    created_at, updated_at \
             FROM vaults WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict("vault is archived".to_owned()));
        }
        let metadata = match &update.metadata {
            Some(patch) => {
                let merged = crate::merge_metadata(&current.metadata, patch);
                if merged.as_object().is_some_and(|object| object.len() > 16) {
                    return Err(StoreError::Invalid(
                        "metadata must contain at most 16 pairs".to_owned(),
                    ));
                }
                merged
            }
            None => current.metadata.clone(),
        };
        let row = sqlx::query_as::<_, VaultRow>(
            "UPDATE vaults SET display_name = $3, metadata = $4, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, display_name, metadata, archived_at, \
                       created_at, updated_at",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(
            update
                .display_name
                .as_deref()
                .unwrap_or(&current.display_name),
        )
        .bind(metadata)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "vault.update",
            Some("vault"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Archives a vault.
    pub async fn archive_vault(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<VaultRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, VaultRow>(
            "UPDATE vaults SET archived_at = COALESCE(archived_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, display_name, metadata, archived_at, \
                       created_at, updated_at",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "vault.archive",
            Some("vault"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Deletes a vault permanently.
    pub async fn delete_vault(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<String, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM vaults WHERE workspace_id = $1 AND id = $2 RETURNING id",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if deleted.is_none() {
            return Err(StoreError::NotFound);
        }
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "vault.delete",
            Some("vault"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(id.to_owned())
    }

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
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        let secret_bytes = Zeroizing::new(
            serde_json::to_vec(secret_plaintext)
                .map_err(|error| StoreError::Invalid(error.to_string()))?,
        );
        let aad = field_aad(workspace_id, id, "auth");
        let (nonce, ciphertext) = seal(&active.key, &aad, &secret_bytes)?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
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
        Ok(row)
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
        let active_dek = if update.auth.is_some() {
            Some(self.get_or_create_active_dek(workspace_id, kms).await?)
        } else {
            None
        };
        let mut prefetched_old_dek: Option<(i32, Zeroizing<[u8; 32]>)> = None;
        loop {
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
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
            let clear_lease = if let Some(auth_update) = &update.auth {
                if current.auth_type == "mcp_oauth" && lease_is_live(&current) {
                    if update_supersedes_refresh_lease(auth_update) {
                        true
                    } else {
                        return Err(StoreError::Conflict(
                            "credential is being refreshed; retry after the in-flight refresh completes"
                                .to_owned(),
                        ));
                    }
                } else {
                    false
                }
            } else {
                false
            };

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
            let metadata = match &update.metadata {
                Some(patch) => {
                    let merged = crate::merge_metadata(&current.metadata, patch);
                    if merged.as_object().is_some_and(|object| object.len() > 16) {
                        return Err(StoreError::Invalid(
                            "metadata must contain at most 16 pairs".to_owned(),
                        ));
                    }
                    merged
                }
                None => current.metadata.clone(),
            };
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

    /// Claims the single-flight OAuth refresh lease for an active credential.
    ///
    /// The claim only succeeds when the stored secret still matches the bytes
    /// the caller read and no live lease is held.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_credential_refresh_lease(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        expected_nonce: &[u8],
        expected_ciphertext: &[u8],
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Option<CredentialRow>, StoreError> {
        let ttl_ms = duration_millis(ttl);
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query_as::<_, CredentialRow>(&format!(
            "UPDATE credentials c \
             SET oauth_refresh_lease_owner = $6, \
                 oauth_refresh_lease_expires_at = \
                     now() + ($7::bigint * interval '1 millisecond') \
             WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
               AND c.archived_at IS NULL AND c.auth_type = 'mcp_oauth' \
               AND c.secret_nonce = $4 AND c.secret_ciphertext = $5 \
               AND EXISTS (SELECT 1 FROM vaults v WHERE v.id = c.vault_id \
                           AND v.workspace_id = c.workspace_id AND v.archived_at IS NULL) \
               AND (c.oauth_refresh_lease_owner IS NULL \
                    OR c.oauth_refresh_lease_expires_at IS NULL \
                    OR c.oauth_refresh_lease_expires_at <= now()) \
             RETURNING {CREDENTIAL_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .bind(expected_nonce)
        .bind(expected_ciphertext)
        .bind(owner)
        .bind(ttl_ms)
        .fetch_optional(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(row)
    }

    /// Extends a live refresh lease owned by `owner`.
    pub async fn renew_credential_refresh_lease(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<bool, StoreError> {
        let ttl_ms = duration_millis(ttl);
        let mut conn = self.scoped_conn(workspace_id).await?;
        let renewed: Option<String> = sqlx::query_scalar(
            "UPDATE credentials c \
             SET oauth_refresh_lease_expires_at = \
                     now() + ($5::bigint * interval '1 millisecond') \
             WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
               AND c.archived_at IS NULL AND c.oauth_refresh_lease_owner = $4 \
               AND EXISTS (SELECT 1 FROM vaults v WHERE v.id = c.vault_id \
                           AND v.workspace_id = c.workspace_id AND v.archived_at IS NULL) \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .bind(owner)
        .bind(ttl_ms)
        .fetch_optional(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(renewed.is_some())
    }

    /// Releases a refresh lease owned by `owner`.
    pub async fn release_credential_refresh_lease(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        owner: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query(
            "UPDATE credentials \
             SET oauth_refresh_lease_owner = NULL, \
                 oauth_refresh_lease_expires_at = NULL \
             WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 \
               AND oauth_refresh_lease_owner = $4",
        )
        .bind(workspace_id)
        .bind(vault_id)
        .bind(credential_id)
        .bind(owner)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(())
    }

    /// Persists one rotated OAuth token with a lease-owner and secret-bytes
    /// compare-and-swap, clearing the lease and recording a sanitized audit row.
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_rotated_oauth_token(
        &self,
        workspace_id: &str,
        vault_id: &str,
        credential_id: &str,
        expected_nonce: &[u8],
        expected_ciphertext: &[u8],
        lease_owner: &str,
        rotated: &RotatedOAuthToken,
        kms: &dyn Kms,
        actor: &str,
    ) -> Result<CommitRotatedOutcome, StoreError> {
        let active = self.get_or_create_active_dek(workspace_id, kms).await?;
        let mut prefetched_old_dek: Option<(i32, Zeroizing<[u8; 32]>)> = None;
        loop {
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
            let current = sqlx::query_as::<_, CredentialRow>(&format!(
                "SELECT {CREDENTIAL_COLUMNS_C} \
                 FROM credentials c \
                 JOIN vaults v ON v.id = c.vault_id AND v.workspace_id = c.workspace_id \
                 WHERE c.workspace_id = $1 AND c.vault_id = $2 AND c.id = $3 \
                   AND c.archived_at IS NULL AND v.archived_at IS NULL \
                 FOR UPDATE OF c"
            ))
            .bind(workspace_id)
            .bind(vault_id)
            .bind(credential_id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(current) = current else {
                return Ok(CommitRotatedOutcome::NotFound);
            };
            if current.auth_type != "mcp_oauth"
                || current.oauth_refresh_lease_owner.as_deref() != Some(lease_owner)
                || current.secret_nonce != expected_nonce
                || current.secret_ciphertext != expected_ciphertext
            {
                return Ok(CommitRotatedOutcome::Conflict);
            }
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
            let aad = field_aad(workspace_id, credential_id, "auth");
            let plain = Zeroizing::new(
                open(
                    &read_key,
                    &aad,
                    &current.secret_nonce,
                    &current.secret_ciphertext,
                )
                .map_err(|error| StoreError::Crypto(error.to_string()))?,
            );
            let secret_value: Value = serde_json::from_slice(&plain)
                .map_err(|error| StoreError::Crypto(error.to_string()))?;
            let mut secret = secret_value.as_object().cloned().ok_or_else(|| {
                StoreError::Crypto("stored credential is not an object".to_owned())
            })?;
            secret.insert(
                "access_token".to_owned(),
                Value::String(rotated.access_token.clone()),
            );
            if let Some(refresh_token) = &rotated.refresh_token {
                let refresh = secret
                    .get_mut("refresh")
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| {
                        StoreError::Invalid("credential has no refresh configuration".to_owned())
                    })?;
                refresh.insert(
                    "refresh_token".to_owned(),
                    Value::String(refresh_token.clone()),
                );
            }
            let mut public = current.auth_public.as_object().cloned().unwrap_or_default();
            match rotated.expires_at {
                Some(expires_at) => {
                    let text = expires_at
                        .format(&time::format_description::well_known::Rfc3339)
                        .map_err(|error| StoreError::Invalid(error.to_string()))?;
                    secret.insert("expires_at".to_owned(), Value::String(text.clone()));
                    public.insert("expires_at".to_owned(), Value::String(text));
                }
                None => {
                    secret.remove("expires_at");
                    public.remove("expires_at");
                }
            }
            sync_oauth_public_projection(&mut public, &secret);
            let bytes = Zeroizing::new(
                serde_json::to_vec(&Value::Object(secret))
                    .map_err(|error| StoreError::Invalid(error.to_string()))?,
            );
            let (nonce, ciphertext) = seal(&active.key, &aad, &bytes)?;
            let row = sqlx::query_as::<_, CredentialRow>(&format!(
                "UPDATE credentials \
                 SET auth_public = $4, secret_nonce = $5, secret_ciphertext = $6, \
                     secret_dek_version = $7, \
                     oauth_refresh_lease_owner = NULL, \
                     oauth_refresh_lease_expires_at = NULL, updated_at = now() \
                 WHERE workspace_id = $1 AND vault_id = $2 AND id = $3 \
                 RETURNING {CREDENTIAL_COLUMNS}"
            ))
            .bind(workspace_id)
            .bind(vault_id)
            .bind(credential_id)
            .bind(Value::Object(public))
            .bind(&nonce)
            .bind(&ciphertext)
            .bind(active.version)
            .fetch_one(&mut *tx)
            .await?;
            self.append_audit(
                &mut tx,
                workspace_id,
                actor,
                "credential.refresh",
                Some("credential"),
                Some(credential_id),
                "success",
                None,
            )
            .await?;
            tx.commit().await?;
            return Ok(CommitRotatedOutcome::Committed(Box::new(row)));
        }
    }

    /// Resolves active bearer credentials for the session's attached vaults.
    ///
    /// Only active vaults and credentials are considered. The returned tokens
    /// stay in process memory for the outbound MCP request and must never be
    /// logged, emitted, or persisted. Expired OAuth credentials are returned
    /// with their expiry and refreshability so the runtime can refresh them.
    pub async fn resolve_session_mcp_credentials(
        &self,
        workspace_id: &str,
        vault_ids: &[String],
        kms: &dyn Kms,
    ) -> Result<Vec<ResolvedMcpCredential>, StoreError> {
        if vault_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let rows: Vec<CredentialRow> = sqlx::query_as::<_, CredentialRow>(&format!(
            "SELECT {CREDENTIAL_COLUMNS_C} \
             FROM credentials c \
             JOIN vaults v ON v.id = c.vault_id AND v.workspace_id = c.workspace_id \
             WHERE c.workspace_id = $1 AND c.vault_id = ANY($2) \
               AND v.archived_at IS NULL AND c.archived_at IS NULL \
               AND c.auth_type IN ('static_bearer', 'mcp_oauth') \
             ORDER BY c.vault_id ASC, c.id ASC"
        ))
        .bind(workspace_id)
        .bind(vault_ids)
        .fetch_all(&mut *conn)
        .await?;
        drop(conn);
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut resolved = Vec::new();
        for credential in rows {
            let Some(mcp_server_url) = credential
                .auth_public
                .get("mcp_server_url")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
            else {
                continue;
            };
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
            let secret: Value = serde_json::from_slice(&plain)
                .map_err(|error| StoreError::Crypto(error.to_string()))?;
            let (token, expires_at, refreshable) = match credential.auth_type.as_str() {
                "static_bearer" => (secret.get("token").and_then(Value::as_str), None, false),
                "mcp_oauth" => {
                    let expires_at = credential
                        .auth_public
                        .get("expires_at")
                        .and_then(Value::as_str)
                        .or_else(|| secret.get("expires_at").and_then(Value::as_str))
                        .and_then(|text| {
                            OffsetDateTime::parse(
                                text,
                                &time::format_description::well_known::Rfc3339,
                            )
                            .ok()
                        });
                    let refreshable = secret.get("refresh").is_some_and(Value::is_object);
                    (
                        secret.get("access_token").and_then(Value::as_str),
                        expires_at,
                        refreshable,
                    )
                }
                _ => (None, None, false),
            };
            let Some(token) = token.filter(|value| !value.is_empty()) else {
                continue;
            };
            resolved.push(ResolvedMcpCredential {
                credential_id: credential.id,
                vault_id: credential.vault_id,
                auth_type: credential.auth_type,
                mcp_server_url,
                bearer_token: token.to_owned(),
                expires_at,
                refreshable,
            });
        }
        Ok(resolved)
    }

    async fn ensure_vault_active(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        workspace_id: &str,
        vault_id: &str,
    ) -> Result<(), StoreError> {
        let archived_at: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM vaults WHERE workspace_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(workspace_id)
        .bind(vault_id)
        .fetch_optional(&mut **tx)
        .await?;
        match archived_at {
            None => Err(StoreError::NotFound),
            Some(Some(_)) => Err(StoreError::Conflict("vault is archived".to_owned())),
            Some(None) => Ok(()),
        }
    }
}

#[allow(clippy::too_many_lines)]
fn merge_auth_update(
    auth_type: &str,
    public: &mut Map<String, Value>,
    secret: &mut Map<String, Value>,
    update: &Value,
) -> Result<(), StoreError> {
    let object = update
        .as_object()
        .ok_or_else(|| StoreError::Invalid("auth update must be an object".to_owned()))?;
    let update_type = object
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| StoreError::Invalid("auth.type is required".to_owned()))?;
    if update_type != auth_type {
        return Err(StoreError::Invalid(
            "auth.type cannot be changed after creation".to_owned(),
        ));
    }
    match auth_type {
        "static_bearer" => {
            if let Some(url) = object.get("mcp_server_url").and_then(Value::as_str)
                && public.get("mcp_server_url").and_then(Value::as_str) != Some(url)
            {
                return Err(StoreError::Invalid(
                    "auth.mcp_server_url is immutable".to_owned(),
                ));
            }
            if let Some(token) = object.get("token")
                && !token.is_null()
            {
                secret.insert("token".to_owned(), token.clone());
            }
            Ok(())
        }
        "mcp_oauth" => {
            if let Some(url) = object.get("mcp_server_url").and_then(Value::as_str)
                && public.get("mcp_server_url").and_then(Value::as_str) != Some(url)
            {
                return Err(StoreError::Invalid(
                    "auth.mcp_server_url is immutable".to_owned(),
                ));
            }
            if let Some(token) = object.get("access_token")
                && !token.is_null()
            {
                secret.insert("access_token".to_owned(), token.clone());
            }
            if let Some(expires_at) = object.get("expires_at") {
                if expires_at.is_null() {
                    public.remove("expires_at");
                    secret.remove("expires_at");
                } else {
                    public.insert("expires_at".to_owned(), expires_at.clone());
                    secret.insert("expires_at".to_owned(), expires_at.clone());
                }
            }
            if let Some(refresh) = object.get("refresh") {
                if refresh.is_null() {
                    secret.remove("refresh");
                } else {
                    let update_refresh = refresh.as_object().ok_or_else(|| {
                        StoreError::Invalid("auth.refresh must be an object".to_owned())
                    })?;
                    let mut merged = secret
                        .get("refresh")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    for (key, value) in update_refresh {
                        match key.as_str() {
                            "refresh_token" | "token_endpoint" | "client_id" | "scope"
                            | "resource" => {
                                if value.is_null() {
                                    merged.remove(key);
                                } else {
                                    merged.insert(key.clone(), value.clone());
                                }
                            }
                            "token_endpoint_auth" => {
                                if value.is_null() {
                                    merged.remove(key);
                                } else {
                                    let update_auth = value.as_object().ok_or_else(|| {
                                        StoreError::Invalid(
                                            "auth.refresh.token_endpoint_auth must be an object"
                                                .to_owned(),
                                        )
                                    })?;
                                    let mut current_auth = merged
                                        .get(key)
                                        .and_then(Value::as_object)
                                        .cloned()
                                        .unwrap_or_default();
                                    for (subkey, subvalue) in update_auth {
                                        if !matches!(subkey.as_str(), "type" | "client_secret") {
                                            return Err(StoreError::Invalid(format!(
                                                "auth.refresh.token_endpoint_auth.{subkey} is not supported"
                                            )));
                                        }
                                        if subvalue.is_null() {
                                            current_auth.remove(subkey);
                                        } else {
                                            current_auth.insert(subkey.clone(), subvalue.clone());
                                        }
                                    }
                                    merged.insert(key.clone(), Value::Object(current_auth));
                                }
                            }
                            other => {
                                return Err(StoreError::Invalid(format!(
                                    "auth.refresh.{other} is not supported"
                                )));
                            }
                        }
                    }
                    secret.insert("refresh".to_owned(), Value::Object(merged));
                }
            }
            validate_merged_oauth_secret(secret)?;
            sync_oauth_public_projection(public, secret);
            Ok(())
        }
        "environment_variable" => {
            if let Some(name) = object.get("secret_name").and_then(Value::as_str)
                && public.get("secret_name").and_then(Value::as_str) != Some(name)
            {
                return Err(StoreError::Invalid(
                    "auth.secret_name is immutable".to_owned(),
                ));
            }
            if let Some(secret_value) = object.get("secret_value")
                && !secret_value.is_null()
            {
                secret.insert("secret_value".to_owned(), secret_value.clone());
            }
            if let Some(networking) = object.get("networking")
                && !networking.is_null()
            {
                public.insert("networking".to_owned(), networking.clone());
                secret.insert("networking".to_owned(), networking.clone());
            }
            if let Some(injection) = object.get("injection_location").and_then(Value::as_object) {
                let current = public
                    .entry("injection_location".to_owned())
                    .or_insert_with(|| serde_json::json!({"header": true, "body": true}));
                if let Some(current_obj) = current.as_object_mut() {
                    for key in ["header", "body"] {
                        if let Some(value) = injection.get(key) {
                            current_obj.insert(key.to_owned(), value.clone());
                        }
                    }
                    secret.insert(
                        "injection_location".to_owned(),
                        Value::Object(current_obj.clone()),
                    );
                }
            }
            Ok(())
        }
        other => Err(StoreError::Invalid(format!(
            "auth.type {other:?} is not supported"
        ))),
    }
}

/// Builds the non-secret public projection of an OAuth refresh configuration.
pub fn public_oauth_refresh(refresh: &Value) -> Option<Value> {
    let object = refresh.as_object()?;
    let token_endpoint = object.get("token_endpoint")?.clone();
    let client_id = object.get("client_id")?.clone();
    let auth_type = object
        .get("token_endpoint_auth")
        .and_then(Value::as_object)?
        .get("type")?
        .clone();
    let mut projection = Map::new();
    projection.insert("token_endpoint".to_owned(), token_endpoint);
    projection.insert("client_id".to_owned(), client_id);
    if let Some(resource) = object.get("resource")
        && !resource.is_null()
    {
        projection.insert("resource".to_owned(), resource.clone());
    }
    if let Some(scope) = object.get("scope")
        && !scope.is_null()
    {
        projection.insert("scope".to_owned(), scope.clone());
    }
    projection.insert(
        "token_endpoint_auth".to_owned(),
        serde_json::json!({ "type": auth_type }),
    );
    Some(Value::Object(projection))
}

#[rustfmt::skip] pub(crate) fn sync_oauth_public_projection(public: &mut Map<String, Value>, secret: &Map<String, Value>) {
    match secret.get("refresh").and_then(public_oauth_refresh) {
        Some(projection) => {
            public.insert("refresh".to_owned(), projection);
        }
        None => {
            public.remove("refresh");
        }
    }
}

fn lease_is_live(row: &CredentialRow) -> bool {
    row.oauth_refresh_lease_owner.is_some()
        && row
            .oauth_refresh_lease_expires_at
            .is_none_or(|expires_at| expires_at > OffsetDateTime::now_utc())
}

pub(crate) fn update_supersedes_refresh_lease(update: &Value) -> bool {
    let Some(object) = update.as_object() else {
        return false;
    };
    match object.get("refresh") {
        Some(Value::Null) => true,
        Some(Value::Object(refresh)) => refresh.contains_key("refresh_token"),
        _ => false,
    }
}

pub(crate) fn duration_millis(duration: std::time::Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(i64::MAX)
        .max(1)
}

#[rustfmt::skip] pub(crate) fn validate_merged_oauth_secret(secret: &Map<String, Value>) -> Result<(), StoreError> {
    match secret.get("expires_at") {
        None | Some(Value::Null) => {}
        Some(Value::String(text))
            if OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
                .is_ok() => {}
        Some(_) => {
            return Err(StoreError::Invalid(
                "auth.expires_at must be an RFC 3339 timestamp string or null".to_owned(),
            ));
        }
    }
    match secret.get("refresh") {
        None | Some(Value::Null) => {}
        Some(Value::Object(refresh)) => {
            for field in ["refresh_token", "token_endpoint", "client_id"] {
                if !refresh
                    .get(field)
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.is_empty())
                {
                    return Err(StoreError::Invalid(format!(
                        "auth.refresh.{field} is required"
                    )));
                }
            }
            let auth = refresh
                .get("token_endpoint_auth")
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    StoreError::Invalid("auth.refresh.token_endpoint_auth is required".to_owned())
                })?;
            let kind = auth.get("type").and_then(Value::as_str).ok_or_else(|| {
                StoreError::Invalid("auth.refresh.token_endpoint_auth.type is required".to_owned())
            })?;
            if !matches!(kind, "none" | "client_secret_basic" | "client_secret_post") {
                return Err(StoreError::Invalid(format!(
                    "auth.refresh.token_endpoint_auth.type {kind:?} is not supported"
                )));
            }
            if matches!(kind, "client_secret_basic" | "client_secret_post")
                && !auth
                    .get("client_secret")
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.is_empty())
            {
                return Err(StoreError::Invalid(
                    "auth.refresh.token_endpoint_auth.client_secret is required".to_owned(),
                ));
            }
        }
        Some(_) => {
            return Err(StoreError::Invalid(
                "auth.refresh must be an object".to_owned(),
            ));
        }
    }
    Ok(())
}
