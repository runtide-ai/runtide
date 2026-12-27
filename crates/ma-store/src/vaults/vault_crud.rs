// SPDX-License-Identifier: Apache-2.0

//! Vault CRUD operations.

use serde_json::Value;
use time::OffsetDateTime;

use super::{VaultRow, VaultUpdate};
use crate::{Store, StoreError};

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

    pub(super) async fn ensure_vault_active(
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
