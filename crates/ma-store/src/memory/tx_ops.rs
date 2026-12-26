// SPDX-License-Identifier: Apache-2.0

//! Transactional memory store, memory, and version mutations shared by the raw
//! capability paths and the authorized user-facing paths.

use ma_domain::authorization::ResourceType;
use sqlx::{Postgres, Transaction};

use super::{MemoryRow, MemoryStoreRow, MemoryStoreUpdate, MemoryVersionRow};
use crate::Store;
use crate::StoreError;
use crate::memory_tx::{
    content_sha256, content_size, ensure_store_active, insert_memory, map_path_conflict,
};
use crate::resource_access::revoke_resource_grants_tx;
use crate::work::SessionFence;

impl Store {
    pub(super) async fn lock_memory_store(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        sqlx::query_as::<_, MemoryStoreRow>(
            "SELECT id, workspace_id, name, description, metadata, archived_at, \
                    created_at, updated_at \
             FROM memory_stores WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)
    }

    pub(super) async fn update_memory_store_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        update: MemoryStoreUpdate,
        actor: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        let current = self.lock_memory_store(tx, workspace_id, id).await?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict("memory store is archived".to_owned()));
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
        let row = sqlx::query_as::<_, MemoryStoreRow>(
            "UPDATE memory_stores \
             SET name = $3, description = $4, metadata = $5, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, name, description, metadata, archived_at, \
                       created_at, updated_at",
        )
        .bind(workspace_id)
        .bind(id)
        .bind(update.name.as_deref().unwrap_or(&current.name))
        .bind(
            update
                .description
                .as_deref()
                .unwrap_or(&current.description),
        )
        .bind(metadata)
        .fetch_one(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "memory_store.update",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    pub(super) async fn archive_memory_store_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
        revoked_by_principal_id: Option<&str>,
    ) -> Result<MemoryStoreRow, StoreError> {
        let row = sqlx::query_as::<_, MemoryStoreRow>(
            "UPDATE memory_stores \
             SET archived_at = COALESCE(archived_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, name, description, metadata, archived_at, \
                       created_at, updated_at",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        revoke_resource_grants_tx(
            tx,
            workspace_id,
            ResourceType::MemoryStore,
            id,
            revoked_by_principal_id,
        )
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "memory_store.archive",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    pub(super) async fn delete_memory_store_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
        revoked_by_principal_id: Option<&str>,
    ) -> Result<String, StoreError> {
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM memory_stores WHERE workspace_id = $1 AND id = $2 RETURNING id",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?;
        if deleted.is_none() {
            return Err(StoreError::NotFound);
        }
        revoke_resource_grants_tx(
            tx,
            workspace_id,
            ResourceType::MemoryStore,
            id,
            revoked_by_principal_id,
        )
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "memory_store.delete",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(id.to_owned())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn create_memory_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        id: &str,
        version_id: &str,
        workspace_id: &str,
        store_id: &str,
        path: &str,
        content: &str,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryRow, StoreError> {
        crate::work::check_session_memory_fence_tx(tx, workspace_id, fence).await?;
        insert_memory(
            self,
            tx,
            id,
            version_id,
            workspace_id,
            store_id,
            path,
            content,
            actor,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn update_memory_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        store_id: &str,
        memory_id: &str,
        version_id: &str,
        content: Option<String>,
        path: Option<String>,
        precondition: Option<String>,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryRow, StoreError> {
        crate::work::check_session_memory_fence_tx(tx, workspace_id, fence).await?;
        ensure_store_active(tx, workspace_id, store_id).await?;
        let current = sqlx::query_as::<_, MemoryRow>(
            "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                    content_size_bytes, version, memory_version_id, created_at, updated_at \
             FROM memories \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let new_content = content.unwrap_or_else(|| current.content.clone());
        let new_path = path.unwrap_or_else(|| current.path.clone());
        if let Some(expected) = precondition
            && expected != current.content_sha256
        {
            if new_content == current.content && new_path == current.path {
                return Ok(current);
            }
            return Err(StoreError::MemoryPreconditionFailed);
        }
        if new_content == current.content && new_path == current.path {
            return Ok(current);
        }
        if new_path != current.path {
            let conflict: Option<String> = sqlx::query_scalar(
                "SELECT id FROM memories \
                 WHERE memory_store_id = $1 AND id <> $3 \
                   AND (lower(path) = lower($2) \
                        OR left(lower(path), length(lower($2)) + 1) = lower($2) || '/' \
                        OR left(lower($2), length(lower(path)) + 1) = lower(path) || '/') \
                 LIMIT 1",
            )
            .bind(store_id)
            .bind(&new_path)
            .bind(memory_id)
            .fetch_optional(&mut **tx)
            .await?;
            if conflict.is_some() {
                return Err(StoreError::MemoryPathConflict);
            }
        }
        let sha = content_sha256(&new_content);
        let size = content_size(&new_content)?;
        let new_version = current.version + 1;
        let row = sqlx::query_as::<_, MemoryRow>(
            "UPDATE memories \
             SET path = $4, content = $5, content_sha256 = $6, content_size_bytes = $7, \
                 version = $8, memory_version_id = $9, updated_at = now() \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3 \
             RETURNING id, workspace_id, memory_store_id, path, content, content_sha256, \
                       content_size_bytes, version, memory_version_id, created_at, updated_at",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .bind(&new_path)
        .bind(&new_content)
        .bind(&sha)
        .bind(size)
        .bind(new_version)
        .bind(version_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(map_path_conflict)?;
        sqlx::query(
            "INSERT INTO memory_versions \
             (id, workspace_id, memory_store_id, memory_id, version, path, operation, \
              content, content_size_bytes, content_sha256) \
             VALUES ($1, $2, $3, $4, $5, $6, 'modified', $7, $8, $9)",
        )
        .bind(version_id)
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .bind(new_version)
        .bind(&new_path)
        .bind(&new_content)
        .bind(size)
        .bind(&sha)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "memory.update",
            Some("memory"),
            Some(memory_id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn delete_memory_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        store_id: &str,
        memory_id: &str,
        version_id: &str,
        expected_content_sha256: Option<&str>,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<String, StoreError> {
        crate::work::check_session_memory_fence_tx(tx, workspace_id, fence).await?;
        ensure_store_active(tx, workspace_id, store_id).await?;
        let current = sqlx::query_as::<_, MemoryRow>(
            "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                    content_size_bytes, version, memory_version_id, created_at, updated_at \
             FROM memories \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if let Some(expected) = expected_content_sha256
            && expected != current.content_sha256
        {
            return Err(StoreError::MemoryPreconditionFailed);
        }
        sqlx::query(
            "DELETE FROM memories WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .execute(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO memory_versions \
             (id, workspace_id, memory_store_id, memory_id, version, path, operation) \
             VALUES ($1, $2, $3, $4, $5, $6, 'deleted')",
        )
        .bind(version_id)
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .bind(current.version + 1)
        .bind(&current.path)
        .execute(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "memory.delete",
            Some("memory"),
            Some(memory_id),
            "success",
            None,
        )
        .await?;
        Ok(memory_id.to_owned())
    }

    pub(super) async fn redact_memory_version_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        store_id: &str,
        version_id: &str,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryVersionRow, StoreError> {
        crate::work::check_session_memory_fence_tx(tx, workspace_id, fence).await?;
        let row = sqlx::query_as::<_, MemoryVersionRow>(
            "UPDATE memory_versions \
             SET path = NULL, content = NULL, content_size_bytes = NULL, content_sha256 = NULL, \
                 redacted_at = COALESCE(redacted_at, now()) \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3 \
             RETURNING id, workspace_id, memory_store_id, memory_id, version, path, operation, \
                       content, content_size_bytes, content_sha256, created_at, redacted_at",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(version_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "memory_version.redact",
            Some("memory_version"),
            Some(version_id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }
}
