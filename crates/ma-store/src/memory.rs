// SPDX-License-Identifier: Apache-2.0

//! Memory stores, memories, and immutable memory version history.

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use sqlx::FromRow;
use time::OffsetDateTime;

use crate::work::SessionFence;
use crate::{Store, StoreError};

/// Stored memory store.
#[derive(Debug, Clone, FromRow)]
pub struct MemoryStoreRow {
    /// Store identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Store name.
    pub name: String,
    /// Description.
    pub description: String,
    /// Free-form metadata.
    pub metadata: Value,
    /// Archive timestamp.
    pub archived_at: Option<OffsetDateTime>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Stored memory.
#[derive(Debug, Clone, FromRow)]
pub struct MemoryRow {
    /// Memory identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Parent store identifier.
    pub memory_store_id: String,
    /// Memory path.
    pub path: String,
    /// UTF-8 content.
    pub content: String,
    /// SHA-256 of the content.
    pub content_sha256: String,
    /// Content size in bytes.
    pub content_size_bytes: i32,
    /// Current version number.
    pub version: i32,
    /// Identifier of the current version row.
    pub memory_version_id: String,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Stored memory version.
#[derive(Debug, Clone, FromRow)]
pub struct MemoryVersionRow {
    /// Version identifier.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Parent store identifier.
    pub memory_store_id: String,
    /// Memory identifier.
    pub memory_id: String,
    /// Version number.
    pub version: i32,
    /// Path at this version; null after redaction.
    pub path: Option<String>,
    /// Operation: `created`, `modified`, or `deleted`.
    pub operation: String,
    /// Content, if not deleted or redacted.
    pub content: Option<String>,
    /// Content size in bytes.
    pub content_size_bytes: Option<i32>,
    /// Content SHA-256.
    pub content_sha256: Option<String>,
    /// Creation timestamp.
    pub created_at: OffsetDateTime,
    /// Redaction timestamp.
    pub redacted_at: Option<OffsetDateTime>,
}

/// Mutable memory-store fields.
#[derive(Debug, Clone, Default)]
pub struct MemoryStoreUpdate {
    /// New name.
    pub name: Option<String>,
    /// New description.
    pub description: Option<String>,
    /// New metadata.
    pub metadata: Option<Map<String, Value>>,
}

fn content_sha256(content: &str) -> String {
    hex::encode(Sha256::digest(content.as_bytes()))
}

fn content_size(content: &str) -> Result<i32, StoreError> {
    i32::try_from(content.len()).map_err(|_| StoreError::Invalid("content is too large".to_owned()))
}

fn map_path_conflict(error: sqlx::Error) -> StoreError {
    if let sqlx::Error::Database(database_error) = &error
        && database_error.code().as_deref() == Some("23505")
    {
        return StoreError::MemoryPathConflict;
    }
    StoreError::Database(error)
}

impl Store {
    /// Creates a memory store.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_memory_store(
        &self,
        id: &str,
        workspace_id: &str,
        name: &str,
        description: &str,
        metadata: &Value,
        actor: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        if metadata.as_object().is_some_and(|object| object.len() > 16) {
            return Err(StoreError::Invalid(
                "metadata must contain at most 16 pairs".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, MemoryStoreRow>(
            "INSERT INTO memory_stores (id, workspace_id, name, description, metadata) \
             VALUES ($1, $2, $3, $4, $5) \
             RETURNING id, workspace_id, name, description, metadata, archived_at, \
                       created_at, updated_at",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(name)
        .bind(description)
        .bind(metadata)
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "memory_store.create",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches a memory store.
    pub async fn get_memory_store(
        &self,
        workspace_id: &str,
        id: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, MemoryStoreRow>(
            "SELECT id, workspace_id, name, description, metadata, archived_at, \
                    created_at, updated_at \
             FROM memory_stores WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists memory stores ordered by identifier.
    pub async fn list_memory_stores(
        &self,
        workspace_id: &str,
        include_archived: bool,
        after_id: Option<&str>,
        created_gte: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<MemoryStoreRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, MemoryStoreRow>(
            "SELECT id, workspace_id, name, description, metadata, archived_at, \
                    created_at, updated_at \
             FROM memory_stores \
             WHERE workspace_id = $1 \
               AND ($2 OR archived_at IS NULL) \
               AND ($3::text IS NULL OR id < $3) \
               AND ($4::timestamptz IS NULL OR created_at >= $4) \
               AND ($5::timestamptz IS NULL OR created_at <= $5) \
             ORDER BY id DESC LIMIT $6",
        )
        .bind(workspace_id)
        .bind(include_archived)
        .bind(after_id)
        .bind(created_gte)
        .bind(created_lte)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Updates a memory store.
    pub async fn update_memory_store(
        &self,
        workspace_id: &str,
        id: &str,
        update: MemoryStoreUpdate,
        actor: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let current = self.lock_memory_store(&mut tx, workspace_id, id).await?;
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
        .fetch_one(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "memory_store.update",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Archives a memory store.
    pub async fn archive_memory_store(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, MemoryStoreRow>(
            "UPDATE memory_stores \
             SET archived_at = COALESCE(archived_at, now()), updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 \
             RETURNING id, workspace_id, name, description, metadata, archived_at, \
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
            "memory_store.archive",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Deletes a memory store permanently.
    pub async fn delete_memory_store(
        &self,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<String, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let deleted: Option<String> = sqlx::query_scalar(
            "DELETE FROM memory_stores WHERE workspace_id = $1 AND id = $2 RETURNING id",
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
            "memory_store.delete",
            Some("memory_store"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(id.to_owned())
    }

    /// Creates a memory and its initial version.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_memory(
        &self,
        id: &str,
        version_id: &str,
        workspace_id: &str,
        store_id: &str,
        path: &str,
        content: &str,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::work::check_session_memory_fence_tx(&mut tx, workspace_id, fence).await?;
        self.ensure_store_active(&mut tx, workspace_id, store_id)
            .await?;
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT id FROM memories \
             WHERE memory_store_id = $1 \
               AND (lower(path) = lower($2) \
                    OR left(lower(path), length(lower($2)) + 1) = lower($2) || '/' \
                    OR left(lower($2), length(lower(path)) + 1) = lower(path) || '/') \
             LIMIT 1",
        )
        .bind(store_id)
        .bind(path)
        .fetch_optional(&mut *tx)
        .await?;
        if existing.is_some() {
            return Err(StoreError::MemoryPathConflict);
        }
        let sha = content_sha256(content);
        let size = content_size(content)?;
        let row = sqlx::query_as::<_, MemoryRow>(
            "INSERT INTO memories \
             (id, workspace_id, memory_store_id, path, content, content_sha256, \
              content_size_bytes, version, memory_version_id) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8) \
             RETURNING id, workspace_id, memory_store_id, path, content, content_sha256, \
                       content_size_bytes, version, memory_version_id, created_at, updated_at",
        )
        .bind(id)
        .bind(workspace_id)
        .bind(store_id)
        .bind(path)
        .bind(content)
        .bind(&sha)
        .bind(size)
        .bind(version_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_path_conflict)?;
        sqlx::query(
            "INSERT INTO memory_versions \
             (id, workspace_id, memory_store_id, memory_id, version, path, operation, \
              content, content_size_bytes, content_sha256) \
             VALUES ($1, $2, $3, $4, 1, $5, 'created', $6, $7, $8)",
        )
        .bind(version_id)
        .bind(workspace_id)
        .bind(store_id)
        .bind(id)
        .bind(path)
        .bind(content)
        .bind(size)
        .bind(&sha)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "memory.create",
            Some("memory"),
            Some(id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches a memory.
    pub async fn get_memory(
        &self,
        workspace_id: &str,
        store_id: &str,
        memory_id: &str,
    ) -> Result<MemoryRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, MemoryRow>(
            "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                    content_size_bytes, version, memory_version_id, created_at, updated_at \
             FROM memories WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Lists memories in a store.
    pub async fn list_memories(
        &self,
        workspace_id: &str,
        store_id: &str,
        path_prefix: Option<&str>,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<MemoryRow>, StoreError> {
        let store = self.get_memory_store(workspace_id, store_id).await?;
        let _ = store;
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, MemoryRow>(
            "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                    content_size_bytes, version, memory_version_id, created_at, updated_at \
             FROM memories \
             WHERE workspace_id = $1 AND memory_store_id = $2 \
               AND ($3::text IS NULL OR starts_with(path, $3)) \
               AND ($4::text IS NULL OR id > $4) \
             ORDER BY id ASC LIMIT $5",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(path_prefix)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Updates a memory, applying an optional SHA-256 precondition.
    #[allow(clippy::too_many_arguments)]
    pub async fn update_memory(
        &self,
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
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::work::check_session_memory_fence_tx(&mut tx, workspace_id, fence).await?;
        self.ensure_store_active(&mut tx, workspace_id, store_id)
            .await?;
        let current = sqlx::query_as::<_, MemoryRow>(
            "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                    content_size_bytes, version, memory_version_id, created_at, updated_at \
             FROM memories \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        let new_content = content.unwrap_or_else(|| current.content.clone());
        let new_path = path.unwrap_or_else(|| current.path.clone());
        if let Some(expected) = precondition
            && expected != current.content_sha256
        {
            if new_content == current.content && new_path == current.path {
                tx.commit().await?;
                return Ok(current);
            }
            return Err(StoreError::MemoryPreconditionFailed);
        }
        if new_content == current.content && new_path == current.path {
            tx.commit().await?;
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
            .fetch_optional(&mut *tx)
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
        .fetch_one(&mut *tx)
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
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "memory.update",
            Some("memory"),
            Some(memory_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Deletes a memory and records a `deleted` version.
    #[allow(clippy::too_many_arguments)]
    pub async fn delete_memory(
        &self,
        workspace_id: &str,
        store_id: &str,
        memory_id: &str,
        version_id: &str,
        expected_content_sha256: Option<&str>,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<String, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::work::check_session_memory_fence_tx(&mut tx, workspace_id, fence).await?;
        self.ensure_store_active(&mut tx, workspace_id, store_id)
            .await?;
        let current = sqlx::query_as::<_, MemoryRow>(
            "SELECT id, workspace_id, memory_store_id, path, content, content_sha256, \
                    content_size_bytes, version, memory_version_id, created_at, updated_at \
             FROM memories \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .fetch_optional(&mut *tx)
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
        .execute(&mut *tx)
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
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "memory.delete",
            Some("memory"),
            Some(memory_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(memory_id.to_owned())
    }

    /// Lists memory versions ordered by identifier.
    #[allow(clippy::too_many_arguments)]
    pub async fn list_memory_versions(
        &self,
        workspace_id: &str,
        store_id: &str,
        memory_id: Option<&str>,
        after_id: Option<&str>,
        created_gte: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<MemoryVersionRow>, StoreError> {
        let _ = self.get_memory_store(workspace_id, store_id).await?;
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, MemoryVersionRow>(
            "SELECT id, workspace_id, memory_store_id, memory_id, version, path, operation, \
                    content, content_size_bytes, content_sha256, created_at, redacted_at \
             FROM memory_versions \
             WHERE workspace_id = $1 AND memory_store_id = $2 \
               AND ($3::text IS NULL OR memory_id = $3) \
               AND ($4::text IS NULL OR id < $4) \
               AND ($5::timestamptz IS NULL OR created_at >= $5) \
               AND ($6::timestamptz IS NULL OR created_at <= $6) \
             ORDER BY id DESC LIMIT $7",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(memory_id)
        .bind(after_id)
        .bind(created_gte)
        .bind(created_lte)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Fetches one memory version.
    pub async fn get_memory_version(
        &self,
        workspace_id: &str,
        store_id: &str,
        version_id: &str,
    ) -> Result<MemoryVersionRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, MemoryVersionRow>(
            "SELECT id, workspace_id, memory_store_id, memory_id, version, path, operation, \
                    content, content_size_bytes, content_sha256, created_at, redacted_at \
             FROM memory_versions \
             WHERE workspace_id = $1 AND memory_store_id = $2 AND id = $3",
        )
        .bind(workspace_id)
        .bind(store_id)
        .bind(version_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Redacts the content of a memory version.
    pub async fn redact_memory_version(
        &self,
        workspace_id: &str,
        store_id: &str,
        version_id: &str,
        actor: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryVersionRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::work::check_session_memory_fence_tx(&mut tx, workspace_id, fence).await?;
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
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "memory_version.redact",
            Some("memory_version"),
            Some(version_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    async fn lock_memory_store(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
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

    async fn ensure_store_active(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        workspace_id: &str,
        store_id: &str,
    ) -> Result<(), StoreError> {
        let archived_at: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM memory_stores \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(store_id)
        .fetch_optional(&mut **tx)
        .await?;
        match archived_at {
            None => Err(StoreError::NotFound),
            Some(Some(_)) => Err(StoreError::Conflict("memory store is archived".to_owned())),
            Some(None) => Ok(()),
        }
    }
}
