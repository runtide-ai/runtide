// SPDX-License-Identifier: Apache-2.0

//! Memory stores, memories, and immutable memory version history.

use serde_json::{Map, Value};
use sqlx::FromRow;
use time::OffsetDateTime;

use crate::attribution::ResourceAttribution;
use crate::memory_tx::insert_memory_store;
use crate::work::SessionFence;
use crate::{Store, StoreError};

mod authorized;
mod queries;
mod tx_ops;

pub(crate) const MEMORY_STORE_COLUMNS: &str = "id, workspace_id, name, description, metadata, \
    archived_at, created_at, updated_at";
pub(crate) const MEMORY_COLUMNS: &str = "id, workspace_id, memory_store_id, path, content, \
    content_sha256, content_size_bytes, version, memory_version_id, created_at, updated_at";
pub(crate) const MEMORY_VERSION_COLUMNS: &str = "id, workspace_id, memory_store_id, memory_id, \
    version, path, operation, content, content_size_bytes, content_sha256, created_at, \
    redacted_at";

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
        actor: impl Into<ResourceAttribution>,
    ) -> Result<MemoryStoreRow, StoreError> {
        let attribution = actor.into();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = insert_memory_store(
            self,
            &mut tx,
            id,
            workspace_id,
            name,
            description,
            metadata,
            &attribution,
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
        queries::fetch_memory_store(&mut conn, workspace_id, id, None)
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
        queries::list_memory_stores_scoped(
            &mut conn,
            workspace_id,
            &ma_domain::authorization::AccessScope::All,
            include_archived,
            after_id,
            created_gte,
            created_lte,
            limit,
        )
        .await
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
        let row = self
            .update_memory_store_tx(&mut tx, workspace_id, id, update, actor)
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
        let row = self
            .archive_memory_store_tx(&mut tx, workspace_id, id, actor, None)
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
        let id = self
            .delete_memory_store_tx(&mut tx, workspace_id, id, actor, None)
            .await?;
        tx.commit().await?;
        Ok(id)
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
        let row = self
            .create_memory_tx(
                &mut tx,
                id,
                version_id,
                workspace_id,
                store_id,
                path,
                content,
                actor,
                fence,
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
        queries::get_memory_conn(&mut conn, workspace_id, store_id, memory_id)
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
        let _ = self.get_memory_store(workspace_id, store_id).await?;
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::list_memories_conn(
            &mut conn,
            workspace_id,
            store_id,
            path_prefix,
            after_id,
            limit,
        )
        .await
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
        let row = self
            .update_memory_tx(
                &mut tx,
                workspace_id,
                store_id,
                memory_id,
                version_id,
                content,
                path,
                precondition,
                actor,
                fence,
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
        let id = self
            .delete_memory_tx(
                &mut tx,
                workspace_id,
                store_id,
                memory_id,
                version_id,
                expected_content_sha256,
                actor,
                fence,
            )
            .await?;
        tx.commit().await?;
        Ok(id)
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
        queries::list_memory_versions_conn(
            &mut conn,
            workspace_id,
            store_id,
            memory_id,
            after_id,
            created_gte,
            created_lte,
            limit,
        )
        .await
    }

    /// Fetches one memory version.
    pub async fn get_memory_version(
        &self,
        workspace_id: &str,
        store_id: &str,
        version_id: &str,
    ) -> Result<MemoryVersionRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::get_memory_version_conn(&mut conn, workspace_id, store_id, version_id)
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
        let row = self
            .redact_memory_version_tx(&mut tx, workspace_id, store_id, version_id, actor, fence)
            .await?;
        tx.commit().await?;
        Ok(row)
    }
}
