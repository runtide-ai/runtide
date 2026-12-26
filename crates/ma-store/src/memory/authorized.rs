// SPDX-License-Identifier: Apache-2.0

//! User-facing memory store, memory, and version operations authorized by the
//! shared policy provider and compiled `AccessScope` SQL predicate.

use ma_domain::authorization::{Action, ResourceType};
use serde_json::Value;
use time::OffsetDateTime;

use super::queries;
use super::{MemoryRow, MemoryStoreRow, MemoryStoreUpdate, MemoryVersionRow};
use crate::Store;
use crate::StoreError;
use crate::resource_access::ResourceAccess;
use crate::work::SessionFence;

impl Store {
    /// Lists memory stores under the caller's compiled `memory_store` `view` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_list_memory_stores(
        &self,
        access: &ResourceAccess<'_>,
        include_archived: bool,
        after_id: Option<&str>,
        created_gte: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        limit: i64,
        audit_details: Option<&Value>,
    ) -> Result<Vec<MemoryStoreRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_list(access, ResourceType::MemoryStore)
            .await?;
        let scope = gate.scope().clone();
        let rows = queries::list_memory_stores_scoped(
            &mut gate.tx,
            workspace_id,
            &scope,
            include_archived,
            after_id,
            created_gte,
            created_lte,
            limit,
        )
        .await?;
        let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
        gate.commit_listed(self, access, &ids, audit_details)
            .await?;
        Ok(rows)
    }

    /// Fetches one memory store under the caller's compiled `view` scope.
    pub async fn authorized_get_memory_store(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::View,
                false,
            )
            .await?;
        let scope = gate.scope().clone();
        let row = queries::fetch_memory_store(&mut gate.tx, workspace_id, store_id, Some(&scope))
            .await?
            .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Updates a memory store under the caller's compiled `edit` scope.
    pub async fn authorized_update_memory_store(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        update: MemoryStoreUpdate,
    ) -> Result<MemoryStoreRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .update_memory_store_tx(&mut gate.tx, workspace_id, store_id, update, access.actor)
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Archives a memory store and revokes active grants in the same transaction.
    pub async fn authorized_archive_memory_store(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
    ) -> Result<MemoryStoreRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .archive_memory_store_tx(
                &mut gate.tx,
                workspace_id,
                store_id,
                access.actor,
                Some(access.subject.primary.subject_id.as_str()),
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Deletes a memory store and revokes active grants in the same transaction.
    pub async fn authorized_delete_memory_store(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
    ) -> Result<String, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Delete,
                true,
            )
            .await?;
        let id = self
            .delete_memory_store_tx(
                &mut gate.tx,
                workspace_id,
                store_id,
                access.actor,
                Some(access.subject.primary.subject_id.as_str()),
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(id)
    }

    /// Creates a memory under the store's compiled `use` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_create_memory(
        &self,
        access: &ResourceAccess<'_>,
        id: &str,
        version_id: &str,
        store_id: &str,
        path: &str,
        content: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Use,
                true,
            )
            .await?;
        let row = self
            .create_memory_tx(
                &mut gate.tx,
                id,
                version_id,
                workspace_id,
                store_id,
                path,
                content,
                access.actor,
                fence,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Lists memories under the store's compiled `view` scope.
    pub async fn authorized_list_memories(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        path_prefix: Option<&str>,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<MemoryRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::View,
                false,
            )
            .await?;
        gate.ensure_exists().await?;
        let rows = queries::list_memories_conn(
            &mut gate.tx,
            workspace_id,
            store_id,
            path_prefix,
            after_id,
            limit,
        )
        .await?;
        gate.commit_allowed(self, access).await?;
        Ok(rows)
    }

    /// Fetches a memory under the store's compiled `view` scope.
    pub async fn authorized_get_memory(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        memory_id: &str,
    ) -> Result<MemoryRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::View,
                false,
            )
            .await?;
        gate.ensure_exists().await?;
        let row = queries::get_memory_conn(&mut gate.tx, workspace_id, store_id, memory_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Updates a memory under the store's compiled `edit` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_update_memory(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        memory_id: &str,
        version_id: &str,
        content: Option<String>,
        path: Option<String>,
        precondition: Option<String>,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .update_memory_tx(
                &mut gate.tx,
                workspace_id,
                store_id,
                memory_id,
                version_id,
                content,
                path,
                precondition,
                access.actor,
                fence,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Deletes a memory under the store's compiled `delete` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_delete_memory(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        memory_id: &str,
        version_id: &str,
        expected_content_sha256: Option<&str>,
        fence: Option<&SessionFence>,
    ) -> Result<String, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Delete,
                true,
            )
            .await?;
        let id = self
            .delete_memory_tx(
                &mut gate.tx,
                workspace_id,
                store_id,
                memory_id,
                version_id,
                expected_content_sha256,
                access.actor,
                fence,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(id)
    }

    /// Lists memory versions under the store's compiled `view` scope.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_list_memory_versions(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        memory_id: Option<&str>,
        after_id: Option<&str>,
        created_gte: Option<OffsetDateTime>,
        created_lte: Option<OffsetDateTime>,
        limit: i64,
    ) -> Result<Vec<MemoryVersionRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::View,
                false,
            )
            .await?;
        gate.ensure_exists().await?;
        let rows = queries::list_memory_versions_conn(
            &mut gate.tx,
            workspace_id,
            store_id,
            memory_id,
            after_id,
            created_gte,
            created_lte,
            limit,
        )
        .await?;
        gate.commit_allowed(self, access).await?;
        Ok(rows)
    }

    /// Fetches a memory version under the store's compiled `view` scope.
    pub async fn authorized_get_memory_version(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        version_id: &str,
    ) -> Result<MemoryVersionRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::View,
                false,
            )
            .await?;
        gate.ensure_exists().await?;
        let row =
            queries::get_memory_version_conn(&mut gate.tx, workspace_id, store_id, version_id)
                .await?
                .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Redacts a memory version under the store's compiled `edit` scope.
    pub async fn authorized_redact_memory_version(
        &self,
        access: &ResourceAccess<'_>,
        store_id: &str,
        version_id: &str,
        fence: Option<&SessionFence>,
    ) -> Result<MemoryVersionRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::MemoryStore,
                store_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .redact_memory_version_tx(
                &mut gate.tx,
                workspace_id,
                store_id,
                version_id,
                access.actor,
                fence,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }
}
