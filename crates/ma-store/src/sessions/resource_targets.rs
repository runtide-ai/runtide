// SPDX-License-Identifier: Apache-2.0

//! Session mount target authorization and attachment visibility scopes.
//!
//! Creating a session with resources or attaching a resource validates the
//! caller's action on each file or memory-store target inside the mutation
//! transaction: file and read-only memory mounts require `view`, writable
//! memory mounts require `use`. Session resource lists and reads filter file
//! and memory-store attachments by the caller's independent target `view`
//! scope so sharing a session never shares its attached resources.

use ma_domain::authorization::{
    Action, BuiltinPolicyProvider, ListAccess, PolicyProvider, ResourceType,
};
use serde_json::Value;
use sqlx::{Postgres, QueryBuilder, Transaction};

use super::{NewSession, SessionResourceInput, SessionResourceRow, StoreError};
use crate::Store;
use crate::attribution::ResourceAttribution;
use crate::authorization::{ResourceTarget, push_access_scope};
use crate::kms::Kms;
use crate::resource_access::ResourceAccess;
use crate::resource_access::resource_authorization::{PointAuth, authorize_point_tx};
use crate::resource_audit::{append_list_audit, append_point_allow_audit};
use crate::resource_gate::resource_access_exists;

/// Result of authorizing one or more mount targets inside a transaction.
pub(crate) enum ResourceTargetAuth {
    /// Every target is visible and permits the required action.
    Allow,
    /// A target is absent or invisible; the caller receives 404.
    NotFound,
    /// A visible target lacks the required action; deny audit is in the tx.
    Denied(StoreError),
}

fn resource_target(resource: &SessionResourceInput) -> Option<(ResourceType, &str, Action)> {
    match resource.kind.as_str() {
        "file" => resource
            .file_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .map(|id| (ResourceType::File, id, Action::View)),
        "memory_store" => resource
            .memory_store_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .map(|id| {
                // Existing `SessionResourceParams` semantics default a memory
                // mount to `read_write`; only explicit `read_only` needs `view`.
                let action = if resource.access.as_deref() == Some("read_only") {
                    Action::View
                } else {
                    Action::Use
                };
                (ResourceType::MemoryStore, id, action)
            }),
        _ => None,
    }
}

/// Authorizes one target resource inside `tx`, writing grant/override/
/// break-glass allow audit rows in the transaction and visible deny audit rows
/// for denied actions.
pub(super) async fn authorize_resource_target_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    resource_type: ResourceType,
    resource_id: &str,
    action: Action,
) -> Result<ResourceTargetAuth, StoreError> {
    authorize_resource_target_with_audit(
        store,
        tx,
        access,
        resource_type,
        resource_id,
        action,
        true,
    )
    .await
}

/// Authorizes one target resource inside `tx` without writing grant allow
/// audits; used after an audit preflight has already committed them.
async fn authorize_resource_target_without_audit_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    resource_type: ResourceType,
    resource_id: &str,
    action: Action,
) -> Result<ResourceTargetAuth, StoreError> {
    authorize_resource_target_with_audit(
        store,
        tx,
        access,
        resource_type,
        resource_id,
        action,
        false,
    )
    .await
}

async fn authorize_resource_target_with_audit(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    access: &ResourceAccess<'_>,
    resource_type: ResourceType,
    resource_id: &str,
    action: Action,
    audit_allow: bool,
) -> Result<ResourceTargetAuth, StoreError> {
    let workspace_id = access.subject.workspace_id.as_str();
    match authorize_point_tx(store, tx, access, resource_type, resource_id, action, false).await? {
        PointAuth::Allow(auth) => {
            if !resource_access_exists(tx, &auth.scope, workspace_id, resource_type, resource_id)
                .await?
            {
                return Ok(ResourceTargetAuth::NotFound);
            }
            if audit_allow {
                append_point_allow_audit(store, tx, access, &auth, action).await?;
            }
            Ok(ResourceTargetAuth::Allow)
        }
        PointAuth::NotFound => Ok(ResourceTargetAuth::NotFound),
        PointAuth::Denied(error) => Ok(ResourceTargetAuth::Denied(error)),
    }
}

impl Store {
    async fn authorize_session_resource_targets_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        access: &ResourceAccess<'_>,
        resources: &[SessionResourceInput],
        audit_allows: bool,
    ) -> Result<ResourceTargetAuth, StoreError> {
        for resource in resources {
            let Some((resource_type, resource_id, action)) = resource_target(resource) else {
                continue;
            };
            let result = if audit_allows {
                authorize_resource_target_tx(self, tx, access, resource_type, resource_id, action)
                    .await?
            } else {
                authorize_resource_target_without_audit_tx(
                    self,
                    tx,
                    access,
                    resource_type,
                    resource_id,
                    action,
                )
                .await?
            };
            match result {
                ResourceTargetAuth::Allow => {}
                other => return Ok(other),
            }
        }
        Ok(ResourceTargetAuth::Allow)
    }

    /// Authorizes every file/memory-store target of a session or deployment
    /// mutation inside the caller's transaction.
    pub(crate) async fn authorize_session_resource_targets_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        access: &ResourceAccess<'_>,
        resources: &[SessionResourceInput],
    ) -> Result<ResourceTargetAuth, StoreError> {
        self.authorize_session_resource_targets_in_tx(tx, access, resources, true)
            .await
    }

    /// Re-authorizes every file/memory-store target inside the mutation
    /// transaction without duplicating allow audits already committed by
    /// [`Self::authorized_preflight_session_resource_targets`].
    pub(crate) async fn reauthorize_session_resource_targets_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        access: &ResourceAccess<'_>,
        resources: &[SessionResourceInput],
    ) -> Result<ResourceTargetAuth, StoreError> {
        self.authorize_session_resource_targets_in_tx(tx, access, resources, false)
            .await
    }

    /// Commits target authorization audits before a deployment validation or
    /// mutation transaction so later failures cannot roll those audits back.
    pub(crate) async fn authorized_preflight_session_resource_targets(
        &self,
        access: &ResourceAccess<'_>,
        resources: &[SessionResourceInput],
    ) -> Result<(), StoreError> {
        if resources.is_empty() {
            return Ok(());
        }
        let workspace_id = access.subject.workspace_id.as_str();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        match self
            .authorize_session_resource_targets_tx(&mut tx, access, resources)
            .await?
        {
            ResourceTargetAuth::Allow => {
                tx.commit().await?;
                Ok(())
            }
            ResourceTargetAuth::NotFound => Err(StoreError::NotFound),
            ResourceTargetAuth::Denied(error) => {
                tx.commit().await?;
                Err(error)
            }
        }
    }

    /// Creates a session after authorizing every attached file and memory-store
    /// target for the calling subject.
    pub async fn authorized_create_session_with_admission<F>(
        &self,
        access: &ResourceAccess<'_>,
        input: &NewSession,
        kms: &dyn Kms,
        actor: impl Into<ResourceAttribution>,
        validate_multiagent: F,
    ) -> Result<super::SessionRow, StoreError>
    where
        F: Fn(&str, i32, &Value) -> Result<(), String>,
    {
        self.create_session_with_admission_inner(
            input,
            kms,
            actor,
            &validate_multiagent,
            Some(access),
        )
        .await
    }
}

/// Compiled independent target `view` scopes for session attachments.
pub(super) struct AttachmentViewScopes {
    file: ListAccess,
    store: ListAccess,
}

impl AttachmentViewScopes {
    /// Builds file and memory-store `view` scopes for the caller's profile.
    pub(super) fn for_access(access: &ResourceAccess<'_>) -> Self {
        let provider = BuiltinPolicyProvider::for_profile(access.profile);
        Self {
            file: provider.list_access(access.subject, ResourceType::File, Action::View),
            store: provider.list_access(access.subject, ResourceType::MemoryStore, Action::View),
        }
    }

    /// Pushes the per-attachment visibility condition on alias `sr`.
    ///
    /// `workspace_shared` keeps every attachment visible, preserving existing
    /// wire output. Owner-scoped profiles require independent target `view` for
    /// file and memory-store attachments; GitHub repository attachments carry
    /// no target privacy ACL and follow session visibility.
    pub(super) fn push_visibility<'args>(
        &'args self,
        builder: &mut QueryBuilder<'args, Postgres>,
        owner_scoped: bool,
        file_target: &'args ResourceTarget<'_>,
        store_target: &'args ResourceTarget<'_>,
    ) -> Result<(), StoreError> {
        if !owner_scoped {
            builder.push("TRUE");
            return Ok(());
        }
        builder.push(
            "(sr.type = 'github_repository' \
             OR (sr.type = 'file' AND sr.file_id IS NOT NULL AND EXISTS ( \
                 SELECT 1 FROM files f \
                 WHERE f.workspace_id = sr.workspace_id AND f.id = sr.file_id AND ",
        );
        push_access_scope(builder, &self.file.scope, file_target)?;
        builder.push(
            ")) OR (sr.type = 'memory_store' AND sr.memory_store_id IS NOT NULL AND EXISTS ( \
                 SELECT 1 FROM memory_stores m \
                 WHERE m.workspace_id = sr.workspace_id AND m.id = sr.memory_store_id AND ",
        );
        push_access_scope(builder, &self.store.scope, store_target)?;
        builder.push(")))");
        Ok(())
    }

    /// Appends grant/override/break-glass list audit rows for returned
    /// attachment targets, one per resource type.
    pub(super) async fn append_list_audits(
        &self,
        store: &Store,
        tx: &mut Transaction<'_, Postgres>,
        access: &ResourceAccess<'_>,
        rows: &[SessionResourceRow],
        details: Option<&Value>,
    ) -> Result<(), StoreError> {
        let mut file_ids: Vec<String> = Vec::new();
        let mut store_ids: Vec<String> = Vec::new();
        for row in rows {
            match row.kind.as_str() {
                "file" => {
                    if let Some(id) = &row.file_id
                        && !file_ids.contains(id)
                    {
                        file_ids.push(id.clone());
                    }
                }
                "memory_store" => {
                    if let Some(id) = &row.memory_store_id
                        && !store_ids.contains(id)
                    {
                        store_ids.push(id.clone());
                    }
                }
                _ => {}
            }
        }
        if !file_ids.is_empty() {
            append_list_audit(
                store,
                tx,
                access,
                &self.file,
                ResourceType::File,
                &file_ids,
                details,
            )
            .await?;
        }
        if !store_ids.is_empty() {
            append_list_audit(
                store,
                tx,
                access,
                &self.store,
                ResourceType::MemoryStore,
                &store_ids,
                details,
            )
            .await?;
        }
        Ok(())
    }
}
