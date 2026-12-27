// SPDX-License-Identifier: Apache-2.0

//! User-facing dream operations authorized by the shared policy provider and
//! compiled `AccessScope` SQL predicate.

use ma_domain::authorization::{AccessScope, Action, ResourceType};
use serde_json::Value;
use sqlx::{Postgres, QueryBuilder, Transaction};
use time::OffsetDateTime;

use super::queries;
use super::{DreamListFilters, DreamRow, NewDream};
use crate::Store;
use crate::StoreError;
use crate::attribution::ResourceAttribution;
use crate::authorization::{ResourceTarget, push_access_scope, push_resource_id_filter};
use crate::resource_access::ResourceAccess;
use crate::resource_access::resource_authorization::{PointAuth, authorize_point_tx};
use crate::resource_gate::resource_access_exists;

async fn validate_dream_input_ref_tx(
    tx: &mut Transaction<'_, Postgres>,
    scope: &AccessScope,
    workspace_id: &str,
    resource_type: ResourceType,
    resource_id: &str,
) -> Result<(), StoreError> {
    match resource_type {
        ResourceType::MemoryStore => {
            let target = ResourceTarget::for_table("m", ResourceType::MemoryStore)?;
            let mut builder = QueryBuilder::<Postgres>::new(
                "SELECT m.archived_at FROM memory_stores m WHERE m.workspace_id = ",
            );
            builder.push_bind(workspace_id);
            builder.push(" AND ");
            push_access_scope(&mut builder, scope, &target)?;
            builder.push(" AND ");
            push_resource_id_filter(&mut builder, &target, resource_id);
            let archived_at = builder
                .build_query_scalar::<Option<OffsetDateTime>>()
                .fetch_optional(&mut **tx)
                .await?
                .ok_or(StoreError::NotFound)?;
            if archived_at.is_some() {
                return Err(StoreError::Invalid(format!(
                    "memory store {resource_id} is archived"
                )));
            }
            Ok(())
        }
        ResourceType::Session => {
            if !resource_access_exists(tx, scope, workspace_id, resource_type, resource_id).await? {
                return Err(StoreError::NotFound);
            }
            Ok(())
        }
        other => Err(StoreError::Invalid(format!(
            "unsupported dream input resource type {}",
            other.as_str()
        ))),
    }
}

impl Store {
    /// Authorizes each referenced input in its own committed transaction first
    /// so later input validation cannot roll back earlier mandatory allow
    /// audits, then re-authorizes/validates every input and inserts the pending
    /// dream in one transaction.
    ///
    /// Invisible inputs return `NotFound` (404), visible inputs lacking `view`
    /// commit their deny audit and return `Forbidden` (403), and archived
    /// memory stores return `Invalid` (400) without creating a dream.
    pub async fn authorized_create_dream(
        &self,
        access: &ResourceAccess<'_>,
        id: &str,
        input: &NewDream,
        input_refs: &[(ResourceType, &str)],
        attribution: impl Into<ResourceAttribution>,
    ) -> Result<DreamRow, StoreError> {
        self.preflight_dream_input_audits(access, input_refs)
            .await?;
        let attribution = attribution.into();
        let workspace_id = access.subject.workspace_id.as_str();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let mut authorized_inputs = Vec::with_capacity(input_refs.len());
        for &(resource_type, resource_id) in input_refs {
            match authorize_point_tx(
                self,
                &mut tx,
                access,
                resource_type,
                resource_id,
                Action::View,
                false,
            )
            .await?
            {
                PointAuth::Allow(auth) => {
                    authorized_inputs.push((resource_type, resource_id, auth))
                }
                PointAuth::NotFound => return Err(StoreError::NotFound),
                PointAuth::Denied(error) => {
                    tx.commit().await?;
                    return Err(error);
                }
            }
        }
        for (resource_type, resource_id, auth) in &authorized_inputs {
            validate_dream_input_ref_tx(
                &mut tx,
                &auth.scope,
                workspace_id,
                *resource_type,
                resource_id,
            )
            .await?;
        }
        let row = self
            .create_dream_tx(&mut tx, id, workspace_id, input, &attribution)
            .await?;
        tx.commit().await?;
        Ok(row)
    }

    async fn preflight_dream_input_audits(
        &self,
        access: &ResourceAccess<'_>,
        input_refs: &[(ResourceType, &str)],
    ) -> Result<(), StoreError> {
        for &(resource_type, resource_id) in input_refs {
            let mut gate = self
                .begin_authorized_point(access, resource_type, resource_id, Action::View, false)
                .await?;
            gate.ensure_exists().await?;
            gate.commit_allowed(self, access).await?;
        }
        Ok(())
    }

    /// Lists dreams under the caller's compiled `dream` `view` scope.
    pub async fn authorized_list_dreams(
        &self,
        access: &ResourceAccess<'_>,
        filters: &DreamListFilters,
        limit: i64,
        audit_details: Option<&Value>,
    ) -> Result<Vec<DreamRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_list(access, ResourceType::Dream)
            .await?;
        let scope = gate.scope().clone();
        let rows =
            queries::list_dreams_scoped(&mut gate.tx, workspace_id, filters, limit, &scope).await?;
        let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
        gate.commit_listed(self, access, &ids, audit_details)
            .await?;
        Ok(rows)
    }

    /// Fetches one dream under the caller's compiled `dream` `view` scope.
    pub async fn authorized_get_dream(
        &self,
        access: &ResourceAccess<'_>,
        dream_id: &str,
    ) -> Result<DreamRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Dream, dream_id, Action::View, false)
            .await?;
        let scope = gate.scope().clone();
        let row = queries::fetch_dream(&mut gate.tx, workspace_id, dream_id, Some(&scope))
            .await?
            .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Cancels a dream under the caller's compiled `dream` `use` scope.
    pub async fn authorized_cancel_dream(
        &self,
        access: &ResourceAccess<'_>,
        dream_id: &str,
    ) -> Result<DreamRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Dream, dream_id, Action::Use, true)
            .await?;
        let row = self
            .cancel_dream_tx(&mut gate.tx, workspace_id, dream_id, access.actor)
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Archives a dream and revokes active grants in the same transaction.
    pub async fn authorized_archive_dream(
        &self,
        access: &ResourceAccess<'_>,
        dream_id: &str,
    ) -> Result<DreamRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(access, ResourceType::Dream, dream_id, Action::Edit, true)
            .await?;
        let row = self
            .archive_dream_tx(
                &mut gate.tx,
                workspace_id,
                dream_id,
                access.actor,
                Some(access.subject.primary.subject_id.as_str()),
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }
}
