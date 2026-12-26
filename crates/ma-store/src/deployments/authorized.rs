// SPDX-License-Identifier: Apache-2.0

//! User-facing deployment and deployment-run operations authorized by the
//! shared policy provider and compiled `AccessScope` SQL predicate. Deployment
//! runs inherit their parent deployment's visibility predicate.

use ma_domain::authorization::{Action, ResourceType};
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::queries;
use super::{
    DeploymentListFilters, DeploymentRow, DeploymentRunListFilters, DeploymentRunRow,
    DeploymentUpdate, NewDeployment,
};
use crate::Store;
use crate::StoreError;
use crate::attribution::ResourceAttribution;
use crate::kms::Kms;
use crate::resource_access::ResourceAccess;
use crate::sessions::{ResourceTargetAuth, SessionResourceInput};

async fn validate_deployment_resource_targets_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    targets: &[SessionResourceInput],
) -> Result<(), StoreError> {
    for resource in targets {
        match resource.kind.as_str() {
            "file" => {
                let file_id = resource
                    .file_id
                    .as_deref()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| StoreError::Invalid("file_id is required".to_owned()))?;
                let exists: Option<String> =
                    sqlx::query_scalar("SELECT id FROM files WHERE workspace_id = $1 AND id = $2")
                        .bind(workspace_id)
                        .bind(file_id)
                        .fetch_optional(&mut **tx)
                        .await?;
                if exists.is_none() {
                    return Err(StoreError::NotFound);
                }
            }
            "memory_store" => {
                let store_id = resource
                    .memory_store_id
                    .as_deref()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| StoreError::Invalid("memory_store_id is required".to_owned()))?;
                let archived_at: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
                    "SELECT archived_at FROM memory_stores WHERE workspace_id = $1 AND id = $2",
                )
                .bind(workspace_id)
                .bind(store_id)
                .fetch_optional(&mut **tx)
                .await?;
                match archived_at {
                    None => return Err(StoreError::NotFound),
                    Some(Some(_)) => {
                        return Err(StoreError::Invalid(format!(
                            "memory store {store_id} is archived"
                        )));
                    }
                    Some(None) => {}
                }
            }
            "github_repository" => {}
            other => {
                return Err(StoreError::Invalid(format!(
                    "resource type {other:?} is not supported"
                )));
            }
        }
    }
    Ok(())
}

impl Store {
    /// Commits target authorization audits in a preflight transaction, then
    /// atomically re-authorizes every configured file/memory-store target,
    /// checks that referenced memory stores are not archived, and creates the
    /// deployment in one transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn authorized_create_deployment(
        &self,
        access: &ResourceAccess<'_>,
        id: &str,
        input: &NewDeployment,
        resource_targets: &[SessionResourceInput],
        kms: &dyn Kms,
        attribution: impl Into<ResourceAttribution>,
    ) -> Result<DeploymentRow, StoreError> {
        let attribution = attribution.into();
        let workspace_id = access.subject.workspace_id.as_str();
        self.authorized_preflight_session_resource_targets(access, resource_targets)
            .await?;
        let dek = self.deployment_create_dek(workspace_id, input, kms).await?;
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        match self
            .reauthorize_session_resource_targets_tx(&mut tx, access, resource_targets)
            .await?
        {
            ResourceTargetAuth::Allow => {}
            ResourceTargetAuth::NotFound => return Err(StoreError::NotFound),
            ResourceTargetAuth::Denied(error) => {
                tx.commit().await?;
                return Err(error);
            }
        }
        validate_deployment_resource_targets_tx(&mut tx, workspace_id, resource_targets).await?;
        let row = self
            .create_deployment_tx(&mut tx, id, workspace_id, input, dek.as_ref(), &attribution)
            .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Lists deployments under the caller's compiled `deployment` `view` scope.
    pub async fn authorized_list_deployments(
        &self,
        access: &ResourceAccess<'_>,
        filters: &DeploymentListFilters,
        limit: i64,
        audit_details: Option<&Value>,
    ) -> Result<Vec<DeploymentRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_list(access, ResourceType::Deployment)
            .await?;
        let scope = gate.scope().clone();
        let rows =
            queries::list_deployments_scoped(&mut gate.tx, workspace_id, filters, limit, &scope)
                .await?;
        let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
        gate.commit_listed(self, access, &ids, audit_details)
            .await?;
        Ok(rows)
    }

    /// Fetches one deployment under the caller's compiled `view` scope.
    pub async fn authorized_get_deployment(
        &self,
        access: &ResourceAccess<'_>,
        deployment_id: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Deployment,
                deployment_id,
                Action::View,
                false,
            )
            .await?;
        let scope = gate.scope().clone();
        let row =
            queries::fetch_deployment(&mut gate.tx, workspace_id, deployment_id, Some(&scope))
                .await?
                .ok_or(StoreError::NotFound)?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Updates a deployment under the caller's compiled `edit` scope,
    /// authorizing and validating any replacement resource targets only after
    /// `edit` on `deployment_id` succeeds. Target allow audits are committed in
    /// a preflight transaction so later validation or update failures cannot
    /// roll them back.
    pub async fn authorized_update_deployment(
        &self,
        access: &ResourceAccess<'_>,
        deployment_id: &str,
        update: &DeploymentUpdate,
        resource_targets: &[SessionResourceInput],
        kms: &dyn Kms,
    ) -> Result<DeploymentRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let dek = self
            .deployment_update_dek(workspace_id, update, kms)
            .await?;
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Deployment,
                deployment_id,
                Action::Edit,
                true,
            )
            .await?;
        if !resource_targets.is_empty() {
            self.authorized_preflight_session_resource_targets(access, resource_targets)
                .await?;
            match self
                .reauthorize_session_resource_targets_tx(&mut gate.tx, access, resource_targets)
                .await?
            {
                ResourceTargetAuth::Allow => {}
                ResourceTargetAuth::NotFound => return Err(StoreError::NotFound),
                ResourceTargetAuth::Denied(error) => {
                    return Err(gate.commit_denied(error).await);
                }
            }
            validate_deployment_resource_targets_tx(&mut gate.tx, workspace_id, resource_targets)
                .await?;
        }
        let row = self
            .update_deployment_tx(
                &mut gate.tx,
                workspace_id,
                deployment_id,
                update,
                dek.as_ref(),
                access.actor,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Archives a deployment and revokes active grants in the same transaction.
    pub async fn authorized_archive_deployment(
        &self,
        access: &ResourceAccess<'_>,
        deployment_id: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Deployment,
                deployment_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .archive_deployment_tx(
                &mut gate.tx,
                workspace_id,
                deployment_id,
                access.actor,
                Some(access.subject.primary.subject_id.as_str()),
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Pauses a deployment under the caller's compiled `edit` scope.
    pub async fn authorized_pause_deployment(
        &self,
        access: &ResourceAccess<'_>,
        deployment_id: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Deployment,
                deployment_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .pause_deployment_tx(&mut gate.tx, workspace_id, deployment_id, access.actor)
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Unpauses a deployment under the caller's compiled `edit` scope.
    pub async fn authorized_unpause_deployment(
        &self,
        access: &ResourceAccess<'_>,
        deployment_id: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Deployment,
                deployment_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .unpause_deployment_tx(&mut gate.tx, workspace_id, deployment_id, access.actor)
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    /// Lists deployment runs under the parent deployments' compiled `view` scope.
    pub async fn authorized_list_deployment_runs(
        &self,
        access: &ResourceAccess<'_>,
        filters: &DeploymentRunListFilters,
        limit: i64,
        audit_details: Option<&Value>,
    ) -> Result<Vec<DeploymentRunRow>, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_list(access, ResourceType::Deployment)
            .await?;
        let scope = gate.scope().clone();
        let rows = queries::list_deployment_runs_scoped(
            &mut gate.tx,
            workspace_id,
            filters,
            limit,
            &scope,
        )
        .await?;
        let deployment_ids: Vec<String> =
            rows.iter().map(|row| row.deployment_id.clone()).collect();
        gate.commit_listed(self, access, &deployment_ids, audit_details)
            .await?;
        Ok(rows)
    }

    /// Fetches one deployment run under its parent deployment's compiled `view` scope.
    pub async fn authorized_get_deployment_run(
        &self,
        access: &ResourceAccess<'_>,
        run_id: &str,
    ) -> Result<DeploymentRunRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let run = queries::get_deployment_run_conn(&mut tx, workspace_id, run_id)
            .await?
            .ok_or(StoreError::NotFound)?;
        let mut gate = self
            .authorize_point_in_tx(
                tx,
                access,
                ResourceType::Deployment,
                &run.deployment_id,
                Action::View,
                false,
            )
            .await?;
        gate.ensure_exists().await?;
        gate.commit_allowed(self, access).await?;
        Ok(run)
    }
}
