// SPDX-License-Identifier: Apache-2.0

//! Deployment archive, pause, and unpause transaction operations.

use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::readiness;
use super::{DEPLOYMENT_COLUMNS, DeploymentRow};
use crate::{Store, StoreError};

impl Store {
    pub(crate) async fn archive_deployment_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
        revoked_by_principal_id: Option<&str>,
    ) -> Result<DeploymentRow, StoreError> {
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is already archived"
            )));
        }
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET archived_at = now(), status = 'active', paused_reason = NULL, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        crate::resource_access::revoke_resource_grants_tx(
            tx,
            workspace_id,
            ma_domain::authorization::ResourceType::Deployment,
            id,
            revoked_by_principal_id,
        )
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "deployment.archive",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    pub(crate) async fn pause_deployment_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(format!("Deployment {id} is archived")));
        }
        if current.status == "paused" {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is already paused"
            )));
        }
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET status = 'paused', paused_reason = '{{\"type\":\"manual\"}}'::jsonb, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "deployment.pause",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }

    pub(crate) async fn unpause_deployment_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        id: &str,
        actor: &str,
    ) -> Result<DeploymentRow, StoreError> {
        let current = sqlx::query_as::<_, DeploymentRow>(&format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if current.archived_at.is_some() {
            return Err(StoreError::Conflict(format!("Deployment {id} is archived")));
        }
        if current.status == "active" {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is already active"
            )));
        }
        if let Some(error) = readiness::readiness_error_conn(tx, workspace_id, &current).await? {
            return Err(StoreError::Conflict(format!(
                "Deployment {id} is not ready: {}",
                error.as_str()
            )));
        }
        // Bind the application clock used by create/update and the scheduler so one
        // `schedule_anchor_at` column never mixes database and process time sources.
        let now = OffsetDateTime::now_utc();
        let row = sqlx::query_as::<_, DeploymentRow>(&format!(
            "UPDATE deployments SET status = 'active', paused_reason = NULL, \
             schedule_anchor_at = CASE WHEN schedule_expression IS NOT NULL THEN $3 \
                                       ELSE schedule_anchor_at END, \
             schedule_last_run_at = CASE WHEN schedule_expression IS NOT NULL THEN NULL \
                                         ELSE schedule_last_run_at END, \
             revision = revision + 1, updated_at = $3 \
             WHERE workspace_id = $1 AND id = $2 RETURNING {DEPLOYMENT_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "deployment.unpause",
            Some("deployment"),
            Some(id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }
}
