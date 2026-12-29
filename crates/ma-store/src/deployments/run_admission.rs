// SPDX-License-Identifier: Apache-2.0

//! Manual and scheduled deployment run admission gated on Workspace archive state.

use ma_domain::authorization::{Action, ResourceType};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::queries;
use super::{DEPLOYMENT_RUN_COLUMNS, DeploymentRow, DeploymentRunRow};
use crate::Store;
use crate::StoreError;
use crate::resource_access::ResourceAccess;

async fn insert_manual_run_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    deployment_id: &str,
    run_id: &str,
    expected_revision: i64,
    now: OffsetDateTime,
) -> Result<DeploymentRunRow, StoreError> {
    let inserted = sqlx::query_as::<_, DeploymentRunRow>(&format!(
        "INSERT INTO deployment_runs \
         (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type, \
          scheduled_at, session_id, error, revision, created_at, updated_at) \
         SELECT $1, d.workspace_id, d.id, d.agent_id, d.agent_version, 'manual', \
                NULL, NULL, NULL, 1, $2, $2 \
         FROM deployments d \
         WHERE d.workspace_id = $3 AND d.id = $4 AND d.revision = $5 \
           AND d.status = 'active' AND d.archived_at IS NULL \
         ON CONFLICT (id) DO NOTHING \
         RETURNING {DEPLOYMENT_RUN_COLUMNS}"
    ))
    .bind(run_id)
    .bind(now)
    .bind(workspace_id)
    .bind(deployment_id)
    .bind(expected_revision)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some(row) = inserted {
        return Ok(row);
    }
    let guard: Option<(i64, String, Option<OffsetDateTime>)> = sqlx::query_as(
        "SELECT revision, status, archived_at FROM deployments \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(deployment_id)
    .fetch_optional(&mut **tx)
    .await?;
    match guard {
        None => Err(StoreError::NotFound),
        Some((revision, _, _)) if revision != expected_revision => Err(StoreError::Conflict(
            format!("Deployment changed concurrently at revision {revision}"),
        )),
        Some(_) => Err(StoreError::Conflict(format!(
            "Deployment {deployment_id} is not active"
        ))),
    }
}

impl Store {
    /// Atomically admits a manual deployment run against the expected revision.
    pub async fn begin_manual_deployment_run(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        run_id: &str,
        expected_revision: i64,
    ) -> Result<DeploymentRunRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        crate::mutation_guard::lock_workspace_for_new_work(&mut tx, workspace_id).await?;
        let row = insert_manual_run_tx(
            &mut tx,
            workspace_id,
            deployment_id,
            run_id,
            expected_revision,
            now,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Admits a manual deployment run under the caller's compiled `deployment` `use` scope.
    pub async fn authorized_begin_manual_deployment_run(
        &self,
        access: &ResourceAccess<'_>,
        deployment_id: &str,
        run_id: &str,
    ) -> Result<(DeploymentRow, DeploymentRunRow), StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point_for_new_work(
                access,
                ResourceType::Deployment,
                deployment_id,
                Action::Use,
            )
            .await?;
        let scope = gate.scope().clone();
        let deployment =
            queries::fetch_deployment(&mut gate.tx, workspace_id, deployment_id, Some(&scope))
                .await?
                .ok_or(StoreError::NotFound)?;
        if deployment.archived_at.is_some() || deployment.status != "active" {
            return Err(StoreError::Conflict(format!(
                "Deployment {deployment_id} is not active"
            )));
        }
        let now = OffsetDateTime::now_utc();
        let run = insert_manual_run_tx(
            &mut gate.tx,
            workspace_id,
            deployment_id,
            run_id,
            deployment.revision,
            now,
        )
        .await?;
        gate.commit_allowed(self, access).await?;
        Ok((deployment, run))
    }

    /// Atomically claims a scheduled occurrence; returns `None` when deduped,
    /// stale, or the Workspace is archived.
    #[allow(clippy::too_many_arguments)]
    pub async fn claim_scheduled_deployment_run(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        run_id: &str,
        expected_revision: i64,
        scheduled_at: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<Option<DeploymentRunRow>, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let Some(archived) =
            crate::mutation_guard::lock_workspace_archived_share(&mut tx, workspace_id).await?
        else {
            tx.commit().await?;
            return Ok(None);
        };
        if archived {
            tx.commit().await?;
            return Ok(None);
        }
        // Lock and re-check the deployment row before inserting the run. The guarded
        // cursor update takes the row lock first, so a concurrent schedule replacement
        // either completes before this statement (revision mismatch returns `None`) or
        // waits until this claim commits; the old schedule cursor can never overwrite a
        // replacement's reset cursor and a removed schedule cannot still claim a run.
        let current: Option<String> = sqlx::query_scalar(
            "UPDATE deployments SET schedule_last_run_at = $3 \
             WHERE workspace_id = $1 AND id = $2 AND revision = $4 \
               AND status = 'active' AND archived_at IS NULL \
               AND schedule_expression IS NOT NULL \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(now)
        .bind(expected_revision)
        .fetch_optional(&mut *tx)
        .await?;
        if current.is_none() {
            tx.rollback().await?;
            return Ok(None);
        }
        let inserted = sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "INSERT INTO deployment_runs \
             (id, workspace_id, deployment_id, agent_id, agent_version, trigger_type, \
              scheduled_at, session_id, error, revision, created_at, updated_at) \
             SELECT $1, d.workspace_id, d.id, d.agent_id, d.agent_version, 'schedule', \
                    $2, NULL, NULL, 1, $3, $3 \
             FROM deployments d \
             WHERE d.workspace_id = $4 AND d.id = $5 AND d.revision = $6 \
               AND d.status = 'active' AND d.archived_at IS NULL \
               AND d.schedule_expression IS NOT NULL \
             ON CONFLICT DO NOTHING \
             RETURNING {DEPLOYMENT_RUN_COLUMNS}"
        ))
        .bind(run_id)
        .bind(scheduled_at)
        .bind(now)
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(expected_revision)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = inserted else {
            // Duplicate occurrence won the unique dedupe; roll back the cursor change
            // so a losing replica does not advance `schedule_last_run_at`.
            tx.rollback().await?;
            return Ok(None);
        };
        tx.commit().await?;
        Ok(Some(row))
    }
}
