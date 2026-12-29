// SPDX-License-Identifier: Apache-2.0

//! Deployment run finalization, lookup, listing, auto-pause, and stale-run
//! sweeping.

use serde_json::{Value, json};
use time::OffsetDateTime;

use super::queries;
use super::{DEPLOYMENT_RUN_COLUMNS, DeploymentRunListFilters, DeploymentRunRow};
use crate::{Store, StoreError};

const STALE_RUN_ERROR_MESSAGE: &str = "deployment run did not complete";

impl Store {
    /// Finalizes a pending run with exactly one of `session_id` or `error`.
    #[allow(clippy::too_many_arguments)]
    pub async fn finalize_deployment_run(
        &self,
        workspace_id: &str,
        run_id: &str,
        expected_revision: i64,
        session_id: Option<String>,
        error: Option<Value>,
        actor: &str,
    ) -> Result<DeploymentRunRow, StoreError> {
        if session_id.is_some() == error.is_some() {
            return Err(StoreError::Invalid(
                "deployment run requires exactly one of session_id or error".to_owned(),
            ));
        }
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let updated = sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "UPDATE deployment_runs SET session_id = $4, error = $5, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 AND revision = $3 \
               AND session_id IS NULL AND error IS NULL \
             RETURNING {DEPLOYMENT_RUN_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(run_id)
        .bind(expected_revision)
        .bind(&session_id)
        .bind(&error)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = updated else {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT id FROM deployment_runs WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?;
            return if exists.is_some() {
                Err(StoreError::Conflict(
                    "deployment run changed concurrently".to_owned(),
                ))
            } else {
                Err(StoreError::NotFound)
            };
        };
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.run",
            Some("deployment"),
            Some(&row.deployment_id),
            if row.session_id.is_some() {
                "success"
            } else {
                "failure"
            },
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Fetches one deployment run.
    pub async fn get_deployment_run(
        &self,
        workspace_id: &str,
        run_id: &str,
    ) -> Result<DeploymentRunRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::get_deployment_run_conn(&mut conn, workspace_id, run_id)
            .await?
            .ok_or(StoreError::NotFound)
    }

    /// Lists deployment runs newest-first with filters and composite cursor pagination.
    pub async fn list_deployment_runs(
        &self,
        workspace_id: &str,
        filters: &DeploymentRunListFilters,
        limit: i64,
    ) -> Result<Vec<DeploymentRunRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        queries::list_deployment_runs_scoped(
            &mut conn,
            workspace_id,
            filters,
            limit,
            &ma_domain::authorization::AccessScope::All,
        )
        .await
    }

    /// Auto-pauses an active deployment after a fatal scheduled run failure.
    pub async fn auto_pause_deployment(
        &self,
        workspace_id: &str,
        deployment_id: &str,
        expected_revision: i64,
        error_type: &str,
        actor: &str,
    ) -> Result<bool, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let paused_reason = json!({
            "type": "error",
            "error": { "type": error_type },
        });
        let updated: Option<String> = sqlx::query_scalar(
            "UPDATE deployments SET status = 'paused', paused_reason = $4, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 AND revision = $3 \
               AND archived_at IS NULL AND status = 'active' \
             RETURNING id",
        )
        .bind(workspace_id)
        .bind(deployment_id)
        .bind(expected_revision)
        .bind(&paused_reason)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(_) = updated else {
            return Ok(false);
        };
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.pause",
            Some("deployment"),
            Some(deployment_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Links a successfully created session to a run that a concurrent stale-run sweep
    /// already marked `unknown_error`, preserving the true successful outcome.
    pub async fn link_swept_deployment_run_session(
        &self,
        workspace_id: &str,
        run_id: &str,
        session_id: &str,
        actor: &str,
    ) -> Result<DeploymentRunRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let updated = sqlx::query_as::<_, DeploymentRunRow>(&format!(
            "UPDATE deployment_runs SET session_id = $3, error = NULL, \
             revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2 AND session_id IS NULL \
               AND error->>'type' = 'unknown_error' AND error->>'message' = $4 \
             RETURNING {DEPLOYMENT_RUN_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(run_id)
        .bind(session_id)
        .bind(STALE_RUN_ERROR_MESSAGE)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = updated else {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT id FROM deployment_runs WHERE workspace_id = $1 AND id = $2",
            )
            .bind(workspace_id)
            .bind(run_id)
            .fetch_optional(&mut *tx)
            .await?;
            return if exists.is_some() {
                Err(StoreError::Conflict(
                    "deployment run changed concurrently".to_owned(),
                ))
            } else {
                Err(StoreError::NotFound)
            };
        };
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "deployment.run",
            Some("deployment"),
            Some(&row.deployment_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    /// Resolves abandoned pending runs older than `older_than` to `unknown_error`.
    pub async fn sweep_stale_deployment_runs(
        &self,
        workspace_id: &str,
        older_than: OffsetDateTime,
    ) -> Result<u64, StoreError> {
        let error = json!({
            "type": "unknown_error",
            "message": STALE_RUN_ERROR_MESSAGE,
        });
        let mut conn = self.scoped_conn(workspace_id).await?;
        let result = sqlx::query(
            "UPDATE deployment_runs SET error = $3, revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND session_id IS NULL AND error IS NULL \
               AND created_at < $2",
        )
        .bind(workspace_id)
        .bind(older_than)
        .bind(&error)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(result.rows_affected())
    }
}
