// SPDX-License-Identifier: Apache-2.0

//! Work admission, polling, claim issuance, and acknowledgement.

use base64::Engine;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::types::EnvironmentWorkRow;
use super::{
    DEFAULT_HEARTBEAT_TTL_SECONDS, HEARTBEAT_PREDICATE, STOPPING_ACTIVE_PREDICATE, WORK_COLUMNS,
};
use crate::identity::generate_bearer;
use crate::{Store, StoreError};

impl Store {
    /// Checks that the environment exists in the workspace and is not archived.
    pub(super) async fn ensure_environment_active(
        &self,
        workspace_id: &str,
        environment_id: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let archived_at: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *conn)
        .await?;
        match archived_at {
            Some(None) => Ok(()),
            _ => Err(StoreError::NotFound),
        }
    }

    pub(super) async fn wake_harness_for_session_after_commit(
        &self,
        workspace_id: &str,
        session_id: &str,
        reason: &str,
    ) -> Result<(), StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        Self::wake_harness_for_session_tx(&mut tx, workspace_id, session_id, reason).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Enqueues work for a self-hosted session when it has no active work.
    pub(crate) async fn ensure_session_work_in_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        environment_id: &str,
    ) -> Result<(), StoreError> {
        let Some(archived) =
            crate::mutation_guard::lock_workspace_archived_share(tx, workspace_id).await?
        else {
            return Ok(());
        };
        if archived {
            return Ok(());
        }
        let environment: Option<(Option<OffsetDateTime>, Option<String>)> = sqlx::query_as(
            "SELECT archived_at, config->>'type' FROM environments \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((None, Some(environment_type))) = environment else {
            return Ok(());
        };
        if environment_type != "self_hosted" {
            return Ok(());
        }
        let session: Option<(Option<OffsetDateTime>, String)> = sqlx::query_as(
            "SELECT archived_at, status FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((archived_at, status)) = session else {
            return Ok(());
        };
        if archived_at.is_some() || status == "terminated" {
            return Ok(());
        }
        let work_id = format!("work_{}", uuid::Uuid::now_v7().simple());
        let insert_sql = format!(
            "WITH inserted AS ( \
                 INSERT INTO environment_work \
                 (id, workspace_id, environment_id, data_type, data_id) \
                 SELECT $1, $2, $3, 'session', $4 \
                 WHERE NOT EXISTS ( \
                     SELECT 1 FROM environment_work \
                     WHERE workspace_id = $2 AND data_type = 'session' AND data_id = $4 \
                       AND (state IN ('queued', 'starting', 'active') \
                            OR ({STOPPING_ACTIVE_PREDICATE})) \
                 ) \
                 ON CONFLICT DO NOTHING \
                 RETURNING environment_id \
             ) \
             SELECT pg_notify('environment_work', environment_id) FROM inserted"
        );
        sqlx::query(&insert_sql)
            .bind(&work_id)
            .bind(workspace_id)
            .bind(environment_id)
            .bind(session_id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Returns the active session work item or enqueues one for a self-hosted environment.
    pub async fn ensure_harness_work(
        &self,
        workspace_id: &str,
        session_id: &str,
        environment_id: &str,
    ) -> Result<Option<EnvironmentWorkRow>, StoreError> {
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
        let session: Option<(Option<OffsetDateTime>, String, String)> = sqlx::query_as(
            "SELECT archived_at, status, environment_id FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((archived_at, status, session_environment_id)) = session else {
            tx.commit().await?;
            return Ok(None);
        };
        if archived_at.is_some()
            || status == "terminated"
            || session_environment_id != environment_id
        {
            tx.commit().await?;
            return Ok(None);
        }
        let environment: Option<(Option<OffsetDateTime>, Option<String>)> = sqlx::query_as(
            "SELECT archived_at, config->>'type' FROM environments \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((None, Some(environment_type))) = environment else {
            tx.commit().await?;
            return Ok(None);
        };
        if environment_type != "self_hosted" {
            tx.commit().await?;
            return Ok(None);
        }
        let existing = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "SELECT {WORK_COLUMNS} FROM environment_work \
             WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
               AND state IN ('queued', 'starting', 'active') FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = existing {
            tx.commit().await?;
            return Ok(Some(row));
        }
        let stopping_sql = format!(
            "SELECT EXISTS ( \
                SELECT 1 FROM environment_work \
                WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
                  AND ({STOPPING_ACTIVE_PREDICATE}) \
            )"
        );
        let stopping: bool = sqlx::query_scalar(&stopping_sql)
            .bind(workspace_id)
            .bind(session_id)
            .fetch_one(&mut *tx)
            .await?;
        if stopping {
            tx.commit().await?;
            return Ok(None);
        }
        let work_id = format!("work_{}", uuid::Uuid::now_v7().simple());
        let inserted = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "INSERT INTO environment_work \
             (id, workspace_id, environment_id, data_type, data_id) \
             VALUES ($1, $2, $3, 'session', $4) \
             ON CONFLICT DO NOTHING RETURNING {WORK_COLUMNS}"
        ))
        .bind(&work_id)
        .bind(workspace_id)
        .bind(environment_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = inserted else {
            let existing = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
                "SELECT {WORK_COLUMNS} FROM environment_work \
                 WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
                   AND state IN ('queued', 'starting', 'active') FOR UPDATE"
            ))
            .bind(workspace_id)
            .bind(session_id)
            .fetch_optional(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(existing);
        };
        sqlx::query("SELECT pg_notify('environment_work', $1)")
            .bind(environment_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Some(row))
    }

    /// Polls for a claimable work item and issues a fresh session token on claim.
    pub async fn poll_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        worker_id: Option<&str>,
        reclaim_older_than_ms: i64,
    ) -> Result<Option<(EnvironmentWorkRow, String)>, StoreError> {
        if reclaim_older_than_ms < 1 {
            return Err(StoreError::Invalid(
                "reclaim_older_than_ms must be positive".to_owned(),
            ));
        }
        let now = OffsetDateTime::now_utc();
        let reclaim_before = now
            .checked_sub(time::Duration::milliseconds(reclaim_older_than_ms))
            .ok_or_else(|| {
                StoreError::Invalid("reclaim_older_than_ms is out of range".to_owned())
            })?;
        let (token, hash, _prefix) = generate_bearer("ma_st_")?;
        let token_id = format!("stok_{}", uuid::Uuid::now_v7().simple());
        let sql = format!(
            "WITH polled AS ( \
                 INSERT INTO environment_work_workers \
                     (workspace_id, environment_id, worker_id, last_polled_at) \
                 SELECT $1, $2, $3, $4 \
                 WHERE $3::text IS NOT NULL \
                 ON CONFLICT (workspace_id, environment_id, worker_id) \
                 DO UPDATE SET last_polled_at = EXCLUDED.last_polled_at \
                 WHERE environment_work_workers.last_polled_at <= EXCLUDED.last_polled_at - interval '5 seconds' \
             ), claim AS ( \
                 UPDATE environment_work SET \
                     state = 'queued', \
                     claim_generation = claim_generation + 1, \
                     claim_worker_id = $3, \
                     claimed_at = $4, \
                     acknowledged_at = NULL, \
                     started_at = NULL, \
                     latest_heartbeat_at = NULL, \
                     heartbeat_ttl_seconds = $5, \
                     revision = revision + 1, \
                     updated_at = $4 \
                 WHERE workspace_id = $1 AND environment_id = $2 \
                   AND id = ( \
                     SELECT id FROM environment_work \
                     WHERE workspace_id = $1 AND environment_id = $2 \
                       AND state IN ('queued', 'starting', 'active') \
                       AND ( \
                         (state = 'queued' AND (claimed_at IS NULL OR claimed_at <= $6)) \
                         OR {HEARTBEAT_PREDICATE} \
                       ) \
                     ORDER BY COALESCE(claimed_at, created_at) ASC, created_at ASC, id ASC \
                     LIMIT 1 \
                     FOR UPDATE SKIP LOCKED \
                   ) \
                   AND ( \
                     (state = 'queued' AND (claimed_at IS NULL OR claimed_at <= $6)) \
                     OR {HEARTBEAT_PREDICATE} \
                   ) \
                 RETURNING {WORK_COLUMNS} \
             ), revoked AS ( \
                 UPDATE session_tokens SET revoked_at = $4 \
                 WHERE workspace_id = $1 AND work_id IN (SELECT id FROM claim) \
                   AND revoked_at IS NULL \
             ), issued AS ( \
                 INSERT INTO session_tokens \
                     (id, workspace_id, session_id, work_id, claim_generation, token_hash) \
                 SELECT $7, $1, data_id, id, claim_generation, $8 FROM claim \
             ) \
             SELECT {WORK_COLUMNS} FROM claim"
        );
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let Some(archived) =
            crate::mutation_guard::lock_workspace_archived_share(&mut tx, workspace_id).await?
        else {
            return Err(StoreError::NotFound);
        };
        if archived {
            tx.commit().await?;
            return Ok(None);
        }
        let environment: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM environments \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *tx)
        .await?;
        if !matches!(environment, Some(None)) {
            return Err(StoreError::NotFound);
        }
        let row = sqlx::query_as::<_, EnvironmentWorkRow>(&sql)
            .bind(workspace_id)
            .bind(environment_id)
            .bind(worker_id)
            .bind(now)
            .bind(DEFAULT_HEARTBEAT_TTL_SECONDS)
            .bind(reclaim_before)
            .bind(&token_id)
            .bind(&hash)
            .fetch_optional(&mut *tx)
            .await?;
        tx.commit().await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let secret = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            serde_json::json!({
                "sessions_token": token,
                "claim_generation": row.claim_generation,
            })
            .to_string(),
        );
        Ok(Some((row, secret)))
    }

    /// Acknowledges a claimed queued work item, moving it to `starting`.
    ///
    /// When `worker_id` is supplied it must match the claim owner. Repeating
    /// the acknowledgement for an already acknowledged claim is idempotent.
    pub async fn ack_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        work_id: &str,
        worker_id: Option<&str>,
    ) -> Result<EnvironmentWorkRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let row = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "SELECT {WORK_COLUMNS} FROM environment_work \
             WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
               AND EXISTS ( \
                   SELECT 1 FROM environments e \
                   WHERE e.workspace_id = $1 AND e.id = $2 AND e.archived_at IS NULL \
               ) \
             FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if let Some(worker_id) = worker_id
            && row.claim_worker_id.as_deref() != Some(worker_id)
        {
            return Err(StoreError::Conflict(
                "work claim belongs to another worker".to_owned(),
            ));
        }
        if row.claim_generation == 0 || row.claimed_at.is_none() {
            return Err(StoreError::Conflict(
                "work is not a claimed item".to_owned(),
            ));
        }
        if row.state == "queued" {
            let updated = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
                "UPDATE environment_work \
                 SET state = 'starting', acknowledged_at = $4, \
                     revision = revision + 1, updated_at = $4 \
                 WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
                 RETURNING {WORK_COLUMNS}"
            ))
            .bind(workspace_id)
            .bind(environment_id)
            .bind(work_id)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(updated);
        }
        if matches!(row.state.as_str(), "starting" | "active") && row.acknowledged_at.is_some() {
            tx.commit().await?;
            return Ok(row);
        }
        Err(StoreError::Conflict(
            "work is not a claimed queued item".to_owned(),
        ))
    }
}
