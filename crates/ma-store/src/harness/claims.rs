// SPDX-License-Identifier: Apache-2.0

//! Batched harness run claiming with lease fencing.

use time::OffsetDateTime;

use super::{ClaimedRun, HarnessLease, HarnessRunRow, RUN_COLUMNS};
use crate::{Store, StoreError};

/// Hard cap on runs claimed in one batch to spread load across replicas.
pub const CLAIM_BATCH_MAX: i64 = 32;

impl Store {
    /// Claims up to `limit` runnable or lease-expired harness runs atomically.
    ///
    /// `workspace_id = Some` uses the workspace-scoped RLS transaction;
    /// `None` scans globally through the background pool.
    pub async fn claim_harness_runs_batch(
        &self,
        workspace_id: Option<&str>,
        owner_id: &str,
        lease_ttl_seconds: i64,
        limit: i64,
    ) -> Result<Vec<ClaimedRun>, StoreError> {
        if lease_ttl_seconds <= 0 {
            return Err(StoreError::Invalid(
                "lease_ttl_seconds must be positive".to_owned(),
            ));
        }
        let limit = limit.min(CLAIM_BATCH_MAX);
        if limit <= 0 {
            return Ok(Vec::new());
        }
        let now = OffsetDateTime::now_utc();
        let expires = now
            .checked_add(time::Duration::seconds(lease_ttl_seconds))
            .ok_or_else(|| StoreError::Invalid("lease ttl is out of range".to_owned()))?;
        let mut tx = match workspace_id {
            Some(ws) => self.begin_scoped_tx(ws).await?,
            None => self.pool().begin().await?,
        };
        let candidate_workspaces: Vec<String> = match workspace_id {
            Some(ws) => vec![ws.to_owned()],
            None => {
                sqlx::query_scalar(
                    "SELECT DISTINCT workspace_id FROM harness_runs \
                 WHERE state NOT IN ('completed', 'cancelled', 'failed') \
                   AND (lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= $1) \
                   AND (runnable = true OR lease_expires_at IS NOT NULL) \
                 ORDER BY workspace_id",
                )
                .bind(now)
                .fetch_all(&mut *tx)
                .await?
            }
        };
        if candidate_workspaces.is_empty() {
            tx.commit().await?;
            return Ok(Vec::new());
        }
        let locked_workspaces: Vec<(String, Option<OffsetDateTime>)> = sqlx::query_as(
            "SELECT id, archived_at FROM workspaces \
             WHERE id = ANY($1::text[]) ORDER BY id FOR SHARE",
        )
        .bind(&candidate_workspaces)
        .fetch_all(&mut *tx)
        .await?;
        let allowed_workspaces: Vec<String> = locked_workspaces
            .into_iter()
            .filter_map(|(id, archived_at)| archived_at.is_none().then_some(id))
            .collect();
        if allowed_workspaces.is_empty() {
            tx.commit().await?;
            return Ok(Vec::new());
        }
        let mut rows = sqlx::query_as::<_, HarnessRunRow>(&format!(
            "WITH candidates AS ( \
                SELECT id FROM harness_runs \
                WHERE workspace_id = ANY($1::text[]) \
                  AND state NOT IN ('completed', 'cancelled', 'failed') \
                  AND (lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= $2) \
                  AND (runnable = true OR lease_expires_at IS NOT NULL) \
                ORDER BY created_at ASC, id ASC \
                LIMIT $5 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE harness_runs SET \
                state = CASE WHEN state = 'queued' THEN 'running' ELSE state END, \
                runnable = false, \
                wake_reason = NULL, \
                lease_owner = $3, \
                lease_epoch = lease_epoch + 1, \
                lease_expires_at = $4, \
                updated_at = $2 \
             WHERE id IN (SELECT id FROM candidates) \
             RETURNING {RUN_COLUMNS}"
        ))
        .bind(&allowed_workspaces)
        .bind(now)
        .bind(owner_id)
        .bind(expires)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        rows.sort_by(|left, right| {
            (left.created_at, left.id.as_str()).cmp(&(right.created_at, right.id.as_str()))
        });
        Ok(rows
            .into_iter()
            .map(|run| {
                let lease = HarnessLease {
                    workspace_id: run.workspace_id.clone(),
                    session_id: run.session_id.clone(),
                    thread_id: run.thread_id.clone(),
                    run_id: run.id.clone(),
                    turn_start_seq: run.turn_start_seq,
                    owner_id: owner_id.to_owned(),
                    epoch: run.lease_epoch,
                };
                ClaimedRun { run, lease }
            })
            .collect())
    }

    /// Claims the next runnable or lease-expired harness run.
    pub async fn claim_harness_run(
        &self,
        workspace_id: Option<&str>,
        owner_id: &str,
        lease_ttl_seconds: i64,
    ) -> Result<Option<ClaimedRun>, StoreError> {
        Ok(self
            .claim_harness_runs_batch(workspace_id, owner_id, lease_ttl_seconds, 1)
            .await?
            .into_iter()
            .next())
    }
}
