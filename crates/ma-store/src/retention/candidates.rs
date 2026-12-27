// SPDX-License-Identifier: Apache-2.0

//! Workspace preflight predicates that identify which workspaces actually have
//! retention or deletion-tombstone work before opening per-workspace scoped
//! transactions.
//!
//! `workspaces` itself is not row-level-security scoped, but every candidate
//! table is. Each preflight therefore runs inside one read-only transaction and
//! switches the transaction-local `app.workspace_id` setting before evaluating
//! a workspace, keeping forced RLS and non-bypass application roles working
//! without opening a transaction per empty workspace.

use serde_json::Value;

use super::RetentionPolicy;
use crate::{Store, StoreError};

/// Returns workspaces with their effective policy when at least one expired
/// row can be enqueued or deleted by one sweep.
pub(super) async fn workspaces_with_retention_work(
    store: &Store,
    workspaces: Vec<(String, Value)>,
) -> Result<Vec<(String, RetentionPolicy)>, StoreError> {
    if workspaces.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = store.pool().begin().await?;
    let mut candidates = Vec::new();
    for (workspace_id, overrides) in workspaces {
        crate::rls::apply_transaction_workspace_context(&mut tx, &workspace_id).await?;
        let policy = RetentionPolicy::from_overrides(&overrides);
        let has_work: bool = sqlx::query_scalar(RETENTION_WORK_SQL)
            .bind(&workspace_id)
            .bind(policy.session_events_days)
            .bind(policy.session_metadata_days)
            .bind(policy.audit_log_days)
            .bind(policy.environment_work_worker_days)
            .bind(policy.session_token_days)
            .bind(policy.environment_work_days)
            .bind(policy.worker_launch_history_days)
            .fetch_one(&mut *tx)
            .await?;
        if has_work {
            candidates.push((workspace_id, policy));
        }
    }
    tx.rollback().await?;
    Ok(candidates)
}

/// Returns workspaces with at least one claimable deletion tombstone.
pub(super) async fn workspaces_with_pending_tombstones(
    store: &Store,
    workspaces: Vec<String>,
    max_attempts: i32,
) -> Result<Vec<String>, StoreError> {
    if workspaces.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = store.pool().begin().await?;
    let mut candidates = Vec::new();
    for workspace_id in workspaces {
        crate::rls::apply_transaction_workspace_context(&mut tx, &workspace_id).await?;
        let has_work: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM deletion_tombstones \
               WHERE workspace_id = $1 AND status IN ('pending', 'failed') \
                 AND attempts < $2 \
             )",
        )
        .bind(&workspace_id)
        .bind(max_attempts)
        .fetch_one(&mut *tx)
        .await?;
        if has_work {
            candidates.push(workspace_id);
        }
    }
    tx.rollback().await?;
    Ok(candidates)
}

/// Returns workspaces with tombstone replay work: an incomplete session
/// tombstone or any restored row still matched by a session/event tombstone.
pub(super) async fn workspaces_with_replay_work(
    store: &Store,
    workspaces: Vec<String>,
) -> Result<Vec<String>, StoreError> {
    if workspaces.is_empty() {
        return Ok(Vec::new());
    }
    let mut tx = store.pool().begin().await?;
    let mut candidates = Vec::new();
    for workspace_id in workspaces {
        crate::rls::apply_transaction_workspace_context(&mut tx, &workspace_id).await?;
        let has_work: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM deletion_tombstones AS t \
               WHERE t.workspace_id = $1 \
                 AND t.resource_type IN ('session', 'session_events') \
                 AND ( \
                   t.status <> 'completed' \
                   OR (t.resource_type = 'session' AND EXISTS ( \
                     SELECT 1 FROM sessions AS s \
                     WHERE s.workspace_id = $1 AND s.id = t.resource_id \
                   )) \
                   OR EXISTS ( \
                     SELECT 1 FROM session_events AS e \
                     WHERE e.workspace_id = $1 AND e.session_id = t.resource_id \
                   ) \
                   OR EXISTS ( \
                     SELECT 1 FROM event_outbox AS o \
                     WHERE o.workspace_id = $1 AND o.session_id = t.resource_id \
                   ) \
                   OR EXISTS ( \
                     SELECT 1 FROM session_deleted_events AS d \
                     WHERE d.workspace_id = $1 AND d.session_id = t.resource_id \
                   ) \
                 ) \
             )",
        )
        .bind(&workspace_id)
        .fetch_one(&mut *tx)
        .await?;
        if has_work {
            candidates.push(workspace_id);
        }
    }
    tx.rollback().await?;
    Ok(candidates)
}

const RETENTION_WORK_SQL: &str = "SELECT \
       EXISTS ( \
         SELECT 1 FROM sessions AS s \
         WHERE s.workspace_id = $1 \
           AND (s.archived_at IS NOT NULL OR s.status = 'terminated') \
           AND COALESCE(s.archived_at, s.updated_at) < now() - ($2::double precision * interval '1 day') \
           AND EXISTS ( \
             SELECT 1 FROM session_events AS e \
             WHERE e.workspace_id = s.workspace_id AND e.session_id = s.id \
           ) \
           AND NOT EXISTS ( \
             SELECT 1 FROM deletion_tombstones AS t \
             WHERE t.workspace_id = s.workspace_id \
               AND t.resource_type = 'session_events' AND t.resource_id = s.id \
           ) \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM sessions AS s \
         WHERE s.workspace_id = $1 \
           AND (s.archived_at IS NOT NULL OR s.status = 'terminated') \
           AND COALESCE(s.archived_at, s.updated_at) < now() - ($3::double precision * interval '1 day') \
           AND NOT EXISTS ( \
             SELECT 1 FROM deletion_tombstones AS t \
             WHERE t.workspace_id = s.workspace_id \
               AND t.resource_type = 'session' AND t.resource_id = s.id \
           ) \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM audit_log AS a \
         WHERE a.workspace_id = $1 \
           AND a.created_at < now() - ($4::double precision * interval '1 day') \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM session_deleted_events AS d \
         WHERE d.workspace_id = $1 \
           AND d.processed_at < now() - ($2::double precision * interval '1 day') \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM environment_work_workers AS w \
         WHERE w.workspace_id = $1 \
           AND w.last_polled_at < now() - ($5::double precision * interval '1 day') \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM environment_work AS w \
         WHERE w.workspace_id = $1 AND w.state = 'stopped' \
           AND COALESCE(w.stopped_at, w.updated_at) < now() - ($6::double precision * interval '1 day') \
           AND EXISTS ( \
             SELECT 1 FROM session_tokens AS t \
             WHERE t.workspace_id = $1 AND t.work_id = w.id \
               AND (t.revoked_at IS NULL \
                    OR t.revoked_at < now() - ($6::double precision * interval '1 day')) \
           ) \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM environment_work AS w \
         WHERE w.workspace_id = $1 AND w.state = 'stopped' \
           AND COALESCE(w.stopped_at, w.updated_at) < now() - ($7::double precision * interval '1 day') \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM environment_keys AS k \
         WHERE k.workspace_id = $1 AND k.launch_request_id IS NOT NULL \
           AND k.revoked_at IS NOT NULL \
           AND k.revoked_at < now() - ($8::double precision * interval '1 day') \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM environment_worker_launches AS l \
         WHERE l.workspace_id = $1 AND NOT l.is_current \
           AND l.state IN ('failed', 'stopped') AND l.finished_at IS NOT NULL \
           AND l.finished_at < now() - ($8::double precision * interval '1 day') \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM workspace_rate_lane_windows AS lw \
         WHERE lw.workspace_id = $1 \
           AND lw.window_start < now() - interval '1 day' \
       ) \
       OR EXISTS ( \
         SELECT 1 FROM workspace_rate_windows AS rw \
         WHERE rw.workspace_id = $1 \
           AND rw.window_start < now() - interval '1 day' \
       )";
