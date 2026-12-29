// SPDX-License-Identifier: Apache-2.0

//! Workspace preflight predicates that identify which workspaces actually have
//! retention or deletion-tombstone work before opening per-workspace scoped
//! transactions.
//!
//! `workspaces` itself is not row-level-security scoped, but every candidate
//! table is. On a connection whose role can bypass row-level security, one
//! set-based query discovers every hitting workspace without a per-workspace
//! roundtrip. On a non-bypass application role, discovery falls back to one
//! read-only transaction that switches the transaction-local
//! `app.workspace_id` setting before evaluating each workspace, preserving
//! forced RLS semantics.

use std::collections::HashSet;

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
    let policies: Vec<(String, RetentionPolicy)> = workspaces
        .into_iter()
        .map(|(workspace_id, overrides)| {
            let policy = RetentionPolicy::from_overrides(&overrides);
            (workspace_id, policy)
        })
        .collect();
    let set_hits = {
        let mut conn = store.acquire_primary_conn().await?;
        if role_bypasses_rls(&mut conn).await? {
            let workspace_ids: Vec<String> = policies.iter().map(|(id, _)| id.clone()).collect();
            let session_events_days: Vec<i64> = policies
                .iter()
                .map(|(_, p)| p.session_events_days)
                .collect();
            let session_metadata_days: Vec<i64> = policies
                .iter()
                .map(|(_, p)| p.session_metadata_days)
                .collect();
            let audit_log_days: Vec<i64> = policies.iter().map(|(_, p)| p.audit_log_days).collect();
            let environment_work_worker_days: Vec<i64> = policies
                .iter()
                .map(|(_, p)| p.environment_work_worker_days)
                .collect();
            let session_token_days: Vec<i64> =
                policies.iter().map(|(_, p)| p.session_token_days).collect();
            let environment_work_days: Vec<i64> = policies
                .iter()
                .map(|(_, p)| p.environment_work_days)
                .collect();
            let worker_launch_history_days: Vec<i64> = policies
                .iter()
                .map(|(_, p)| p.worker_launch_history_days)
                .collect();
            let hits: Vec<String> = sqlx::query_scalar(RETENTION_WORK_SET_SQL)
                .bind(&workspace_ids)
                .bind(&session_events_days)
                .bind(&session_metadata_days)
                .bind(&audit_log_days)
                .bind(&environment_work_worker_days)
                .bind(&session_token_days)
                .bind(&environment_work_days)
                .bind(&worker_launch_history_days)
                .fetch_all(&mut *conn)
                .await?;
            Some(hits)
        } else {
            None
        }
    };
    let candidates: HashSet<String> = match set_hits {
        Some(hits) => hits.into_iter().collect(),
        None => retention_work_scoped(store, &policies).await?,
    };
    Ok(policies
        .into_iter()
        .filter(|(workspace_id, _)| candidates.contains(workspace_id))
        .collect())
}

async fn retention_work_scoped(
    store: &Store,
    policies: &[(String, RetentionPolicy)],
) -> Result<HashSet<String>, StoreError> {
    let mut tx = store.pool().begin().await?;
    let mut candidates = HashSet::new();
    for (workspace_id, policy) in policies {
        crate::rls::apply_transaction_workspace_context(&mut tx, workspace_id).await?;
        let has_work: bool = sqlx::query_scalar(RETENTION_WORK_SQL)
            .bind(workspace_id)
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
            candidates.insert(workspace_id.clone());
        }
    }
    tx.rollback().await?;
    Ok(candidates)
}

/// Returns workspaces with at least one non-completed deletion tombstone.
pub(super) async fn workspaces_with_pending_tombstones(
    store: &Store,
    workspaces: Vec<String>,
) -> Result<Vec<String>, StoreError> {
    if workspaces.is_empty() {
        return Ok(Vec::new());
    }
    let set_hits = {
        let mut conn = store.acquire_primary_conn().await?;
        if role_bypasses_rls(&mut conn).await? {
            let hits: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT workspace_id FROM deletion_tombstones \
                 WHERE workspace_id = ANY($1::text[]) \
                   AND status IN ('pending', 'failed') \
                 ORDER BY workspace_id",
            )
            .bind(&workspaces)
            .fetch_all(&mut *conn)
            .await?;
            Some(hits)
        } else {
            None
        }
    };
    if let Some(hits) = set_hits {
        let candidates: HashSet<String> = hits.into_iter().collect();
        return Ok(workspaces
            .into_iter()
            .filter(|workspace_id| candidates.contains(workspace_id))
            .collect());
    }
    let mut tx = store.pool().begin().await?;
    let mut candidates = Vec::new();
    for workspace_id in workspaces {
        crate::rls::apply_transaction_workspace_context(&mut tx, &workspace_id).await?;
        let has_work: bool = sqlx::query_scalar(
            "SELECT EXISTS ( \
               SELECT 1 FROM deletion_tombstones \
               WHERE workspace_id = $1 AND status IN ('pending', 'failed') \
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

/// Returns workspaces with tombstone replay work: an incomplete session
/// tombstone or any restored row still matched by a session/event tombstone.
pub(super) async fn workspaces_with_replay_work(
    store: &Store,
    workspaces: Vec<String>,
) -> Result<Vec<String>, StoreError> {
    if workspaces.is_empty() {
        return Ok(Vec::new());
    }
    let set_hits = {
        let mut conn = store.acquire_primary_conn().await?;
        if role_bypasses_rls(&mut conn).await? {
            let hits: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT t.workspace_id FROM deletion_tombstones AS t \
                 WHERE t.workspace_id = ANY($1::text[]) \
                   AND t.resource_type IN ('session', 'session_events') \
                   AND ( \
                     t.status <> 'completed' \
                     OR (t.resource_type = 'session' AND EXISTS ( \
                       SELECT 1 FROM sessions AS s \
                       WHERE s.workspace_id = t.workspace_id AND s.id = t.resource_id \
                     )) \
                     OR EXISTS ( \
                       SELECT 1 FROM session_events AS e \
                       WHERE e.workspace_id = t.workspace_id \
                         AND e.session_id = t.resource_id \
                     ) \
                     OR EXISTS ( \
                       SELECT 1 FROM event_outbox AS o \
                       WHERE o.workspace_id = t.workspace_id \
                         AND o.session_id = t.resource_id \
                     ) \
                     OR EXISTS ( \
                       SELECT 1 FROM session_deleted_events AS d \
                       WHERE d.workspace_id = t.workspace_id \
                         AND d.session_id = t.resource_id \
                     ) \
                   ) \
                 ORDER BY t.workspace_id",
            )
            .bind(&workspaces)
            .fetch_all(&mut *conn)
            .await?;
            Some(hits)
        } else {
            None
        }
    };
    if let Some(hits) = set_hits {
        let candidates: HashSet<String> = hits.into_iter().collect();
        return Ok(workspaces
            .into_iter()
            .filter(|workspace_id| candidates.contains(workspace_id))
            .collect());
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

async fn role_bypasses_rls(conn: &mut sqlx::PgConnection) -> Result<bool, StoreError> {
    let bypasses: bool = sqlx::query_scalar(
        "SELECT COALESCE( \
           (SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user), \
           false \
         )",
    )
    .fetch_one(conn)
    .await?;
    Ok(bypasses)
}

const RETENTION_WORK_SET_SQL: &str = "WITH policies( \
       workspace_id, session_events_days, session_metadata_days, audit_log_days, \
       environment_work_worker_days, session_token_days, environment_work_days, \
       worker_launch_history_days \
     ) AS ( \
       SELECT * FROM unnest( \
         $1::text[], $2::bigint[], $3::bigint[], $4::bigint[], \
         $5::bigint[], $6::bigint[], $7::bigint[], $8::bigint[] \
       ) \
     ), work AS ( \
       SELECT s.workspace_id FROM sessions AS s \
       JOIN policies AS p ON p.workspace_id = s.workspace_id \
       WHERE (s.archived_at IS NOT NULL OR s.status = 'terminated') \
         AND COALESCE(s.archived_at, s.updated_at) \
             < now() - (p.session_events_days::double precision * interval '1 day') \
         AND EXISTS ( \
           SELECT 1 FROM session_events AS e \
           WHERE e.workspace_id = s.workspace_id AND e.session_id = s.id \
         ) \
         AND NOT EXISTS ( \
           SELECT 1 FROM deletion_tombstones AS t \
           WHERE t.workspace_id = s.workspace_id \
             AND t.resource_type = 'session_events' AND t.resource_id = s.id \
             AND t.status <> 'failed' \
         ) \
       UNION ALL \
       SELECT s.workspace_id FROM sessions AS s \
       JOIN policies AS p ON p.workspace_id = s.workspace_id \
       WHERE (s.archived_at IS NOT NULL OR s.status = 'terminated') \
         AND COALESCE(s.archived_at, s.updated_at) \
             < now() - (p.session_metadata_days::double precision * interval '1 day') \
         AND NOT EXISTS ( \
           SELECT 1 FROM deletion_tombstones AS t \
           WHERE t.workspace_id = s.workspace_id \
             AND t.resource_type = 'session' AND t.resource_id = s.id \
             AND t.status <> 'failed' \
         ) \
       UNION ALL \
       SELECT a.workspace_id FROM audit_log AS a \
       JOIN policies AS p ON p.workspace_id = a.workspace_id \
       WHERE a.created_at < now() - (p.audit_log_days::double precision * interval '1 day') \
       UNION ALL \
       SELECT d.workspace_id FROM session_deleted_events AS d \
       JOIN policies AS p ON p.workspace_id = d.workspace_id \
       WHERE d.processed_at < now() - (p.session_events_days::double precision * interval '1 day') \
       UNION ALL \
       SELECT w.workspace_id FROM environment_work_workers AS w \
       JOIN policies AS p ON p.workspace_id = w.workspace_id \
       WHERE w.last_polled_at \
           < now() - (p.environment_work_worker_days::double precision * interval '1 day') \
       UNION ALL \
       SELECT w.workspace_id FROM environment_work AS w \
       JOIN policies AS p ON p.workspace_id = w.workspace_id \
       WHERE w.state = 'stopped' \
         AND COALESCE(w.stopped_at, w.updated_at) \
             < now() - (p.session_token_days::double precision * interval '1 day') \
         AND EXISTS ( \
           SELECT 1 FROM session_tokens AS t \
           WHERE t.workspace_id = w.workspace_id AND t.work_id = w.id \
             AND (t.revoked_at IS NULL \
                  OR t.revoked_at \
                      < now() - (p.session_token_days::double precision * interval '1 day')) \
         ) \
       UNION ALL \
       SELECT w.workspace_id FROM environment_work AS w \
       JOIN policies AS p ON p.workspace_id = w.workspace_id \
       WHERE w.state = 'stopped' \
         AND COALESCE(w.stopped_at, w.updated_at) \
             < now() - (p.environment_work_days::double precision * interval '1 day') \
       UNION ALL \
       SELECT k.workspace_id FROM environment_keys AS k \
       JOIN policies AS p ON p.workspace_id = k.workspace_id \
       WHERE k.launch_request_id IS NOT NULL \
         AND k.revoked_at IS NOT NULL \
         AND k.revoked_at \
             < now() - (p.worker_launch_history_days::double precision * interval '1 day') \
       UNION ALL \
       SELECT l.workspace_id FROM environment_worker_launches AS l \
       JOIN policies AS p ON p.workspace_id = l.workspace_id \
       WHERE NOT l.is_current \
         AND l.state IN ('failed', 'stopped') AND l.finished_at IS NOT NULL \
         AND l.finished_at \
             < now() - (p.worker_launch_history_days::double precision * interval '1 day') \
       UNION ALL \
       SELECT lw.workspace_id FROM workspace_rate_lane_windows AS lw \
       JOIN policies AS p ON p.workspace_id = lw.workspace_id \
       WHERE lw.window_start < now() - interval '1 day' \
       UNION ALL \
       SELECT rw.workspace_id FROM workspace_rate_windows AS rw \
       JOIN policies AS p ON p.workspace_id = rw.workspace_id \
       WHERE rw.window_start < now() - interval '1 day' \
     ) \
     SELECT DISTINCT workspace_id FROM work ORDER BY workspace_id";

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
               AND t.status <> 'failed' \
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
               AND t.status <> 'failed' \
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
