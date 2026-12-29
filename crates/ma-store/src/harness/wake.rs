// SPDX-License-Identifier: Apache-2.0

//! Durable-state compensation sweep for parked harness runs whose wake was
//! lost or whose worker claim is no longer live.

use crate::{Store, StoreError};

/// Maximum parked runs woken per workspace batch in the compensation sweep.
pub const WAKE_RUN_BATCH_LIMIT: i64 = 100;

/// Maximum bounded batches processed per workspace in one sweep tick.
pub const WAKE_RUN_MAX_BATCHES_PER_WORKSPACE: usize = 10;

/// Single predicate source for actionable parked runs, shared by workspace
/// discovery and the bounded update:
/// - `waiting_worker`: a `dispatched` call is gone, stopped, generation-mismatched,
///   or its heartbeat lease expired (a live heartbeat never matches);
/// - `waiting_thread`: at least one child delegation is parked and every child
///   is terminal (`idle` with a non-requires-action stop, `terminated`, archived,
///   or without a child thread row) and has no active run;
/// - `waiting_custom_tool` / `waiting_confirmation`: a `waiting_custom_result`
///   call already has its canonical `user.custom_tool_result` event. This
///   branch is gated to those parked states so a `waiting_worker` or
///   `waiting_thread` run is never woken or mislabelled by a custom result.
const WAKE_PREDICATE_SQL: &str = "( \
        ( \
            hr.state = 'waiting_worker' \
            AND EXISTS ( \
                SELECT 1 FROM harness_tool_calls c \
                LEFT JOIN environment_work w \
                  ON w.workspace_id = c.workspace_id \
                 AND w.environment_id = s.environment_id \
                 AND w.id = c.work_id \
                WHERE c.workspace_id = hr.workspace_id \
                  AND c.session_id = hr.session_id \
                  AND c.thread_id = hr.thread_id \
                  AND c.state = 'dispatched' \
                  AND ( \
                      w.id IS NULL \
                      OR w.state IN ('stopped', 'stopping') \
                      OR (c.claim_generation IS NOT NULL \
                          AND w.claim_generation <> c.claim_generation \
                          AND NOT (c.claim_generation = 0 \
                                   AND w.claim_generation = 1)) \
                      OR (w.state IN ('starting', 'active') \
                          AND COALESCE(w.latest_heartbeat_at, w.acknowledged_at, w.claimed_at) IS NOT NULL \
                          AND COALESCE(w.latest_heartbeat_at, w.acknowledged_at, w.claimed_at) \
                              + (w.heartbeat_ttl_seconds * interval '1 second') <= now()) \
                  ) \
            ) \
        ) \
        OR ( \
            hr.state = 'waiting_thread' \
            AND EXISTS ( \
                SELECT 1 FROM harness_tool_calls c \
                WHERE c.workspace_id = hr.workspace_id \
                  AND c.session_id = hr.session_id \
                  AND c.thread_id = hr.thread_id \
                  AND c.state = 'waiting_thread' \
            ) \
            AND NOT EXISTS ( \
                SELECT 1 FROM harness_tool_calls c \
                JOIN session_threads t \
                  ON t.workspace_id = c.workspace_id \
                 AND t.session_id = c.session_id \
                 AND t.id = c.child_thread_id \
                WHERE c.workspace_id = hr.workspace_id \
                  AND c.session_id = hr.session_id \
                  AND c.thread_id = hr.thread_id \
                  AND c.state = 'waiting_thread' \
                  AND c.child_thread_id IS NOT NULL \
                  AND t.archived_at IS NULL \
                  AND ( \
                      t.status NOT IN ('idle', 'terminated') \
                      OR (t.status = 'idle' \
                          AND COALESCE(t.stop_reason->>'type', '') = 'requires_action') \
                      OR EXISTS ( \
                          SELECT 1 FROM harness_runs cr \
                          WHERE cr.workspace_id = t.workspace_id \
                            AND cr.session_id = t.session_id \
                            AND cr.thread_id = t.id \
                            AND cr.state NOT IN ('completed', 'cancelled', 'failed') \
                      ) \
                  ) \
            ) \
        ) \
        OR ( \
            hr.state IN ('waiting_custom_tool', 'waiting_confirmation') \
            AND EXISTS ( \
                SELECT 1 FROM harness_tool_calls c \
                JOIN session_events e \
                  ON e.workspace_id = c.workspace_id \
                 AND e.session_id = c.session_id \
                WHERE c.workspace_id = hr.workspace_id \
                  AND c.session_id = hr.session_id \
                  AND c.thread_id = hr.thread_id \
                  AND c.family = 'custom' \
                  AND c.state = 'waiting_custom_result' \
                  AND e.type = 'user.custom_tool_result' \
                  AND e.data->>'custom_tool_use_id' = c.tool_use_id \
            ) \
        ) \
    )";

/// Discovers only workspaces with at least one actionable parked run, using
/// the same durable-state predicate as the update.
fn candidate_workspaces_sql() -> String {
    format!(
        "SELECT DISTINCT hr.workspace_id \
         FROM harness_runs hr \
         JOIN sessions s \
           ON s.workspace_id = hr.workspace_id AND s.id = hr.session_id \
         JOIN workspaces w ON w.id = hr.workspace_id \
         WHERE w.archived_at IS NULL \
           AND hr.runnable = false \
           AND hr.state LIKE 'waiting_%' \
           AND {WAKE_PREDICATE_SQL} \
         ORDER BY hr.workspace_id"
    )
}

/// Wakes one bounded, oldest-first batch of actionable parked runs for a
/// workspace.
fn wake_parked_runs_sql() -> String {
    format!(
        "WITH eligible AS ( \
             SELECT hr.id FROM harness_runs hr \
             JOIN sessions s \
               ON s.workspace_id = hr.workspace_id AND s.id = hr.session_id \
             JOIN workspaces w ON w.id = hr.workspace_id \
             WHERE w.archived_at IS NULL \
               AND hr.workspace_id = $1 \
               AND hr.runnable = false \
               AND hr.state LIKE 'waiting_%' \
               AND {WAKE_PREDICATE_SQL} \
             ORDER BY hr.created_at ASC, hr.id ASC \
             LIMIT $2 \
             FOR UPDATE OF hr SKIP LOCKED \
         ) \
         UPDATE harness_runs hr \
         SET runnable = true, \
             wake_reason = CASE hr.state \
                 WHEN 'waiting_worker' THEN 'work_expired' \
                 WHEN 'waiting_thread' THEN 'child_thread_updated' \
                 ELSE 'user.custom_tool_result' \
             END, \
             updated_at = now() \
         FROM eligible \
         WHERE hr.id = eligible.id"
    )
}

impl Store {
    /// Compensation sweep for parked harness runs whose wake was lost or whose
    /// worker claim is no longer live, derived only from durable state.
    ///
    /// With a workspace id only that workspace is swept and errors propagate.
    /// Without one, only workspaces with at least one actionable parked run are
    /// discovered, then each is swept in its own scoped transaction; one
    /// workspace failing logs a warning and never blocks the remaining
    /// workspaces. Each workspace sweeps bounded oldest-first batches of
    /// [`WAKE_RUN_BATCH_LIMIT`] runs up to
    /// [`WAKE_RUN_MAX_BATCHES_PER_WORKSPACE`] batches per call. Returns the
    /// total number of runs made runnable. The update is idempotent:
    /// already-runnable or terminal runs are ignored, and runs with a live
    /// worker heartbeat are never woken.
    pub async fn wake_expired_worker_runs(
        &self,
        workspace_id: Option<&str>,
    ) -> Result<u64, StoreError> {
        if let Some(workspace_id) = workspace_id {
            return self.wake_parked_runs_in_workspace(workspace_id).await;
        }
        let sql = candidate_workspaces_sql();
        let workspace_ids: Vec<String> = sqlx::query_scalar(&sql)
            .fetch_all(&mut *self.acquire_primary_conn().await?)
            .await?;
        let mut total = 0u64;
        for workspace_id in workspace_ids {
            match self.wake_parked_runs_in_workspace(&workspace_id).await {
                Ok(count) => total = total.saturating_add(count),
                Err(error) => {
                    tracing::warn!(
                        %workspace_id,
                        error = %error,
                        "harness run wake compensation failed for workspace"
                    );
                }
            }
        }
        Ok(total)
    }

    async fn wake_parked_runs_in_workspace(&self, workspace_id: &str) -> Result<u64, StoreError> {
        let sql = wake_parked_runs_sql();
        let batch = u64::try_from(WAKE_RUN_BATCH_LIMIT).unwrap_or(u64::MAX);
        let mut total = 0u64;
        for _ in 0..WAKE_RUN_MAX_BATCHES_PER_WORKSPACE {
            let mut tx = self.begin_scoped_tx(workspace_id).await?;
            let result = sqlx::query(&sql)
                .bind(workspace_id)
                .bind(WAKE_RUN_BATCH_LIMIT)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            let woken = result.rows_affected();
            total = total.saturating_add(woken);
            if woken < batch {
                break;
            }
        }
        Ok(total)
    }
}
