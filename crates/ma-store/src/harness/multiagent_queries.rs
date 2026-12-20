// SPDX-License-Identifier: Apache-2.0

//! Read and recovery query helpers for multiagent thread scheduling (ADR 0045).

use std::collections::HashMap;

use serde_json::Value;
use time::OffsetDateTime;

use crate::{Store, StoreError};

/// Durable state of one delegated child thread used by parent settlement/recovery.
#[derive(Debug, Clone)]
pub struct ChildDelegationState {
    /// Child thread id.
    pub thread_id: String,
    /// Child thread status.
    pub status: String,
    /// Internal thread stop reason.
    pub stop_reason: Option<Value>,
    /// Archive timestamp, if archived.
    pub archived_at: Option<OffsetDateTime>,
    /// Whether the child still has a non-terminal `harness_runs` row.
    pub has_active_run: bool,
    /// Final text sent by the child to the primary thread, if recorded.
    pub result_text: Option<String>,
}

impl Store {
    /// Counts `(active_unsettled_delegations, total_child_threads)` for quota pre-validation.
    pub async fn count_session_multiagent_usage(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(i64, i64), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let active: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM harness_tool_calls \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND family = 'subagent' AND state = 'waiting_thread'",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut *conn)
        .await?;
        let total: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NOT NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut *conn)
        .await?;
        Ok((active, total))
    }

    /// Loads durable status and final result message for a set of delegated child threads.
    pub async fn load_child_delegation_states(
        &self,
        workspace_id: &str,
        session_id: &str,
        child_thread_ids: &[String],
    ) -> Result<HashMap<String, ChildDelegationState>, StoreError> {
        if child_thread_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        #[derive(sqlx::FromRow)]
        struct Row {
            id: String,
            status: String,
            stop_reason: Option<Value>,
            archived_at: Option<OffsetDateTime>,
            has_active_run: bool,
            result_data: Option<Value>,
        }
        let rows = sqlx::query_as::<_, Row>(
            "SELECT t.id, t.status, t.stop_reason, t.archived_at, \
                    EXISTS(SELECT 1 FROM harness_runs hr \
                           WHERE hr.workspace_id = t.workspace_id \
                             AND hr.session_id = t.session_id \
                             AND hr.thread_id = t.id \
                             AND hr.state NOT IN ('completed', 'cancelled', 'failed')) AS has_active_run, \
                    (SELECT e.data FROM session_events e \
                     WHERE e.workspace_id = t.workspace_id \
                       AND e.session_id = t.session_id \
                       AND e.thread_id = t.id \
                       AND e.type = 'agent.thread_message_sent' \
                     ORDER BY e.seq DESC LIMIT 1) AS result_data \
             FROM session_threads t \
             WHERE t.workspace_id = $1 AND t.session_id = $2 AND t.id = ANY($3)",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(child_thread_ids)
        .fetch_all(&mut *conn)
        .await?;
        let mut map = HashMap::with_capacity(rows.len());
        for row in rows {
            let result_text = row.result_data.as_ref().and_then(|data| {
                data.get("content").and_then(Value::as_array).map(|blocks| {
                    blocks
                        .iter()
                        .filter_map(|block| block.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("\n")
                })
            });
            map.insert(
                row.id.clone(),
                ChildDelegationState {
                    thread_id: row.id,
                    status: row.status,
                    stop_reason: row.stop_reason,
                    archived_at: row.archived_at,
                    has_active_run: row.has_active_run,
                    result_text,
                },
            );
        }
        Ok(map)
    }

    /// Ensures a queued child thread run is runnable during parent parking recovery.
    pub async fn ensure_child_run_runnable(
        &self,
        workspace_id: &str,
        session_id: &str,
        child_thread_id: &str,
    ) -> Result<(), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query(
            "UPDATE harness_runs SET runnable = true, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
               AND state = 'queued' AND runnable = false",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(child_thread_id)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(())
    }

    /// Reports whether any other non-archived thread in the session still needs the shared work.
    pub async fn other_threads_need_work(
        &self,
        workspace_id: &str,
        session_id: &str,
        exclude_thread_id: &str,
    ) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let needed: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 FROM session_threads t \
                 WHERE t.workspace_id = $1 AND t.session_id = $2 \
                   AND t.id <> $3 AND t.archived_at IS NULL \
                   AND ( \
                       t.status IN ('running', 'rescheduling') \
                       OR EXISTS(SELECT 1 FROM harness_runs hr \
                                 WHERE hr.workspace_id = t.workspace_id \
                                   AND hr.session_id = t.session_id \
                                   AND hr.thread_id = t.id \
                                   AND hr.state NOT IN ('completed', 'cancelled', 'failed')) \
                       OR EXISTS(SELECT 1 FROM harness_tool_calls c \
                                 WHERE c.workspace_id = t.workspace_id \
                                   AND c.session_id = t.session_id \
                                   AND c.thread_id = t.id \
                                   AND c.family = 'builtin' \
                                   AND c.state = 'dispatched') \
                   ) \
             )",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(exclude_thread_id)
        .fetch_one(&mut *conn)
        .await?;
        Ok(needed)
    }
}
