// SPDX-License-Identifier: Apache-2.0

//! Read and recovery query helpers for multiagent thread scheduling (ADR 0045 / ADR 0072).

use std::collections::HashMap;

use serde_json::Value;
use time::OffsetDateTime;

use crate::{Store, StoreError};

/// Durable state of one delegated child thread turn used by parent settlement/recovery.
#[derive(Debug, Clone)]
pub struct ChildDelegationState {
    /// Child thread id.
    pub thread_id: String,
    /// Display name from the child thread's `agent_snapshot`.
    pub agent_name: String,
    /// Child thread status.
    pub status: String,
    /// Internal thread stop reason.
    pub stop_reason: Option<Value>,
    /// Archive timestamp, if archived.
    pub archived_at: Option<OffsetDateTime>,
    /// Whether the child still has a non-terminal `harness_runs` row.
    pub has_active_run: bool,
    /// Final text sent by the child to the primary thread after the dispatching call, if recorded.
    pub result_text: Option<String>,
}

/// Summary of one non-archived child thread used by `list_agents` and `send_to_agent` resume checks.
#[derive(Debug, Clone)]
pub struct ChildThreadSummary {
    /// Child thread id.
    pub thread_id: String,
    /// `"agent"` or `"inline"`.
    pub agent_type: String,
    /// Saved agent id, or `None` for inline threads.
    pub agent_id: Option<String>,
    /// Display name from the thread's `agent_snapshot`.
    pub agent_name: String,
    /// Current thread status (`running`, `idle`, `rescheduling`, `terminated`).
    pub status: String,
    /// Internal thread stop reason.
    pub stop_reason: Option<Value>,
    /// Whether the child has a non-terminal `harness_runs` row.
    pub has_active_run: bool,
    /// Whether a parent `waiting_thread` tool call currently targets this child.
    pub has_waiting_call: bool,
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

    /// Lists non-archived child threads for a session in `spawn_seq ASC` order, returning
    /// `(summaries, total_non_archived_count)`.
    pub async fn list_non_archived_child_threads(
        &self,
        workspace_id: &str,
        session_id: &str,
        limit: i64,
    ) -> Result<(Vec<ChildThreadSummary>, i64), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let total: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND parent_thread_id IS NOT NULL AND archived_at IS NULL",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(&mut *conn)
        .await?;
        #[derive(sqlx::FromRow)]
        struct Row {
            id: String,
            agent_snapshot: Value,
            status: String,
            stop_reason: Option<Value>,
            has_active_run: bool,
            has_waiting_call: bool,
        }
        let rows = sqlx::query_as::<_, Row>(
            "SELECT t.id, t.agent_snapshot, t.status, t.stop_reason, \
                    EXISTS(SELECT 1 FROM harness_runs hr \
                           WHERE hr.workspace_id = t.workspace_id \
                             AND hr.session_id = t.session_id \
                             AND hr.thread_id = t.id \
                             AND hr.state NOT IN ('completed', 'cancelled', 'failed')) AS has_active_run, \
                    EXISTS(SELECT 1 FROM harness_tool_calls c \
                           WHERE c.workspace_id = t.workspace_id \
                             AND c.session_id = t.session_id \
                             AND c.child_thread_id = t.id \
                             AND c.state = 'waiting_thread') AS has_waiting_call \
             FROM session_threads t \
             WHERE t.workspace_id = $1 AND t.session_id = $2 \
               AND t.parent_thread_id IS NOT NULL AND t.archived_at IS NULL \
             ORDER BY COALESCE(t.spawn_seq, 0) ASC, t.id ASC \
             LIMIT $3",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await?;
        let summaries = rows
            .into_iter()
            .map(|row| {
                let agent_type = row
                    .agent_snapshot
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("agent")
                    .to_owned();
                let agent_id = row
                    .agent_snapshot
                    .get("id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let agent_name = row
                    .agent_snapshot
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .unwrap_or("agent")
                    .to_owned();
                ChildThreadSummary {
                    thread_id: row.id,
                    agent_type,
                    agent_id,
                    agent_name,
                    status: row.status,
                    stop_reason: row.stop_reason,
                    has_active_run: row.has_active_run,
                    has_waiting_call: row.has_waiting_call,
                }
            })
            .collect();
        Ok((summaries, total))
    }

    /// Loads durable status and round-scoped final result message for open parent delegation
    /// `(tool_use_id, child_thread_id)` pairs, keyed by `tool_use_id`.
    ///
    /// Only considers `agent.thread_message_sent` rows strictly after the dispatching
    /// `agent.tool_use` event (`e.seq > call_event.seq`) so a resumed child turn never settles
    /// from an earlier turn's output.
    pub async fn load_child_delegation_states(
        &self,
        workspace_id: &str,
        session_id: &str,
        open_pairs: &[(String, String)],
    ) -> Result<HashMap<String, ChildDelegationState>, StoreError> {
        if open_pairs.is_empty() {
            return Ok(HashMap::new());
        }
        let mut conn = self.scoped_conn(workspace_id).await?;
        let tool_use_ids: Vec<&str> = open_pairs.iter().map(|(u, _)| u.as_str()).collect();
        let child_ids: Vec<&str> = open_pairs.iter().map(|(_, c)| c.as_str()).collect();
        #[derive(sqlx::FromRow)]
        struct Row {
            tool_use_id: String,
            id: String,
            agent_name: String,
            status: String,
            stop_reason: Option<Value>,
            archived_at: Option<OffsetDateTime>,
            has_active_run: bool,
            result_data: Option<Value>,
        }
        let rows = sqlx::query_as::<_, Row>(
            "SELECT p.tool_use_id, t.id, \
                    COALESCE(NULLIF(t.agent_snapshot->>'name', ''), 'agent') AS agent_name, \
                    t.status, t.stop_reason, t.archived_at, \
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
                       AND e.seq > COALESCE( \
                           (SELECT ce.seq FROM session_events ce \
                            WHERE ce.workspace_id = t.workspace_id \
                              AND ce.session_id = t.session_id \
                              AND ce.id = p.tool_use_id \
                            LIMIT 1), 0) \
                     ORDER BY e.seq DESC LIMIT 1) AS result_data \
             FROM UNNEST($3::text[], $4::text[]) AS p(tool_use_id, child_thread_id) \
             JOIN session_threads t \
               ON t.workspace_id = $1 AND t.session_id = $2 AND t.id = p.child_thread_id",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(&tool_use_ids)
        .bind(&child_ids)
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
                row.tool_use_id,
                ChildDelegationState {
                    thread_id: row.id,
                    agent_name: row.agent_name,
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
