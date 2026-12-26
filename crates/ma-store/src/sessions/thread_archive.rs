// SPDX-License-Identifier: Apache-2.0

//! Session thread archival and authorization.

use std::collections::HashMap;

use ma_domain::authorization::{Action, ResourceType};
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::threads::{compute_frozen_thread_stats, thread_agent_name, thread_terminated_event};
use super::{
    SessionStatusWrite, SessionThreadRow, StoreError, THREAD_COLUMNS, format_rfc3339,
    transition_session_status_tx,
};
use crate::Store;
use crate::resource_access::ResourceAccess;

async fn cancel_thread_execution_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'cancelled', runnable = false, wake_reason = NULL, \
             lease_owner = NULL, lease_expires_at = NULL, \
             completed_at = COALESCE(completed_at, now()), updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "UPDATE harness_tool_calls \
         SET state = 'cancelled', updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state IN ('pending_confirmation', 'dispatched', 'waiting_custom_result', 'waiting_thread')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

impl Store {
    /// Archives a child thread under the caller's compiled session `edit` scope.
    pub async fn authorized_archive_session_thread(
        &self,
        access: &ResourceAccess<'_>,
        session_id: &str,
        thread_id: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let workspace_id = access.subject.workspace_id.as_str();
        let mut gate = self
            .begin_authorized_point(
                access,
                ResourceType::Session,
                session_id,
                Action::Edit,
                true,
            )
            .await?;
        let row = self
            .archive_session_thread_tx(
                &mut gate.tx,
                workspace_id,
                session_id,
                thread_id,
                access.actor,
            )
            .await?;
        gate.commit_allowed(self, access).await?;
        Ok(row)
    }

    async fn archive_session_thread_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
        actor: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let session: Option<(Option<OffsetDateTime>, String, Option<Value>)> = sqlx::query_as(
            "SELECT archived_at, status, stop_reason FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        let (session_status, session_stop_reason) = match session {
            None => return Err(StoreError::NotFound),
            Some((Some(_), _, _)) => {
                return Err(StoreError::Conflict("session is archived".to_owned()));
            }
            Some((None, status, stop_reason)) => (status, stop_reason),
        };
        let thread = sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3 FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if thread.parent_thread_id.is_none() {
            return Err(StoreError::Conflict(
                "cannot archive primary thread; archive the session instead".to_owned(),
            ));
        }
        if thread.archived_at.is_some() {
            return Ok(thread);
        }

        cancel_thread_execution_tx(tx, workspace_id, session_id, thread_id).await?;

        let now = OffsetDateTime::now_utc();
        let (active_seconds, stats) = compute_frozen_thread_stats(&thread, now);
        let row = sqlx::query_as::<_, SessionThreadRow>(&format!(
            "UPDATE session_threads \
             SET status = 'terminated', archived_at = $6::timestamptz, stop_reason = NULL, \
                 active_since = NULL, active_seconds = $4, stats = $5, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3 \
             RETURNING {THREAD_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .bind(active_seconds)
        .bind(&stats)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;

        let primary = Self::primary_thread_id(tx, session_id).await?;
        let mut next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = $1",
        )
        .bind(session_id)
        .fetch_one(&mut **tx)
        .await?;
        let ts = format_rfc3339(now);
        let agent_name = thread_agent_name(&thread.agent_snapshot);
        let terminated_ev = thread_terminated_event(thread_id, &agent_name, &ts);
        let mut outcomes = Vec::new();
        Self::append_event_rows(
            tx,
            workspace_id,
            session_id,
            &primary,
            thread_id,
            &[terminated_ev],
            &HashMap::new(),
            &mut next_seq,
            &mut outcomes,
        )
        .await?;

        // Wake the parent run if it has an open delegation waiting on this archived child.
        sqlx::query(
            "UPDATE harness_runs hr \
             SET runnable = true, wake_reason = 'child_thread_archived', updated_at = now() \
             WHERE hr.workspace_id = $1 AND hr.session_id = $2 \
               AND hr.state NOT IN ('completed', 'cancelled', 'failed') \
               AND EXISTS ( \
                   SELECT 1 FROM harness_tool_calls c \
                   WHERE c.workspace_id = hr.workspace_id \
                     AND c.session_id = hr.session_id \
                     AND c.run_id = hr.id \
                     AND c.family = 'subagent' \
                     AND c.state = 'waiting_thread' \
                     AND c.child_thread_id = $3 \
               )",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .execute(&mut **tx)
        .await?;

        let (agg_status, agg_stop, _) = crate::harness::recompute_session_aggregate_tx(
            tx,
            workspace_id,
            session_id,
            &primary,
            &session_status,
            session_stop_reason.as_ref(),
            None,
            None,
            &mut next_seq,
            &mut outcomes,
            now,
        )
        .await?;
        let _ = transition_session_status_tx(
            tx,
            workspace_id,
            session_id,
            &SessionStatusWrite {
                status: &agg_status,
                stop_reason: agg_stop.as_ref(),
                usage: None,
                outcome_evaluations: None,
                at: now,
            },
        )
        .await?;
        Self::notify_session(tx, workspace_id, session_id).await?;
        self.append_audit(
            tx,
            workspace_id,
            actor,
            "session_thread.archive",
            Some("session_thread"),
            Some(thread_id),
            "success",
            None,
        )
        .await?;
        Ok(row)
    }
}
