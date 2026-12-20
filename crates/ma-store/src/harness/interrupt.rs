// SPDX-License-Identifier: Apache-2.0

//! Turn-scoped interrupt polling for active harness runs.

use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::INTERRUPT_PENDING_CONFLICT;
use crate::{Store, StoreError};

#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_thread_active_and_interrupt_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    session_id: &str,
    thread_id: &str,
    turn_start_seq: i64,
    starting_running: bool,
    session_status: &str,
    session_stop_reason: Option<&Value>,
) -> Result<(), StoreError> {
    let thread_row: Option<(Option<OffsetDateTime>, String, Option<Value>)> = sqlx::query_as(
        "SELECT archived_at, status, stop_reason FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(thread_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((archived_at, thread_status, thread_stop)) = thread_row else {
        return Err(StoreError::HarnessLeaseLost);
    };
    if archived_at.is_some() {
        return Err(StoreError::HarnessLeaseLost);
    }
    if !starting_running {
        return Ok(());
    }
    let last_lifecycle: Option<String> = sqlx::query_scalar(
        "SELECT e.type FROM session_events e \
         WHERE e.workspace_id = $1 AND e.session_id = $2 AND e.seq >= $3 \
           AND ( \
               (e.thread_id = $4 AND e.type IN ( \
                   'user.interrupt', \
                   'session.status_running', 'session.status_idle', 'session.status_terminated', \
                   'session.thread_status_running', 'session.thread_status_idle', \
                   'session.thread_status_terminated' \
               )) \
               OR (e.type = 'user.interrupt' \
                   AND e.data->>'session_thread_id' IS NULL \
                   AND EXISTS ( \
                       SELECT 1 FROM session_threads pt \
                       WHERE pt.workspace_id = e.workspace_id \
                         AND pt.session_id = e.session_id \
                         AND pt.id = e.thread_id \
                         AND pt.parent_thread_id IS NULL \
                   )) \
           ) \
         ORDER BY e.seq DESC LIMIT 1",
    )
    .bind(workspace_id)
    .bind(session_id)
    .bind(turn_start_seq)
    .bind(thread_id)
    .fetch_optional(&mut **tx)
    .await?;
    if last_lifecycle.as_deref() == Some("user.interrupt") {
        let idle_requires_action = (thread_status == "idle"
            && thread_stop
                .as_ref()
                .and_then(|v| v.get("type"))
                .and_then(Value::as_str)
                == Some("requires_action"))
            || (session_status == "idle"
                && session_stop_reason
                    .and_then(|v| v.get("type"))
                    .and_then(Value::as_str)
                    == Some("requires_action"));
        if !idle_requires_action {
            return Err(StoreError::Conflict(INTERRUPT_PENDING_CONFLICT.to_owned()));
        }
    }
    Ok(())
}

impl Store {
    /// Reports whether the latest interrupt-relevant session event at or after
    /// `turn_start_seq` is an unhandled `user.interrupt`.
    pub async fn has_unhandled_interrupt(
        &self,
        workspace_id: &str,
        session_id: &str,
        turn_start_seq: i64,
    ) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let latest: Option<String> = sqlx::query_scalar(
            "SELECT type FROM session_events \
             WHERE workspace_id = $1 AND session_id = $2 AND seq >= $3 \
               AND type IN ('user.interrupt', 'session.status_running', \
                            'session.status_idle', 'session.status_terminated') \
             ORDER BY seq DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(turn_start_seq)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(latest.as_deref() == Some("user.interrupt"))
    }

    /// Reports whether the latest interrupt-relevant event for `thread_id` at or after
    /// `turn_start_seq` is an unhandled `user.interrupt` (targeted or session-wide broadcast).
    pub async fn has_unhandled_interrupt_for_thread(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
        turn_start_seq: i64,
    ) -> Result<bool, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let latest: Option<String> = sqlx::query_scalar(
            "SELECT e.type FROM session_events e \
             WHERE e.workspace_id = $1 AND e.session_id = $2 AND e.seq >= $3 \
               AND ( \
                   (e.thread_id = $4 AND e.type IN ( \
                       'user.interrupt', \
                       'session.status_running', 'session.status_idle', 'session.status_terminated', \
                       'session.thread_status_running', 'session.thread_status_idle', \
                       'session.thread_status_terminated' \
                   )) \
                   OR (e.type = 'user.interrupt' \
                       AND e.data->>'session_thread_id' IS NULL \
                       AND EXISTS ( \
                           SELECT 1 FROM session_threads pt \
                           WHERE pt.workspace_id = e.workspace_id \
                             AND pt.session_id = e.session_id \
                             AND pt.id = e.thread_id \
                             AND pt.parent_thread_id IS NULL \
                       )) \
               ) \
             ORDER BY e.seq DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(turn_start_seq)
        .bind(thread_id)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(latest.as_deref() == Some("user.interrupt"))
    }
}
