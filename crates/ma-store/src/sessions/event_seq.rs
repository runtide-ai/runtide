// SPDX-License-Identifier: Apache-2.0

//! Current maximum session/thread event sequence lookups.

use sqlx::{Postgres, Transaction};

use super::StoreError;
use crate::Store;

/// Returns the current maximum event sequence for a session when the caller
/// has already established session/workspace scope inside `tx`.
pub(crate) async fn load_max_event_seq_unscoped(
    tx: &mut Transaction<'_, Postgres>,
    session_id: &str,
) -> Result<i64, StoreError> {
    sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = $1")
        .bind(session_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(Into::into)
}

impl Store {
    /// Returns the current maximum sequence for a session or thread.
    pub async fn max_session_event_seq(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: Option<&str>,
    ) -> Result<i64, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let primary: Option<String> = sqlx::query_scalar(
            "SELECT (SELECT id FROM session_threads \
                     WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL \
                     ORDER BY created_at ASC, id ASC LIMIT 1) \
             FROM sessions WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        let primary_view = match (thread_id, primary.as_deref()) {
            (None, _) => true,
            (Some(tid), Some(primary_id)) => tid == primary_id,
            (Some(_), None) => false,
        };
        if let Some(tid) = thread_id {
            let exists: Option<String> = sqlx::query_scalar(
                "SELECT id FROM session_threads \
                 WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(tid)
            .fetch_optional(&mut *conn)
            .await?;
            if exists.is_none() {
                return Err(StoreError::NotFound);
            }
        }
        let seq: i64 = if primary_view {
            sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 0) FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND primary_visible = true",
            )
            .bind(workspace_id)
            .bind(session_id)
            .fetch_one(&mut *conn)
            .await?
        } else {
            sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 0) FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(thread_id)
            .fetch_one(&mut *conn)
            .await?
        };
        Ok(seq)
    }
}
