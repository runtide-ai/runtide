// SPDX-License-Identifier: Apache-2.0

//! Single-roundtrip harness session context loading.

use sqlx::{FromRow, Row};

use crate::sessions::{SESSION_COLUMNS, SessionRow, SessionThreadRow, THREAD_COLUMNS};
use crate::{Store, StoreError};

impl Store {
    /// Loads a session and its primary thread id for a harness cycle.
    pub async fn harness_session_context(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(SessionRow, String), StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let row = sqlx::query(&format!(
            "SELECT {SESSION_COLUMNS}, \
             (SELECT id FROM session_threads WHERE session_id = sessions.id \
              AND parent_thread_id IS NULL ORDER BY created_at ASC, id ASC LIMIT 1) \
              AS primary_thread_id \
             FROM sessions WHERE workspace_id = $1 AND id = $2"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        let session = SessionRow::from_row(&row)?;
        let primary_thread_id: Option<String> = row.try_get("primary_thread_id")?;
        let primary = primary_thread_id.ok_or(StoreError::NotFound)?;
        Ok((session, primary))
    }

    /// Loads the session, the claimed run's executing thread row, and the primary thread id.
    pub async fn harness_run_context(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
    ) -> Result<(SessionRow, SessionThreadRow, String), StoreError> {
        let (session, primary) = self
            .harness_session_context(workspace_id, session_id)
            .await?;
        let mut conn = self.scoped_conn(workspace_id).await?;
        let thread = sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)?;
        Ok((session, thread, primary))
    }
}
