// SPDX-License-Identifier: Apache-2.0

//! Session thread queries and lifecycle.

use time::OffsetDateTime;

use super::{SessionThreadRow, StoreError, THREAD_COLUMNS};
use crate::Store;

impl Store {
    /// Lists threads for a session.
    pub async fn list_session_threads(
        &self,
        workspace_id: &str,
        session_id: &str,
        after_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SessionThreadRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM sessions WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(session_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND ($3::text IS NULL OR id > $3) \
             ORDER BY id ASC LIMIT $4"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(after_id)
        .bind(limit)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Fetches one session thread.
    pub async fn get_session_thread(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionThreadRow>(&format!(
            "SELECT {THREAD_COLUMNS} FROM session_threads \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut *conn)
        .await?
        .ok_or(StoreError::NotFound)
    }

    /// Archives a session thread.
    pub async fn archive_session_thread(
        &self,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
        actor: &str,
    ) -> Result<SessionThreadRow, StoreError> {
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let session: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
            "SELECT archived_at FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await?;
        match session {
            None => return Err(StoreError::NotFound),
            Some(Some(_)) => {
                return Err(StoreError::Conflict("session is archived".to_owned()));
            }
            Some(None) => {}
        }
        let row = sqlx::query_as::<_, SessionThreadRow>(&format!(
            "UPDATE session_threads SET archived_at = COALESCE(archived_at, now()), \
             updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 AND id = $3 \
             RETURNING {THREAD_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        sqlx::query(
            "UPDATE sessions SET revision = revision + 1, updated_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(session_id)
        .execute(&mut *tx)
        .await?;
        self.append_audit(
            &mut tx,
            workspace_id,
            actor,
            "session_thread.archive",
            Some("session_thread"),
            Some(thread_id),
            "success",
            None,
        )
        .await?;
        tx.commit().await?;
        Ok(row)
    }
}
