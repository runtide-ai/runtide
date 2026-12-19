// SPDX-License-Identifier: Apache-2.0

//! Turn-scoped interrupt polling for active harness runs.

use crate::{Store, StoreError};

impl Store {
    /// Reports whether the latest interrupt-relevant session event at or after
    /// `turn_start_seq` is an unhandled `user.interrupt`. Only `session.status_*` events
    /// clear it, and interrupts before the active turn are ignored.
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
}
