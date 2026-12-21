// SPDX-License-Identifier: Apache-2.0

//! Bounded retention sweep enqueueing deletion tombstones and pruning audit rows.

use serde_json::Value;

use super::{RetentionPolicy, RetentionSweepResult};
use crate::{Store, StoreError};

impl Store {
    /// Enqueues retention tombstones for archived/terminal sessions and deletes
    /// expired audit rows according to each workspace's effective policy.
    ///
    /// Each workspace runs in its own transaction with explicit workspace RLS
    /// context; every statement is bounded by `batch_limit`.
    pub async fn sweep_retention(
        &self,
        batch_limit: i64,
    ) -> Result<RetentionSweepResult, StoreError> {
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "retention batch limit must be greater than zero".to_owned(),
            ));
        }
        let workspaces: Vec<(String, Value)> =
            sqlx::query_as("SELECT id, retention_overrides FROM workspaces ORDER BY id ASC")
                .fetch_all(self.pool())
                .await?;
        let mut totals = RetentionSweepResult::default();
        for (workspace_id, overrides) in workspaces {
            let policy = RetentionPolicy::from_overrides(&overrides);
            let mut tx = self.begin_scoped_tx(&workspace_id).await?;
            let event_tombstones = sqlx::query(
                "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
                 SELECT s.workspace_id, 'session_events', s.id \
                 FROM sessions s \
                 WHERE s.workspace_id = $1 \
                   AND (s.archived_at IS NOT NULL OR s.status = 'terminated') \
                   AND COALESCE(s.archived_at, s.updated_at) \
                       < now() - ($2::double precision * interval '1 day') \
                   AND EXISTS ( \
                     SELECT 1 FROM session_events e \
                     WHERE e.workspace_id = s.workspace_id AND e.session_id = s.id \
                   ) \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM deletion_tombstones t \
                     WHERE t.workspace_id = s.workspace_id \
                       AND t.resource_type = 'session_events' \
                       AND t.resource_id = s.id \
                   ) \
                 ORDER BY COALESCE(s.archived_at, s.updated_at) ASC, s.id ASC \
                 LIMIT $3 \
                 ON CONFLICT (resource_type, resource_id) DO NOTHING",
            )
            .bind(&workspace_id)
            .bind(policy.session_events_days)
            .bind(batch_limit)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let session_tombstones = sqlx::query(
                "INSERT INTO deletion_tombstones (workspace_id, resource_type, resource_id) \
                 SELECT s.workspace_id, 'session', s.id \
                 FROM sessions s \
                 WHERE s.workspace_id = $1 \
                   AND (s.archived_at IS NOT NULL OR s.status = 'terminated') \
                   AND COALESCE(s.archived_at, s.updated_at) \
                       < now() - ($2::double precision * interval '1 day') \
                   AND NOT EXISTS ( \
                     SELECT 1 FROM deletion_tombstones t \
                     WHERE t.workspace_id = s.workspace_id \
                       AND t.resource_type = 'session' \
                       AND t.resource_id = s.id \
                   ) \
                 ORDER BY COALESCE(s.archived_at, s.updated_at) ASC, s.id ASC \
                 LIMIT $3 \
                 ON CONFLICT (resource_type, resource_id) DO NOTHING",
            )
            .bind(&workspace_id)
            .bind(policy.session_metadata_days)
            .bind(batch_limit)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let audit_rows_deleted = sqlx::query(
                "WITH expired AS ( \
                   SELECT id FROM audit_log \
                   WHERE workspace_id = $1 \
                     AND created_at < now() - ($2::double precision * interval '1 day') \
                   ORDER BY created_at ASC, id ASC \
                   LIMIT $3 \
                   FOR UPDATE SKIP LOCKED \
                 ) \
                 DELETE FROM audit_log AS target \
                 USING expired \
                 WHERE target.id = expired.id",
            )
            .bind(&workspace_id)
            .bind(policy.audit_log_days)
            .bind(batch_limit)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let session_deleted_events_purged = sqlx::query(
                "WITH expired AS ( \
                   SELECT session_id, seq FROM session_deleted_events \
                   WHERE workspace_id = $1 \
                     AND processed_at < now() - ($2::double precision * interval '1 day') \
                   ORDER BY processed_at ASC, session_id ASC, seq ASC \
                   LIMIT $3 \
                   FOR UPDATE SKIP LOCKED \
                 ) \
                 DELETE FROM session_deleted_events AS target \
                 USING expired \
                 WHERE target.workspace_id = $1 \
                   AND target.session_id = expired.session_id \
                   AND target.seq = expired.seq",
            )
            .bind(&workspace_id)
            .bind(policy.session_events_days)
            .bind(batch_limit)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if audit_rows_deleted > 0 {
                self.append_audit(
                    &mut tx,
                    &workspace_id,
                    "system:retention",
                    "audit.retention_delete",
                    Some("workspace"),
                    Some(&workspace_id),
                    "success",
                    None,
                )
                .await?;
            }
            tx.commit().await?;
            totals.event_tombstones += event_tombstones;
            totals.session_tombstones += session_tombstones;
            totals.audit_rows_deleted += audit_rows_deleted;
            totals.session_deleted_events_purged += session_deleted_events_purged;
        }
        Ok(totals)
    }
}
