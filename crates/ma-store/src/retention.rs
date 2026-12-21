// SPDX-License-Identifier: Apache-2.0

//! Retention sweeps, deletion tombstones, and restore reconciliation.

use serde_json::Value;
use sqlx::{FromRow, Postgres, Transaction};
use time::OffsetDateTime;

use crate::{Store, StoreError};

mod sweep;

/// Default session metadata retention in days after terminal/archived state.
pub const DEFAULT_SESSION_METADATA_RETENTION_DAYS: i64 = 90;
/// Default session event retention in days after terminal/archived state.
pub const DEFAULT_SESSION_EVENTS_RETENTION_DAYS: i64 = 30;
/// Default audit log retention in days.
pub const DEFAULT_AUDIT_LOG_RETENTION_DAYS: i64 = 180;
/// Default rows considered per bounded retention/tombstone batch.
pub const DEFAULT_RETENTION_BATCH: i64 = 100;
/// Default maximum attempts before a tombstone stops being claimed.
pub const DEFAULT_TOMBSTONE_MAX_ATTEMPTS: i32 = 5;

const MAX_RETENTION_OVERRIDE_DAYS: i64 = 36_500;
const MAX_ERROR_CHARS: usize = 1000;

/// Effective retention policy for one workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Days after terminal/archived state before session metadata is deleted.
    pub session_metadata_days: i64,
    /// Days after terminal/archived state before session events are deleted.
    pub session_events_days: i64,
    /// Days before audit log rows are deleted.
    pub audit_log_days: i64,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            session_metadata_days: DEFAULT_SESSION_METADATA_RETENTION_DAYS,
            session_events_days: DEFAULT_SESSION_EVENTS_RETENTION_DAYS,
            audit_log_days: DEFAULT_AUDIT_LOG_RETENTION_DAYS,
        }
    }
}

impl RetentionPolicy {
    /// Parses workspace `retention_overrides` JSON, falling back to defaults for
    /// absent or invalid values.
    #[must_use]
    pub fn from_overrides(overrides: &Value) -> Self {
        let defaults = Self::default();
        Self {
            session_metadata_days: override_days(
                overrides,
                "session_metadata_days",
                defaults.session_metadata_days,
            ),
            session_events_days: override_days(
                overrides,
                "session_events_days",
                defaults.session_events_days,
            ),
            audit_log_days: override_days(overrides, "audit_log_days", defaults.audit_log_days),
        }
    }
}

fn override_days(overrides: &Value, key: &str, default: i64) -> i64 {
    overrides
        .get(key)
        .and_then(Value::as_i64)
        .filter(|days| (1..=MAX_RETENTION_OVERRIDE_DAYS).contains(days))
        .unwrap_or(default)
}

/// Counts produced by one bounded retention sweep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionSweepResult {
    /// Session event deletion tombstones enqueued.
    pub event_tombstones: u64,
    /// Session metadata deletion tombstones enqueued.
    pub session_tombstones: u64,
    /// Expired audit rows deleted.
    pub audit_rows_deleted: u64,
    /// Expired `session.deleted` sentinel rows purged.
    pub session_deleted_events_purged: u64,
}

impl RetentionSweepResult {
    /// Returns `true` when the sweep changed nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.event_tombstones == 0
            && self.session_tombstones == 0
            && self.audit_rows_deleted == 0
            && self.session_deleted_events_purged == 0
    }
}

/// Counts produced by one bounded tombstone processing call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TombstoneBatchResult {
    /// Tombstones claimed in this call.
    pub claimed: u64,
    /// Tombstones completed successfully.
    pub completed: u64,
    /// Tombstones whose processing failed and were retried later.
    pub failed: u64,
}

/// Counts produced by restore tombstone replay.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TombstoneReplayResult {
    /// Workspaces inspected.
    pub workspaces: u64,
    /// Sessions deleted by session tombstones.
    pub sessions_deleted: u64,
    /// Session events deleted by event tombstones.
    pub session_events_deleted: u64,
    /// Tombstones transitioned to completed.
    pub tombstones_completed: u64,
}

#[derive(Debug, FromRow)]
struct TombstoneRow {
    id: i64,
    workspace_id: String,
    resource_type: String,
    resource_id: String,
}

fn truncate_error(error: &str) -> String {
    error.chars().take(MAX_ERROR_CHARS).collect()
}

fn tombstone_audit_action(resource_type: &str) -> &'static str {
    match resource_type {
        "session_events" => "session.events.retention_delete",
        "session" => "session.retention_delete",
        _ => "retention.tombstone",
    }
}

impl Store {
    /// Claims and processes up to `batch_limit` deletion tombstones.
    ///
    /// Only pending/failed tombstones with `attempts < max_attempts` are
    /// claimed. Session and event tombstones require the target session to be
    /// archived or terminated so active data is never deleted by retention.
    pub async fn process_deletion_tombstones(
        &self,
        batch_limit: i64,
        max_attempts: i32,
    ) -> Result<TombstoneBatchResult, StoreError> {
        if batch_limit <= 0 {
            return Err(StoreError::Invalid(
                "tombstone batch limit must be greater than zero".to_owned(),
            ));
        }
        if max_attempts <= 0 {
            return Err(StoreError::Invalid(
                "tombstone max attempts must be greater than zero".to_owned(),
            ));
        }
        let workspaces: Vec<String> =
            sqlx::query_scalar("SELECT id FROM workspaces ORDER BY id ASC")
                .fetch_all(self.pool())
                .await?;
        let mut result = TombstoneBatchResult::default();
        let mut remaining = batch_limit;
        let mut attempted: Vec<i64> = Vec::new();
        'workspaces: for workspace_id in workspaces {
            while remaining > 0 {
                let mut tx = self.begin_scoped_tx(&workspace_id).await?;
                let row = sqlx::query_as::<_, TombstoneRow>(
                    "SELECT id, workspace_id, resource_type, resource_id \
                     FROM deletion_tombstones \
                     WHERE workspace_id = $1 AND status IN ('pending', 'failed') \
                       AND attempts < $2 AND id <> ALL($3) \
                     ORDER BY requested_at ASC, id ASC \
                     LIMIT 1 \
                     FOR UPDATE SKIP LOCKED",
                )
                .bind(&workspace_id)
                .bind(max_attempts)
                .bind(&attempted)
                .fetch_optional(&mut *tx)
                .await?;
                let Some(row) = row else {
                    tx.rollback().await?;
                    continue 'workspaces;
                };
                match Self::apply_tombstone_tx(&mut tx, &row).await {
                    Ok(()) => {
                        sqlx::query(
                            "UPDATE deletion_tombstones \
                             SET status = 'completed', attempts = attempts + 1, \
                                 completed_at = now(), last_error = NULL \
                             WHERE id = $1",
                        )
                        .bind(row.id)
                        .execute(&mut *tx)
                        .await?;
                        self.append_audit(
                            &mut tx,
                            &row.workspace_id,
                            "system:retention",
                            tombstone_audit_action(&row.resource_type),
                            Some("session"),
                            Some(&row.resource_id),
                            "success",
                            None,
                        )
                        .await?;
                        tx.commit().await?;
                        result.claimed += 1;
                        result.completed += 1;
                    }
                    Err(error) => {
                        tx.rollback().await?;
                        let message = truncate_error(&error.to_string());
                        let mut fail_tx = self.begin_scoped_tx(&row.workspace_id).await?;
                        sqlx::query(
                            "UPDATE deletion_tombstones \
                             SET status = 'failed', attempts = attempts + 1, last_error = $2 \
                             WHERE id = $1 AND status <> 'completed'",
                        )
                        .bind(row.id)
                        .bind(&message)
                        .execute(&mut *fail_tx)
                        .await?;
                        self.append_audit(
                            &mut fail_tx,
                            &row.workspace_id,
                            "system:retention",
                            "retention.tombstone_failed",
                            Some(&row.resource_type),
                            Some(&row.resource_id),
                            "failure",
                            None,
                        )
                        .await?;
                        fail_tx.commit().await?;
                        result.claimed += 1;
                        result.failed += 1;
                    }
                }
                attempted.push(row.id);
                remaining -= 1;
            }
        }
        Ok(result)
    }

    async fn apply_tombstone_tx(
        tx: &mut Transaction<'_, Postgres>,
        row: &TombstoneRow,
    ) -> Result<(), StoreError> {
        match row.resource_type.as_str() {
            "session_events" => {
                Self::ensure_session_retention_eligible_tx(tx, &row.workspace_id, &row.resource_id)
                    .await?;
                sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1 AND session_id = $2")
                    .bind(&row.workspace_id)
                    .bind(&row.resource_id)
                    .execute(&mut **tx)
                    .await?;
                sqlx::query(
                    "DELETE FROM session_events WHERE workspace_id = $1 AND session_id = $2",
                )
                .bind(&row.workspace_id)
                .bind(&row.resource_id)
                .execute(&mut **tx)
                .await?;
            }
            "session" => {
                Self::ensure_session_retention_eligible_tx(tx, &row.workspace_id, &row.resource_id)
                    .await?;
                sqlx::query("DELETE FROM event_outbox WHERE workspace_id = $1 AND session_id = $2")
                    .bind(&row.workspace_id)
                    .bind(&row.resource_id)
                    .execute(&mut **tx)
                    .await?;
                sqlx::query("DELETE FROM sessions WHERE workspace_id = $1 AND id = $2")
                    .bind(&row.workspace_id)
                    .bind(&row.resource_id)
                    .execute(&mut **tx)
                    .await?;
            }
            other => {
                return Err(StoreError::Invalid(format!(
                    "unsupported deletion tombstone resource type {other:?}"
                )));
            }
        }
        Ok(())
    }

    async fn ensure_session_retention_eligible_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(), StoreError> {
        let state: Option<(String, Option<OffsetDateTime>)> = sqlx::query_as(
            "SELECT status, archived_at FROM sessions \
             WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some((status, archived_at)) = state
            && status != "terminated"
            && archived_at.is_none()
        {
            return Err(StoreError::Conflict(
                "session is active; retention deletion refused".to_owned(),
            ));
        }
        Ok(())
    }

    /// Reapplies deletion tombstones to already-restored data.
    ///
    /// Used after restoring a backup snapshot so sessions and events recorded
    /// as deleted are not resurrected. Runs per workspace under explicit RLS
    /// context so it works with privileged or non-bypass restore roles.
    pub async fn replay_deletion_tombstones(&self) -> Result<TombstoneReplayResult, StoreError> {
        let workspaces: Vec<String> =
            sqlx::query_scalar("SELECT id FROM workspaces ORDER BY id ASC")
                .fetch_all(self.pool())
                .await?;
        let mut result = TombstoneReplayResult::default();
        for workspace_id in workspaces {
            let mut tx = self.begin_scoped_tx(&workspace_id).await?;
            let sessions_deleted = sqlx::query(
                "DELETE FROM sessions AS s \
                 USING deletion_tombstones AS t \
                 WHERE t.workspace_id = $1 AND t.resource_type = 'session' \
                   AND t.workspace_id = s.workspace_id AND t.resource_id = s.id",
            )
            .bind(&workspace_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            let session_events_deleted = sqlx::query(
                "DELETE FROM session_events AS e \
                 USING deletion_tombstones AS t \
                 WHERE t.workspace_id = $1 AND t.resource_type = 'session_events' \
                   AND t.workspace_id = e.workspace_id AND t.resource_id = e.session_id",
            )
            .bind(&workspace_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            sqlx::query(
                "DELETE FROM event_outbox AS o \
                 USING deletion_tombstones AS t \
                 WHERE t.workspace_id = $1 \
                   AND t.resource_type IN ('session', 'session_events') \
                   AND t.workspace_id = o.workspace_id AND t.resource_id = o.session_id",
            )
            .bind(&workspace_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "DELETE FROM session_deleted_events AS d \
                 USING deletion_tombstones AS t \
                 WHERE t.workspace_id = $1 \
                   AND t.resource_type IN ('session', 'session_events') \
                   AND t.workspace_id = d.workspace_id AND t.resource_id = d.session_id",
            )
            .bind(&workspace_id)
            .execute(&mut *tx)
            .await?;
            let tombstones_completed = sqlx::query(
                "UPDATE deletion_tombstones \
                 SET status = 'completed', completed_at = COALESCE(completed_at, now()), \
                     last_error = NULL \
                 WHERE workspace_id = $1 \
                   AND resource_type IN ('session', 'session_events') \
                   AND status <> 'completed'",
            )
            .bind(&workspace_id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            tx.commit().await?;
            result.workspaces += 1;
            result.sessions_deleted += sessions_deleted;
            result.session_events_deleted += session_events_deleted;
            result.tombstones_completed += tombstones_completed;
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn policy_defaults_and_overrides() {
        let defaults = RetentionPolicy::from_overrides(&json!({}));
        assert_eq!(defaults.session_metadata_days, 90);
        assert_eq!(defaults.session_events_days, 30);
        assert_eq!(defaults.audit_log_days, 180);

        let overridden = RetentionPolicy::from_overrides(&json!({
            "session_metadata_days": 120,
            "session_events_days": 45,
            "audit_log_days": 365,
        }));
        assert_eq!(overridden.session_metadata_days, 120);
        assert_eq!(overridden.session_events_days, 45);
        assert_eq!(overridden.audit_log_days, 365);
    }

    #[test]
    fn invalid_overrides_fall_back_to_defaults() {
        let policy = RetentionPolicy::from_overrides(&json!({
            "session_metadata_days": 0,
            "session_events_days": -5,
            "audit_log_days": "long",
        }));
        assert_eq!(policy, RetentionPolicy::default());
    }
}
