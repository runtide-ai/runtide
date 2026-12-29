// SPDX-License-Identifier: Apache-2.0

//! Retention sweeps, deletion tombstones, and restore reconciliation.

use serde_json::Value;

mod bounded;
mod candidates;
mod sweep;
mod tombstones;

/// Default session metadata retention in days after terminal/archived state.
pub const DEFAULT_SESSION_METADATA_RETENTION_DAYS: i64 = 90;
/// Default session event retention in days after terminal/archived state.
pub const DEFAULT_SESSION_EVENTS_RETENTION_DAYS: i64 = 30;
/// Default audit log retention in days.
pub const DEFAULT_AUDIT_LOG_RETENTION_DAYS: i64 = 180;
/// Default retention in days for idle `environment_work_workers` records.
///
/// Worker rows are refreshed on every poll, so a row is deleted only after
/// `last_polled_at` is older than this window. The window must exceed the
/// worker poll cadence and the longest single running-work lifetime because
/// retention must outlive any active worker; work reclamation itself depends
/// on heartbeat TTL rather than this table.
pub const DEFAULT_ENVIRONMENT_WORK_WORKER_RETENTION_DAYS: i64 = 7;
/// Default retention in days for `session_tokens` belonging to terminal
/// (`stopped`) `environment_work` rows.
///
/// A token is eligible only when its work's terminal timestamp
/// (`COALESCE(stopped_at, updated_at)`) and, when present, its `revoked_at` are
/// both older than this window. Non-terminal work tokens (`queued`, `starting`,
/// `active`, `stopping`) are never deleted regardless of age. Retention must
/// exceed the longest running work lifetime and stopping grace so a live
/// claim's token cannot expire.
pub const DEFAULT_SESSION_TOKEN_RETENTION_DAYS: i64 = 7;
/// Default retention in days for terminal (`stopped`) `environment_work` rows.
///
/// Non-terminal work (`queued`, `starting`, `active`, `stopping`) is never
/// deleted regardless of age. Retention must exceed the longest running work
/// lifetime and stopping grace so recent run history remains queryable.
pub const DEFAULT_ENVIRONMENT_WORK_RETENTION_DAYS: i64 = 30;
/// Default retention in days for terminal non-current launches and revoked launch credentials.
pub const DEFAULT_WORKER_LAUNCH_HISTORY_RETENTION_DAYS: i64 = 30;
/// Default rows considered per bounded retention/tombstone batch.
pub const DEFAULT_RETENTION_BATCH: i64 = 100;
/// Default maximum attempts before an exhausted tombstone is re-queued with a
/// fresh retry budget.
pub const DEFAULT_TOMBSTONE_MAX_ATTEMPTS: i32 = 5;

const MAX_RETENTION_OVERRIDE_DAYS: i64 = 36_500;

/// Effective retention policy for one workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Days after terminal/archived state before session metadata is deleted.
    pub session_metadata_days: i64,
    /// Days after terminal/archived state before session events are deleted.
    pub session_events_days: i64,
    /// Days before audit log rows are deleted.
    pub audit_log_days: i64,
    /// Days after last poll before idle worker records are deleted.
    pub environment_work_worker_days: i64,
    /// Days before session tokens of terminal (`stopped`) work are deleted.
    pub session_token_days: i64,
    /// Days after terminal state before stopped work rows are deleted.
    pub environment_work_days: i64,
    /// Days after terminal state before terminal non-current launches and revoked launch credentials are deleted.
    pub worker_launch_history_days: i64,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            session_metadata_days: DEFAULT_SESSION_METADATA_RETENTION_DAYS,
            session_events_days: DEFAULT_SESSION_EVENTS_RETENTION_DAYS,
            audit_log_days: DEFAULT_AUDIT_LOG_RETENTION_DAYS,
            environment_work_worker_days: DEFAULT_ENVIRONMENT_WORK_WORKER_RETENTION_DAYS,
            session_token_days: DEFAULT_SESSION_TOKEN_RETENTION_DAYS,
            environment_work_days: DEFAULT_ENVIRONMENT_WORK_RETENTION_DAYS,
            worker_launch_history_days: DEFAULT_WORKER_LAUNCH_HISTORY_RETENTION_DAYS,
        }
    }
}

impl RetentionPolicy {
    /// Parses workspace `retention_overrides` JSON, falling back to defaults when absent or invalid.
    #[must_use]
    pub fn from_overrides(overrides: &Value) -> Self {
        let defaults = Self::default();
        let launch_key = "worker_launch_history_days";
        let launch = override_days(overrides, launch_key, defaults.worker_launch_history_days);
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
            environment_work_worker_days: override_days(
                overrides,
                "environment_work_worker_days",
                defaults.environment_work_worker_days,
            ),
            session_token_days: override_days(
                overrides,
                "session_token_days",
                defaults.session_token_days,
            ),
            environment_work_days: override_days(
                overrides,
                "environment_work_days",
                defaults.environment_work_days,
            ),
            worker_launch_history_days: launch,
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
    /// Idle `environment_work_workers` rows deleted.
    pub work_workers_deleted: u64,
    /// Eligible terminal-work `session_tokens` rows deleted directly (not FK cascades).
    pub session_tokens_deleted: u64,
    /// Terminal (`stopped`) `environment_work` rows deleted.
    pub terminal_work_deleted: u64,
    /// Terminal non-current launch rows deleted.
    pub worker_launches_deleted: u64,
    /// Revoked launch-bound environment credentials deleted.
    pub worker_launch_credentials_deleted: u64,
    /// Expired worker launch rate-lane windows deleted.
    pub worker_rate_lane_windows_deleted: u64,
    /// Expired workspace rate windows deleted.
    pub rate_windows_deleted: u64,
}

impl RetentionSweepResult {
    /// Returns `true` when the sweep changed nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.event_tombstones == 0
            && self.session_tombstones == 0
            && self.audit_rows_deleted == 0
            && self.session_deleted_events_purged == 0
            && self.work_workers_deleted == 0
            && self.session_tokens_deleted == 0
            && self.terminal_work_deleted == 0
            && self.worker_launches_deleted == 0
            && self.worker_launch_credentials_deleted == 0
            && self.worker_rate_lane_windows_deleted == 0
            && self.rate_windows_deleted == 0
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

#[cfg(test)]
mod tests;
