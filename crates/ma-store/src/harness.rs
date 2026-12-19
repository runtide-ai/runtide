// SPDX-License-Identifier: Apache-2.0

//! Durable harness runs, attempts, tool-call projections, and lease fencing.

use serde_json::Value;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use crate::sessions::{NewSessionEvent, SessionEventRow};
use crate::work::SessionFence;
use crate::{Store, StoreError};

mod claims;
mod context;
mod interrupt;

pub use self::claims::CLAIM_BATCH_MAX;

const RUN_COLUMNS: &str = "id, workspace_id, session_id, thread_id, turn_start_seq, state, \
    runnable, wake_reason, cursor_seq, lease_owner, lease_epoch, lease_expires_at, \
    created_at, updated_at, completed_at";
const ATTEMPT_COLUMNS: &str = "id, workspace_id, session_id, thread_id, run_id, start_event_id, \
    provider_id, wire_model, request_manifest, state, provider_state, usage, error, \
    started_at, ended_at";
const TOOL_CALL_COLUMNS: &str = "tool_use_id, workspace_id, session_id, thread_id, run_id, \
    family, name, state, work_id, claim_generation, result_event_id, mcp_snapshot_sha256, \
    created_at, updated_at";

/// Conflict message returned when `commit_harness` would append
/// `session.status_running` over an unhandled `user.interrupt`.
pub const INTERRUPT_PENDING_CONFLICT: &str = "interrupt_pending";

/// Locked session projection read by `commit_harness`: lifecycle state,
/// outcome evaluations, usage, and archive timestamp.
#[derive(sqlx::FromRow)]
struct LockedSession {
    status: String,
    stop_reason: Option<Value>,
    outcome_evaluations: Value,
    usage: Value,
    archived_at: Option<OffsetDateTime>,
}

/// Stored harness run.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct HarnessRunRow {
    /// Run id (`hrun_...`).
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Executing thread.
    pub thread_id: String,
    /// Sequence of the event that opened the turn.
    pub turn_start_seq: i64,
    /// Run lifecycle state.
    pub state: String,
    /// Whether the scheduler should claim the run.
    pub runnable: bool,
    /// Last wake reason.
    pub wake_reason: Option<String>,
    /// Consumer cursor hint.
    pub cursor_seq: i64,
    /// Active owner id.
    pub lease_owner: Option<String>,
    /// Fencing epoch.
    pub lease_epoch: i64,
    /// Lease expiry.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Creation time.
    pub created_at: OffsetDateTime,
    /// Last update.
    pub updated_at: OffsetDateTime,
    /// Terminal time.
    pub completed_at: Option<OffsetDateTime>,
}

/// Stored model attempt.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct HarnessModelAttemptRow {
    /// Attempt id.
    pub id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Executing thread.
    pub thread_id: String,
    /// Run id.
    pub run_id: String,
    /// `span.model_request_start` event id.
    pub start_event_id: String,
    /// Provider id.
    pub provider_id: String,
    /// Wire model id.
    pub wire_model: String,
    /// Request manifest.
    pub request_manifest: Value,
    /// Attempt state.
    pub state: String,
    /// Opaque provider state.
    pub provider_state: Value,
    /// Usage snapshot.
    pub usage: Value,
    /// Error snapshot.
    pub error: Option<Value>,
    /// Start time.
    pub started_at: OffsetDateTime,
    /// End time.
    pub ended_at: Option<OffsetDateTime>,
}

/// Stored harness tool-call projection.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct HarnessToolCallRow {
    /// Canonical tool-use event id.
    pub tool_use_id: String,
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Executing thread.
    pub thread_id: String,
    /// Run id.
    pub run_id: String,
    /// Tool family.
    pub family: String,
    /// Tool name.
    pub name: String,
    /// Tool-call state.
    pub state: String,
    /// Worker work id when dispatched.
    pub work_id: Option<String>,
    /// Worker claim generation when dispatched.
    pub claim_generation: Option<i64>,
    /// Canonical result event id.
    pub result_event_id: Option<String>,
    /// Digest of the agent snapshot when an MCP confirmation was requested.
    pub mcp_snapshot_sha256: Option<String>,
    /// Created time.
    pub created_at: OffsetDateTime,
    /// Updated time.
    pub updated_at: OffsetDateTime,
}

/// Fenced owner handle for harness writes.
#[derive(Debug, Clone)]
pub struct HarnessLease {
    /// Owning workspace.
    pub workspace_id: String,
    /// Owning session.
    pub session_id: String,
    /// Executing thread.
    pub thread_id: String,
    /// Run id.
    pub run_id: String,
    /// Sequence of the event that opened the turn.
    pub turn_start_seq: i64,
    /// Owner identity.
    pub owner_id: String,
    /// Fencing epoch.
    pub epoch: i64,
}

/// Atomic harness run mutation as part of a commit.
#[derive(Debug, Clone, Default)]
pub struct HarnessRunUpdate {
    /// New state.
    pub state: Option<String>,
    /// New runnable flag.
    pub runnable: Option<bool>,
    /// New wake reason (outer Some sets, inner None clears).
    pub wake_reason: Option<Option<String>>,
    /// New cursor hint.
    pub cursor_seq: Option<i64>,
    /// Release the active lease after the commit.
    pub release_lease: bool,
}

/// Session projection mutation as part of a harness commit.
#[derive(Debug, Clone, Default)]
pub struct HarnessSessionUpdate {
    /// New session status.
    pub status: Option<String>,
    /// New stop reason (outer Some sets/replaces).
    pub stop_reason: Option<Value>,
    /// New cumulative usage value.
    pub usage: Option<Value>,
}

/// Attempt write/update.
#[derive(Debug, Clone)]
pub struct HarnessAttemptWrite {
    /// Attempt id.
    pub id: String,
    /// Start event id.
    pub start_event_id: String,
    /// Provider id.
    pub provider_id: String,
    /// Wire model id.
    pub wire_model: String,
    /// Request manifest.
    pub request_manifest: Value,
    /// Attempt state.
    pub state: String,
    /// Opaque provider state.
    pub provider_state: Value,
    /// Usage snapshot.
    pub usage: Value,
    /// Error snapshot.
    pub error: Option<Value>,
}

/// Tool-call projection write/update.
#[derive(Debug, Clone)]
pub struct HarnessToolCallWrite {
    /// Canonical tool-use event id.
    pub tool_use_id: String,
    /// Tool family.
    pub family: String,
    /// Tool name.
    pub name: String,
    /// Tool-call state.
    pub state: String,
    /// Worker work id.
    pub work_id: Option<String>,
    /// Worker claim generation.
    pub claim_generation: Option<i64>,
    /// Canonical result event id.
    pub result_event_id: Option<String>,
    /// Digest of the agent snapshot when an MCP confirmation was requested.
    pub mcp_snapshot_sha256: Option<String>,
}

/// One atomic harness commit.
#[derive(Debug, Clone, Default)]
pub struct HarnessCommit {
    /// Events to append.
    pub events: Vec<NewSessionEvent>,
    /// Session projection update.
    pub session: Option<HarnessSessionUpdate>,
    /// Run projection update.
    pub run: HarnessRunUpdate,
    /// Attempts to upsert.
    pub attempts: Vec<HarnessAttemptWrite>,
    /// Tool calls to upsert.
    pub tool_calls: Vec<HarnessToolCallWrite>,
}

/// Result of claiming a run.
#[derive(Debug, Clone)]
pub struct ClaimedRun {
    /// Claimed run.
    pub run: HarnessRunRow,
    /// Lease handle for commits.
    pub lease: HarnessLease,
}

fn is_user_follow_up_event(event_type: &str) -> bool {
    matches!(
        event_type,
        "user.message" | "user.tool_result" | "user.custom_tool_result" | "user.tool_confirmation"
    )
}

fn run_id() -> String {
    format!("hrun_{}", uuid::Uuid::now_v7().simple())
}

impl Store {
    /// Creates or wakes the active harness run for newly appended session events.
    pub(crate) async fn wake_harness_on_events_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        thread_id: &str,
        rows: &[SessionEventRow],
        session_status: &str,
        stop_reason: Option<&Value>,
    ) -> Result<(), StoreError> {
        let relevant = rows
            .iter()
            .find(|row| is_user_follow_up_event(&row.event_type))
            .or_else(|| {
                rows.iter().find(|row| {
                    row.event_type == "user.interrupt"
                        && matches!(session_status, "running" | "rescheduling")
                })
            });
        let Some(relevant) = relevant else {
            return Ok(());
        };
        let active: Option<HarnessRunRow> = sqlx::query_as::<_, HarnessRunRow>(&format!(
            "SELECT {RUN_COLUMNS} FROM harness_runs \
             WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
               AND state NOT IN ('completed', 'cancelled', 'failed') FOR UPDATE"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(run) = active {
            sqlx::query(
                "UPDATE harness_runs SET runnable = true, wake_reason = $2, updated_at = now() \
                 WHERE id = $1",
            )
            .bind(&run.id)
            .bind(&relevant.event_type)
            .execute(&mut **tx)
            .await?;
            return Ok(());
        }
        if session_status == "terminated" {
            return Ok(());
        }
        if session_status == "idle"
            && stop_reason
                .and_then(|value| value.get("type"))
                .and_then(Value::as_str)
                == Some("requires_action")
            && !matches!(
                relevant.event_type.as_str(),
                "user.tool_result"
                    | "user.custom_tool_result"
                    | "user.tool_confirmation"
                    | "user.interrupt"
            )
        {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO harness_runs \
             (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, \
              wake_reason, cursor_seq) \
             VALUES ($1, $2, $3, $4, $5, 'queued', true, $6, 0)",
        )
        .bind(run_id())
        .bind(workspace_id)
        .bind(session_id)
        .bind(thread_id)
        .bind(relevant.seq)
        .bind(&relevant.event_type)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Wakes any active harness run waiting on a stopped/expired worker claim.
    pub(crate) async fn wake_harness_for_session_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        reason: &str,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE harness_runs SET runnable = true, wake_reason = $3, updated_at = now() \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND state NOT IN ('completed', 'cancelled', 'failed')",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(reason)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Wakes harness runs waiting on a worker claim that stopped, was reclaimed,
    /// or whose heartbeat lease expired.
    pub async fn wake_expired_worker_runs(
        &self,
        workspace_id: Option<&str>,
    ) -> Result<u64, StoreError> {
        const WAKE_EXPIRED_SQL: &str = "UPDATE harness_runs hr \
             SET runnable = true, wake_reason = 'work_expired', updated_at = now() \
             FROM sessions s \
             WHERE s.workspace_id = hr.workspace_id AND s.id = hr.session_id \
               AND hr.state = 'waiting_worker' \
               AND hr.runnable = false \
               AND ($1::text IS NULL OR hr.workspace_id = $1) \
               AND EXISTS ( \
                   SELECT 1 FROM harness_tool_calls c \
                   LEFT JOIN environment_work w \
                     ON w.workspace_id = c.workspace_id \
                    AND w.environment_id = s.environment_id \
                    AND w.id = c.work_id \
                   WHERE c.workspace_id = hr.workspace_id \
                     AND c.session_id = hr.session_id \
                     AND c.state = 'dispatched' \
                     AND ( \
                         w.id IS NULL \
                         OR w.state IN ('stopped', 'stopping') \
                         OR (c.claim_generation IS NOT NULL \
                             AND w.claim_generation <> c.claim_generation \
                             AND NOT (c.claim_generation = 0 \
                                      AND w.claim_generation = 1)) \
                         OR (w.state IN ('starting', 'active') \
                             AND COALESCE(w.latest_heartbeat_at, w.acknowledged_at, w.claimed_at) IS NOT NULL \
                             AND COALESCE(w.latest_heartbeat_at, w.acknowledged_at, w.claimed_at) \
                                 + (w.heartbeat_ttl_seconds * interval '1 second') <= now()) \
                     ) \
               )";
        let result = if let Some(ws) = workspace_id {
            let mut conn = self.scoped_conn(ws).await?;
            let result = sqlx::query(WAKE_EXPIRED_SQL)
                .bind(workspace_id)
                .execute(&mut *conn)
                .await?;
            conn.finish().await?;
            result
        } else {
            sqlx::query(WAKE_EXPIRED_SQL)
                .bind(workspace_id)
                .execute(self.pool())
                .await?
        };
        Ok(result.rows_affected())
    }

    /// Renews an active harness lease. Returns false if ownership was lost.
    pub async fn renew_harness_lease(
        &self,
        lease: &HarnessLease,
        lease_ttl_seconds: i64,
    ) -> Result<bool, StoreError> {
        if lease_ttl_seconds <= 0 {
            return Err(StoreError::Invalid(
                "lease_ttl_seconds must be positive".to_owned(),
            ));
        }
        let now = OffsetDateTime::now_utc();
        let expires = now
            .checked_add(time::Duration::seconds(lease_ttl_seconds))
            .ok_or_else(|| StoreError::Invalid("lease ttl is out of range".to_owned()))?;
        let mut conn = self.scoped_conn(&lease.workspace_id).await?;
        let result = sqlx::query(
            "UPDATE harness_runs SET lease_expires_at = $6, updated_at = $5 \
             WHERE id = $1 AND workspace_id = $2 AND session_id = $3 AND thread_id = $4 \
               AND lease_owner = $7 AND lease_epoch = $8 AND state NOT IN ('completed', 'cancelled', 'failed') \
               AND lease_expires_at > $5",
        )
        .bind(&lease.run_id)
        .bind(&lease.workspace_id)
        .bind(&lease.session_id)
        .bind(&lease.thread_id)
        .bind(now)
        .bind(expires)
        .bind(&lease.owner_id)
        .bind(lease.epoch)
        .execute(&mut *conn)
        .await?;
        conn.finish().await?;
        Ok(result.rows_affected() == 1)
    }

    /// Loads all canonical events for a session in ascending order.
    pub async fn load_all_session_events(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionEventRow>(
            "SELECT workspace_id, session_id, seq, id, thread_id, type AS event_type, data, created_at \
             FROM session_events WHERE workspace_id = $1 AND session_id = $2 \
             ORDER BY seq ASC",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Loads canonical events for a session after the given sequence in ascending order.
    pub async fn load_session_events_after(
        &self,
        workspace_id: &str,
        session_id: &str,
        after_seq: i64,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, SessionEventRow>(
            "SELECT workspace_id, session_id, seq, id, thread_id, type AS event_type, data, created_at \
             FROM session_events WHERE workspace_id = $1 AND session_id = $2 AND seq > $3 \
             ORDER BY seq ASC",
        )
        .bind(workspace_id)
        .bind(session_id)
        .bind(after_seq)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Lists model attempts for a session in ascending start order.
    pub async fn list_harness_attempts(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<HarnessModelAttemptRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, HarnessModelAttemptRow>(&format!(
            "SELECT {ATTEMPT_COLUMNS} FROM harness_model_attempts \
             WHERE workspace_id = $1 AND session_id = $2 \
             ORDER BY started_at ASC, id ASC"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Lists model attempts for a session that started at or after `started_at`.
    pub async fn list_harness_attempts_since(
        &self,
        workspace_id: &str,
        session_id: &str,
        started_at: OffsetDateTime,
    ) -> Result<Vec<HarnessModelAttemptRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, HarnessModelAttemptRow>(&format!(
            "SELECT {ATTEMPT_COLUMNS} FROM harness_model_attempts \
             WHERE workspace_id = $1 AND session_id = $2 AND started_at >= $3 \
             ORDER BY started_at ASC, id ASC"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .bind(started_at)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Lists all open tool calls for a session (recovery across runs).
    pub async fn list_session_tool_calls(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<Vec<HarnessToolCallRow>, StoreError> {
        let mut conn = self.scoped_conn(workspace_id).await?;
        sqlx::query_as::<_, HarnessToolCallRow>(&format!(
            "SELECT {TOOL_CALL_COLUMNS} FROM harness_tool_calls \
             WHERE workspace_id = $1 AND session_id = $2 \
               AND state IN ('pending_confirmation', 'dispatched', 'waiting_custom_result') \
             ORDER BY created_at ASC, tool_use_id ASC"
        ))
        .bind(workspace_id)
        .bind(session_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(Into::into)
    }

    /// Atomically verifies the lease, appends events, and updates harness projections.
    #[allow(clippy::too_many_lines, clippy::cognitive_complexity)]
    pub async fn commit_harness(
        &self,
        lease: &HarnessLease,
        commit: HarnessCommit,
    ) -> Result<Vec<SessionEventRow>, StoreError> {
        let mut tx = self.begin_scoped_tx(&lease.workspace_id).await?;
        // Lock order is session -> harness_runs to match append_events, which
        // locks the session first and wakes harness runs from inside the same
        // transaction.
        let session = sqlx::query_as::<_, LockedSession>(
            "SELECT status, stop_reason, outcome_evaluations, usage, archived_at \
             FROM sessions WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(&lease.workspace_id)
        .bind(&lease.session_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::NotFound)?;
        if session.archived_at.is_some() {
            return Err(StoreError::Invalid("session is archived".to_owned()));
        }
        let run = sqlx::query_as::<_, HarnessRunRow>(&format!(
            "SELECT {RUN_COLUMNS} FROM harness_runs \
             WHERE id = $1 AND workspace_id = $2 AND session_id = $3 AND thread_id = $4 FOR UPDATE"
        ))
        .bind(&lease.run_id)
        .bind(&lease.workspace_id)
        .bind(&lease.session_id)
        .bind(&lease.thread_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(StoreError::HarnessLeaseLost)?;
        let now = OffsetDateTime::now_utc();
        if run.lease_owner.as_deref() != Some(lease.owner_id.as_str())
            || run.lease_epoch != lease.epoch
            || run.lease_expires_at.is_none_or(|expiry| expiry <= now)
        {
            return Err(StoreError::HarnessLeaseLost);
        }
        if commit
            .events
            .iter()
            .any(|event| event.event_type == "session.status_running")
        {
            let last_lifecycle: Option<String> = sqlx::query_scalar(
                "SELECT type FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND seq >= $3 \
                   AND type IN ('user.interrupt', 'session.status_running', \
                                'session.status_idle', 'session.status_terminated') \
                 ORDER BY seq DESC LIMIT 1",
            )
            .bind(&lease.workspace_id)
            .bind(&lease.session_id)
            .bind(run.turn_start_seq)
            .fetch_optional(&mut *tx)
            .await?;
            if last_lifecycle.as_deref() == Some("user.interrupt") {
                let idle_requires_action = session.status == "idle"
                    && session
                        .stop_reason
                        .as_ref()
                        .and_then(|value| value.get("type"))
                        .and_then(Value::as_str)
                        == Some("requires_action");
                if !idle_requires_action {
                    return Err(StoreError::Conflict(INTERRUPT_PENDING_CONFLICT.to_owned()));
                }
            }
        }
        let existing = Self::load_existing_events(
            &mut tx,
            &lease.workspace_id,
            &lease.session_id,
            &commit.events,
        )
        .await?;
        let mut next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = $1",
        )
        .bind(&lease.session_id)
        .fetch_one(&mut *tx)
        .await?;
        let mut outcomes = session
            .outcome_evaluations
            .as_array()
            .cloned()
            .unwrap_or_default();
        let (new_rows, new_count, _) = Self::append_event_rows(
            &mut tx,
            &lease.workspace_id,
            &lease.session_id,
            &lease.thread_id,
            &commit.events,
            &existing,
            &mut next_seq,
            &mut outcomes,
        )
        .await?;
        let rows = Self::ordered_event_rows(&commit.events, &existing, &new_rows);
        let session_update = commit.session.unwrap_or_default();
        let session_changed = session_update.status.is_some()
            || session_update.stop_reason.is_some()
            || session_update.usage.is_some();
        let status = session_update.status.as_deref().unwrap_or(&session.status);
        let stop_reason = session_update
            .stop_reason
            .or_else(|| session.stop_reason.clone());
        let usage = session_update
            .usage
            .unwrap_or_else(|| session.usage.clone());
        if new_count > 0 || session_changed {
            sqlx::query(
                "UPDATE sessions SET status = $3, stop_reason = $4, usage = $5, \
                    outcome_evaluations = $6, revision = revision + 1, updated_at = now() \
                 WHERE workspace_id = $1 AND id = $2",
            )
            .bind(&lease.workspace_id)
            .bind(&lease.session_id)
            .bind(status)
            .bind(&stop_reason)
            .bind(&usage)
            .bind(Value::Array(outcomes))
            .execute(&mut *tx)
            .await?;
        }
        if status == "terminated" {
            Self::stop_session_work_and_revoke_tokens(
                &mut tx,
                &lease.workspace_id,
                &lease.session_id,
            )
            .await?;
        }
        for attempt in &commit.attempts {
            let terminal = attempt.state != "started";
            sqlx::query(
                "INSERT INTO harness_model_attempts \
                 (id, workspace_id, session_id, thread_id, run_id, start_event_id, provider_id, \
                  wire_model, request_manifest, state, provider_state, usage, error, ended_at) \
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13, \
                    CASE WHEN $14 THEN now() ELSE NULL END) \
                 ON CONFLICT (id) DO UPDATE SET \
                    state = EXCLUDED.state, provider_state = EXCLUDED.provider_state, \
                    usage = EXCLUDED.usage, error = EXCLUDED.error, \
                    ended_at = CASE WHEN $14 THEN now() ELSE harness_model_attempts.ended_at END",
            )
            .bind(&attempt.id)
            .bind(&lease.workspace_id)
            .bind(&lease.session_id)
            .bind(&lease.thread_id)
            .bind(&lease.run_id)
            .bind(&attempt.start_event_id)
            .bind(&attempt.provider_id)
            .bind(&attempt.wire_model)
            .bind(&attempt.request_manifest)
            .bind(&attempt.state)
            .bind(&attempt.provider_state)
            .bind(&attempt.usage)
            .bind(&attempt.error)
            .bind(terminal)
            .execute(&mut *tx)
            .await?;
            if terminal {
                crate::usage::record_usage_tx(
                    &mut tx,
                    crate::usage::UsageLedgerEntry {
                        workspace_id: &lease.workspace_id,
                        session_id: &lease.session_id,
                        attempt_id: &attempt.id,
                        provider_id: &attempt.provider_id,
                        model: &attempt.wire_model,
                        usage: crate::usage::TokenUsage::from_json(&attempt.usage),
                    },
                )
                .await?;
            }
        }
        for call in &commit.tool_calls {
            sqlx::query(
                "INSERT INTO harness_tool_calls \
                 (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, \
                  work_id, claim_generation, result_event_id, mcp_snapshot_sha256) \
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) \
                 ON CONFLICT (tool_use_id) DO UPDATE SET \
                    state = EXCLUDED.state, work_id = COALESCE(EXCLUDED.work_id, harness_tool_calls.work_id), \
                    claim_generation = COALESCE(EXCLUDED.claim_generation, harness_tool_calls.claim_generation), \
                    result_event_id = COALESCE(EXCLUDED.result_event_id, harness_tool_calls.result_event_id), \
                    mcp_snapshot_sha256 = COALESCE(EXCLUDED.mcp_snapshot_sha256, harness_tool_calls.mcp_snapshot_sha256), \
                    updated_at = now()",
            )
            .bind(&call.tool_use_id)
            .bind(&lease.workspace_id)
            .bind(&lease.session_id)
            .bind(&lease.thread_id)
            .bind(&lease.run_id)
            .bind(&call.family)
            .bind(&call.name)
            .bind(&call.state)
            .bind(&call.work_id)
            .bind(call.claim_generation)
            .bind(&call.result_event_id)
            .bind(&call.mcp_snapshot_sha256)
            .execute(&mut *tx)
            .await?;
        }
        let run_update = commit.run;
        if run_update.state.is_some()
            || run_update.runnable.is_some()
            || run_update.wake_reason.is_some()
            || run_update.cursor_seq.is_some()
            || run_update.release_lease
        {
            let requested_state = run_update.state.as_deref().unwrap_or(&run.state);
            let requested_terminal =
                matches!(requested_state, "completed" | "cancelled" | "failed");
            // A concurrent append may set runnable=true on the active run after
            // the owner's snapshot. Never overwrite that wake with a terminal
            // state; keep the run claimable so the accepted input is processed.
            let user_follow_up = run
                .wake_reason
                .as_deref()
                .is_some_and(is_user_follow_up_event);
            let follow_up =
                requested_terminal && run.runnable && user_follow_up && status != "terminated";
            let next_state = if follow_up { "queued" } else { requested_state };
            let terminal = requested_terminal && !follow_up;
            let runnable = if follow_up {
                Some(true)
            } else if requested_terminal {
                Some(false)
            } else {
                run_update.runnable
            };
            sqlx::query(
                "UPDATE harness_runs SET \
                    state = $2, \
                    runnable = COALESCE($3, runnable), \
                    wake_reason = CASE WHEN $4 THEN $5 WHEN $8 THEN NULL ELSE wake_reason END, \
                    cursor_seq = COALESCE($6, cursor_seq), \
                    lease_owner = CASE WHEN $7 THEN NULL ELSE lease_owner END, \
                    lease_expires_at = CASE WHEN $7 THEN NULL ELSE lease_expires_at END, \
                    completed_at = CASE WHEN $8 THEN COALESCE(completed_at, now()) ELSE completed_at END, \
                    updated_at = now() \
                 WHERE id = $1",
            )
            .bind(&lease.run_id)
            .bind(next_state)
            .bind(runnable)
            .bind(run_update.wake_reason.is_some())
            .bind(run_update.wake_reason.flatten())
            .bind(run_update.cursor_seq)
            .bind(run_update.release_lease || terminal || follow_up)
            .bind(terminal)
            .execute(&mut *tx)
            .await?;
        }
        if new_count > 0 {
            Self::notify_session(&mut tx, &lease.workspace_id, &lease.session_id).await?;
        }
        tx.commit().await?;
        Ok(rows)
    }

    /// Validates a worker-supplied tool result against open calls and claim fencing.
    pub(crate) async fn validate_worker_tool_result_tx(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        fence: Option<&SessionFence>,
        event_type: &str,
        payload: &Value,
    ) -> Result<(), StoreError> {
        let Some(fence) = fence else {
            return Ok(());
        };
        let (id_field, family, expected_state) = if event_type == "user.tool_result" {
            ("tool_use_id", "builtin", "dispatched")
        } else {
            ("custom_tool_use_id", "custom", "waiting_custom_result")
        };
        let Some(tool_use_id) = payload.get(id_field).and_then(Value::as_str) else {
            return Err(StoreError::Invalid("tool result id is missing".to_owned()));
        };
        let row: Option<(String, String, Option<String>, Option<i64>)> = sqlx::query_as(
            "SELECT family, state, work_id, claim_generation FROM harness_tool_calls \
             WHERE tool_use_id = $1 AND workspace_id = $2 AND session_id = $3 FOR UPDATE",
        )
        .bind(tool_use_id)
        .bind(workspace_id)
        .bind(session_id)
        .fetch_optional(&mut **tx)
        .await?;
        let Some((row_family, state, work_id, claim_generation)) = row else {
            return Err(StoreError::Invalid(
                "tool result does not match an open tool call".to_owned(),
            ));
        };
        let confirmed = if state == "pending_confirmation" && expected_state == "dispatched" {
            sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS( \
                    SELECT 1 FROM session_events \
                    WHERE workspace_id = $1 AND session_id = $2 \
                      AND type = 'user.tool_confirmation' \
                      AND data->>'tool_use_id' = $3 \
                      AND data->>'result' = 'allow')",
            )
            .bind(workspace_id)
            .bind(session_id)
            .bind(tool_use_id)
            .fetch_one(&mut **tx)
            .await?
        } else {
            false
        };
        if row_family != family || (state != expected_state && !confirmed) {
            return Err(StoreError::Invalid(
                "tool result does not match an open tool call".to_owned(),
            ));
        }
        if let Some(row_work) = work_id {
            if row_work != fence.work_id {
                return Err(StoreError::SessionTokenStale);
            }
            let generation_ok = claim_generation.is_none_or(|generation| {
                generation == fence.claim_generation
                    || (generation == 0 && fence.claim_generation == 1)
            });
            if !generation_ok {
                return Err(StoreError::SessionTokenStale);
            }
        }
        Ok(())
    }
}
