// SPDX-License-Identifier: Apache-2.0

//! Worker heartbeats, lease extension, and work stop transitions.

use ma_domain::WorkState;
use sqlx::{Postgres, Transaction};
use time::format_description::well_known::Rfc3339;
use time::{OffsetDateTime, UtcOffset};

use super::WORK_COLUMNS;
use super::fence::{heartbeat_lease_live, lock_environment_work_row};
use super::types::{EnvironmentWorkRow, SessionFence, WorkHeartbeat};
use crate::{Store, StoreError};

/// Minimum accepted heartbeat lease TTL in seconds.
pub(super) const MIN_HEARTBEAT_TTL_SECONDS: i32 = 5;
/// Maximum accepted heartbeat lease TTL in seconds.
pub(super) const MAX_HEARTBEAT_TTL_SECONDS: i32 = 300;

/// Clamps a client-requested heartbeat TTL into the server-owned lease range.
#[must_use]
pub(super) fn clamp_heartbeat_ttl(ttl_seconds: i32) -> i32 {
    ttl_seconds.clamp(MIN_HEARTBEAT_TTL_SECONDS, MAX_HEARTBEAT_TTL_SECONDS)
}

fn format_timestamp_ms(timestamp: OffsetDateTime) -> String {
    let utc = timestamp.to_offset(UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        utc.year(),
        u8::from(utc.month()),
        utc.day(),
        utc.hour(),
        utc.minute(),
        utc.second(),
        utc.millisecond()
    )
}

async fn validate_heartbeat_ttl_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
    desired_ttl_seconds: Option<i32>,
) -> Result<(), StoreError> {
    let Some(ttl) = desired_ttl_seconds else {
        return Ok(());
    };
    if ttl > 0 {
        return Ok(());
    }
    // Preserve error precedence: an archived or missing environment is
    // NotFound before an invalid TTL is rejected.
    let environment_active: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM environments \
         WHERE workspace_id = $1 AND id = $2 AND archived_at IS NULL)",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .fetch_one(&mut **tx)
    .await?;
    if !environment_active {
        return Err(StoreError::NotFound);
    }
    Err(StoreError::Invalid(
        "desired_ttl_seconds must be positive".to_owned(),
    ))
}

impl Store {
    /// Processes a worker heartbeat with expected-heartbeat and lease checks.
    pub async fn heartbeat_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        work_id: &str,
        expected_last_heartbeat: Option<&str>,
        desired_ttl_seconds: Option<i32>,
        fence: Option<&SessionFence>,
    ) -> Result<WorkHeartbeat, StoreError> {
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        validate_heartbeat_ttl_tx(&mut tx, workspace_id, environment_id, desired_ttl_seconds)
            .await?;
        let locked = lock_environment_work_row(
            &mut tx,
            workspace_id,
            environment_id,
            work_id,
            fence.map(|fence| fence.token_id.as_str()),
        )
        .await?
        .ok_or(StoreError::NotFound)?;
        let fence_token_active = locked.fence_token_active;
        let row = locked.work;
        if let Some(fence) = fence {
            if fence.workspace_id != workspace_id
                || row.id != fence.work_id
                || row.data_id != fence.session_id
                || row.claim_generation != fence.claim_generation
                || !fence_token_active
            {
                return Err(StoreError::PreconditionFailed(
                    "session token is no longer active".to_owned(),
                ));
            }
            let lease_live = heartbeat_lease_live(
                row.latest_heartbeat_at,
                row.acknowledged_at,
                row.claimed_at,
                row.heartbeat_ttl_seconds,
                now,
            );
            if !lease_live {
                return Err(StoreError::PreconditionFailed(
                    "heartbeat lease has expired".to_owned(),
                ));
            }
        }
        if let Some(expected) = expected_last_heartbeat {
            let matches = if expected == "NO_HEARTBEAT" {
                row.latest_heartbeat_at.is_none()
            } else if let Some(latest) = row.latest_heartbeat_at {
                OffsetDateTime::parse(expected, &Rfc3339)
                    .map(|parsed| format_timestamp_ms(parsed) == format_timestamp_ms(latest))
                    .unwrap_or(false)
            } else {
                false
            };
            if !matches {
                return Err(StoreError::PreconditionFailed(
                    "heartbeat precondition did not match".to_owned(),
                ));
            }
        }
        if row.state == WorkState::Stopped.as_str() {
            tx.commit().await?;
            return Ok(WorkHeartbeat {
                last_heartbeat: row.latest_heartbeat_at.or(row.claimed_at).unwrap_or(now),
                lease_extended: false,
                state: WorkState::Stopped.as_str(),
                ttl_seconds: clamp_heartbeat_ttl(row.heartbeat_ttl_seconds),
            });
        }
        if row.state == WorkState::Stopping.as_str() {
            let ttl = clamp_heartbeat_ttl(desired_ttl_seconds.unwrap_or(row.heartbeat_ttl_seconds));
            sqlx::query(
                "UPDATE environment_work \
                 SET latest_heartbeat_at = $4, heartbeat_ttl_seconds = $5, \
                     revision = revision + 1, updated_at = $4 \
                 WHERE workspace_id = $1 AND environment_id = $2 AND id = $3",
            )
            .bind(workspace_id)
            .bind(environment_id)
            .bind(work_id)
            .bind(now)
            .bind(ttl)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok(WorkHeartbeat {
                last_heartbeat: now,
                lease_extended: false,
                state: WorkState::Stopping.as_str(),
                ttl_seconds: ttl,
            });
        }
        if row.state == WorkState::Queued.as_str() {
            return Err(StoreError::PreconditionFailed(
                "work must be acknowledged before heartbeating".to_owned(),
            ));
        }
        if !heartbeat_lease_live(
            row.latest_heartbeat_at,
            row.acknowledged_at,
            row.claimed_at,
            row.heartbeat_ttl_seconds,
            now,
        ) {
            return Err(StoreError::PreconditionFailed(
                "heartbeat lease has expired".to_owned(),
            ));
        }
        let ttl = clamp_heartbeat_ttl(desired_ttl_seconds.unwrap_or(row.heartbeat_ttl_seconds));
        let new_state = if row.state == WorkState::Starting.as_str() {
            WorkState::Active.as_str()
        } else {
            row.state.as_str()
        };
        // Keep `claimed_at` untouched so steady-state active heartbeats avoid
        // modifying any indexed column and qualify for Postgres HOT updates.
        sqlx::query(
            "UPDATE environment_work \
             SET state = $6, latest_heartbeat_at = $4, \
                 started_at = COALESCE(started_at, $4), \
                 heartbeat_ttl_seconds = $5, revision = revision + 1, updated_at = $4 \
             WHERE workspace_id = $1 AND environment_id = $2 AND id = $3",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .bind(now)
        .bind(ttl)
        .bind(new_state)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(WorkHeartbeat {
            last_heartbeat: now,
            lease_extended: true,
            state: if new_state == WorkState::Starting.as_str() {
                WorkState::Starting.as_str()
            } else {
                WorkState::Active.as_str()
            },
            ttl_seconds: ttl,
        })
    }

    /// Stops a work item; forced or queued items stop immediately.
    pub async fn stop_environment_work(
        &self,
        workspace_id: &str,
        environment_id: &str,
        work_id: &str,
        force: bool,
        fence: Option<&SessionFence>,
    ) -> Result<EnvironmentWorkRow, StoreError> {
        let now = OffsetDateTime::now_utc();
        let mut tx = self.begin_scoped_tx(workspace_id).await?;
        let locked = lock_environment_work_row(
            &mut tx,
            workspace_id,
            environment_id,
            work_id,
            fence.map(|fence| fence.token_id.as_str()),
        )
        .await?
        .ok_or(StoreError::NotFound)?;
        let fence_token_active = locked.fence_token_active;
        let row = locked.work;
        if let Some(fence) = fence {
            if fence.workspace_id != workspace_id
                || row.id != fence.work_id
                || row.data_id != fence.session_id
                || row.claim_generation != fence.claim_generation
                || !fence_token_active
            {
                return Err(StoreError::SessionTokenStale);
            }
            let lease_live = heartbeat_lease_live(
                row.latest_heartbeat_at,
                row.acknowledged_at,
                row.claimed_at,
                row.heartbeat_ttl_seconds,
                now,
            );
            if !matches!(
                WorkState::parse(&row.state),
                Some(WorkState::Starting | WorkState::Active | WorkState::Stopping)
            ) || !lease_live
            {
                return Err(StoreError::SessionTokenStale);
            }
        }
        if row.state == WorkState::Stopped.as_str() {
            return Err(StoreError::Conflict("work is already stopped".to_owned()));
        }
        let immediate = force || row.state == WorkState::Queued.as_str();
        let new_state = if immediate {
            WorkState::Stopped.as_str()
        } else {
            WorkState::Stopping.as_str()
        };
        let updated = sqlx::query_as::<_, EnvironmentWorkRow>(&format!(
            "UPDATE environment_work \
             SET state = $4, stop_requested_at = COALESCE(stop_requested_at, $5), \
                 stopped_at = CASE WHEN $6 THEN COALESCE(stopped_at, $5) ELSE stopped_at END, \
                 claim_worker_id = CASE WHEN $6 THEN NULL ELSE claim_worker_id END, \
                 claimed_at = CASE WHEN $6 THEN NULL ELSE claimed_at END, \
                 revision = revision + 1, updated_at = $5 \
             WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
             RETURNING {WORK_COLUMNS}"
        ))
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .bind(new_state)
        .bind(now)
        .bind(immediate)
        .fetch_one(&mut *tx)
        .await?;
        let session_id = (updated.data_type == "session").then(|| updated.data_id.clone());
        tx.commit().await?;
        if let Some(session_id) = session_id
            && let Err(error) = self
                .wake_harness_for_session_after_commit(workspace_id, &session_id, "work_stopped")
                .await
        {
            // The stopped work row is already committed; report the committed
            // state and let the durable compensation sweep re-wake the run.
            tracing::warn!(
                workspace_id = %workspace_id,
                session_id = %session_id,
                error = %error,
                "failed to wake harness after stopping work"
            );
        }
        Ok(updated)
    }
}
