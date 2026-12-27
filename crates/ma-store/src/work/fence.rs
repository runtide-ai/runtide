// SPDX-License-Identifier: Apache-2.0

//! Session claim fence checks, shared fence predicates, and work row locking.

use ma_domain::{SessionStatus, WorkState};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::WORK_COLUMNS;
use super::types::{EnvironmentWorkRow, SessionFence};
use crate::StoreError;

/// Locks and verifies a session claim fence inside an open transaction.
pub(crate) async fn check_session_fence_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    fence: Option<&SessionFence>,
) -> Result<(), StoreError> {
    check_session_fence_inner(tx, workspace_id, fence, false).await
}

/// Memory write-back may complete during a graceful stop before cleanup.
pub(crate) async fn check_session_memory_fence_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    fence: Option<&SessionFence>,
) -> Result<(), StoreError> {
    check_session_fence_inner(tx, workspace_id, fence, true).await
}

async fn check_session_fence_inner(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    fence: Option<&SessionFence>,
    allow_stopping: bool,
) -> Result<(), StoreError> {
    let Some(fence) = fence else {
        return Ok(());
    };
    if fence.workspace_id != workspace_id {
        return Err(StoreError::SessionTokenStale);
    }
    // Shared lock on the work row still serializes against claim rotation and
    // stop, while concurrent token-fenced writes on the same claim proceed.
    let row: Option<SessionFenceCheckRow> = sqlx::query_as(
        "SELECT w.state, w.claim_generation, w.data_id, w.latest_heartbeat_at, \
                w.acknowledged_at, w.claimed_at, w.heartbeat_ttl_seconds, \
                st.revoked_at, s.archived_at, s.status \
         FROM environment_work w \
         JOIN session_tokens st \
           ON st.workspace_id = w.workspace_id \
          AND st.work_id = w.id AND st.id = $3 \
         JOIN sessions s \
           ON s.workspace_id = w.workspace_id AND s.id = $4 \
         WHERE w.workspace_id = $1 AND w.id = $2 \
         FOR SHARE OF w",
    )
    .bind(workspace_id)
    .bind(&fence.work_id)
    .bind(&fence.token_id)
    .bind(&fence.session_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Err(StoreError::SessionTokenStale);
    };
    let work = SessionFenceWork {
        state: &row.state,
        claim_generation: row.claim_generation,
        data_id: &row.data_id,
        latest_heartbeat_at: row.latest_heartbeat_at,
        acknowledged_at: row.acknowledged_at,
        claimed_at: row.claimed_at,
        heartbeat_ttl_seconds: row.heartbeat_ttl_seconds,
    };
    let token = SessionFenceToken::Present {
        revoked_at: row.revoked_at,
    };
    let now = OffsetDateTime::now_utc();
    if !session_fence_live(
        &work,
        fence.claim_generation,
        &fence.session_id,
        token,
        allow_stopping,
        now,
    ) || row.archived_at.is_some()
        || row.status == SessionStatus::Terminated.as_str()
    {
        return Err(StoreError::SessionTokenStale);
    }
    Ok(())
}

#[derive(Debug, sqlx::FromRow)]
struct SessionFenceCheckRow {
    state: String,
    claim_generation: i64,
    data_id: String,
    latest_heartbeat_at: Option<OffsetDateTime>,
    acknowledged_at: Option<OffsetDateTime>,
    claimed_at: Option<OffsetDateTime>,
    heartbeat_ttl_seconds: i32,
    revoked_at: Option<OffsetDateTime>,
    archived_at: Option<OffsetDateTime>,
    status: String,
}

/// Whether `state` allows a session claim fence at all. `starting` and `active`
/// always qualify; `stopping` only when `allow_stopping` is set (bounded memory
/// write-back during a graceful stop).
#[must_use]
pub fn session_fence_state_allowed(state: &str, allow_stopping: bool) -> bool {
    match WorkState::parse(state) {
        Some(WorkState::Starting | WorkState::Active) => true,
        Some(WorkState::Stopping) => allow_stopping,
        _ => false,
    }
}

/// Whether a heartbeat lease is live at `now`: the latest heartbeat, falling
/// back to the acknowledgement and claim timestamps, plus the heartbeat TTL
/// must expire strictly after `now`.
#[must_use]
pub fn heartbeat_lease_live(
    latest_heartbeat_at: Option<OffsetDateTime>,
    acknowledged_at: Option<OffsetDateTime>,
    claimed_at: Option<OffsetDateTime>,
    ttl_seconds: i32,
    now: OffsetDateTime,
) -> bool {
    let Some(base) = latest_heartbeat_at.or(acknowledged_at).or(claimed_at) else {
        return false;
    };
    base.checked_add(time::Duration::seconds(i64::from(ttl_seconds)))
        .is_some_and(|expiry| expiry > now)
}

/// Work-claim fields that decide whether a session claim fence is live.
#[derive(Debug, Clone, Copy)]
pub struct SessionFenceWork<'a> {
    /// Work lifecycle state (`queued`, `starting`, `active`, `stopping`, `stopped`).
    pub state: &'a str,
    /// Claim generation recorded on the work row.
    pub claim_generation: i64,
    /// Session id bound to the work row (`environment_work.data_id`).
    pub data_id: &'a str,
    /// Latest heartbeat timestamp.
    pub latest_heartbeat_at: Option<OffsetDateTime>,
    /// Acknowledgement timestamp.
    pub acknowledged_at: Option<OffsetDateTime>,
    /// Claim timestamp.
    pub claimed_at: Option<OffsetDateTime>,
    /// Heartbeat TTL in seconds.
    pub heartbeat_ttl_seconds: i32,
}

impl SessionFenceWork<'_> {
    /// Whether the work state allows a fence check.
    #[must_use]
    pub fn state_allowed(&self, allow_stopping: bool) -> bool {
        session_fence_state_allowed(self.state, allow_stopping)
    }

    /// Whether the work row is bound to `claim_generation` and `session_id`.
    #[must_use]
    pub fn matches_claim(&self, claim_generation: i64, session_id: &str) -> bool {
        self.claim_generation == claim_generation && self.data_id == session_id
    }

    /// Whether the heartbeat lease is live at `now`.
    #[must_use]
    pub fn lease_live(&self, now: OffsetDateTime) -> bool {
        heartbeat_lease_live(
            self.latest_heartbeat_at,
            self.acknowledged_at,
            self.claimed_at,
            self.heartbeat_ttl_seconds,
            now,
        )
    }
}

/// Observed session-token state for a claim fence check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionFenceToken {
    /// No token row exists for the claim fence.
    Missing,
    /// The token row exists; `revoked_at` is set once the token is revoked.
    Present {
        /// Revocation timestamp, if revoked.
        revoked_at: Option<OffsetDateTime>,
    },
}

impl SessionFenceToken {
    /// Whether the token exists and has not been revoked.
    #[must_use]
    pub fn is_active(self) -> bool {
        matches!(self, Self::Present { revoked_at: None })
    }
}

/// Whether a session claim fence is fully live at `now`: the claim generation
/// and session match, the token exists and is not revoked, the work state
/// allows the fence (`stopping` only when `allow_stopping`), and the heartbeat
/// lease has not expired.
#[must_use]
pub fn session_fence_live(
    work: &SessionFenceWork<'_>,
    claim_generation: i64,
    session_id: &str,
    token: SessionFenceToken,
    allow_stopping: bool,
    now: OffsetDateTime,
) -> bool {
    work.matches_claim(claim_generation, session_id)
        && work.state_allowed(allow_stopping)
        && token.is_active()
        && work.lease_live(now)
}

#[derive(Debug, sqlx::FromRow)]
pub(super) struct LockedWorkRow {
    #[sqlx(flatten)]
    pub(super) work: EnvironmentWorkRow,
    pub(super) fence_token_active: bool,
}

pub(super) async fn lock_environment_work_row(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
    work_id: &str,
    fence_token_id: Option<&str>,
) -> Result<Option<LockedWorkRow>, StoreError> {
    let sql = format!(
        "SELECT {WORK_COLUMNS}, \
                EXISTS ( \
                    SELECT 1 FROM session_tokens st \
                    WHERE st.workspace_id = $1 AND st.id = $4 AND st.work_id = $3 \
                      AND st.revoked_at IS NULL \
                ) AS fence_token_active \
         FROM environment_work \
         WHERE workspace_id = $1 AND environment_id = $2 AND id = $3 \
           AND EXISTS ( \
               SELECT 1 FROM environments e \
               WHERE e.workspace_id = $1 AND e.id = $2 AND e.archived_at IS NULL \
           ) \
         FOR UPDATE"
    );
    let row = sqlx::query_as::<_, LockedWorkRow>(&sql)
        .bind(workspace_id)
        .bind(environment_id)
        .bind(work_id)
        .bind(fence_token_id)
        .fetch_optional(&mut **tx)
        .await?;
    Ok(row)
}
