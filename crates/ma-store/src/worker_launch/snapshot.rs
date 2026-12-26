// SPDX-License-Identifier: Apache-2.0

//! Bounded launcher reconciliation snapshot with keyset pagination.

use ma_domain::{WorkerDesiredState, WorkerLaunchState};
use time::OffsetDateTime;

use super::validate_launcher_id;
use crate::{Store, StoreError};

const MAX_SNAPSHOT_LIMIT: i64 = 500;

/// Keyset cursor for the launcher reconciliation snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchSnapshotCursor {
    /// Requested-at component of the last returned row.
    pub requested_at: OffsetDateTime,
    /// Launch id component of the last returned row.
    pub id: String,
}

/// Input for one launcher snapshot page.
#[derive(Debug, Clone, Copy)]
pub struct WorkerLaunchSnapshotQuery<'a> {
    /// Launcher identity label.
    pub launcher_id: &'a str,
    /// Requested page size, clamped to `1..=500`.
    pub limit: i64,
    /// Opaque cursor from a previous page.
    pub cursor: Option<&'a WorkerLaunchSnapshotCursor>,
}

/// One launch row in the launcher reconciliation snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchSnapshotRow {
    /// Launch request id.
    pub launch_request_id: String,
    /// Owning Workspace.
    pub workspace_id: String,
    /// Target Environment.
    pub environment_id: String,
    /// Desired-state revision.
    pub revision: i64,
    /// Launcher profile name.
    pub profile: String,
    /// Launch lifecycle state.
    pub state: WorkerLaunchState,
    /// Whether this launch is current.
    pub is_current: bool,
    /// Stored desired state (`stopped` when no row exists).
    pub desired_state: WorkerDesiredState,
    /// Effective desired state after the archive gate.
    pub effective_desired_state: WorkerDesiredState,
    /// Archive gate value.
    pub state_gate: String,
    /// Whether cleanup is still required.
    pub cleanup_required: bool,
    /// Blocking predecessor launch id.
    pub blocked_by_launch_id: Option<String>,
    /// Worker identifier.
    pub worker_id: Option<String>,
    /// Provider resource reference.
    pub provider_ref: Option<String>,
    /// Earliest next attempt timestamp.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Lease expiration timestamp.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Whether an active launch-bound credential exists.
    pub credential_active: bool,
    /// Last poll timestamp for this launch's attributed worker rows.
    pub presence_last_seen_at: Option<OffsetDateTime>,
    /// Launch creation timestamp.
    pub requested_at: OffsetDateTime,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
}

/// One bounded launcher reconciliation snapshot page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchSnapshot {
    /// Snapshot rows ordered by `(requested_at, id)`.
    pub launches: Vec<WorkerLaunchSnapshotRow>,
    /// Cursor for the next page, when more rows exist.
    pub next_cursor: Option<WorkerLaunchSnapshotCursor>,
    /// Database transaction time.
    pub server_time: OffsetDateTime,
}

#[derive(Debug, sqlx::FromRow)]
struct RawSnapshotRow {
    id: String,
    workspace_id: String,
    environment_id: String,
    revision: i64,
    profile: String,
    state: String,
    is_current: bool,
    desired_state: String,
    effective_desired_state: String,
    state_gate: String,
    cleanup_required: bool,
    blocked_by_launch_id: Option<String>,
    worker_id: Option<String>,
    provider_ref: Option<String>,
    next_attempt_at: Option<OffsetDateTime>,
    lease_expires_at: Option<OffsetDateTime>,
    credential_active: bool,
    presence_last_seen_at: Option<OffsetDateTime>,
    requested_at: OffsetDateTime,
    updated_at: OffsetDateTime,
}

impl RawSnapshotRow {
    fn into_public(self) -> Result<WorkerLaunchSnapshotRow, StoreError> {
        let state = WorkerLaunchState::parse(&self.state).ok_or_else(|| {
            StoreError::Invalid(format!("unknown snapshot launch state {:?}", self.state))
        })?;
        let desired_state = WorkerDesiredState::parse(&self.desired_state).ok_or_else(|| {
            StoreError::Invalid(format!(
                "unknown snapshot desired state {:?}",
                self.desired_state
            ))
        })?;
        let effective_desired_state = WorkerDesiredState::parse(&self.effective_desired_state)
            .ok_or_else(|| {
                StoreError::Invalid(format!(
                    "unknown snapshot effective desired state {:?}",
                    self.effective_desired_state
                ))
            })?;
        Ok(WorkerLaunchSnapshotRow {
            launch_request_id: self.id,
            workspace_id: self.workspace_id,
            environment_id: self.environment_id,
            revision: self.revision,
            profile: self.profile,
            state,
            is_current: self.is_current,
            desired_state,
            effective_desired_state,
            state_gate: self.state_gate,
            cleanup_required: self.cleanup_required,
            blocked_by_launch_id: self.blocked_by_launch_id,
            worker_id: self.worker_id,
            provider_ref: self.provider_ref,
            next_attempt_at: self.next_attempt_at,
            lease_expires_at: self.lease_expires_at,
            credential_active: self.credential_active,
            presence_last_seen_at: self.presence_last_seen_at,
            requested_at: self.requested_at,
            updated_at: self.updated_at,
        })
    }
}

impl Store {
    /// Reads one bounded launcher reconciliation snapshot page.
    pub async fn worker_launch_snapshot(
        &self,
        query: WorkerLaunchSnapshotQuery<'_>,
    ) -> Result<WorkerLaunchSnapshot, StoreError> {
        validate_launcher_id(query.launcher_id)?;
        let limit = query.limit.clamp(1, MAX_SNAPSHOT_LIMIT);
        let mut tx = self.begin_launcher_tx(query.launcher_id).await?;
        let cursor_requested_at = query.cursor.map(|cursor| cursor.requested_at);
        let cursor_id = query.cursor.map(|cursor| cursor.id.as_str());
        let rows = sqlx::query_as::<_, RawSnapshotRow>(
            "SELECT l.id, l.workspace_id, l.environment_id, l.revision, l.profile, \
                    l.state, l.is_current, \
                    COALESCE(d.desired_state, 'stopped') AS desired_state, \
                    CASE WHEN COALESCE(d.desired_state, 'stopped') = 'running' \
                              AND COALESCE(d.state_gate, 'active') = 'active' \
                         THEN 'running' ELSE 'stopped' END AS effective_desired_state, \
                    COALESCE(d.state_gate, 'active') AS state_gate, \
                    l.cleanup_required, l.blocked_by_launch_id, l.worker_id, l.provider_ref, \
                    l.next_attempt_at, l.lease_expires_at, \
                    EXISTS ( \
                        SELECT 1 FROM environment_keys k \
                        WHERE k.workspace_id = l.workspace_id \
                          AND k.launch_request_id = l.id \
                          AND k.revoked_at IS NULL) AS credential_active, \
                    ( \
                        SELECT max(w.last_polled_at) FROM environment_work_workers w \
                        WHERE w.workspace_id = l.workspace_id \
                          AND w.environment_id = l.environment_id \
                          AND w.launch_request_id = l.id) AS presence_last_seen_at, \
                    l.requested_at, l.updated_at \
             FROM environment_worker_launches l \
             LEFT JOIN environment_worker_desired_state d \
               ON d.workspace_id = l.workspace_id \
              AND d.environment_id = l.environment_id \
             WHERE ($1::timestamptz IS NULL \
                    OR (l.requested_at, l.id) > ($1, $2::text)) \
             ORDER BY l.requested_at, l.id \
             LIMIT $3",
        )
        .bind(cursor_requested_at)
        .bind(cursor_id)
        .bind(limit + 1)
        .fetch_all(&mut *tx)
        .await?;
        let has_more = rows.len() > usize::try_from(limit).unwrap_or(usize::MAX);
        let mut launches = Vec::with_capacity(rows.len().min(usize::try_from(limit).unwrap_or(0)));
        for row in rows.into_iter().take(usize::try_from(limit).unwrap_or(0)) {
            launches.push(row.into_public()?);
        }
        let next_cursor = if has_more {
            launches.last().map(|row| WorkerLaunchSnapshotCursor {
                requested_at: row.requested_at,
                id: row.launch_request_id.clone(),
            })
        } else {
            None
        };
        let server_time: OffsetDateTime = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(WorkerLaunchSnapshot {
            launches,
            next_cursor,
            server_time,
        })
    }
}
