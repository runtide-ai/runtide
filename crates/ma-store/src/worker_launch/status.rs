// SPDX-License-Identifier: Apache-2.0

//! `worker-status` projection and observed worker attribution queries.

use ma_domain::WorkerLaunchState;
use sqlx::PgConnection;
use time::OffsetDateTime;

use super::types::{
    LAUNCH_COLUMNS, RawDesiredStateRow, RawWorkerLaunchRow, implicit_desired_state,
};
use crate::{Store, StoreError};

/// Source of an observed environment worker row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservedWorkerSource {
    /// Worker attributed to a launch-bound environment credential.
    Auto,
    /// Worker polling with a manual environment key.
    Manual,
}

impl ObservedWorkerSource {
    /// Stable wire string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Manual => "manual",
        }
    }
}

/// Presence observation for one worker id in an Environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedWorker {
    /// Worker identifier header value.
    pub worker_id: String,
    /// Last accepted poll timestamp.
    pub last_polled_at: OffsetDateTime,
    /// Whether the row is launch-attributed.
    pub source: ObservedWorkerSource,
    /// Launch attribution label, when present.
    pub launch_request_id: Option<String>,
    /// Self-reported worker type.
    pub worker_type: Option<String>,
    /// Self-reported sandbox provider.
    pub sandbox_provider: Option<String>,
    /// Self-reported runtime version.
    pub runtime_version: Option<String>,
}

/// Launch projection embedded in `worker-status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchView {
    /// Launch request identifier.
    pub launch_request_id: String,
    /// Launch lifecycle state.
    pub state: WorkerLaunchState,
    /// Whether the launch is current.
    pub is_current: bool,
    /// Desired-state revision.
    pub revision: i64,
    /// Launcher profile name.
    pub profile: String,
    /// Worker identifier reported by the launcher.
    pub worker_id: Option<String>,
    /// Provider resource reference.
    pub provider_ref: Option<String>,
    /// Current lease owner.
    pub lease_owner: Option<String>,
    /// Lease expiration timestamp.
    pub lease_expires_at: Option<OffsetDateTime>,
    /// Lease generation.
    pub lease_generation: i64,
    /// Cumulative attempts.
    pub attempt_count: i32,
    /// Consecutive failures.
    pub consecutive_failures: i32,
    /// Earliest next attempt timestamp.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Last error code.
    pub last_error_code: Option<String>,
    /// Last bounded error message.
    pub last_error_message: Option<String>,
    /// First online timestamp.
    pub first_online_at: Option<OffsetDateTime>,
    /// Last online timestamp.
    pub last_online_at: Option<OffsetDateTime>,
    /// Last poll timestamp for this launch's credential-attributed worker rows.
    pub presence_last_seen_at: Option<OffsetDateTime>,
    /// Whether `presence_last_seen_at` is inside the presence window.
    pub presence_fresh: bool,
    /// Whether an active launch-bound credential exists.
    pub credential_active: bool,
    /// Whether cleanup is still required.
    pub cleanup_required: bool,
    /// Blocking predecessor launch id.
    pub blocked_by_launch_id: Option<String>,
    /// Whether the predecessor still requires cleanup.
    pub waiting_for_cleanup: bool,
    /// Terminal reason.
    pub terminal_reason: Option<ma_domain::LaunchTerminalReason>,
    /// Creation timestamp.
    pub requested_at: OffsetDateTime,
    /// First claim timestamp.
    pub claimed_at: Option<OffsetDateTime>,
    /// Terminal/finished timestamp.
    pub finished_at: Option<OffsetDateTime>,
    /// Last update timestamp.
    pub updated_at: OffsetDateTime,
}

/// Worker availability summary and observed rows for `worker-status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStatusWorkers {
    /// Distinct observed workers within 300 seconds.
    pub total: i64,
    /// Observed workers within 30 seconds.
    pub active: i64,
    /// Whether the launch state itself is `online`.
    pub auto_online: bool,
    /// Observed worker rows for the Environment.
    pub observed: Vec<ObservedWorker>,
}

/// Full `worker-status` projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStatusView {
    /// Environment identifier.
    pub environment_id: String,
    /// Stored desired state.
    pub desired_state: ma_domain::WorkerDesiredState,
    /// Effective desired state after the archive gate.
    pub effective_state: ma_domain::WorkerDesiredState,
    /// Archive gate value.
    pub state_gate: String,
    /// Stored or default profile name.
    pub profile: String,
    /// Monotonic revision.
    pub revision: i64,
    /// Current launch projection, when one exists.
    pub launch: Option<WorkerLaunchView>,
    /// Worker availability and observed rows.
    pub workers: WorkerStatusWorkers,
}

#[derive(Debug, sqlx::FromRow)]
struct ObservedWorkerRow {
    worker_id: String,
    last_polled_at: OffsetDateTime,
    launch_request_id: Option<String>,
    worker_type: Option<String>,
    sandbox_provider: Option<String>,
    runtime_version: Option<String>,
}

async fn load_current_launch_view(
    conn: &mut PgConnection,
    workspace_id: &str,
    environment_id: &str,
    now: OffsetDateTime,
    presence_timeout_seconds: i64,
) -> Result<Option<WorkerLaunchView>, StoreError> {
    let launch_sql = format!(
        "SELECT {LAUNCH_COLUMNS} FROM environment_worker_launches \
         WHERE workspace_id = $1 AND environment_id = $2 AND is_current"
    );
    let current = sqlx::query_as::<_, RawWorkerLaunchRow>(&launch_sql)
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *conn)
        .await?;
    let Some(raw) = current else {
        return Ok(None);
    };
    let launch_id = raw.id.clone();
    let launch = raw.into_public()?;
    let presence_last_seen_at: Option<OffsetDateTime> = sqlx::query_scalar(
        "SELECT max(last_polled_at) FROM environment_work_workers \
         WHERE workspace_id = $1 AND environment_id = $2 \
           AND launch_request_id = $3",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .bind(&launch_id)
    .fetch_one(&mut *conn)
    .await?;
    let credential_active: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM environment_keys \
         WHERE workspace_id = $1 AND launch_request_id = $2 \
           AND revoked_at IS NULL)",
    )
    .bind(workspace_id)
    .bind(&launch_id)
    .fetch_one(&mut *conn)
    .await?;
    let waiting_for_cleanup: bool = match launch.blocked_by_launch_id.as_deref() {
        None => false,
        Some(blocker) => {
            sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM environment_worker_launches \
             WHERE workspace_id = $1 AND id = $2 AND cleanup_required)",
            )
            .bind(workspace_id)
            .bind(blocker)
            .fetch_one(&mut *conn)
            .await?
        }
    };
    let presence_fresh = presence_last_seen_at
        .is_some_and(|seen| seen >= now - time::Duration::seconds(presence_timeout_seconds));
    Ok(Some(WorkerLaunchView {
        launch_request_id: launch.launch_request_id,
        state: launch.state,
        is_current: launch.is_current,
        revision: launch.revision,
        profile: launch.profile,
        worker_id: launch.worker_id,
        provider_ref: launch.provider_ref,
        lease_owner: launch.lease_owner,
        lease_expires_at: launch.lease_expires_at,
        lease_generation: launch.lease_generation,
        attempt_count: launch.attempt_count,
        consecutive_failures: launch.consecutive_failures,
        next_attempt_at: launch.next_attempt_at,
        last_error_code: launch.last_error_code,
        last_error_message: launch.last_error_message,
        first_online_at: launch.first_online_at,
        last_online_at: launch.last_online_at,
        presence_last_seen_at,
        presence_fresh,
        credential_active,
        cleanup_required: launch.cleanup_required,
        blocked_by_launch_id: launch.blocked_by_launch_id,
        waiting_for_cleanup,
        terminal_reason: launch.terminal_reason,
        requested_at: launch.requested_at,
        claimed_at: launch.claimed_at,
        finished_at: launch.finished_at,
        updated_at: launch.updated_at,
    }))
}

impl Store {
    /// Builds the `worker-status` projection for one Environment.
    pub async fn get_worker_status(
        &self,
        workspace_id: &str,
        environment_id: &str,
        default_profile: &str,
        presence_timeout_seconds: i64,
    ) -> Result<WorkerStatusView, StoreError> {
        if presence_timeout_seconds <= 0 {
            return Err(StoreError::Invalid(
                "presence timeout must be positive".to_owned(),
            ));
        }
        let now = OffsetDateTime::now_utc();
        let mut conn = self.scoped_conn(workspace_id).await?;
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM environments WHERE workspace_id = $1 AND id = $2")
                .bind(workspace_id)
                .bind(environment_id)
                .fetch_optional(&mut *conn)
                .await?;
        if exists.is_none() {
            return Err(StoreError::NotFound);
        }
        let desired_row = sqlx::query_as::<_, RawDesiredStateRow>(
            "SELECT environment_id, desired_state, profile, revision, \
                    state_gate, updated_at \
             FROM environment_worker_desired_state \
             WHERE workspace_id = $1 AND environment_id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *conn)
        .await?;
        let desired = match desired_row {
            Some(row) => row.into_view()?,
            None => implicit_desired_state(environment_id, default_profile),
        };
        let launch = load_current_launch_view(
            &mut conn,
            workspace_id,
            environment_id,
            now,
            presence_timeout_seconds,
        )
        .await?;
        let five_minutes_ago = now - time::Duration::seconds(300);
        let thirty_seconds_ago = now - time::Duration::seconds(30);
        let (total, active): (i64, i64) = sqlx::query_as(
            "SELECT \
                 (SELECT count(*) FROM environment_work_workers \
                  WHERE workspace_id = $1 AND environment_id = $2 \
                    AND last_polled_at >= $3), \
                 (SELECT count(*) FROM environment_work_workers \
                  WHERE workspace_id = $1 AND environment_id = $2 \
                    AND last_polled_at >= $4)",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .bind(five_minutes_ago)
        .bind(thirty_seconds_ago)
        .fetch_one(&mut *conn)
        .await?;
        let observed_rows = sqlx::query_as::<_, ObservedWorkerRow>(
            "SELECT worker_id, last_polled_at, launch_request_id, worker_type, \
                    sandbox_provider, runtime_version \
             FROM environment_work_workers \
             WHERE workspace_id = $1 AND environment_id = $2 \
             ORDER BY last_polled_at DESC, worker_id ASC",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_all(&mut *conn)
        .await?;
        let observed = observed_rows
            .into_iter()
            .map(|row| ObservedWorker {
                worker_id: row.worker_id,
                last_polled_at: row.last_polled_at,
                source: if row.launch_request_id.is_some() {
                    ObservedWorkerSource::Auto
                } else {
                    ObservedWorkerSource::Manual
                },
                launch_request_id: row.launch_request_id,
                worker_type: row.worker_type,
                sandbox_provider: row.sandbox_provider,
                runtime_version: row.runtime_version,
            })
            .collect::<Vec<_>>();
        let auto_online = launch
            .as_ref()
            .is_some_and(|view| view.state == WorkerLaunchState::Online);
        Ok(WorkerStatusView {
            environment_id: environment_id.to_owned(),
            desired_state: desired.desired_state,
            effective_state: desired.effective_state,
            state_gate: desired.state_gate,
            profile: desired.profile,
            revision: desired.revision,
            launch,
            workers: WorkerStatusWorkers {
                total,
                active,
                auto_online,
                observed,
            },
        })
    }
}
