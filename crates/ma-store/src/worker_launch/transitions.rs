// SPDX-License-Identifier: Apache-2.0

//! Shared row locking, launch terminalization, and desired-row writes.

use ma_domain::worker_launch::{StopDecision, stop_decision};
use ma_domain::{ErrorCode, LaunchTerminalReason, WorkerDesiredState, WorkerLaunchState};
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::types::{LAUNCH_COLUMNS, RawDesiredStateRow, RawWorkerLaunchRow};
use crate::StoreError;

pub(crate) async fn load_current_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
) -> Result<Option<RawWorkerLaunchRow>, StoreError> {
    let sql = format!(
        "SELECT {LAUNCH_COLUMNS} FROM environment_worker_launches \
         WHERE workspace_id = $1 AND environment_id = $2 AND is_current FOR UPDATE"
    );
    sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(Into::into)
}

pub(crate) fn parse_launch_state(
    row: &RawWorkerLaunchRow,
) -> Result<WorkerLaunchState, StoreError> {
    WorkerLaunchState::parse(&row.state)
        .ok_or_else(|| StoreError::Invalid(format!("unknown launch state {:?}", row.state)))
}

pub(crate) async fn stop_or_supersede_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    row: &RawWorkerLaunchRow,
    reason: LaunchTerminalReason,
    keep_current: bool,
    now: OffsetDateTime,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let state = parse_launch_state(row)?;
    let StopDecision::Stop { cleanup_required } =
        stop_decision(state, row.worker_id.as_deref(), row.provider_ref.as_deref())
    else {
        if keep_current {
            return Ok(row.clone());
        }
        let sql = format!(
            "UPDATE environment_worker_launches \
             SET is_current = false, updated_at = $3 \
             WHERE id = $1 AND workspace_id = $2 RETURNING {LAUNCH_COLUMNS}"
        );
        return sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
            .bind(&row.id)
            .bind(&row.workspace_id)
            .bind(now)
            .fetch_one(&mut **tx)
            .await
            .map_err(Into::into);
    };
    let sql = format!(
        "UPDATE environment_worker_launches \
         SET state = 'stopped', terminal_reason = $3, finished_at = $4, \
             cleanup_required = $6, \
             lease_owner = NULL, lease_token_hash = NULL, lease_expires_at = NULL, \
             next_attempt_at = NULL, is_current = $5, updated_at = $4 \
         WHERE id = $1 AND workspace_id = $2 RETURNING {LAUNCH_COLUMNS}"
    );
    sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
        .bind(&row.id)
        .bind(&row.workspace_id)
        .bind(reason.as_str())
        .bind(now)
        .bind(keep_current)
        .bind(cleanup_required)
        .fetch_one(&mut **tx)
        .await
        .map_err(Into::into)
}

pub(crate) async fn insert_launch_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
    revision: i64,
    profile: &str,
    blocked_by_launch_id: Option<&str>,
    now: OffsetDateTime,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let launch_id = format!("launch_{}", uuid::Uuid::now_v7().simple());
    let sql = format!(
        "INSERT INTO environment_worker_launches \
             (id, workspace_id, environment_id, revision, profile, state, is_current, \
              blocked_by_launch_id, requested_at, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, 'requested', true, $6, $7, $7, $7) \
         RETURNING {LAUNCH_COLUMNS}"
    );
    sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
        .bind(&launch_id)
        .bind(workspace_id)
        .bind(environment_id)
        .bind(revision)
        .bind(profile)
        .bind(blocked_by_launch_id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await
        .map_err(Into::into)
}

pub(crate) async fn lock_environment_for_launch_write(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
) -> Result<(), StoreError> {
    let archived: Option<Option<OffsetDateTime>> = sqlx::query_scalar(
        "SELECT archived_at FROM environments \
         WHERE workspace_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .fetch_optional(&mut **tx)
    .await?;
    match archived {
        None => Err(StoreError::NotFound),
        Some(Some(_)) => Err(StoreError::conflict(
            ErrorCode::EnvironmentArchived,
            "environment is archived",
        )),
        Some(None) => Ok(()),
    }
}

pub(crate) async fn load_desired_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
) -> Result<Option<RawDesiredStateRow>, StoreError> {
    sqlx::query_as::<_, RawDesiredStateRow>(
        "SELECT environment_id, desired_state, profile, revision, \
                state_gate, updated_at \
         FROM environment_worker_desired_state \
         WHERE workspace_id = $1 AND environment_id = $2 FOR UPDATE",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(Into::into)
}

pub(crate) struct DesiredStateWrite<'a> {
    pub desired_state: WorkerDesiredState,
    pub profile: &'a str,
    pub principal_id: Option<&'a str>,
}

pub(crate) async fn write_desired_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
    desired: DesiredStateWrite<'_>,
    existing: Option<&RawDesiredStateRow>,
    now: OffsetDateTime,
) -> Result<RawDesiredStateRow, StoreError> {
    let sql = if existing.is_some() {
        "UPDATE environment_worker_desired_state \
         SET desired_state = $3, profile = $4, revision = revision + 1, \
             state_gate = 'active', updated_at = $5, updated_by_principal_id = $6 \
         WHERE workspace_id = $1 AND environment_id = $2 \
         RETURNING environment_id, desired_state, profile, revision, \
                   state_gate, updated_at"
    } else {
        "INSERT INTO environment_worker_desired_state \
             (environment_id, workspace_id, desired_state, profile, revision, state_gate, \
              created_at, updated_at, created_by_principal_id, updated_by_principal_id) \
         VALUES ($2, $1, $3, $4, 1, 'active', $5, $5, $6, $6) \
         RETURNING environment_id, desired_state, profile, revision, \
                   state_gate, updated_at"
    };
    sqlx::query_as::<_, RawDesiredStateRow>(sql)
        .bind(workspace_id)
        .bind(environment_id)
        .bind(desired.desired_state.as_str())
        .bind(desired.profile)
        .bind(now)
        .bind(desired.principal_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(Into::into)
}
