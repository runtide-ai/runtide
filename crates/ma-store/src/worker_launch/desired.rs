// SPDX-License-Identifier: Apache-2.0

//! Desired-state read/write, supersede, and terminalization transactions.

use ma_domain::worker_launch::{
    CredentialRevocationReason, blocked_by_launch_id, desired_running_requires_replacement,
};
use ma_domain::{ErrorCode, LaunchTerminalReason, WorkerDesiredState};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::admission::{ensure_admission_capacity, lock_admission_section, map_admission_error};
use super::transitions::{
    DesiredStateWrite, insert_launch_tx, load_current_launch_tx, load_desired_tx,
    lock_environment_for_launch_write, parse_launch_state, stop_or_supersede_launch_tx,
    write_desired_row_tx,
};
use super::types::{RawDesiredStateRow, RawWorkerLaunchRow};
use super::{
    SetWorkerDesiredState, WorkerDesiredStateView, audit_launch_action, implicit_desired_state,
    revoke_launch_credentials,
};
use crate::{Store, StoreError};

struct DesiredTransitionContext<'a> {
    workspace_id: &'a str,
    environment_id: &'a str,
    desired_state: WorkerDesiredState,
    profile: &'a str,
    actor: &'a str,
    previous_desired: WorkerDesiredState,
    previous_profile: &'a str,
    active_current: bool,
    next_revision: i64,
    now: OffsetDateTime,
}

async fn transition_launch_for_desired_state_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    current_launch: Option<&RawWorkerLaunchRow>,
    context: &DesiredTransitionContext<'_>,
) -> Result<Option<&'static str>, StoreError> {
    let mut terminal_reason = None;
    match context.desired_state {
        WorkerDesiredState::Stopped => {
            if let Some(row) = current_launch {
                let state = parse_launch_state(row)?;
                if !state.is_terminal() {
                    stop_or_supersede_launch_tx(
                        tx,
                        row,
                        LaunchTerminalReason::DesiredStopped,
                        true,
                        context.now,
                    )
                    .await?;
                    terminal_reason = Some("desired_stopped");
                }
                revoke_launch_credentials(
                    store,
                    &mut *tx,
                    context.workspace_id,
                    &row.id,
                    CredentialRevocationReason::DesiredStopped.as_str(),
                    context.actor,
                    context.now,
                )
                .await?;
            }
        }
        WorkerDesiredState::Running => {
            let changed = desired_running_requires_replacement(
                context.previous_desired,
                context.previous_profile,
                context.profile,
            );
            match current_launch {
                Some(row) if changed => {
                    let replacement = ReplacementContext {
                        workspace_id: context.workspace_id,
                        environment_id: context.environment_id,
                        revision: context.next_revision,
                        profile: context.profile,
                        actor: context.actor,
                        now: context.now,
                    };
                    replace_current_launch_tx(store, &mut *tx, row, &replacement).await?;
                    if context.active_current {
                        terminal_reason = Some("superseded");
                    }
                }
                None => {
                    let new_row = insert_launch_tx(
                        tx,
                        context.workspace_id,
                        context.environment_id,
                        context.next_revision,
                        context.profile,
                        None,
                        context.now,
                    )
                    .await?;
                    audit_launch_action(
                        store,
                        &mut *tx,
                        context.workspace_id,
                        context.actor,
                        "worker_launch.requested",
                        &new_row.id,
                        None,
                    )
                    .await?;
                }
                Some(_) => {}
            }
        }
    }
    Ok(terminal_reason)
}

struct ReplacementContext<'a> {
    workspace_id: &'a str,
    environment_id: &'a str,
    revision: i64,
    profile: &'a str,
    actor: &'a str,
    now: OffsetDateTime,
}

async fn replace_current_launch_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    current: &RawWorkerLaunchRow,
    context: &ReplacementContext<'_>,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let stopped = stop_or_supersede_launch_tx(
        tx,
        current,
        LaunchTerminalReason::Superseded,
        false,
        context.now,
    )
    .await?;
    revoke_launch_credentials(
        store,
        &mut *tx,
        context.workspace_id,
        &current.id,
        CredentialRevocationReason::Superseded.as_str(),
        context.actor,
        context.now,
    )
    .await?;
    audit_launch_action(
        store,
        &mut *tx,
        context.workspace_id,
        context.actor,
        "worker_launch.superseded",
        &current.id,
        None,
    )
    .await?;
    let blocked = blocked_by_launch_id(&current.id, stopped.cleanup_required);
    let new_row = insert_launch_tx(
        tx,
        context.workspace_id,
        context.environment_id,
        context.revision,
        context.profile,
        blocked,
        context.now,
    )
    .await?;
    audit_launch_action(
        store,
        &mut *tx,
        context.workspace_id,
        context.actor,
        "worker_launch.requested",
        &new_row.id,
        None,
    )
    .await?;
    Ok(new_row)
}

impl Store {
    /// Reads the desired-state projection for an Environment.
    pub async fn get_worker_desired_state(
        &self,
        workspace_id: &str,
        environment_id: &str,
        default_profile: &str,
    ) -> Result<WorkerDesiredStateView, StoreError> {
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
        let row = sqlx::query_as::<_, RawDesiredStateRow>(
            "SELECT environment_id, desired_state, profile, revision, \
                    state_gate, updated_at \
             FROM environment_worker_desired_state \
             WHERE workspace_id = $1 AND environment_id = $2",
        )
        .bind(workspace_id)
        .bind(environment_id)
        .fetch_optional(&mut *conn)
        .await?;
        match row {
            Some(row) => row.into_view(),
            None => Ok(implicit_desired_state(environment_id, default_profile)),
        }
    }

    /// Sets desired state for one Environment with admission, supersede, and audit.
    pub async fn set_worker_desired_state(
        &self,
        request: SetWorkerDesiredState<'_>,
    ) -> Result<WorkerDesiredStateView, StoreError> {
        let resolved_profile = request.profile.unwrap_or(request.default_profile);
        if !ma_domain::worker_launch::is_valid_profile_name(resolved_profile)
            || !ma_domain::worker_launch::is_valid_profile_name(request.default_profile)
        {
            return Err(StoreError::invalid(
                ErrorCode::WorkerProfileInvalid,
                "worker profile name is invalid",
            ));
        }
        let mut tx = self.begin_scoped_tx(request.workspace_id).await?;
        lock_admission_section(&mut tx)
            .await
            .map_err(map_admission_error)?;
        crate::mutation_guard::lock_workspace_for_new_work(&mut tx, request.workspace_id).await?;
        lock_environment_for_launch_write(&mut tx, request.workspace_id, request.environment_id)
            .await?;
        let existing =
            load_desired_tx(&mut tx, request.workspace_id, request.environment_id).await?;
        if let Some(row) = &existing {
            let current = WorkerDesiredState::parse(&row.desired_state).ok_or_else(|| {
                StoreError::Invalid(format!("unknown desired state {:?}", row.desired_state))
            })?;
            if current == request.desired_state
                && row.profile == resolved_profile
                && row.state_gate == "active"
            {
                let view = row.clone().into_view()?;
                tx.commit().await?;
                return Ok(view);
            }
        } else if request.desired_state == WorkerDesiredState::Stopped
            && resolved_profile == request.default_profile
        {
            tx.commit().await?;
            return Ok(implicit_desired_state(
                request.environment_id,
                request.default_profile,
            ));
        }
        let previous_desired = match &existing {
            Some(row) => WorkerDesiredState::parse(&row.desired_state).ok_or_else(|| {
                StoreError::Invalid(format!("unknown desired state {:?}", row.desired_state))
            })?,
            None => WorkerDesiredState::Stopped,
        };
        let previous_profile = existing
            .as_ref()
            .map(|row| row.profile.as_str())
            .unwrap_or(request.default_profile);
        let current_launch =
            load_current_launch_tx(&mut tx, request.workspace_id, request.environment_id).await?;
        let active_current = match &current_launch {
            Some(row) => parse_launch_state(row)?.occupies_slot(),
            None => false,
        };
        if request.desired_state == WorkerDesiredState::Running && !active_current {
            ensure_admission_capacity(
                &mut tx,
                request.workspace_id,
                request.environment_id,
                request.admission,
            )
            .await?;
        }
        let now = OffsetDateTime::now_utc();
        let next_revision = existing.as_ref().map_or(1, |row| row.revision + 1);
        let transition_context = DesiredTransitionContext {
            workspace_id: request.workspace_id,
            environment_id: request.environment_id,
            desired_state: request.desired_state,
            profile: resolved_profile,
            actor: request.actor,
            previous_desired,
            previous_profile,
            active_current,
            next_revision,
            now,
        };
        let terminal_reason_recorded = transition_launch_for_desired_state_tx(
            self,
            &mut tx,
            current_launch.as_ref(),
            &transition_context,
        )
        .await?;
        let desired_row = write_desired_row_tx(
            &mut tx,
            request.workspace_id,
            request.environment_id,
            DesiredStateWrite {
                desired_state: request.desired_state,
                profile: resolved_profile,
                principal_id: request.principal_id,
            },
            existing.as_ref(),
            now,
        )
        .await?;
        let details = json!({
            "from": previous_desired.as_str(),
            "to": request.desired_state.as_str(),
            "profile": resolved_profile,
            "revision": desired_row.revision,
            "terminal_reason": terminal_reason_recorded,
        });
        self.append_audit_with_details(
            &mut tx,
            request.workspace_id,
            request.actor,
            "worker_launch.desired_state_update",
            Some("environment_worker"),
            Some(request.environment_id),
            "success",
            None,
            Some(&details),
        )
        .await?;
        let view = desired_row.into_view()?;
        tx.commit().await?;
        Ok(view)
    }
}
