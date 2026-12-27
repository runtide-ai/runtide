// SPDX-License-Identifier: Apache-2.0

//! Explicit worker retry: idempotent while active, otherwise supersedes a
//! terminal launch at the same revision with admission.

use ma_domain::worker_launch::{CredentialRevocationReason, blocked_by_launch_id};
use ma_domain::{ErrorCode, WorkerDesiredState};
use serde_json::json;
use time::OffsetDateTime;

use super::admission::{ensure_admission_capacity, lock_admission_section, map_admission_error};
use super::transitions::{
    insert_launch_tx, load_current_launch_tx, load_desired_tx, lock_environment_for_launch_write,
    parse_launch_state,
};
use super::{RetryWorkerLaunch, WorkerLaunch, audit_launch_action, revoke_launch_credentials};
use crate::{Store, StoreError};

impl Store {
    /// Explicit retry: idempotent while active, otherwise supersedes a terminal
    /// launch at the same revision with cleared counters and admission.
    pub async fn retry_worker_launch(
        &self,
        request: RetryWorkerLaunch<'_>,
    ) -> Result<WorkerLaunch, StoreError> {
        if !ma_domain::worker_launch::is_valid_profile_name(request.default_profile) {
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
        let desired =
            load_desired_tx(&mut tx, request.workspace_id, request.environment_id).await?;
        let Some(desired) = desired else {
            return Err(StoreError::conflict(
                ErrorCode::WorkerDesiredStopped,
                "worker desired state is stopped",
            ));
        };
        if WorkerDesiredState::parse(&desired.desired_state) != Some(WorkerDesiredState::Running) {
            return Err(StoreError::conflict(
                ErrorCode::WorkerDesiredStopped,
                "worker desired state is stopped",
            ));
        }
        let current = load_current_launch_tx(&mut tx, request.workspace_id, request.environment_id)
            .await?
            .ok_or_else(|| {
                StoreError::conflict(
                    ErrorCode::WorkerDesiredStopped,
                    "worker running desired state has no current launch",
                )
            })?;
        let state = parse_launch_state(&current)?;
        if state.occupies_slot() {
            audit_launch_action(
                self,
                &mut tx,
                request.workspace_id,
                request.actor,
                "worker_launch.retry",
                &current.id,
                Some(&json!({"idempotent": true})),
            )
            .await?;
            let row = current.into_public()?;
            tx.commit().await?;
            return Ok(row);
        }
        ensure_admission_capacity(
            &mut tx,
            request.workspace_id,
            request.environment_id,
            request.admission,
        )
        .await?;
        let now = OffsetDateTime::now_utc();
        revoke_launch_credentials(
            self,
            &mut tx,
            request.workspace_id,
            &current.id,
            CredentialRevocationReason::Superseded.as_str(),
            request.actor,
            now,
        )
        .await?;
        sqlx::query(
            "UPDATE environment_worker_launches SET is_current = false, updated_at = $3 \
             WHERE id = $1 AND workspace_id = $2 AND is_current",
        )
        .bind(&current.id)
        .bind(request.workspace_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let blocked = blocked_by_launch_id(&current.id, current.cleanup_required);
        let new_row = insert_launch_tx(
            &mut tx,
            request.workspace_id,
            request.environment_id,
            desired.revision,
            &desired.profile,
            blocked,
            now,
        )
        .await?;
        audit_launch_action(
            self,
            &mut tx,
            request.workspace_id,
            request.actor,
            "worker_launch.superseded",
            &current.id,
            None,
        )
        .await?;
        let retry_details = json!({
            "launch_request_id": new_row.id,
            "supersedes": current.id,
        });
        audit_launch_action(
            self,
            &mut tx,
            request.workspace_id,
            request.actor,
            "worker_launch.retry",
            &new_row.id,
            Some(&retry_details),
        )
        .await?;
        audit_launch_action(
            self,
            &mut tx,
            request.workspace_id,
            request.actor,
            "worker_launch.requested",
            &new_row.id,
            None,
        )
        .await?;
        let row = new_row.into_public()?;
        tx.commit().await?;
        Ok(row)
    }
}
