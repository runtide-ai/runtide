// SPDX-License-Identifier: Apache-2.0

//! Archive gates and launch terminalization for Environment and Workspace archive.

use ma_domain::LaunchTerminalReason;
use ma_domain::worker_launch::CredentialRevocationReason;
use serde_json::json;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::transitions::{load_current_launch_tx, parse_launch_state, stop_or_supersede_launch_tx};
use super::{
    audit_launch_action, revoke_environment_credentials, revoke_workspace_environment_credentials,
};
use crate::{Store, StoreError};

pub(crate) async fn archive_environment_worker_state_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    environment_id: &str,
    actor: &str,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE environment_worker_desired_state \
         SET state_gate = 'environment_archived', updated_at = $3 \
         WHERE workspace_id = $1 AND environment_id = $2 AND state_gate = 'active'",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    if let Some(current) = load_current_launch_tx(tx, workspace_id, environment_id).await? {
        let state = parse_launch_state(&current)?;
        if !state.is_terminal() {
            stop_or_supersede_launch_tx(
                tx,
                &current,
                LaunchTerminalReason::EnvironmentArchived,
                true,
                now,
            )
            .await?;
            audit_launch_action(
                store,
                &mut *tx,
                workspace_id,
                actor,
                "worker_launch.stopped",
                &current.id,
                Some(&json!({"terminal_reason": "environment_archived"})),
            )
            .await?;
        }
    }
    revoke_environment_credentials(
        store,
        &mut *tx,
        workspace_id,
        environment_id,
        CredentialRevocationReason::EnvironmentArchived.as_str(),
        actor,
        now,
    )
    .await?;
    Ok(())
}

pub(crate) async fn archive_workspace_worker_state_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    workspace_id: &str,
    actor: &str,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE environment_worker_desired_state \
         SET state_gate = 'workspace_archived', updated_at = $2 \
         WHERE workspace_id = $1 AND state_gate <> 'workspace_archived'",
    )
    .bind(workspace_id)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    let stopped_ids: Vec<String> = sqlx::query_scalar(
        "UPDATE environment_worker_launches \
         SET state = 'stopped', terminal_reason = 'workspace_archived', \
             finished_at = $2, \
             cleanup_required = (worker_id IS NOT NULL OR provider_ref IS NOT NULL), \
             lease_owner = NULL, lease_token_hash = NULL, lease_expires_at = NULL, \
             next_attempt_at = NULL, updated_at = $2 \
         WHERE workspace_id = $1 AND is_current \
           AND state IN ('requested','provisioning','online') \
         RETURNING id",
    )
    .bind(workspace_id)
    .bind(now)
    .fetch_all(&mut **tx)
    .await?;
    revoke_workspace_environment_credentials(
        store,
        &mut *tx,
        workspace_id,
        CredentialRevocationReason::WorkspaceArchived.as_str(),
        actor,
        now,
    )
    .await?;
    let details = json!({"terminal_reason": "workspace_archived"});
    for launch_id in &stopped_ids {
        audit_launch_action(
            store,
            &mut *tx,
            workspace_id,
            actor,
            "worker_launch.stopped",
            launch_id,
            Some(&details),
        )
        .await?;
    }
    Ok(())
}
