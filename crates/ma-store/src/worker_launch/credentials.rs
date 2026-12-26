// SPDX-License-Identifier: Apache-2.0

//! Revoke-then-issue launch-bound environment worker credentials.

use std::fmt;

use ma_domain::WorkerLaunchState;
use time::OffsetDateTime;

use super::transitions::parse_launch_state;
use super::types::{LAUNCH_COLUMNS, RawWorkerLaunchRow};
use super::{
    LAUNCH_NOT_CLAIMABLE, LAUNCH_STATE_CONFLICT, launch_actor, launch_conflict,
    revoke_launch_credentials, validate_launcher_id, verify_launch_lease,
};
use crate::identity::generate_bearer;
use crate::{Store, StoreError, is_database_code};

/// Input for issuing/rotating a launch-bound worker credential.
#[derive(Debug, Clone, Copy)]
pub struct IssueWorkerLaunchCredential<'a> {
    /// Launcher identity label.
    pub launcher_id: &'a str,
    /// Claimed launch request id.
    pub launch_request_id: &'a str,
    /// Plaintext lease token presented by the launcher.
    pub lease_token: &'a str,
    /// Whether the launcher is rotating an existing credential.
    pub rotate: bool,
}

/// Result of issuing a launch-bound worker credential.
///
/// The plaintext `environment_key` appears exactly once in this struct and is
/// redacted from `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct IssuedWorkerLaunchCredential {
    /// Owning Workspace.
    pub workspace_id: String,
    /// Launch request id the credential is bound to.
    pub launch_request_id: String,
    /// New credential id (`envkey_...`).
    pub credential_id: String,
    /// Plaintext `ma_env_...` bearer credential.
    pub environment_key: String,
    /// Bound Environment id.
    pub environment_id: String,
    /// Previously active credential id revoked in the same transaction.
    pub revoked_credential_id: Option<String>,
    /// Issuance timestamp.
    pub issued_at: OffsetDateTime,
}

impl fmt::Debug for IssuedWorkerLaunchCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedWorkerLaunchCredential")
            .field("workspace_id", &self.workspace_id)
            .field("launch_request_id", &self.launch_request_id)
            .field("credential_id", &self.credential_id)
            .field("environment_key", &"<redacted>")
            .field("environment_id", &self.environment_id)
            .field("revoked_credential_id", &self.revoked_credential_id)
            .field("issued_at", &self.issued_at)
            .finish()
    }
}

impl Store {
    /// Issues or rotates the launch-bound `ma_env_...` credential for a
    /// claimed launch, revoking the previous credential in the same transaction.
    pub async fn issue_worker_launch_credential(
        &self,
        request: IssueWorkerLaunchCredential<'_>,
    ) -> Result<IssuedWorkerLaunchCredential, StoreError> {
        validate_launcher_id(request.launcher_id)?;
        let mut tx = self.begin_launcher_tx(request.launcher_id).await?;
        let lock_sql = format!(
            "SELECT {LAUNCH_COLUMNS} FROM environment_worker_launches WHERE id = $1 FOR UPDATE"
        );
        let current = sqlx::query_as::<_, RawWorkerLaunchRow>(&lock_sql)
            .bind(request.launch_request_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound)?;
        let now = OffsetDateTime::now_utc();
        verify_launch_lease(&current, request.lease_token, now)?;
        let state = parse_launch_state(&current)?;
        if !matches!(
            state,
            WorkerLaunchState::Provisioning | WorkerLaunchState::Online
        ) || !current.is_current
        {
            return Err(launch_conflict(
                LAUNCH_NOT_CLAIMABLE,
                "launch state does not accept a credential issue",
            ));
        }
        let _ = request.rotate;
        let actor = launch_actor(request.launcher_id);
        let revoked_ids = revoke_launch_credentials(
            self,
            &mut tx,
            &current.workspace_id,
            &current.id,
            "credential_rotated",
            &actor,
            now,
        )
        .await?;
        let (environment_key, key_hash, key_prefix) = generate_bearer("ma_env_")?;
        let credential_id = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        let insert = sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&credential_id)
        .bind(&current.workspace_id)
        .bind(&current.environment_id)
        .bind(&key_prefix)
        .bind(&key_hash)
        .bind(&current.id)
        .execute(&mut *tx)
        .await;
        if let Err(error) = insert {
            if is_database_code(&error, "23505") {
                return Err(launch_conflict(
                    LAUNCH_STATE_CONFLICT,
                    "launch already has an active credential",
                ));
            }
            return Err(error.into());
        }
        // Keep the workspace-scoped environment lookup consistent with the
        // single-credential uniqueness proof on `environment_keys_active_launch_uniq`.
        let issued = IssuedWorkerLaunchCredential {
            workspace_id: current.workspace_id,
            launch_request_id: current.id,
            credential_id,
            environment_key,
            environment_id: current.environment_id,
            revoked_credential_id: revoked_ids.into_iter().next(),
            issued_at: now,
        };
        tx.commit().await?;
        Ok(issued)
    }
}
