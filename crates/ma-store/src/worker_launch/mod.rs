// SPDX-License-Identifier: Apache-2.0

//! Environment worker auto-launch desired state, launch lifecycle, leases,
//! launch-bound credentials, presence attribution, admission, and retention.

use base64::Engine;
use serde_json::Value;
use sqlx::{PgConnection, Postgres, Transaction};
use time::OffsetDateTime;

use crate::identity::hash_secret;
use crate::{Store, StoreError};

mod admission;
mod archive;
mod claim;
mod credentials;
mod desired;
mod report;
pub(crate) mod retention;
mod retry;
mod snapshot;
mod stats;
mod status;
mod sweep;
mod transitions;
mod types;

pub use claim::{ClaimWorkerLaunches, ClaimedWorkerLaunch, WorkerLaunchClaimBatch};
pub use credentials::{IssueWorkerLaunchCredential, IssuedWorkerLaunchCredential};
pub use report::{ReportWorkerLaunch, WorkerLaunchReportResult};
pub use snapshot::{
    WorkerLaunchSnapshot, WorkerLaunchSnapshotCursor, WorkerLaunchSnapshotQuery,
    WorkerLaunchSnapshotRow,
};
pub use stats::{WorkerLaunchStateCounts, WorkerLaunchStats};
pub use status::{
    ObservedWorker, ObservedWorkerSource, WorkerLaunchView, WorkerStatusView, WorkerStatusWorkers,
};
pub use sweep::WorkerLaunchSweepResult;
pub use types::{
    RetryWorkerLaunch, SetWorkerDesiredState, WorkerDesiredStateView, WorkerLaunch,
    WorkerLaunchAdmissionConfig, WorkerPollAttribution,
};

pub(crate) use archive::{archive_environment_worker_state_tx, archive_workspace_worker_state_tx};
use types::RawWorkerLaunchRow;

pub(crate) use types::{implicit_desired_state, sanitize_worker_label};

pub(crate) use ma_domain::worker_launch::{
    LAUNCH_LEASE_LOST, LAUNCH_NOT_CLAIMABLE, LAUNCH_STATE_CONFLICT,
};

pub(crate) fn validate_launcher_id(launcher_id: &str) -> Result<(), StoreError> {
    if launcher_id.trim().is_empty() || launcher_id.len() > 64 {
        return Err(StoreError::Invalid(
            "launcher id must be 1-64 characters".to_owned(),
        ));
    }
    Ok(())
}

impl Store {
    /// Begins a launcher-lane transaction with transaction-local `app.launcher_id`.
    ///
    /// This is the only place that sets `app.launcher_id`; handlers supply the
    /// configured credential label, never user-controlled text.
    pub async fn begin_launcher_tx(
        &self,
        launcher_id: &str,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        validate_launcher_id(launcher_id)?;
        let mut tx = self.begin_primary_tx().await?;
        sqlx::query("SELECT set_config('app.launcher_id', $1, true)")
            .bind(launcher_id)
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }
}

pub(crate) fn validate_lease_ttl(lease_ttl_seconds: i64) -> Result<(), StoreError> {
    if !(1..=900).contains(&lease_ttl_seconds) {
        return Err(StoreError::Invalid(
            "worker launch lease TTL must be 1-900 seconds".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn launch_actor(launcher_id: &str) -> String {
    format!("launcher:{launcher_id}")
}

pub(crate) fn launch_conflict(code: &'static str, message: &str) -> StoreError {
    StoreError::ConflictCoded {
        code,
        message: message.to_owned(),
    }
}

/// Generates a one-time lease token `ltr_<43 url-safe base64>` and its SHA-256 hash.
pub(crate) fn generate_lease_token() -> Result<(String, Vec<u8>), StoreError> {
    let mut bytes = [0_u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|error| StoreError::Crypto(error.to_string()))?;
    let secret = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let token = format!("ltr_{secret}");
    let hash = hash_secret(&token);
    Ok((token, hash))
}

/// Verifies a presented lease token against a locked launch row.
pub(crate) fn verify_launch_lease(
    row: &RawWorkerLaunchRow,
    lease_token: &str,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    let presented = hash_secret(lease_token);
    let matches = row
        .lease_token_hash
        .as_deref()
        .is_some_and(|hash| hash == presented.as_slice());
    let live = row.lease_expires_at.is_some_and(|expires| expires > now);
    if !matches || !live {
        return Err(launch_conflict(
            LAUNCH_LEASE_LOST,
            "launch lease is missing, expired, or held by another owner",
        ));
    }
    Ok(())
}

pub(crate) async fn audit_launch_action(
    store: &Store,
    conn: &mut PgConnection,
    workspace_id: &str,
    actor: &str,
    action: &str,
    launch_id: &str,
    details: Option<&Value>,
) -> Result<(), StoreError> {
    store
        .append_audit_with_details(
            conn,
            workspace_id,
            actor,
            action,
            Some("environment_worker_launch"),
            Some(launch_id),
            "success",
            None,
            details,
        )
        .await
}

async fn audit_credential_revocations(
    store: &Store,
    conn: &mut PgConnection,
    workspace_id: &str,
    reason: &str,
    actor: &str,
    revoked: &[String],
) -> Result<(), StoreError> {
    let details = serde_json::json!({"reason": reason});
    for credential_id in revoked {
        store
            .append_audit_with_details(
                &mut *conn,
                workspace_id,
                actor,
                "worker_launch.credential_revoked",
                Some("environment_key"),
                Some(credential_id.as_str()),
                "success",
                None,
                Some(&details),
            )
            .await?;
    }
    Ok(())
}

/// Revokes the active launch-bound environment credential for one launch and
/// audits each revoked credential id (never key material).
pub(crate) async fn revoke_launch_credentials(
    store: &Store,
    conn: &mut PgConnection,
    workspace_id: &str,
    launch_id: &str,
    reason: &str,
    actor: &str,
    now: OffsetDateTime,
) -> Result<Vec<String>, StoreError> {
    let revoked: Vec<String> = sqlx::query_scalar(
        "UPDATE environment_keys SET revoked_at = $3 \
         WHERE workspace_id = $1 AND launch_request_id = $2 AND revoked_at IS NULL \
         RETURNING id",
    )
    .bind(workspace_id)
    .bind(launch_id)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    audit_credential_revocations(store, conn, workspace_id, reason, actor, &revoked).await?;
    Ok(revoked)
}

/// Revokes every active environment credential for one Environment that is not
/// backing a live work claim, including manually issued keys that are not bound
/// to a launch. Keys backing live claims are retained so archived in-flight
/// settlement and poll can still authenticate.
pub(crate) async fn revoke_environment_credentials(
    store: &Store,
    conn: &mut PgConnection,
    workspace_id: &str,
    environment_id: &str,
    reason: &str,
    actor: &str,
    now: OffsetDateTime,
) -> Result<u64, StoreError> {
    let revoked: Vec<String> = sqlx::query_scalar(
        "UPDATE environment_keys ek SET revoked_at = $3 \
         WHERE ek.workspace_id = $1 AND ek.environment_id = $2 AND ek.revoked_at IS NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM environment_work w \
               WHERE w.workspace_id = ek.workspace_id \
                 AND w.environment_id = ek.environment_id \
                 AND w.claimed_at IS NOT NULL \
                 AND w.state IN ('queued','starting','active','stopping') \
                 AND (ek.launch_request_id IS NULL OR EXISTS ( \
                     SELECT 1 FROM environment_worker_launches l \
                     WHERE l.workspace_id = ek.workspace_id \
                       AND l.id = ek.launch_request_id \
                       AND l.worker_id = w.claim_worker_id \
                 )) \
           ) \
         RETURNING ek.id",
    )
    .bind(workspace_id)
    .bind(environment_id)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    audit_credential_revocations(store, conn, workspace_id, reason, actor, &revoked).await?;
    Ok(revoked.len() as u64)
}

/// Revokes every active environment credential in a Workspace that is not
/// backing a live work claim, including manually issued keys that are not bound
/// to a launch. Keys backing live claims are retained so archived in-flight
/// settlement and poll can still authenticate.
pub(crate) async fn revoke_workspace_environment_credentials(
    store: &Store,
    conn: &mut PgConnection,
    workspace_id: &str,
    reason: &str,
    actor: &str,
    now: OffsetDateTime,
) -> Result<u64, StoreError> {
    let revoked: Vec<String> = sqlx::query_scalar(
        "UPDATE environment_keys ek SET revoked_at = $2 \
         WHERE ek.workspace_id = $1 AND ek.revoked_at IS NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM environment_work w \
               WHERE w.workspace_id = ek.workspace_id \
                 AND w.environment_id = ek.environment_id \
                 AND w.claimed_at IS NOT NULL \
                 AND w.state IN ('queued','starting','active','stopping') \
                 AND (ek.launch_request_id IS NULL OR EXISTS ( \
                     SELECT 1 FROM environment_worker_launches l \
                     WHERE l.workspace_id = ek.workspace_id \
                       AND l.id = ek.launch_request_id \
                       AND l.worker_id = w.claim_worker_id \
                 )) \
           ) \
         RETURNING ek.id",
    )
    .bind(workspace_id)
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    audit_credential_revocations(store, conn, workspace_id, reason, actor, &revoked).await?;
    Ok(revoked.len() as u64)
}
