// SPDX-License-Identifier: Apache-2.0

//! Deployment run finalization retry and session-creation error classification.

use std::time::Duration;

use ma_store::StoreError;
use ma_store::deployments::{DeploymentErrorType, DeploymentRunRow};
use serde_json::Value;

const FINALIZE_ATTEMPTS: u32 = 3;
const FINALIZE_RETRY_DELAY: Duration = Duration::from_millis(50);

fn is_transient_store_error(error: &StoreError) -> bool {
    matches!(
        error,
        StoreError::Database(_)
            | StoreError::Config(_)
            | StoreError::Migrate(_)
            | StoreError::Crypto(_)
            | StoreError::PreconditionFailed(_)
            | StoreError::SessionTokenStale
            | StoreError::HarnessLeaseLost
            | StoreError::DreamLeaseLost
    )
}

pub(super) async fn finalize_with_retry(
    store: &ma_store::Store,
    workspace_id: &str,
    run: &DeploymentRunRow,
    session_id: Option<String>,
    error: Option<Value>,
    actor: &str,
) -> Result<DeploymentRunRow, StoreError> {
    let mut attempt = 0u32;
    loop {
        match store
            .finalize_deployment_run(
                workspace_id,
                &run.id,
                run.revision,
                session_id.clone(),
                error.clone(),
                actor,
            )
            .await
        {
            Ok(row) => return Ok(row),
            Err(failure)
                if attempt + 1 < FINALIZE_ATTEMPTS && is_transient_store_error(&failure) =>
            {
                attempt += 1;
                tracing::warn!(
                    run_id = %run.id,
                    session_id = session_id.as_deref(),
                    error = %failure,
                    attempt,
                    "deployment run finalize failed; retrying"
                );
                tokio::time::sleep(FINALIZE_RETRY_DELAY.saturating_mul(attempt)).await;
            }
            Err(failure) => {
                if let Some(session_id) = session_id.as_deref() {
                    if matches!(&failure, StoreError::Conflict(_)) {
                        match store
                            .link_swept_deployment_run_session(
                                workspace_id,
                                &run.id,
                                session_id,
                                actor,
                            )
                            .await
                        {
                            Ok(row) => {
                                tracing::warn!(
                                    run_id = %run.id,
                                    session_id,
                                    "deployment run was swept as stale before session creation finalized; linked session"
                                );
                                return Ok(row);
                            }
                            Err(StoreError::Conflict(_) | StoreError::NotFound) => {}
                            Err(link_failure) => return Err(link_failure),
                        }
                    }
                    tracing::error!(
                        run_id = %run.id,
                        session_id,
                        error = %failure,
                        "deployment run finalize failed after session creation; session may be orphaned"
                    );
                }
                return Err(failure);
            }
        }
    }
}

pub(super) fn map_session_error(error: StoreError) -> (DeploymentErrorType, String) {
    match error {
        StoreError::ForbiddenCoded { code, message }
            if code == ma_domain::ErrorCode::WorkspaceArchived.as_str() =>
        {
            (DeploymentErrorType::WorkspaceArchived, message)
        }
        StoreError::RateLimited(message) => (DeploymentErrorType::SessionRateLimited, message),
        StoreError::NotFound => (
            DeploymentErrorType::SessionResourceNotFound,
            "a deployment resource was not found".to_owned(),
        ),
        StoreError::Invalid(message) => (DeploymentErrorType::SessionCreationRejected, message),
        StoreError::Conflict(message) => (DeploymentErrorType::SessionCreationRejected, message),
        other if is_transient_store_error(&other) => {
            tracing::warn!(
                error = %other,
                "deployment session creation failed due to transient infrastructure error"
            );
            let reason = match &other {
                StoreError::Database(_) => "database unavailable",
                StoreError::Config(_) => "database configuration invalid",
                StoreError::Migrate(_) => "database schema unavailable",
                StoreError::Crypto(_) => "secret decryption unavailable",
                StoreError::PreconditionFailed(_) | StoreError::SessionTokenStale => {
                    "session state changed"
                }
                StoreError::HarnessLeaseLost | StoreError::DreamLeaseLost => "lease lost",
                _ => "transient infrastructure failure",
            };
            (
                DeploymentErrorType::SessionCreationTransient,
                format!("deployment session creation failed: {reason}"),
            )
        }
        other => {
            tracing::warn!(error = %other, "deployment session creation failed");
            (
                DeploymentErrorType::Unknown,
                "deployment session creation failed".to_owned(),
            )
        }
    }
}
