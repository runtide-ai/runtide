// SPDX-License-Identifier: Apache-2.0

//! Launcher report events: lease verification, failure backoff/threshold,
//! cleanup completion, and credential revocation.

use ma_domain::worker_launch::{
    ERROR_MESSAGE_MAX_BYTES, FailureReportOutcome, LAUNCH_ERROR_CODES, LAUNCH_EVENT_INVALID,
    ReportAction, WorkerFailureInput, is_label_safe, normalize_launch_error_code, report_action,
    truncate_utf8, worker_failure_outcome,
};
use ma_domain::{LaunchBackoffConfig, LauncherReportEvent, WorkerLaunchState};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use time::OffsetDateTime;

use super::transitions::parse_launch_state;
use super::types::{LAUNCH_COLUMNS, RawWorkerLaunchRow, now_plus_seconds};
use super::{
    LAUNCH_NOT_CLAIMABLE, WorkerLaunch, audit_launch_action, launch_actor, launch_conflict,
    revoke_launch_credentials, validate_launcher_id, validate_lease_ttl, verify_launch_lease,
};
use crate::{Store, StoreError};

/// Input for one launcher report.
#[derive(Debug, Clone, Copy)]
pub struct ReportWorkerLaunch<'a> {
    /// Launcher identity label for audit actor derivation.
    pub launcher_id: &'a str,
    /// Claimed launch request id.
    pub launch_request_id: &'a str,
    /// Plaintext lease token presented by the launcher.
    pub lease_token: &'a str,
    /// Report event.
    pub event: LauncherReportEvent,
    /// Worker identifier.
    pub worker_id: Option<&'a str>,
    /// Provider resource reference.
    pub provider_ref: Option<&'a str>,
    /// Reported error code.
    pub error_code: Option<&'a str>,
    /// Reported error message.
    pub error_message: Option<&'a str>,
    /// Server-owned backoff curve.
    pub backoff: &'a LaunchBackoffConfig,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
}

/// Result of an accepted launcher report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLaunchReportResult {
    /// Updated launch row.
    pub launch: WorkerLaunch,
    /// Launch state before this report was applied.
    pub previous_state: WorkerLaunchState,
    /// Computed crash-loop backoff delay for a non-terminal failure report.
    pub backoff_ms: Option<u64>,
    /// Server-issued lease TTL in seconds.
    pub lease_ttl_seconds: i64,
}

struct ReportContext<'a> {
    store: &'a Store,
    request: &'a ReportWorkerLaunch<'a>,
    actor: &'a str,
    now: OffsetDateTime,
    lease_expires_at: OffsetDateTime,
    worker_id: Option<&'a str>,
    provider_ref: Option<&'a str>,
}

fn validate_report_label<'a>(
    value: Option<&'a str>,
    field: &'static str,
) -> Result<Option<&'a str>, StoreError> {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if !is_label_safe(value) {
        return Err(StoreError::InvalidCoded {
            code: LAUNCH_EVENT_INVALID,
            message: format!("{field} is not label-safe"),
        });
    }
    Ok(Some(value))
}

fn normalized_error(raw_code: Option<&str>, raw_message: Option<&str>) -> (String, Option<String>) {
    let code = normalize_launch_error_code(raw_code).to_owned();
    let unknown_code = raw_code.is_some_and(|value| !LAUNCH_ERROR_CODES.contains(&value));
    let message = match (raw_code, raw_message) {
        (Some(code_value), Some(message)) if unknown_code => {
            format!("{code_value}: {message}")
        }
        (Some(code_value), None) if unknown_code => code_value.to_owned(),
        (_, Some(message)) => message.to_owned(),
        (_, None) => String::new(),
    };
    let bounded = if message.is_empty() {
        None
    } else {
        Some(truncate_utf8(&message, ERROR_MESSAGE_MAX_BYTES).to_owned())
    };
    (code, bounded)
}

async fn apply_attribution_report_tx(
    tx: &mut Transaction<'_, Postgres>,
    current: &RawWorkerLaunchRow,
    keep_claimed: bool,
    context: &ReportContext<'_>,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let sql = if keep_claimed {
        format!(
            "UPDATE environment_worker_launches \
             SET worker_id = COALESCE($2, worker_id), \
                 provider_ref = COALESCE($3, provider_ref), \
                 claimed_at = COALESCE(claimed_at, $4), \
                 lease_expires_at = $5, updated_at = $4 \
             WHERE id = $1 RETURNING {LAUNCH_COLUMNS}"
        )
    } else {
        format!(
            "UPDATE environment_worker_launches \
             SET worker_id = COALESCE($2, worker_id), \
                 provider_ref = COALESCE($3, provider_ref), \
                 lease_expires_at = $5, updated_at = $4 \
             WHERE id = $1 RETURNING {LAUNCH_COLUMNS}"
        )
    };
    sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
        .bind(&current.id)
        .bind(context.worker_id)
        .bind(context.provider_ref)
        .bind(context.now)
        .bind(context.lease_expires_at)
        .fetch_one(&mut **tx)
        .await
        .map_err(Into::into)
}

async fn apply_release_report_tx(
    tx: &mut Transaction<'_, Postgres>,
    current: &RawWorkerLaunchRow,
    now: OffsetDateTime,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let sql = format!(
        "UPDATE environment_worker_launches \
         SET lease_owner = NULL, lease_token_hash = NULL, \
             lease_expires_at = NULL, updated_at = $2 \
         WHERE id = $1 RETURNING {LAUNCH_COLUMNS}"
    );
    sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
        .bind(&current.id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await
        .map_err(Into::into)
}

async fn apply_worker_failed_report_tx(
    tx: &mut Transaction<'_, Postgres>,
    current: &RawWorkerLaunchRow,
    context: &ReportContext<'_>,
    outcome: FailureReportOutcome,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let (error_code, error_message) =
        normalized_error(context.request.error_code, context.request.error_message);
    match outcome {
        FailureReportOutcome::Terminal(terminal) => {
            let reason = terminal.terminal_reason.as_str();
            let sql = format!(
                "UPDATE environment_worker_launches \
                 SET worker_id = COALESCE($2, worker_id), \
                     provider_ref = COALESCE($3, provider_ref), \
                     attempt_count = $4, consecutive_failures = $5, \
                     last_error_code = $6, last_error_message = $7, \
                     state = 'failed', terminal_reason = $8, finished_at = $9, \
                     cleanup_required = $10, next_attempt_at = NULL, \
                     lease_owner = NULL, lease_token_hash = NULL, \
                     lease_expires_at = NULL, updated_at = $9 \
                 WHERE id = $1 RETURNING {LAUNCH_COLUMNS}"
            );
            let updated = sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
                .bind(&current.id)
                .bind(context.worker_id)
                .bind(context.provider_ref)
                .bind(terminal.attempt_count)
                .bind(terminal.consecutive_failures)
                .bind(&error_code)
                .bind(&error_message)
                .bind(reason)
                .bind(context.now)
                .bind(terminal.cleanup_required)
                .fetch_one(&mut **tx)
                .await?;
            let failure_details = json!({
                "terminal_reason": reason,
                "error_code": &error_code,
                "attempt_count": terminal.attempt_count,
                "consecutive_failures": terminal.consecutive_failures,
            });
            if terminal.unknown_profile {
                audit_launch_action(
                    context.store,
                    &mut *tx,
                    &updated.workspace_id,
                    context.actor,
                    "worker_launch.unknown_profile",
                    &updated.id,
                    Some(&failure_details),
                )
                .await?;
            }
            audit_launch_action(
                context.store,
                &mut *tx,
                &updated.workspace_id,
                context.actor,
                "worker_launch.failed",
                &updated.id,
                Some(&failure_details),
            )
            .await?;
            revoke_launch_credentials(
                context.store,
                &mut *tx,
                &updated.workspace_id,
                &updated.id,
                terminal.revoke_reason.as_str(),
                context.actor,
                context.now,
            )
            .await?;
            Ok(updated)
        }
        FailureReportOutcome::Backoff(backoff) => {
            let sql = format!(
                "UPDATE environment_worker_launches \
                 SET worker_id = COALESCE($2, worker_id), \
                     provider_ref = COALESCE($3, provider_ref), \
                     attempt_count = $4, consecutive_failures = $5, \
                     last_error_code = $6, last_error_message = $7, \
                     next_attempt_at = $8, lease_expires_at = $9, updated_at = $10 \
                 WHERE id = $1 RETURNING {LAUNCH_COLUMNS}"
            );
            let updated = sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
                .bind(&current.id)
                .bind(context.worker_id)
                .bind(context.provider_ref)
                .bind(backoff.attempt_count)
                .bind(backoff.consecutive_failures)
                .bind(&error_code)
                .bind(&error_message)
                .bind(backoff.next_attempt_at)
                .bind(context.lease_expires_at)
                .bind(context.now)
                .fetch_one(&mut **tx)
                .await?;
            let details = json!({
                "error_code": &error_code,
                "attempt_count": backoff.attempt_count,
                "consecutive_failures": backoff.consecutive_failures,
            });
            audit_launch_action(
                context.store,
                &mut *tx,
                &updated.workspace_id,
                context.actor,
                "worker_launch.report_failed",
                &updated.id,
                Some(&details),
            )
            .await?;
            Ok(updated)
        }
    }
}

async fn apply_stopped_report_tx(
    store: &Store,
    tx: &mut Transaction<'_, Postgres>,
    current: &RawWorkerLaunchRow,
    actor: &str,
    now: OffsetDateTime,
) -> Result<RawWorkerLaunchRow, StoreError> {
    let sql = format!(
        "UPDATE environment_worker_launches \
         SET cleanup_required = false, finished_at = $2, \
             lease_owner = NULL, lease_token_hash = NULL, \
             lease_expires_at = NULL, updated_at = $2 \
         WHERE id = $1 RETURNING {LAUNCH_COLUMNS}"
    );
    let updated = sqlx::query_as::<_, RawWorkerLaunchRow>(&sql)
        .bind(&current.id)
        .bind(now)
        .fetch_one(&mut **tx)
        .await?;
    audit_launch_action(
        store,
        &mut *tx,
        &updated.workspace_id,
        actor,
        "worker_launch.cleanup_completed",
        &updated.id,
        None,
    )
    .await?;
    Ok(updated)
}

impl Store {
    /// Applies one launcher report after verifying the current lease.
    pub async fn report_worker_launch(
        &self,
        request: ReportWorkerLaunch<'_>,
    ) -> Result<WorkerLaunchReportResult, StoreError> {
        validate_launcher_id(request.launcher_id)?;
        validate_lease_ttl(request.lease_ttl_seconds)?;
        if request.backoff.failure_threshold < 1 {
            return Err(StoreError::Invalid(
                "failure threshold must be at least 1".to_owned(),
            ));
        }
        let worker_id = validate_report_label(request.worker_id, "worker_id")?;
        let provider_ref = validate_report_label(request.provider_ref, "provider_ref")?;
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
        let actor = launch_actor(request.launcher_id);
        let context = ReportContext {
            store: self,
            request: &request,
            actor: &actor,
            now,
            lease_expires_at: now_plus_seconds(now, request.lease_ttl_seconds),
            worker_id,
            provider_ref,
        };
        let action =
            report_action(state, request.event, current.cleanup_required).ok_or_else(|| {
                launch_conflict(
                    LAUNCH_NOT_CLAIMABLE,
                    "launch state does not accept this report",
                )
            })?;
        let mut backoff_ms = None;
        let updated = match action {
            ReportAction::Attribution { keep_claimed } => {
                apply_attribution_report_tx(&mut tx, &current, keep_claimed, &context).await?
            }
            ReportAction::Release => apply_release_report_tx(&mut tx, &current, now).await?,
            ReportAction::WorkerFailed => {
                let outcome = worker_failure_outcome(WorkerFailureInput {
                    launch_request_id: &current.id,
                    attempt_count: current.attempt_count,
                    consecutive_failures: current.consecutive_failures,
                    current_worker_id: current.worker_id.as_deref(),
                    current_provider_ref: current.provider_ref.as_deref(),
                    reported_worker_id: worker_id,
                    reported_provider_ref: provider_ref,
                    error_code: request.error_code,
                    backoff: request.backoff,
                    now,
                });
                backoff_ms = outcome.backoff_ms();
                apply_worker_failed_report_tx(&mut tx, &current, &context, outcome).await?
            }
            ReportAction::CleanupCompleted => {
                apply_stopped_report_tx(self, &mut tx, &current, &actor, now).await?
            }
        };
        let launch = updated.into_public()?;
        tx.commit().await?;
        Ok(WorkerLaunchReportResult {
            launch,
            previous_state: state,
            backoff_ms,
            lease_ttl_seconds: request.lease_ttl_seconds,
        })
    }
}
