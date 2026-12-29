// SPDX-License-Identifier: Apache-2.0

//! Scheduled deployment firing with atomic per-occurrence claims.

use ma_api::ids::{IdPrefix, new_id};
use ma_api::schedule::CronSchedule;
use ma_store::StoreError;
use ma_store::deployments::DeploymentRow;
use ma_store::kms::Kms;
use serde_json::Value;
use sha2::{Digest, Sha256};
use time::{Duration, OffsetDateTime};

use crate::deployments::{AutoPauseStatus, SCHEDULER_ACTOR, execute_deployment_run};

/// Maximum deterministic per-occurrence jitter in seconds (exclusive).
pub const DEPLOYMENT_SCHEDULE_JITTER_SECONDS: u64 = 30;
/// Pending runs older than this are resolved to `unknown_error`.
pub const STALE_DEPLOYMENT_RUN_SECONDS: i64 = 300;
/// Maximum active scheduled deployments fetched per keyset page for a workspace.
///
/// One tick walks every page in `(created_at, id)` order until a page is shorter
/// than this, so more than this many active scheduled deployments are not
/// truncated or starved.
pub const SCHEDULER_DEPLOYMENT_BATCH: i64 = 1000;
/// Maximum occurrences considered per deployment per tick.
///
/// Recovery after downtime is bounded catch-up: occurrences in `(reference, now]` are considered
/// oldest-first, and at most this many due occurrences fire per deployment per tick. Each claim
/// advances `schedule_last_run_at` to the tick time, so when more than this many occurrences are
/// pending, only the oldest 20 fire in that tick; the remaining pending occurrences from that
/// backlog are skipped rather than retried on later ticks.
const MAX_OCCURRENCES_PER_TICK: usize = 20;

/// Summary of one scheduler tick, used by tests and logs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeploymentSchedulerSummary {
    /// Active scheduled deployments inspected.
    pub scanned: u64,
    /// Scheduled runs that created a session.
    pub fired: u64,
    /// Scheduled runs that failed and recorded an error.
    pub failed: u64,
    /// Deployments auto-paused by fatal scheduled failures.
    pub auto_paused: u64,
    /// Fatal scheduled failures whose auto-pause CAS missed because the deployment changed.
    pub auto_pause_conflicts: u64,
    /// Active scheduled deployments skipped because the schedule reference is in the future.
    pub future_reference: u64,
    /// Stale pending runs resolved to `unknown_error`.
    pub swept: u64,
    /// Stored schedules that could not be parsed and are no longer fired.
    pub unreadable: u64,
    /// Workspace ticks and scheduled deployments skipped after a store error.
    pub errored: u64,
}

impl DeploymentSchedulerSummary {
    fn add(&mut self, other: Self) {
        self.scanned += other.scanned;
        self.fired += other.fired;
        self.failed += other.failed;
        self.auto_paused += other.auto_paused;
        self.auto_pause_conflicts += other.auto_pause_conflicts;
        self.future_reference += other.future_reference;
        self.swept += other.swept;
        self.unreadable += other.unreadable;
        self.errored += other.errored;
    }
}

/// Returns the deterministic jittered fire time for an unjittered occurrence.
#[must_use]
pub fn scheduled_fire_time(deployment_id: &str, scheduled_at: OffsetDateTime) -> OffsetDateTime {
    let mut hasher = Sha256::new();
    hasher.update(deployment_id.as_bytes());
    hasher.update(b"|");
    hasher.update(scheduled_at.unix_timestamp().to_string().as_bytes());
    let digest = hasher.finalize();
    let bytes: [u8; 8] = digest[..8].try_into().unwrap_or([0; 8]);
    let jitter =
        i64::try_from(u64::from_be_bytes(bytes) % DEPLOYMENT_SCHEDULE_JITTER_SECONDS).unwrap_or(0);
    scheduled_at + Duration::seconds(jitter)
}

/// Runs one deterministic scheduler tick at `now` for every workspace.
///
/// A store error while ticking one workspace is logged with the workspace id
/// and increments `errored`; it never blocks the remaining workspaces.
pub async fn run_deployment_scheduler_tick(
    store: &ma_store::Store,
    kms: &dyn Kms,
    now: OffsetDateTime,
) -> Result<DeploymentSchedulerSummary, StoreError> {
    let mut summary = DeploymentSchedulerSummary::default();
    for workspace_id in store.list_workspace_ids().await? {
        match run_deployment_scheduler_tick_for_workspace(store, kms, &workspace_id, now).await {
            Ok(workspace_summary) => summary.add(workspace_summary),
            Err(error) => {
                tracing::warn!(
                    %workspace_id,
                    error = %error,
                    "deployment scheduler workspace tick failed"
                );
                summary.errored += 1;
            }
        }
    }
    Ok(summary)
}

/// Runs one deterministic scheduler tick at `now` for a single workspace.
///
/// Every active scheduled deployment is visited in deterministic `(created_at, id)` order across
/// keyset pages of `SCHEDULER_DEPLOYMENT_BATCH`. Each active scheduled deployment fires at most
/// `MAX_OCCURRENCES_PER_TICK` due occurrences per tick, oldest-first. A batch with an occurrence
/// whose deterministic jittered fire time is still in the future is deferred to a later tick
/// instead of advancing the schedule cursor past it. A store error on one deployment is logged
/// and increments `errored` without aborting the remaining deployments; workspace-level errors
/// return `Err` so the global tick can isolate the workspace.
pub async fn run_deployment_scheduler_tick_for_workspace(
    store: &ma_store::Store,
    kms: &dyn Kms,
    workspace_id: &str,
    now: OffsetDateTime,
) -> Result<DeploymentSchedulerSummary, StoreError> {
    let stale_before = now - Duration::seconds(STALE_DEPLOYMENT_RUN_SECONDS);
    let workspace_id = workspace_id.to_owned();
    store
        .with_workspace_context(workspace_id.as_str(), async {
            let mut summary = DeploymentSchedulerSummary::default();
            summary.swept += store
                .sweep_stale_deployment_runs(&workspace_id, stale_before)
                .await?;
            if store
                .get_workspace(&workspace_id)
                .await?
                .archived_at
                .is_some()
            {
                return Ok::<_, StoreError>(summary);
            }
            let page_size = usize::try_from(SCHEDULER_DEPLOYMENT_BATCH).unwrap_or(usize::MAX);
            // Keyset cursor over the listing's deterministic `(created_at, id)` order. The
            // cursor is local to this tick: it starts at the head on every tick and resets
            // once a short page reaches the tail, so no cross-tick process state is needed.
            // A deployment's `created_at` is immutable and schedule updates do not change its
            // key, but rows may leave the active set (paused/archived) or be inserted between
            // pages. Because the cursor strictly advances, already visited rows are never
            // returned twice and rows ordered after the cursor are not skipped.
            let mut after: Option<(OffsetDateTime, String)> = None;
            loop {
                let cursor = after
                    .as_ref()
                    .map(|(created_at, id)| (*created_at, id.as_str()));
                let deployments = store
                    .list_active_scheduled_deployments(
                        &workspace_id,
                        cursor,
                        SCHEDULER_DEPLOYMENT_BATCH,
                    )
                    .await?;
                let page_len = deployments.len();
                let last_key = deployments
                    .last()
                    .map(|deployment| (deployment.created_at, deployment.id.clone()));
                for deployment in deployments {
                    summary.scanned += 1;
                    if let Err(error) = process_scheduled_deployment(
                        store,
                        kms,
                        &workspace_id,
                        &deployment,
                        now,
                        &mut summary,
                    )
                    .await
                    {
                        tracing::warn!(
                            %workspace_id,
                            deployment_id = %deployment.id,
                            error = %error,
                            "deployment scheduler deployment tick failed"
                        );
                        summary.errored += 1;
                    }
                }
                match last_key {
                    Some(key) if page_len == page_size => after = Some(key),
                    _ => break,
                }
            }
            Ok::<_, StoreError>(summary)
        })
        .await
}

async fn process_scheduled_deployment(
    store: &ma_store::Store,
    kms: &dyn Kms,
    workspace_id: &str,
    deployment: &DeploymentRow,
    now: OffsetDateTime,
    summary: &mut DeploymentSchedulerSummary,
) -> Result<(), StoreError> {
    let (Some(expression), Some(timezone)) = (
        deployment.schedule_expression.as_deref(),
        deployment.schedule_timezone.as_deref(),
    ) else {
        return Ok(());
    };
    let schedule = match CronSchedule::parse(expression, timezone) {
        Ok(schedule) => schedule,
        Err(error) => {
            summary.unreadable += 1;
            tracing::warn!(
                deployment_id = %deployment.id,
                error = %error,
                "stored deployment schedule is unreadable; auto-pausing"
            );
            if store
                .auto_pause_deployment(
                    workspace_id,
                    &deployment.id,
                    deployment.revision,
                    "schedule_unreadable_error",
                    SCHEDULER_ACTOR,
                )
                .await?
            {
                summary.auto_paused += 1;
            } else {
                summary.auto_pause_conflicts += 1;
                tracing::warn!(
                    deployment_id = %deployment.id,
                    expected_revision = deployment.revision,
                    "deployment auto-pause CAS missed; deployment changed concurrently"
                );
            }
            return Ok(());
        }
    };
    let reference = deployment
        .schedule_last_run_at
        .or(deployment.schedule_anchor_at)
        .unwrap_or(deployment.created_at);
    if reference >= now {
        if reference > now {
            summary.future_reference += 1;
            tracing::warn!(
                deployment_id = %deployment.id,
                skew_seconds = (reference - now).whole_seconds(),
                "deployment schedule reference is in the future; deferring until the clock catches up"
            );
        }
        return Ok(());
    }
    let occurrences = schedule.occurrences_between(reference, now, MAX_OCCURRENCES_PER_TICK);
    // Claims advance `schedule_last_run_at` to `now`, so claiming an earlier occurrence in a
    // batch whose last occurrence is still inside its jitter window would skip that pending
    // occurrence permanently. Defer the whole batch until every selected occurrence is due.
    if occurrences
        .iter()
        .any(|scheduled_at| scheduled_fire_time(&deployment.id, *scheduled_at) > now)
    {
        return Ok(());
    }
    for scheduled_at in occurrences {
        let run_id = new_id(IdPrefix::DeploymentRun);
        let Some(run) = store
            .claim_scheduled_deployment_run(
                workspace_id,
                &deployment.id,
                &run_id,
                deployment.revision,
                scheduled_at,
                now,
            )
            .await?
        else {
            continue;
        };
        let execution =
            execute_deployment_run(store, kms, workspace_id, deployment, &run, SCHEDULER_ACTOR)
                .await?;
        let finalized = execution.run;
        if finalized.session_id.is_some() {
            summary.fired += 1;
            continue;
        }
        summary.failed += 1;
        let error_type = finalized
            .error
            .as_ref()
            .and_then(|error| error.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("unknown_error");
        if ma_api::resources::run_error_auto_pauses(error_type) {
            match execution.auto_pause {
                AutoPauseStatus::Applied => summary.auto_paused += 1,
                AutoPauseStatus::Conflict => summary.auto_pause_conflicts += 1,
                AutoPauseStatus::NotAttempted => {}
            }
            break;
        }
    }
    Ok(())
}
