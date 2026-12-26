// SPDX-License-Identifier: Apache-2.0

//! Environment worker auto-launch storage tests against real PostgreSQL.

use std::future::Future;

use ma_domain::{LaunchBackoffConfig, LauncherReportEvent, WorkerDesiredState};
use ma_store::work::EnvironmentWorkRow;
use ma_store::worker_launch::{
    ClaimWorkerLaunches, ClaimedWorkerLaunch, IssueWorkerLaunchCredential,
    IssuedWorkerLaunchCredential, ReportWorkerLaunch, RetryWorkerLaunch, SetWorkerDesiredState,
    WorkerDesiredStateView, WorkerLaunch, WorkerLaunchAdmissionConfig, WorkerLaunchClaimBatch,
    WorkerLaunchReportResult, WorkerLaunchSweepResult, WorkerLaunchView, WorkerPollAttribution,
    WorkerStatusView,
};
use ma_store::{Store, StoreError};
use serde_json::json;
use sqlx::postgres::PgPool;

mod admission;
mod archive_retention;
mod credentials;
mod lifecycle;
mod presence;
mod rls;
mod schema;

use super::support::db::unique;
use super::support::db::with_temp_database;

pub(super) const DEFAULT_PROFILE: &str = "default";
pub(super) const LEASE_TTL_SECONDS: i64 = 60;
pub(super) const PRESENCE_TIMEOUT_SECONDS: i64 = 30;

pub(super) fn admission() -> WorkerLaunchAdmissionConfig {
    WorkerLaunchAdmissionConfig {
        default_max_active_per_workspace: 8,
        global_cap: 32,
        queue_cap: 128,
    }
}

pub(super) fn backoff() -> LaunchBackoffConfig {
    LaunchBackoffConfig {
        initial_ms: 1000,
        max_ms: 600_000,
        failure_threshold: 5,
    }
}

pub(super) async fn ensure_runtime_roles(store: &Store) {
    for role in ["runtide_app", "runtide_bg"] {
        sqlx::query(&format!(
            "DO $$ BEGIN \
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN \
                 BEGIN CREATE ROLE {role} NOLOGIN NOSUPERUSER NOBYPASSRLS; \
                 EXCEPTION WHEN duplicate_object THEN NULL; END; \
               END IF; \
             END $$"
        ))
        .execute(store.pool())
        .await
        .expect("ensure runtime role");
    }
}

pub(super) async fn with_store<F, Fut>(prefix: &str, run: F)
where
    F: FnOnce(Store) -> Fut,
    Fut: Future<Output = ()>,
{
    let admin = Store::connect(&super::support::db::database_url())
        .await
        .expect("admin connect");
    ensure_runtime_roles(&admin).await;
    let prefix = prefix.to_owned();
    with_temp_database(&prefix, move |url| async move {
        let store = super::connect_migrated(&url).await?;
        run(store).await;
        Ok::<(), String>(())
    })
    .await;
}

pub(super) async fn new_workspace(store: &Store, prefix: &str) -> String {
    let id = unique(prefix);
    store
        .bootstrap_workspace(&id, &unique(&format!("key_{prefix}")), &id, true)
        .await
        .expect("bootstrap workspace");
    id
}

pub(super) async fn new_environment(store: &Store, workspace_id: &str) -> String {
    let id = unique("env");
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) \
         VALUES ($1, $2, $3, $4)",
    )
    .bind(&id)
    .bind(workspace_id)
    .bind(&id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await
    .expect("seed environment");
    id
}

pub(super) async fn new_workspace_environment(store: &Store, prefix: &str) -> (String, String) {
    let workspace_id = new_workspace(store, prefix).await;
    let environment_id = new_environment(store, &workspace_id).await;
    (workspace_id, environment_id)
}

pub(super) async fn put_desired(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
    desired_state: WorkerDesiredState,
    profile: Option<&str>,
    config: &WorkerLaunchAdmissionConfig,
) -> Result<WorkerDesiredStateView, StoreError> {
    store
        .set_worker_desired_state(SetWorkerDesiredState {
            workspace_id,
            environment_id,
            desired_state,
            profile,
            default_profile: DEFAULT_PROFILE,
            actor: "test:worker_launch",
            principal_id: Some("prin_test"),
            admission: config,
        })
        .await
}

pub(super) async fn put_running(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
    profile: &str,
) -> WorkerDesiredStateView {
    let config = admission();
    put_desired(
        store,
        workspace_id,
        environment_id,
        WorkerDesiredState::Running,
        Some(profile),
        &config,
    )
    .await
    .expect("set desired running")
}

pub(super) async fn retry(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
) -> Result<WorkerLaunch, StoreError> {
    let config = admission();
    store
        .retry_worker_launch(RetryWorkerLaunch {
            workspace_id,
            environment_id,
            default_profile: DEFAULT_PROFILE,
            actor: "test:worker_launch",
            principal_id: Some("prin_test"),
            admission: &config,
        })
        .await
}

pub(super) async fn claim(
    store: &Store,
    launcher_id: &str,
    lease_owner: &str,
    limit: i64,
    global_cap: i64,
) -> WorkerLaunchClaimBatch {
    store
        .claim_worker_launches(ClaimWorkerLaunches {
            launcher_id,
            lease_owner,
            limit,
            global_cap,
            lease_ttl_seconds: LEASE_TTL_SECONDS,
        })
        .await
        .expect("claim launches")
}

pub(super) async fn claim_for(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
    lease_owner: &str,
) -> ClaimedWorkerLaunch {
    claim(store, "default", lease_owner, 8, 32)
        .await
        .launches
        .into_iter()
        .find(|item| {
            item.launch.workspace_id == workspace_id && item.launch.environment_id == environment_id
        })
        .expect("claim for environment")
}

pub(super) async fn report_event(
    store: &Store,
    launcher_id: &str,
    launch_request_id: &str,
    lease_token: &str,
    event: LauncherReportEvent,
) -> Result<WorkerLaunchReportResult, StoreError> {
    report_full(
        store,
        launcher_id,
        launch_request_id,
        lease_token,
        event,
        None,
        None,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn report_full(
    store: &Store,
    launcher_id: &str,
    launch_request_id: &str,
    lease_token: &str,
    event: LauncherReportEvent,
    worker_id: Option<&str>,
    provider_ref: Option<&str>,
    error_code: Option<&str>,
    error_message: Option<&str>,
) -> Result<WorkerLaunchReportResult, StoreError> {
    let backoff = backoff();
    store
        .report_worker_launch(ReportWorkerLaunch {
            launcher_id,
            launch_request_id,
            lease_token,
            event,
            worker_id,
            provider_ref,
            error_code,
            error_message,
            backoff: &backoff,
            lease_ttl_seconds: LEASE_TTL_SECONDS,
        })
        .await
}

pub(super) async fn issue_credential(
    store: &Store,
    launcher_id: &str,
    launch_request_id: &str,
    lease_token: &str,
) -> Result<IssuedWorkerLaunchCredential, StoreError> {
    store
        .issue_worker_launch_credential(IssueWorkerLaunchCredential {
            launcher_id,
            launch_request_id,
            lease_token,
            rotate: true,
        })
        .await
}

pub(super) async fn status(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
) -> WorkerStatusView {
    store
        .get_worker_status(
            workspace_id,
            environment_id,
            DEFAULT_PROFILE,
            PRESENCE_TIMEOUT_SECONDS,
        )
        .await
        .expect("worker status")
}

pub(super) async fn status_launch(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
) -> Option<WorkerLaunchView> {
    status(store, workspace_id, environment_id).await.launch
}

pub(super) async fn poll_attributed(
    store: &Store,
    workspace_id: &str,
    environment_id: &str,
    worker_id: Option<&str>,
    attribution: &WorkerPollAttribution<'_>,
) -> Result<Option<(EnvironmentWorkRow, String)>, StoreError> {
    store
        .poll_environment_work_attributed(
            workspace_id,
            environment_id,
            worker_id,
            attribution,
            5000,
        )
        .await
}

pub(super) async fn sweep(
    store: &Store,
    threshold: i32,
    presence_timeout_seconds: i64,
    batch_limit: i64,
) -> WorkerLaunchSweepResult {
    store
        .sweep_worker_launch_presence(threshold, presence_timeout_seconds, batch_limit)
        .await
        .expect("presence sweep")
}

pub(super) async fn row_count(store: &Store, sql: &str, id: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(id)
        .fetch_one(store.pool())
        .await
        .expect("row count")
}

pub(super) fn pg_code(error: &sqlx::Error) -> Option<String> {
    match error {
        sqlx::Error::Database(database_error) => database_error.code().map(|code| code.to_string()),
        _ => None,
    }
}

pub(super) async fn backdate_lease_expiry(pool: &PgPool, launch_id: &str) {
    sqlx::query(
        "UPDATE environment_worker_launches \
         SET lease_expires_at = now() - interval '2 seconds' \
         WHERE id = $1",
    )
    .bind(launch_id)
    .execute(pool)
    .await
    .expect("backdate lease expiry");
}

pub(super) async fn audit_count(store: &Store, workspace_id: &str, action: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM audit_log \
         WHERE workspace_id = $1 AND action = $2",
    )
    .bind(workspace_id)
    .bind(action)
    .fetch_one(store.pool())
    .await
    .expect("audit count")
}
