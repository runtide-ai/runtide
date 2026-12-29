// SPDX-License-Identifier: Apache-2.0

//! Deployment scheduler catch-up, cap, jitter, dedupe, and failure semantics.

use super::*;
use ma_api::ids::{IdPrefix, new_id};
use ma_api::schedule::CronSchedule;
use ma_server::deployment_scheduler::{
    DEPLOYMENT_SCHEDULE_JITTER_SECONDS, DeploymentSchedulerSummary, run_deployment_scheduler_tick,
};
use time::Duration;

#[path = "../../../../tests/support/mod.rs"]
mod support;

#[path = "run_ownership.rs"]
mod run_ownership;
#[path = "scheduler_pagination.rs"]
mod scheduler_pagination;
#[path = "scheduler_unpause.rs"]
mod scheduler_unpause;

async fn tick(
    server: &TestServer,
    kms: &LocalKms,
    now: OffsetDateTime,
) -> DeploymentSchedulerSummary {
    run_deployment_scheduler_tick_for_workspace(&server.store, kms, &server.workspace_id, now)
        .await
        .expect("scheduler tick")
}
async fn create_scheduled_deployment(
    server: &TestServer,
    deps: &Dependencies,
    expression: &str,
) -> String {
    let mut body = deployment_body(deps);
    body["schedule"] = json!({
        "type": "cron",
        "expression": expression,
        "timezone": "UTC"
    });
    let created = create_deployment(server, body).await;
    created["id"].as_str().expect("deployment id").to_owned()
}
async fn runs_for(server: &TestServer, key: &str, deployment_id: &str) -> Vec<Value> {
    let (status, body) = srv_key_send(
        server,
        "GET",
        &format!("/v1/deployment_runs?deployment_id={deployment_id}&limit=100"),
        key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["data"].as_array().expect("runs").clone()
}

fn scheduled_times(runs: &[Value]) -> Vec<OffsetDateTime> {
    let mut times = runs
        .iter()
        .map(|run| {
            assert_eq!(run["trigger_context"]["type"], "schedule", "{run}");
            utc(run["trigger_context"]["scheduled_at"]
                .as_str()
                .expect("scheduled_at"))
        })
        .collect::<Vec<_>>();
    times.sort_unstable();
    times
}

fn minute_times(
    base: OffsetDateTime,
    minutes: impl IntoIterator<Item = i64>,
) -> Vec<OffsetDateTime> {
    minutes
        .into_iter()
        .map(|minute| base + Duration::minutes(minute))
        .collect()
}

#[tokio::test]
async fn scheduler_catches_up_due_occurrences_oldest_first_and_continues() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2027-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;

    // Nine minutes of downtime: T1..T9 are all due at T9 + 30s (jitter is at most 29s).
    let catch_up_now = base + Duration::minutes(9) + Duration::seconds(30);
    let summary = tick(&server, &kms, catch_up_now).await;
    assert_eq!(summary.fired, 9, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    assert_eq!(summary.swept, 0, "{summary:?}");
    let runs = runs_for(&server, &key, &deployment_id).await;
    assert_eq!(scheduled_times(&runs), minute_times(base, 1..=9));
    let mut session_ids = runs
        .iter()
        .map(|run| run["session_id"].as_str().expect("session id"))
        .collect::<Vec<_>>();
    session_ids.sort_unstable();
    session_ids.dedup();
    assert_eq!(session_ids.len(), 9);
    let (status, refreshed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{refreshed}");
    assert_eq!(
        refreshed["schedule"]["last_run_at"],
        format_timestamp(catch_up_now)
    );

    // Repeating the same tick is idempotent.
    let summary = tick(&server, &kms, catch_up_now).await;
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert_eq!(runs_for(&server, &key, &deployment_id).await.len(), 9);

    // The schedule cursor advanced to the tick time, so the next occurrence fires normally.
    let next_now = base + Duration::minutes(10) + Duration::seconds(30);
    let summary = tick(&server, &kms, next_now).await;
    assert_eq!(summary.fired, 1, "{summary:?}");
    let runs = runs_for(&server, &key, &deployment_id).await;
    assert_eq!(scheduled_times(&runs), minute_times(base, 1..=10));
}

#[tokio::test]
async fn scheduler_caps_catch_up_at_twenty_and_skips_older_backlog() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2027-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;

    // 25 pending occurrences: only the oldest 20 fire in this tick.
    let backlog_now = base + Duration::minutes(25) + Duration::seconds(30);
    let summary = tick(&server, &kms, backlog_now).await;
    assert_eq!(summary.fired, 20, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    let runs = runs_for(&server, &key, &deployment_id).await;
    assert_eq!(scheduled_times(&runs), minute_times(base, 1..=20));
    let (status, refreshed) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{refreshed}");
    assert_eq!(
        refreshed["schedule"]["last_run_at"],
        format_timestamp(backlog_now)
    );

    // Repeating the tick does not recover the skipped backlog.
    let summary = tick(&server, &kms, backlog_now).await;
    assert_eq!(summary.fired, 0, "{summary:?}");

    // The cursor advanced to the tick time, so T21..T25 are skipped forever while T26 fires.
    let next_now = base + Duration::minutes(26) + Duration::seconds(30);
    let summary = tick(&server, &kms, next_now).await;
    assert_eq!(summary.fired, 1, "{summary:?}");
    let times = scheduled_times(&runs_for(&server, &key, &deployment_id).await);
    let mut expected = minute_times(base, 1..=20);
    expected.push(base + Duration::minutes(26));
    assert_eq!(times, expected);
    for skipped in 21..=25 {
        let occurrence = base + Duration::minutes(skipped);
        assert!(
            !times.contains(&occurrence),
            "occurrence T{skipped} should be skipped by the catch-up cap"
        );
    }
}

#[tokio::test]
async fn scheduler_defers_jitter_window_then_fires_catch_up_without_skipping() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let schedule = CronSchedule::parse("* * * * *", "UTC").expect("cron schedule");
    let base = utc("2027-01-01T00:00:00Z");
    let occurrences = schedule.occurrences_between(base, base + Duration::hours(2), 120);
    assert!(occurrences.len() >= 3);
    let max_jitter = i64::try_from(DEPLOYMENT_SCHEDULE_JITTER_SECONDS).expect("jitter bound");

    // Jitter is deterministic for a deployment ID and occurrence; pick an adjacent pair whose
    // later occurrence has a non-zero jitter window so the not-yet-due case is reachable.
    let (earlier, later, jitter) = occurrences
        .windows(2)
        .find_map(|pair| {
            let later = pair[1];
            let fire_time = scheduled_fire_time(&deployment_id, later);
            let jitter = (fire_time - later).whole_seconds();
            assert!((0..max_jitter).contains(&jitter), "jitter {jitter}");
            assert_eq!(fire_time, scheduled_fire_time(&deployment_id, later));
            (jitter > 0).then_some((pair[0], later, jitter))
        })
        .expect("a nonzero jitter occurrence");
    let anchor = earlier - Duration::minutes(1);
    set_schedule_anchor(&server, &deployment_id, anchor).await;

    // The earlier occurrence is due, but the later one is still inside its jitter window. The
    // batch must be deferred instead of claiming the earlier occurrence and skipping the later.
    let deferred_now = later + Duration::seconds(jitter - 1);
    let summary = tick(&server, &kms, deferred_now).await;
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert!(runs_for(&server, &key, &deployment_id).await.is_empty());

    // Once the later occurrence's jitter elapses, both fire in the same catch-up tick.
    let due_now = scheduled_fire_time(&deployment_id, later) + Duration::seconds(1);
    let summary = tick(&server, &kms, due_now).await;
    assert_eq!(summary.fired, 2, "{summary:?}");
    let runs = runs_for(&server, &key, &deployment_id).await;
    assert_eq!(scheduled_times(&runs), vec![earlier, later]);
}

#[tokio::test]
async fn scheduler_claim_dedupe_and_stale_run_sweep() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "0 0 * * *").await;
    set_schedule_anchor(&server, &deployment_id, utc("2999-01-01T00:00:00Z")).await;
    let revision = server
        .store
        .get_deployment(&server.workspace_id, &deployment_id)
        .await
        .expect("deployment")
        .revision;
    let occurrence = utc("2027-01-02T00:00:00Z");
    let claim_now = utc("2027-01-02T00:00:10Z");
    let first_run_id = new_id(IdPrefix::DeploymentRun);
    let second_run_id = new_id(IdPrefix::DeploymentRun);

    let claimed = server
        .store
        .claim_scheduled_deployment_run(
            &server.workspace_id,
            &deployment_id,
            &first_run_id,
            revision,
            occurrence,
            claim_now,
        )
        .await
        .expect("first claim");
    assert!(claimed.is_some());
    // A second replica claiming the same unjittered occurrence loses the atomic dedupe.
    let duplicate = server
        .store
        .claim_scheduled_deployment_run(
            &server.workspace_id,
            &deployment_id,
            &second_run_id,
            revision,
            occurrence,
            claim_now,
        )
        .await
        .expect("duplicate claim");
    assert!(duplicate.is_none());
    let runs = runs_for(&server, &key, &deployment_id).await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["id"], first_run_id.as_str());
    assert!(runs[0]["error"].is_null(), "{runs:?}");
    assert!(runs[0]["session_id"].is_null(), "{runs:?}");
    assert_eq!(
        runs[0]["trigger_context"]["scheduled_at"],
        format_timestamp(occurrence)
    );

    // A pending run older than 300 seconds is swept to unknown_error and not retried.
    let sweep_now = claim_now + Duration::seconds(301);
    let summary = tick(&server, &kms, sweep_now).await;
    assert_eq!(summary.swept, 1, "{summary:?}");
    assert_eq!(summary.fired, 0, "{summary:?}");
    let runs = runs_for(&server, &key, &deployment_id).await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["error"]["type"], "unknown_error", "{runs:?}");
    assert!(runs[0]["session_id"].is_null());
}

#[tokio::test]
async fn scheduler_failure_behavior_continues_then_stops_on_auto_pause() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let base = utc("2027-01-01T00:00:00Z");

    // Non-fatal scheduled failures record each occurrence and continue through the batch.
    let rate_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    set_schedule_anchor(&server, &rate_id, base).await;
    server
        .store
        .set_workspace_limits(
            &server.workspace_id,
            WorkspaceLimitsUpdate {
                requests_per_minute: None,
                monthly_token_budget: None,
                max_active_sessions: Some(0),
                max_active_workers: None,
            },
            "test",
        )
        .await
        .expect("set limits");
    let now = base + Duration::minutes(2) + Duration::seconds(30);
    let summary = tick(&server, &kms, now).await;
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert_eq!(summary.failed, 2, "{summary:?}");
    assert_eq!(summary.auto_paused, 0, "{summary:?}");
    let runs = runs_for(&server, &key, &rate_id).await;
    assert_eq!(runs.len(), 2);
    for run in &runs {
        assert_eq!(run["error"]["type"], "session_rate_limited_error", "{run}");
    }
    let (status, active) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{rate_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{active}");
    assert_eq!(active["status"], "active");
    assert!(active["paused_reason"].is_null());

    // A fatal failure on the first occurrence auto-pauses and stops the remaining catch-up batch.
    let (status, env) = srv_key_send(
        &server,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "scheduler-fatal-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env}");
    let fatal_deps = Dependencies {
        agent_id: deps.agent_id.clone(),
        environment_id: env["id"].as_str().expect("env id").to_owned(),
        vault_id: deps.vault_id.clone(),
    };
    let fatal_id = create_scheduled_deployment(&server, &fatal_deps, "* * * * *").await;
    let (status, _) = srv_key_send(
        &server,
        "POST",
        &format!("/v1/environments/{}/archive", fatal_deps.environment_id),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    set_schedule_anchor(&server, &fatal_id, base).await;
    let summary = tick(&server, &kms, now).await;
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(summary.auto_paused, 1, "{summary:?}");
    let runs = runs_for(&server, &key, &fatal_id).await;
    assert_eq!(scheduled_times(&runs), vec![base + Duration::minutes(1)]);
    assert_eq!(
        runs[0]["error"]["type"], "environment_archived_error",
        "{runs:?}"
    );
    let (status, paused) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{fatal_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paused}");
    assert_eq!(paused["status"], "paused");
    assert_eq!(
        paused["paused_reason"],
        json!({"type": "error", "error": {"type": "environment_archived_error"}})
    );
    // The rate-limited deployment's cursor is already at `now`, so the second tick is idempotent.
    assert_eq!(runs_for(&server, &key, &rate_id).await.len(), 2);
}

#[tokio::test]
async fn archived_workspace_skips_scheduled_runs_but_still_sweeps_pending_runs() {
    let server = setup().await;
    let key = server.admin_key.clone();
    let deps = seed_dependencies(&server).await;
    let kms = LocalKms::new(KMS_KEY);
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2027-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;
    let revision = server
        .store
        .get_deployment(&server.workspace_id, &deployment_id)
        .await
        .expect("deployment")
        .revision;
    let occurrence = base + Duration::minutes(1);
    let claim_now = occurrence + Duration::seconds(10);
    let pending_run_id = new_id(IdPrefix::DeploymentRun);
    let claimed = server
        .store
        .claim_scheduled_deployment_run(
            &server.workspace_id,
            &deployment_id,
            &pending_run_id,
            revision,
            occurrence,
            claim_now,
        )
        .await
        .expect("claim before archive");
    assert!(claimed.is_some());

    let (status, archived) = srv_key_send(
        &server,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(!archived["archived_at"].is_null());

    let blocked_run_id = new_id(IdPrefix::DeploymentRun);
    let blocked = server
        .store
        .claim_scheduled_deployment_run(
            &server.workspace_id,
            &deployment_id,
            &blocked_run_id,
            revision,
            base + Duration::minutes(2),
            claim_now + Duration::seconds(5),
        )
        .await
        .expect("archived claim");
    assert!(blocked.is_none());

    let now = claim_now + Duration::seconds(301);
    let summary = tick(&server, &kms, now).await;
    assert_eq!(summary.swept, 1, "{summary:?}");
    assert_eq!(summary.fired, 0, "{summary:?}");
    assert_eq!(summary.scanned, 0, "{summary:?}");
    assert_eq!(summary.failed, 0, "{summary:?}");
    let run_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM deployment_runs \
         WHERE workspace_id = $1 AND deployment_id = $2",
    )
    .bind(&server.workspace_id)
    .bind(&deployment_id)
    .fetch_one(server.store.pool())
    .await
    .expect("run count");
    assert_eq!(run_count, 1);
    let error: Option<Value> = sqlx::query_scalar(
        "SELECT error FROM deployment_runs \
         WHERE workspace_id = $1 AND deployment_id = $2",
    )
    .bind(&server.workspace_id)
    .bind(&deployment_id)
    .fetch_one(server.store.pool())
    .await
    .expect("run error");
    assert_eq!(
        error.as_ref().and_then(|value| value["type"].as_str()),
        Some("unknown_error")
    );
}

#[tokio::test]
async fn archive_racing_scheduled_claim_and_manual_run_leaves_no_stranded_runs() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let deployment_id = create_scheduled_deployment(&server, &deps, "* * * * *").await;
    let base = utc("2027-01-01T00:00:00Z");
    set_schedule_anchor(&server, &deployment_id, base).await;
    let revision = server
        .store
        .get_deployment(&server.workspace_id, &deployment_id)
        .await
        .expect("deployment")
        .revision;
    let occurrence = base + Duration::minutes(1);
    let claim_now = occurrence + Duration::seconds(10);

    let mut archive_tx = server.store.pool().begin().await.expect("archive tx");
    sqlx::query("UPDATE workspaces SET archived_at = now() WHERE id = $1")
        .bind(&server.workspace_id)
        .execute(&mut *archive_tx)
        .await
        .expect("archive update");
    let scheduled_id = new_id(IdPrefix::DeploymentRun);
    let store_scheduled = server.store.clone();
    let ws_scheduled = server.workspace_id.clone();
    let dep_scheduled = deployment_id.clone();
    let scheduled_handle = tokio::spawn(async move {
        store_scheduled
            .claim_scheduled_deployment_run(
                &ws_scheduled,
                &dep_scheduled,
                &scheduled_id,
                revision,
                occurrence,
                claim_now,
            )
            .await
    });
    let manual_id = new_id(IdPrefix::DeploymentRun);
    let store_manual = server.store.clone();
    let ws_manual = server.workspace_id.clone();
    let dep_manual = deployment_id.clone();
    let manual_handle = tokio::spawn(async move {
        store_manual
            .begin_manual_deployment_run(&ws_manual, &dep_manual, &manual_id, revision)
            .await
    });
    tokio::task::yield_now().await;
    archive_tx.commit().await.expect("archive commit");

    let (scheduled_task, manual_task) =
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(scheduled_handle, manual_handle)
        })
        .await
        .expect("archive race must not deadlock");
    assert!(
        scheduled_task
            .expect("scheduled task")
            .expect("scheduled result")
            .is_none()
    );
    let manual_error = manual_task
        .expect("manual task")
        .expect_err("manual run must be denied");
    assert!(
        matches!(
            manual_error,
            ma_store::StoreError::ForbiddenCoded { code, .. }
                if code == ma_domain::ErrorCode::WorkspaceArchived.as_str()
        ),
        "{manual_error:?}"
    );
    let run_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM deployment_runs \
         WHERE workspace_id = $1 AND deployment_id = $2",
    )
    .bind(&server.workspace_id)
    .bind(&deployment_id)
    .fetch_one(server.store.pool())
    .await
    .expect("run count");
    assert_eq!(run_count, 0);
}
async fn fresh_server(fresh_url: &str) -> TestServer {
    let context =
        common::TestContext::connect_at(fresh_url, SetupOptions::new(true, 1024 * 1024)).await;
    let router = ma_server::build_router(context.state());
    TestServer {
        router,
        store: context.store,
        workspace_id: context.workspace_id,
        admin_key: context.admin_key,
        blob_dir: context.blob_dir,
    }
}

fn ordered_poison_healthy<'a>(
    server_a: &'a TestServer,
    server_b: &'a TestServer,
) -> (&'a TestServer, &'a TestServer) {
    if server_a.workspace_id < server_b.workspace_id {
        (server_a, server_b)
    } else {
        (server_b, server_a)
    }
}

#[tokio::test]
async fn scheduler_isolates_workspace_failure_and_still_fires_later_workspaces() {
    support::db::with_temp_database(
        "runtide_deployment_scheduler_workspace_isolation",
        |fresh_url| async move {
            let server_a = fresh_server(&fresh_url).await;
            let server_b = fresh_server(&fresh_url).await;
            let (poison, healthy) = ordered_poison_healthy(&server_a, &server_b);
            let kms = LocalKms::new(KMS_KEY);
            let base = utc("2027-01-01T00:00:00Z");

            // Poison workspace: claim a run early so the tick's stale-run sweep
            // attempts to update `deployment_runs` and hits the injected fault.
            let poison_deps = seed_dependencies(poison).await;
            let poison_deployment_id =
                create_scheduled_deployment(poison, &poison_deps, "* * * * *").await;
            set_schedule_anchor(poison, &poison_deployment_id, base).await;
            let revision = poison
                .store
                .get_deployment(&poison.workspace_id, &poison_deployment_id)
                .await
                .expect("poison deployment")
                .revision;
            let stale_run_id = new_id(IdPrefix::DeploymentRun);
            let claimed = poison
                .store
                .claim_scheduled_deployment_run(
                    &poison.workspace_id,
                    &poison_deployment_id,
                    &stale_run_id,
                    revision,
                    base + Duration::minutes(1),
                    base + Duration::seconds(10),
                )
                .await
                .expect("claim poison run");
            assert!(claimed.is_some());

            // Healthy workspace: due when the tick runs at base + 10m30s.
            let healthy_deps = seed_dependencies(healthy).await;
            let healthy_deployment_id =
                create_scheduled_deployment(healthy, &healthy_deps, "* * * * *").await;
            set_schedule_anchor(healthy, &healthy_deployment_id, base + Duration::minutes(9)).await;

            sqlx::raw_sql(&format!(
                "CREATE FUNCTION fail_scheduler_workspace() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ \
                 BEGIN \
                   IF current_setting('app.workspace_id', true) = '{}' THEN \
                     RAISE EXCEPTION 'injected deployment scheduler workspace failure'; \
                   END IF; \
                   RETURN NEW; \
                 END \
                 $$; \
                 CREATE TRIGGER fail_scheduler_workspace BEFORE UPDATE ON deployment_runs \
                 FOR EACH ROW EXECUTE FUNCTION fail_scheduler_workspace();",
                poison.workspace_id
            ))
            .execute(poison.store.pool())
            .await
            .expect("install workspace fault");

            let summary = run_deployment_scheduler_tick(
                &poison.store,
                &kms,
                base + Duration::minutes(10) + Duration::seconds(30),
            )
            .await
            .expect("global tick");
            assert_eq!(summary.errored, 1, "{summary:?}");
            assert_eq!(summary.scanned, 1, "{summary:?}");
            assert_eq!(summary.fired, 1, "{summary:?}");
            assert_eq!(
                scheduled_times(
                    &runs_for(healthy, &healthy.admin_key, &healthy_deployment_id).await
                ),
                vec![base + Duration::minutes(10)]
            );
            let poison_runs = runs_for(poison, &poison.admin_key, &poison_deployment_id).await;
            assert_eq!(poison_runs.len(), 1, "{poison_runs:?}");
            let poison_error: Option<Value> = poison
                .store
                .with_workspace_context(poison.workspace_id.as_str(), async {
                    sqlx::query_scalar(
                        "SELECT error FROM deployment_runs WHERE workspace_id = $1 AND id = $2",
                    )
                    .bind(&poison.workspace_id)
                    .bind(&stale_run_id)
                    .fetch_one(poison.store.pool())
                    .await
                })
                .await
                .expect("poison run error");
            assert!(poison_error.is_none(), "{poison_error:?}");
            Ok::<(), String>(())
        },
    )
    .await;
}

#[tokio::test]
async fn scheduler_isolates_deployment_failure_within_workspace() {
    support::db::with_temp_database(
        "runtide_deployment_scheduler_deployment_isolation",
        |fresh_url| async move {
            let server_a = fresh_server(&fresh_url).await;
            let server_b = fresh_server(&fresh_url).await;
            let (poison, healthy) = ordered_poison_healthy(&server_a, &server_b);
            let kms = LocalKms::new(KMS_KEY);
            let base = utc("2027-01-01T00:00:00Z");

            let poison_deps = seed_dependencies(poison).await;
            let poison_deployment_id =
                create_scheduled_deployment(poison, &poison_deps, "* * * * *").await;
            set_schedule_anchor(poison, &poison_deployment_id, base + Duration::minutes(9)).await;

            let healthy_deps = seed_dependencies(healthy).await;
            let healthy_deployment_id =
                create_scheduled_deployment(healthy, &healthy_deps, "* * * * *").await;
            set_schedule_anchor(healthy, &healthy_deployment_id, base + Duration::minutes(9)).await;

            sqlx::raw_sql(&format!(
                "CREATE FUNCTION fail_deployment_claim() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ \
                 BEGIN \
                   IF current_setting('app.workspace_id', true) = '{}' THEN \
                     RAISE EXCEPTION 'injected deployment claim failure'; \
                   END IF; \
                   RETURN NEW; \
                 END \
                 $$; \
                 CREATE TRIGGER fail_deployment_claim BEFORE UPDATE ON deployments \
                 FOR EACH ROW EXECUTE FUNCTION fail_deployment_claim();",
                poison.workspace_id
            ))
            .execute(poison.store.pool())
            .await
            .expect("install deployment fault");

            let summary = run_deployment_scheduler_tick(
                &poison.store,
                &kms,
                base + Duration::minutes(10) + Duration::seconds(30),
            )
            .await
            .expect("global tick");
            assert_eq!(summary.errored, 1, "{summary:?}");
            assert_eq!(summary.scanned, 2, "{summary:?}");
            assert_eq!(summary.fired, 1, "{summary:?}");
            assert!(
                runs_for(poison, &poison.admin_key, &poison_deployment_id)
                    .await
                    .is_empty()
            );
            assert_eq!(
                scheduled_times(
                    &runs_for(healthy, &healthy.admin_key, &healthy_deployment_id).await
                ),
                vec![base + Duration::minutes(10)]
            );
            Ok::<(), String>(())
        },
    )
    .await;
}

#[tokio::test]
async fn unreadable_stored_schedule_auto_pauses_with_explicit_reason() {
    let server = setup().await;
    let deps = seed_dependencies(&server).await;
    let deployment_id = create_scheduled_deployment(&server, &deps, "0 0 * * *").await;
    let workspace_id = server.workspace_id.clone();
    let corrupt = format!(
        "UPDATE deployments SET schedule_expression = 'invalid', schedule_anchor_at = \
         '2020-01-01T00:00:00Z', schedule_last_run_at = NULL \
         WHERE workspace_id = '{workspace_id}' AND id = '{deployment_id}'"
    );
    server
        .store
        .with_workspace_context(workspace_id.as_str(), async {
            sqlx::raw_sql(&corrupt)
                .execute(server.store.pool())
                .await
                .expect("corrupt schedule");
        })
        .await;
    let kms = LocalKms::new(KMS_KEY);
    let summary = tick(&server, &kms, utc("2027-01-01T00:00:00Z")).await;
    assert_eq!(summary.unreadable, 1, "{summary:?}");
    assert_eq!(summary.auto_paused, 1, "{summary:?}");
    let (status, paused) = srv_key_send(
        &server,
        "GET",
        &format!("/v1/deployments/{deployment_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{paused}");
    assert_eq!(paused["status"], "paused");
    assert_eq!(
        paused["paused_reason"],
        json!({"type": "error", "error": {"type": "schedule_unreadable_error"}})
    );
}
