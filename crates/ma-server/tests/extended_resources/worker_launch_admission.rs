// SPDX-License-Identifier: Apache-2.0

//! Worker auto-launch admission, retry, queue, and churn rate-lane HTTP tests
//! against real PostgreSQL.

use axum::Router;
use axum::http::StatusCode;
use ma_server::build_router;
use serde_json::json;

use crate::common::{Auth, SetupOptions, TestContext};
use crate::worker_launch_support::{
    assert_error_code, audit_rows, bootstrap_second_workspace, create_environment, enabled_router,
    get_status, put_desired, retry_launch, with_isolated_context,
};

async fn set_limits(router: &Router, key: &str, body: serde_json::Value) {
    let (status, limits) = crate::common::send(
        router,
        "PUT",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{limits}");
}

async fn put_with_headers(
    router: &Router,
    key: &str,
    environment_id: &str,
    body: serde_json::Value,
) -> (StatusCode, axum::http::HeaderMap, serde_json::Value) {
    crate::common::send_with_headers(
        router,
        "PUT",
        &format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await
}

fn retry_after(headers: &axum::http::HeaderMap) -> i64 {
    headers["retry-after"]
        .to_str()
        .expect("retry-after header")
        .parse()
        .expect("numeric retry-after")
}

#[tokio::test]
async fn workspace_cap_admission_replaces_slots_and_releases_terminal() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let env1 = create_environment(&router, key).await;
    let env2 = create_environment(&router, key).await;
    let env3 = create_environment(&router, key).await;
    set_limits(&router, key, json!({"max_active_workers": 1})).await;

    let (status, first) =
        put_desired(&router, key, &env1, json!({"desired_state": "running"})).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["revision"], 1);

    let (status, headers, rejected) =
        put_with_headers(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_active_quota_exceeded",
    );
    assert_eq!(rejected["error"]["type"], "rate_limit_error");
    assert_eq!(retry_after(&headers), 1);
    let rejected_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_worker_desired_state \
         WHERE workspace_id = $1 AND environment_id = $2",
    )
    .bind(&context.workspace_id)
    .bind(&env2)
    .fetch_one(context.store.pool())
    .await
    .expect("rejected rows");
    assert_eq!(rejected_rows, 0);

    // Equivalent PUT performs no admission; a profile change reuses the slot.
    let (status, equivalent) = put_desired(
        &router,
        key,
        &env1,
        json!({"desired_state": "running", "profile": "default"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{equivalent}");
    assert_eq!(equivalent["revision"], 1);
    let (status, changed) = put_desired(
        &router,
        key,
        &env1,
        json!({"desired_state": "running", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{changed}");
    assert_eq!(changed["revision"], 2);
    let (status, rejected) =
        put_desired(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_active_quota_exceeded",
    );

    // Stopping releases the slot, letting env2 occupy it.
    let (status, stopped) = put_desired(
        &router,
        key,
        &env1,
        json!({"desired_state": "stopped", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    let (status, admitted) =
        put_desired(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_eq!(status, StatusCode::OK, "{admitted}");
    assert_eq!(admitted["revision"], 1);

    let (status, stopped) =
        put_desired(&router, key, &env2, json!({"desired_state": "stopped"})).await;
    assert_eq!(status, StatusCode::OK, "{stopped}");

    // A cap of zero rejects every new running transition.
    set_limits(&router, key, json!({"max_active_workers": 0})).await;
    let (status, rejected) =
        put_desired(&router, key, &env3, json!({"desired_state": "running"})).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_active_quota_exceeded",
    );

    set_limits(&router, key, json!({"max_active_workers": 1})).await;
    let (status, admitted) =
        put_desired(&router, key, &env3, json!({"desired_state": "running"})).await;
    assert_eq!(status, StatusCode::OK, "{admitted}");
}

#[tokio::test]
async fn global_queue_bound_rejects_new_running_transition() {
    with_isolated_context("runtide_wl_queue", |context| async move {
        let router = build_router(context.state_with_worker_launch(|config| {
            config.enabled = true;
            config.change_limit_per_minute = 1_000;
            config.queue_cap = 1;
        }));
        let key = &context.admin_key;
        let env1 = create_environment(&router, key).await;
        let env2 = create_environment(&router, key).await;

        let (status, first) =
            put_desired(&router, key, &env1, json!({"desired_state": "running"})).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        // Equivalent PUT needs no slot and no admission, even at the queue bound.
        let (status, equivalent) =
            put_desired(&router, key, &env1, json!({"desired_state": "running"})).await;
        assert_eq!(status, StatusCode::OK, "{equivalent}");
        assert_eq!(equivalent["revision"], 1);

        let (status, headers, full) =
            put_with_headers(&router, key, &env2, json!({"desired_state": "running"})).await;
        assert_error_code(
            status,
            &full,
            StatusCode::TOO_MANY_REQUESTS,
            "worker_launch_queue_full",
        );
        assert_eq!(retry_after(&headers), 1);
        let env2_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_launches \
             WHERE workspace_id = $1 AND environment_id = $2",
        )
        .bind(&context.workspace_id)
        .bind(&env2)
        .fetch_one(context.store.pool())
        .await
        .expect("env2 rows");
        assert_eq!(env2_rows, 0);

        let (status, stopped) =
            put_desired(&router, key, &env1, json!({"desired_state": "stopped"})).await;
        assert_eq!(status, StatusCode::OK, "{stopped}");
        let (status, admitted) =
            put_desired(&router, key, &env2, json!({"desired_state": "running"})).await;
        assert_eq!(status, StatusCode::OK, "{admitted}");
    })
    .await;
}

#[tokio::test]
async fn retry_idempotent_and_failed_admission_clears_counters() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let workspace_id = &context.workspace_id;
    let environment_id = create_environment(&router, key).await;

    let (status, invalid) = crate::common::send(
        &router,
        "POST",
        &format!("/v1/runtide/environments/{environment_id}/worker-retry"),
        Auth::ApiKey(key),
        Some(json!({"unexpected": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    assert_eq!(invalid["error"]["type"], "invalid_request_error");

    let (status, rejected) = retry_launch(&router, key, &environment_id).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "worker_desired_stopped",
    );

    let (status, body) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "running", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    let first_launch_id = status_body["launch"]["launch_request_id"]
        .as_str()
        .expect("launch id")
        .to_owned();

    // Retry on an active launch is idempotent.
    let (status, retried) = retry_launch(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{retried}");
    assert_eq!(
        retried["launch"]["launch_request_id"],
        first_launch_id.as_str()
    );
    assert_eq!(retried["revision"], 1);
    let launches: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_worker_launches \
         WHERE workspace_id = $1 AND environment_id = $2",
    )
    .bind(workspace_id)
    .bind(&environment_id)
    .fetch_one(context.store.pool())
    .await
    .expect("launch count");
    assert_eq!(launches, 1);
    let retry_audits = audit_rows(&context.store, workspace_id, "worker_launch.retry").await;
    assert_eq!(retry_audits.len(), 1);
    let details: serde_json::Value =
        serde_json::from_str(retry_audits[0].3.as_deref().expect("retry details"))
            .expect("retry details json");
    assert_eq!(details["idempotent"], true, "{details}");

    // Retry with desired stopped is a conflict.
    let (status, stopped) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "stopped", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    let (status, rejected) = retry_launch(&router, key, &environment_id).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "worker_desired_stopped",
    );

    // Relaunch, then simulate a threshold-failed launch with persisted counters.
    let (status, running) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "running", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{running}");
    assert_eq!(running["revision"], 3);
    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    let failed_launch_id = status_body["launch"]["launch_request_id"]
        .as_str()
        .expect("failed launch id")
        .to_owned();
    sqlx::query(
        "UPDATE environment_worker_launches \
         SET state = 'failed', terminal_reason = 'failure_threshold', \
             finished_at = now(), cleanup_required = false, attempt_count = 3, \
             consecutive_failures = 5, next_attempt_at = now(), \
             last_error_code = 'process_exit', last_error_message = 'boom' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(&failed_launch_id)
    .execute(context.store.pool())
    .await
    .expect("mark launch failed");

    let other_env = create_environment(&router, key).await;
    let (status, admitted) = put_desired(
        &router,
        key,
        &other_env,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{admitted}");
    set_limits(&router, key, json!({"max_active_workers": 1})).await;
    let (status, headers, rejected) = crate::common::send_with_headers(
        &router,
        "POST",
        &format!("/v1/runtide/environments/{environment_id}/worker-retry"),
        Auth::ApiKey(key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_active_quota_exceeded",
    );
    assert_eq!(retry_after(&headers), 1);
    let still_current: bool = sqlx::query_scalar(
        "SELECT is_current FROM environment_worker_launches \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(&failed_launch_id)
    .fetch_one(context.store.pool())
    .await
    .expect("current flag");
    assert!(still_current);

    set_limits(&router, key, json!({"max_active_workers": 2})).await;
    let (status, retried) = retry_launch(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{retried}");
    let new_launch_id = retried["launch"]["launch_request_id"]
        .as_str()
        .expect("new launch id")
        .to_owned();
    assert_ne!(new_launch_id, failed_launch_id);
    assert_eq!(retried["revision"], 3);
    assert_eq!(retried["launch"]["state"], "requested");
    assert_eq!(retried["launch"]["attempt_count"], 0);
    assert_eq!(retried["launch"]["consecutive_failures"], 0);
    assert!(retried["launch"]["next_attempt_at"].is_null());
    assert!(retried["launch"]["last_error_code"].is_null());
    assert!(retried["launch"]["last_error_message"].is_null());
    assert_eq!(retried["launch"]["cleanup_required"], false);
    let (old_current, old_state): (bool, String) = sqlx::query_as(
        "SELECT is_current, state FROM environment_worker_launches \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(&failed_launch_id)
    .fetch_one(context.store.pool())
    .await
    .expect("old launch");
    assert!(!old_current);
    assert_eq!(old_state, "failed");

    let retry_audits = audit_rows(&context.store, workspace_id, "worker_launch.retry").await;
    assert_eq!(retry_audits.len(), 2);
    let details: serde_json::Value =
        serde_json::from_str(retry_audits[1].3.as_deref().expect("details")).expect("details json");
    assert_eq!(details["launch_request_id"], new_launch_id.as_str());
    assert_eq!(details["supersedes"], failed_launch_id.as_str());
    assert_eq!(
        retry_audits[1].1.as_deref(),
        Some("environment_worker_launch")
    );
    assert_eq!(retry_audits[1].2.as_deref(), Some(new_launch_id.as_str()));

    // Retry accepts a stopped launch with the same revision.
    sqlx::query(
        "UPDATE environment_worker_launches \
         SET state = 'stopped', terminal_reason = 'launcher_reported', \
             finished_at = now(), cleanup_required = false \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(&new_launch_id)
    .execute(context.store.pool())
    .await
    .expect("mark stopped");
    let (status, retried) = retry_launch(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{retried}");
    assert_ne!(
        retried["launch"]["launch_request_id"],
        new_launch_id.as_str()
    );
    assert_eq!(retried["revision"], 3);

    let (status, archived) = crate::common::send(
        &router,
        "POST",
        &format!("/v1/environments/{environment_id}/archive"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let (status, rejected) = retry_launch(&router, key, &environment_id).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "environment_archived",
    );
}

#[tokio::test]
async fn churn_rate_lane_counts_lifecycle_and_extension_writes() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = build_router(context.state_with_worker_launch(|config| {
        config.enabled = true;
        config.change_limit_per_minute = 3;
    }));
    let key = &context.admin_key;
    let workspace_id = &context.workspace_id;
    let env1 = create_environment(&router, key).await;
    let env2 = create_environment(&router, key).await;
    let (status, deleted) = crate::common::send(
        &router,
        "DELETE",
        &format!("/v1/environments/{env1}"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");

    let (status, headers, limited) =
        put_with_headers(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_error_code(
        status,
        &limited,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_launch_rate_limited",
    );
    assert_eq!(limited["error"]["type"], "rate_limit_error");
    let retry_seconds = retry_after(&headers);
    assert!((1..=60).contains(&retry_seconds), "{retry_seconds}");
    let (status, status_body) = get_status(&router, key, &env2).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["revision"], 0);
    assert!(status_body["launch"].is_null());

    // Another Workspace has its own lane; retry counts in that lane too.
    let (_, other_key) = bootstrap_second_workspace(&context.store).await;
    let env_b = create_environment(&router, &other_key).await;
    let (status, running_b) = put_desired(
        &router,
        &other_key,
        &env_b,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{running_b}");
    let (status, retried_b) = retry_launch(&router, &other_key, &env_b).await;
    assert_eq!(status, StatusCode::OK, "{retried_b}");
    let (status, limited_b) = retry_launch(&router, &other_key, &env_b).await;
    assert_error_code(
        status,
        &limited_b,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_launch_rate_limited",
    );

    // Window rollover admits again; equivalent PUTs still consume the lane.
    sqlx::query(
        "UPDATE workspace_rate_lane_windows \
         SET window_start = window_start - interval '2 minutes' \
         WHERE workspace_id = $1",
    )
    .bind(workspace_id)
    .execute(context.store.pool())
    .await
    .expect("roll window");
    let (status, admitted) =
        put_desired(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_eq!(status, StatusCode::OK, "{admitted}");
    assert_eq!(admitted["revision"], 1);
    let (status, equivalent) =
        put_desired(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_eq!(status, StatusCode::OK, "{equivalent}");
    assert_eq!(equivalent["revision"], 1);
    let (status, equivalent) =
        put_desired(&router, key, &env2, json!({"desired_state": "running"})).await;
    assert_eq!(status, StatusCode::OK, "{equivalent}");
    let (status, limited) = put_desired(
        &router,
        key,
        &env2,
        json!({"desired_state": "running", "profile": "other"}),
    )
    .await;
    assert_error_code(
        status,
        &limited,
        StatusCode::TOO_MANY_REQUESTS,
        "worker_launch_rate_limited",
    );
    assert_eq!(
        audit_rows(
            &context.store,
            workspace_id,
            "worker_launch.desired_state_update"
        )
        .await
        .len(),
        1
    );

    let ordinary_windows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM workspace_rate_windows WHERE workspace_id = $1")
            .bind(workspace_id)
            .fetch_one(context.store.pool())
            .await
            .expect("ordinary windows");
    assert_eq!(ordinary_windows, 0);
}
