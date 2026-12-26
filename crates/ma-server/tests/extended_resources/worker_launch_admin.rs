// SPDX-License-Identifier: Apache-2.0

//! Worker auto-launch extension tests for archive gates, admin limits, and
//! concurrent desired-state writers.

use axum::http::StatusCode;
use serde_json::{Value, json};

use crate::common::{Auth, SetupOptions, TestContext};
use crate::worker_launch_support::{
    assert_error_code, assert_object_keys, audit_rows, create_environment, enabled_router,
    get_status, put_desired, retry_launch,
};

#[tokio::test]
async fn archived_environment_and_workspace_writes_are_rejected() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let environment_id = create_environment(&router, key).await;
    let (status, body) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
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
    for body in [
        json!({"desired_state": "running"}),
        json!({"desired_state": "stopped"}),
    ] {
        let (status, rejected) = put_desired(&router, key, &environment_id, body).await;
        assert_error_code(
            status,
            &rejected,
            StatusCode::CONFLICT,
            "environment_archived",
        );
    }
    let (status, rejected) = retry_launch(&router, key, &environment_id).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "environment_archived",
    );
    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["state_gate"], "environment_archived");
    assert_eq!(status_body["effective_state"], "stopped");
    assert_eq!(status_body["launch"]["state"], "stopped");
    assert_eq!(
        status_body["launch"]["terminal_reason"],
        "environment_archived"
    );

    let other = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let other_router = enabled_router(&other);
    let other_env = create_environment(&other_router, &other.admin_key).await;
    let (status, archived) = crate::common::send(
        &other_router,
        "POST",
        "/v1/runtide/admin/workspaces/archive",
        Auth::ApiKey(&other.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let (status, rejected) = put_desired(
        &other_router,
        &other.admin_key,
        &other_env,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::FORBIDDEN,
        "workspace_archived",
    );
}

#[tokio::test]
async fn admin_limits_expose_max_active_workers_and_validate_bounds() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let (status, limits) = crate::common::send(
        &router,
        "GET",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{limits}");
    assert_eq!(limits["max_active_workers"], Value::Null);
    assert_object_keys(
        &limits,
        &[
            "type",
            "workspace_id",
            "requests_per_minute",
            "monthly_token_budget",
            "max_active_sessions",
            "max_active_workers",
            "updated_at",
        ],
    );
    let (status, updated) = crate::common::send(
        &router,
        "PUT",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(key),
        Some(json!({"max_active_workers": 3, "max_active_sessions": 2})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["max_active_workers"], 3);
    assert_eq!(updated["max_active_sessions"], 2);
    assert!(updated["requests_per_minute"].is_null());
    let (status, limits) = crate::common::send(
        &router,
        "GET",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{limits}");
    assert_eq!(limits["max_active_workers"], 3);
    let stored = context
        .store
        .get_workspace_limits(&context.workspace_id)
        .await
        .expect("limits")
        .expect("row");
    assert_eq!(stored.max_active_workers, Some(3));

    let (status, cleared) = crate::common::send(
        &router,
        "PUT",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(key),
        Some(json!({"requests_per_minute": 50})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");
    assert!(cleared["max_active_workers"].is_null());
    assert_eq!(cleared["requests_per_minute"], 50);

    let (status, rejected) = crate::common::send(
        &router,
        "PUT",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(key),
        Some(json!({"max_active_workers": -1})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["error"]["type"], "invalid_request_error");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("max_active_workers")),
        "{rejected}"
    );
}

#[tokio::test]
async fn concurrent_desired_state_puts_serialize_revisions() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let environment_id = create_environment(&router, key).await;
    let (first, second) = tokio::join!(
        put_desired(
            &router,
            key,
            &environment_id,
            json!({"desired_state": "running", "profile": "racer-a"}),
        ),
        put_desired(
            &router,
            key,
            &environment_id,
            json!({"desired_state": "running", "profile": "racer-b"}),
        )
    );
    assert_eq!(first.0, StatusCode::OK, "{:?}", first.1);
    assert_eq!(second.0, StatusCode::OK, "{:?}", second.1);
    let mut revisions = [
        first.1["revision"].as_i64().expect("revision"),
        second.1["revision"].as_i64().expect("revision"),
    ];
    revisions.sort_unstable();
    assert_eq!(revisions, [1, 2]);
    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["revision"], 2);
    let current_rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_worker_launches \
         WHERE workspace_id = $1 AND environment_id = $2 AND is_current",
    )
    .bind(&context.workspace_id)
    .bind(&environment_id)
    .fetch_one(context.store.pool())
    .await
    .expect("current rows");
    assert_eq!(current_rows, 1);
    let total_launches: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_worker_launches \
         WHERE workspace_id = $1 AND environment_id = $2",
    )
    .bind(&context.workspace_id)
    .bind(&environment_id)
    .fetch_one(context.store.pool())
    .await
    .expect("total launches");
    assert_eq!(total_launches, 2);
    assert_eq!(
        audit_rows(
            &context.store,
            &context.workspace_id,
            "worker_launch.desired_state_update"
        )
        .await
        .len(),
        2
    );
}
