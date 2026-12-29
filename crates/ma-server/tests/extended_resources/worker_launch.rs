// SPDX-License-Identifier: Apache-2.0

//! Environment worker auto-launch extension API contract tests against Postgres:
//! literal routes, response shapes, validation, auth, idempotency, revisions,
//! status projection, and audit.

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use serde_json::{Value, json};

use crate::common::{Auth, SetupOptions, TestContext};
use crate::worker_launch_support::{
    LAUNCH_KEYS, OBSERVED_KEYS, STATUS_KEYS, WORKERS_KEYS, assert_error_code, assert_object_keys,
    audit_rows, bootstrap_second_workspace, create_env_key, create_environment, disabled_router,
    enabled_router, get_status, put_desired, retry_launch, send_raw_body, session_token_for,
};

#[tokio::test]
async fn extension_routes_contract_validation_disabled_and_auth() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let admin_key = context.admin_key.clone();
    let disabled = disabled_router(&context);
    let environment_id = create_environment(&disabled, &admin_key).await;

    let (status, body) = get_status(&disabled, &admin_key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_object_keys(&body, &STATUS_KEYS);
    assert_eq!(body["desired_state"], "stopped");
    assert_eq!(body["effective_state"], "stopped");
    assert_eq!(body["state_gate"], "active");
    assert_eq!(body["profile"], "default");
    assert_eq!(body["revision"], 0);
    assert!(body["launch"].is_null());
    assert_object_keys(&body["workers"], &WORKERS_KEYS);
    assert_eq!(body["workers"]["total"], 0);

    let (status, rejected) = put_desired(
        &disabled,
        &admin_key,
        &environment_id,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "worker_launch_disabled",
    );
    let (status, rejected) = retry_launch(&disabled, &admin_key, &environment_id).await;
    assert_error_code(
        status,
        &rejected,
        StatusCode::CONFLICT,
        "worker_launch_disabled",
    );
    let (status, capabilities) = crate::common::send(
        &disabled,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{capabilities}");
    assert_eq!(
        capabilities["capabilities"]["worker_launch"],
        json!({"enabled": false})
    );
    assert_object_keys(&capabilities["capabilities"]["worker_launch"], &["enabled"]);

    let router = enabled_router(&context);
    let (status, capabilities) = crate::common::send(
        &router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{capabilities}");
    assert_eq!(
        capabilities["capabilities"]["worker_launch"],
        json!({"enabled": true})
    );

    // Validation ordering: existence precedes body validation for invisible environments.
    let missing = format!(
        "/v1/runtide/environments/{}/worker-desired-state",
        new_id(IdPrefix::Environment)
    );
    let (status, not_found) = send_raw_body(&router, "PUT", &missing, &admin_key, b"{bad").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{not_found}");
    let (status, not_found) = get_status(&router, &admin_key, &new_id(IdPrefix::Environment)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{not_found}");

    let (status, invalid) = put_desired(
        &router,
        &admin_key,
        &environment_id,
        json!({"desired_state": "paused"}),
    )
    .await;
    assert_error_code(
        status,
        &invalid,
        StatusCode::BAD_REQUEST,
        "worker_desired_state_invalid",
    );
    let (status, invalid) = put_desired(&router, &admin_key, &environment_id, json!({})).await;
    assert_error_code(
        status,
        &invalid,
        StatusCode::BAD_REQUEST,
        "worker_desired_state_invalid",
    );
    let (status, invalid) = put_desired(
        &router,
        &admin_key,
        &environment_id,
        json!({"desired_state": "running", "profile": "Bad Profile"}),
    )
    .await;
    assert_error_code(
        status,
        &invalid,
        StatusCode::BAD_REQUEST,
        "worker_profile_invalid",
    );
    let (status, invalid) = put_desired(
        &router,
        &admin_key,
        &environment_id,
        json!({"desired_state": "running", "profile": 7}),
    )
    .await;
    assert_error_code(
        status,
        &invalid,
        StatusCode::BAD_REQUEST,
        "worker_profile_invalid",
    );
    let (status, invalid) = put_desired(
        &router,
        &admin_key,
        &environment_id,
        json!({"desired_state": "running", "unknown": true}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    assert_eq!(invalid["error"]["type"], "invalid_request_error");
    let uri = format!("/v1/runtide/environments/{environment_id}/worker-desired-state");
    let (status, invalid) = send_raw_body(&router, "PUT", &uri, &admin_key, b"not-json").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    assert_eq!(invalid["error"]["type"], "invalid_request_error");
    assert!(invalid["error"]["details"].is_null());

    // Literal methods: wrong method on a known route returns 405 with Allow.
    let (status, headers, wrong) = crate::common::send_with_headers(
        &router,
        "PATCH",
        &format!("/v1/runtide/environments/{environment_id}/worker-status"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{wrong}");
    assert!(
        headers
            .get("allow")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|allow| allow.split(',').any(|method| method.trim() == "GET")),
        "405 must advertise the supported methods: {headers:?}"
    );

    // Cross-Workspace access returns 404.
    let (other_workspace, other_key) = bootstrap_second_workspace(&context.store).await;
    assert_ne!(other_workspace, context.workspace_id);
    let (status, cross) = put_desired(
        &router,
        &other_key,
        &environment_id,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{cross}");
    let (status, cross) = get_status(&router, &other_key, &environment_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{cross}");
    let (status, cross) = retry_launch(&router, &other_key, &environment_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{cross}");

    // Environment keys and session tokens are rejected on every extension route.
    let env_key = create_env_key(&router, &admin_key, &environment_id).await;
    for (method, path, body) in [
        (
            "GET",
            format!("/v1/runtide/environments/{environment_id}/worker-status"),
            None,
        ),
        (
            "PUT",
            format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
            Some(json!({"desired_state": "running"})),
        ),
        (
            "POST",
            format!("/v1/runtide/environments/{environment_id}/worker-retry"),
            Some(json!({})),
        ),
    ] {
        let (status, denied) = crate::common::send(
            &router,
            method,
            &path,
            Auth::Bearer(&env_key),
            body.clone(),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {denied}");
        assert_eq!(denied["error"]["type"], "permission_error");
    }
    let session_token = session_token_for(&router, &admin_key, &env_key, &environment_id).await;
    for (method, path, body) in [
        (
            "GET",
            format!("/v1/runtide/environments/{environment_id}/worker-status"),
            None,
        ),
        (
            "PUT",
            format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
            Some(json!({"desired_state": "running"})),
        ),
        (
            "POST",
            format!("/v1/runtide/environments/{environment_id}/worker-retry"),
            Some(json!({})),
        ),
    ] {
        let (status, denied) = crate::common::send(
            &router,
            method,
            &path,
            Auth::Bearer(&session_token),
            body.clone(),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {denied}");
        assert_eq!(denied["error"]["type"], "permission_error");
    }
    // Read-only keys can read status but cannot write desired state or retry.
    let (status, issued) = crate::common::send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let read_key = issued["key"].as_str().expect("read key");
    let (status, body) = get_status(&router, read_key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, denied) = put_desired(
        &router,
        read_key,
        &environment_id,
        json!({"desired_state": "running"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(denied["error"]["type"], "permission_error");
    let (status, denied) = retry_launch(&router, read_key, &environment_id).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    assert_eq!(denied["error"]["type"], "permission_error");

    let launcher_fake = format!("ma_lau_{}", "A".repeat(43));
    let (status, denied) = crate::common::send(
        &router,
        "GET",
        &format!("/v1/runtide/environments/{environment_id}/worker-status"),
        Auth::Bearer(&launcher_fake),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{denied}");
}

#[tokio::test]
async fn desired_state_idempotency_revision_supersede_and_audit() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let workspace_id = &context.workspace_id;
    let environment_id = create_environment(&router, key).await;

    let (status, _, first) = crate::common::send_with_headers(
        &router,
        "PUT",
        &format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
        Auth::ApiKey(key),
        Some(json!({"desired_state": "running"})),
        &[("idempotency-key", "wl-put-1")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_object_keys(
        &first,
        &["environment_id", "desired_state", "profile", "revision"],
    );
    assert_eq!(first["environment_id"], environment_id.as_str());
    assert_eq!(first["desired_state"], "running");
    assert_eq!(first["profile"], "default");
    assert_eq!(first["revision"], 1);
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
    let requested = audit_rows(&context.store, workspace_id, "worker_launch.requested").await;
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0].1.as_deref(), Some("environment_worker_launch"));
    assert!(
        requested[0]
            .2
            .as_deref()
            .is_some_and(|id| id.starts_with("launch_"))
    );

    // Idempotency-Key replay returns the stored response without a new write.
    let (status, _, replay) = crate::common::send_with_headers(
        &router,
        "PUT",
        &format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
        Auth::ApiKey(key),
        Some(json!({"desired_state": "running"})),
        &[("idempotency-key", "wl-put-1")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay, first);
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
    let (status, _, conflict) = crate::common::send_with_headers(
        &router,
        "PUT",
        &format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
        Auth::ApiKey(key),
        Some(json!({"desired_state": "stopped"})),
        &[("idempotency-key", "wl-put-1")],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"]["type"], "conflict_error");

    // Equivalent PUT is a pure no-op: no revision, launch, or audit growth.
    let (status, equivalent) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "running", "profile": "default"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{equivalent}");
    assert_eq!(equivalent["revision"], 1);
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
    assert_eq!(
        audit_rows(&context.store, workspace_id, "worker_launch.requested")
            .await
            .len(),
        1
    );
    let launch_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_worker_launches WHERE workspace_id = $1",
    )
    .bind(workspace_id)
    .fetch_one(context.store.pool())
    .await
    .expect("launch count");
    assert_eq!(launch_count, 1);

    let (status, changed) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "running", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{changed}");
    assert_eq!(changed["profile"], "docker-python");
    assert_eq!(changed["revision"], 2);
    assert_eq!(
        audit_rows(
            &context.store,
            workspace_id,
            "worker_launch.desired_state_update"
        )
        .await
        .len(),
        2
    );
    assert_eq!(
        audit_rows(&context.store, workspace_id, "worker_launch.requested")
            .await
            .len(),
        2
    );
    assert_eq!(
        audit_rows(&context.store, workspace_id, "worker_launch.superseded")
            .await
            .len(),
        1
    );

    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["desired_state"], "running");
    assert_eq!(status_body["effective_state"], "running");
    assert_eq!(status_body["profile"], "docker-python");
    assert_eq!(status_body["revision"], 2);
    assert_eq!(status_body["launch"]["profile"], "docker-python");
    assert_eq!(status_body["launch"]["revision"], 2);
    assert_eq!(status_body["launch"]["state"], "requested");

    let (status, stopped) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "stopped", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    assert_eq!(stopped["desired_state"], "stopped");
    assert_eq!(stopped["revision"], 3);
    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["desired_state"], "stopped");
    assert_eq!(status_body["effective_state"], "stopped");
    assert_eq!(status_body["launch"]["state"], "stopped");
    assert_eq!(status_body["launch"]["terminal_reason"], "desired_stopped");

    let updates = audit_rows(
        &context.store,
        workspace_id,
        "worker_launch.desired_state_update",
    )
    .await;
    assert_eq!(updates.len(), 3);
    let details: Value =
        serde_json::from_str(updates[2].3.as_deref().expect("details")).expect("details json");
    assert_eq!(details["from"], "running", "{details}");
    assert_eq!(details["to"], "stopped", "{details}");
    assert_eq!(details["revision"], 3, "{details}");
    assert_eq!(details["profile"], "docker-python", "{details}");
    for (_, _, _, details) in &updates {
        let details = details.as_deref().unwrap_or("");
        assert!(!details.contains("ma_env_") && !details.contains("ltr_"));
    }
}

#[tokio::test]
async fn status_projection_fields_and_observed_workers() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = enabled_router(&context);
    let key = &context.admin_key;
    let workspace_id = &context.workspace_id;
    let environment_id = create_environment(&router, key).await;
    let (status, put) = put_desired(
        &router,
        key,
        &environment_id,
        json!({"desired_state": "running", "profile": "docker-python"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{put}");

    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_object_keys(&status_body, &STATUS_KEYS);
    assert_object_keys(&status_body["launch"], &LAUNCH_KEYS);
    assert_object_keys(&status_body["workers"], &WORKERS_KEYS);
    assert_eq!(status_body["launch"]["state"], "requested");
    assert_eq!(status_body["launch"]["attempt_count"], 0);
    assert_eq!(status_body["launch"]["credential_active"], false);
    assert_eq!(status_body["launch"]["presence_fresh"], false);
    assert_eq!(status_body["workers"]["auto_online"], false);
    let launch_id = status_body["launch"]["launch_request_id"]
        .as_str()
        .expect("launch id")
        .to_owned();

    sqlx::query(
        "INSERT INTO environment_work_workers \
         (workspace_id, environment_id, worker_id, last_polled_at, launch_request_id, \
          worker_type, sandbox_provider, runtime_version) \
         VALUES ($1, $2, 'auto-worker', now(), $3, 'managed', 'container', '0.1.0'), \
                ($1, $2, 'manual-worker', now() - interval '1 second', NULL, NULL, NULL, NULL)",
    )
    .bind(workspace_id)
    .bind(&environment_id)
    .bind(&launch_id)
    .execute(context.store.pool())
    .await
    .expect("insert observed workers");

    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["workers"]["total"], 2);
    assert_eq!(status_body["workers"]["active"], 2);
    assert_eq!(status_body["workers"]["auto_online"], false);
    assert!(status_body["launch"]["presence_last_seen_at"].is_string());
    assert_eq!(status_body["launch"]["presence_fresh"], true);
    let observed = status_body["workers"]["observed"]
        .as_array()
        .expect("observed array");
    assert_eq!(observed.len(), 2);
    for worker in observed {
        assert_object_keys(worker, &OBSERVED_KEYS);
    }
    let auto = observed
        .iter()
        .find(|worker| worker["worker_id"] == "auto-worker")
        .expect("auto worker");
    assert_eq!(auto["source"], "auto");
    assert_eq!(auto["launch_request_id"], launch_id.as_str());
    assert_eq!(auto["worker_type"], "managed");
    assert_eq!(auto["sandbox_provider"], "container");
    assert_eq!(auto["runtime_version"], "0.1.0");
    let manual = observed
        .iter()
        .find(|worker| worker["worker_id"] == "manual-worker")
        .expect("manual worker");
    assert_eq!(manual["source"], "manual");
    assert!(manual["launch_request_id"].is_null());
    assert!(manual["worker_type"].is_null());

    sqlx::query(
        "UPDATE environment_worker_launches \
         SET state = 'online', first_online_at = now(), last_online_at = now(), \
             worker_id = 'launcher-worker', provider_ref = 'prov-1', \
             attempt_count = 2, consecutive_failures = 1, \
             next_attempt_at = now() + interval '5 seconds', \
             last_error_code = 'process_exit', last_error_message = 'worker exited' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(&launch_id)
    .execute(context.store.pool())
    .await
    .expect("update launch state");

    let (status, status_body) = get_status(&router, key, &environment_id).await;
    assert_eq!(status, StatusCode::OK, "{status_body}");
    assert_eq!(status_body["launch"]["state"], "online");
    assert_eq!(status_body["workers"]["auto_online"], true);
    assert_eq!(status_body["launch"]["worker_id"], "launcher-worker");
    assert_eq!(status_body["launch"]["provider_ref"], "prov-1");
    assert_eq!(status_body["launch"]["attempt_count"], 2);
    assert_eq!(status_body["launch"]["consecutive_failures"], 1);
    assert_eq!(status_body["launch"]["last_error_code"], "process_exit");
    assert_eq!(status_body["launch"]["last_error_message"], "worker exited");
    assert!(status_body["launch"]["next_attempt_at"].is_string());
    assert!(status_body["launch"]["first_online_at"].is_string());
    assert!(status_body["launch"]["updated_at"].is_string());
    assert!(status_body["launch"]["requested_at"].is_string());
}
