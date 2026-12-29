// SPDX-License-Identifier: Apache-2.0

//! Internal launcher API contract, authentication, disabled-plane, cache
//! headers, and launcher-lane RLS/permission negative tests.

use axum::http::StatusCode;
use serde_json::json;

use crate::common::{Auth, SetupOptions, TestContext, send};
use crate::worker_launch_support::{
    SNAPSHOT_ROW_KEYS, assert_launcher_error, assert_no_store, assert_object_keys, audit_rows,
    bootstrap_second_workspace, create_env_key, create_environment, disabled_launcher_router,
    get_status, launcher_post, launcher_router, launcher_send, launcher_send_raw,
    launcher_snapshot, launcher_token, put_desired, with_isolated_context,
};

const SNAPSHOT_KEYS: [&str; 3] = ["launches", "next_cursor", "server_time"];
const CLAIM_BATCH_KEYS: [&str; 4] = ["launches", "queue_depth", "global_active", "global_cap"];
const CLAIM_LAUNCH_KEYS: [&str; 21] = [
    "launch_request_id",
    "workspace_id",
    "environment_id",
    "revision",
    "profile",
    "state",
    "cleanup_only",
    "worker_id",
    "provider_ref",
    "lease_token",
    "lease_owner",
    "lease_generation",
    "lease_ttl_seconds",
    "lease_expires_at",
    "next_attempt_at",
    "attempt_count",
    "consecutive_failures",
    "last_error_code",
    "last_error_message",
    "credential_active",
    "labels",
];
#[tokio::test]
async fn launcher_routes_auth_contract_validation_and_disabled_plane() {
    with_isolated_context("runtide_wl_launcher_api_auth", |context| async move {
        let token_a = launcher_token('A');
        let token_b = launcher_token('B');
        let router = launcher_router(&context, &[&token_a, &token_b]);
        let environment_id = create_environment(&router, &context.admin_key).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &environment_id,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, headers, body) = launcher_send(
            &router,
            "GET",
            "/internal/launcher/snapshot",
            None,
            None,
            None,
            &[],
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            Some("launcher_unauthorized"),
        );
        assert_no_store(&headers);

        let wrong = launcher_token('Z');
        let fake_key = format!("ma_key_{}", "K".repeat(43));
        let fake_env = format!("ma_env_{}", "E".repeat(43));
        for token in [wrong.as_str(), fake_key.as_str(), fake_env.as_str()] {
            let (status, headers, body) = launcher_send(
                &router,
                "GET",
                "/internal/launcher/snapshot",
                Some(token),
                None,
                None,
                &[],
            )
            .await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::UNAUTHORIZED,
                "authentication_error",
                Some("launcher_unauthorized"),
            );
            assert_no_store(&headers);
        }

        let (status, headers, body) = launcher_snapshot(&router, &token_a, "").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_object_keys(&body, &SNAPSHOT_KEYS);
        assert_no_store(&headers);

        // Launcher credentials never authenticate Workspace /v1 routes.
        let (status, body) = send(
            &router,
            "GET",
            "/v1/runtide/context",
            Auth::Bearer(&token_b),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body["error"]["type"], "authentication_error", "{body}");

        // Closed operation set: unknown paths and wrong methods are 404 without a code.
        for (method, uri) in [
            ("GET", "/internal/launcher/desired-state"),
            ("POST", "/internal/launcher/unknown"),
            ("GET", "/internal/launcher/claims"),
            ("POST", "/internal/launcher/snapshot"),
            ("PATCH", "/internal/launcher/snapshot"),
        ] {
            let (status, headers, body) =
                launcher_send(&router, method, uri, Some(&token_a), None, None, &[]).await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::NOT_FOUND,
                "not_found_error",
                None,
            );
            assert_no_store(&headers);
        }

        // POST routes require JSON content type and strict bodies.
        let claims_uri = "/internal/launcher/claims";
        let (status, headers, body) = launcher_send(
            &router,
            "POST",
            claims_uri,
            Some(&token_a),
            Some(&json!({"limit": 1})),
            None,
            &[],
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            Some("launch_event_invalid"),
        );
        assert_no_store(&headers);
        let (status, _, body) = launcher_send(
            &router,
            "POST",
            claims_uri,
            Some(&token_a),
            Some(&json!({"limit": 1})),
            Some("text/plain"),
            &[],
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            Some("launch_event_invalid"),
        );
        for raw in [b"{bad".as_slice(), b"[]".as_slice()] {
            let (status, headers, body) = launcher_send_raw(
                &router,
                "POST",
                claims_uri,
                Some(&token_a),
                raw.to_vec(),
                Some("application/json"),
                &[],
            )
            .await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                Some("launch_event_invalid"),
            );
            assert_no_store(&headers);
        }
        for invalid in [json!({"limit": "x"}), json!({"limit": 1, "bogus": true})] {
            let (status, _, body) = launcher_post(&router, claims_uri, &token_a, invalid).await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                Some("launch_event_invalid"),
            );
        }

        // The second credential label is used as the launcher_id audit actor.
        let (status, headers, body) = launcher_post(
            &router,
            claims_uri,
            &token_b,
            json!({"limit": 1, "lease_owner": "launcher-b"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_no_store(&headers);
        assert_object_keys(&body, &CLAIM_BATCH_KEYS);
        assert_eq!(body["global_cap"], 32);
        let launch = &body["launches"][0];
        assert_object_keys(launch, &CLAIM_LAUNCH_KEYS);
        assert_eq!(launch["lease_owner"], "launcher-b");
        assert_eq!(launch["state"], "provisioning");
        assert_eq!(launch["credential_active"], false);
        assert_eq!(
            launch["labels"]["runtide-workspace-id"],
            context.workspace_id
        );
        assert_eq!(launch["labels"]["runtide-environment-id"], environment_id);
        assert_eq!(
            launch["labels"]["runtide-launch-request-id"],
            launch["launch_request_id"]
        );
        assert_eq!(launch["labels"]["runtide-profile"], "default");
        let claimed = audit_rows(
            &context.store,
            &context.workspace_id,
            "worker_launch.claimed",
        )
        .await;
        assert_eq!(claimed.len(), 1, "{claimed:?}");
        assert_eq!(claimed[0].0, "launcher:credential-2");

        let disabled = disabled_launcher_router(&context, &[&token_a]);
        let (status, headers, body) = launcher_snapshot(&disabled, &token_a, "").await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::CONFLICT,
            "conflict_error",
            Some("launch_disabled"),
        );
        assert_no_store(&headers);
        let (status, _, body) = launcher_send(
            &disabled,
            "GET",
            "/internal/launcher/snapshot",
            None,
            None,
            None,
            &[],
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            Some("launcher_unauthorized"),
        );
    })
    .await;
}

async fn poll_with_key(
    router: &axum::Router,
    environment_id: &str,
    key: &str,
    worker_id: &str,
) -> StatusCode {
    let (status, _) = send(
        router,
        "GET",
        &format!("/v1/environments/{environment_id}/work/poll"),
        Auth::Bearer(key),
        None,
        &[("anthropic-worker-id", worker_id)],
    )
    .await;
    status
}

#[tokio::test]
async fn launcher_lane_rls_and_permission_negatives() {
    let admin = crate::support::db::connect_admin().await;
    crate::support::rls::require_role_capability(&admin).await;
    let (role, password) = crate::support::rls::role_identity("runtide_wl_launcher_app");
    let role_for_test = role.clone();
    let password_for_test = password.clone();
    let outcome = crate::support::db::catch_unwind(async {
    crate::support::db::with_temp_database("runtide_wl_launcher_rls", |fresh_url| async move {
    let context =
        TestContext::connect_at(&fresh_url, SetupOptions::new(true, 4 * 1024 * 1024)).await;
    crate::support::rls::create_role(
        &context.store,
        &role_for_test,
        &password_for_test,
        "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS",
    )
    .await?;
    let app_url = crate::support::rls::role_url(&fresh_url, &role_for_test, &password_for_test)?;
    let app_store = crate::support::rls::connect_role(&app_url).await?;
    let token = launcher_token('L');
    let mut state = context.state_with_worker_launch(|config| {
        config.enabled = true;
        config.change_limit_per_minute = 1_000;
        config
            .add_launcher_credential(&token)
            .expect("launcher token");
    });
    state.store = app_store.clone();
    let router = ma_server::build_router(state);
    let (workspace_b, admin_b) = bootstrap_second_workspace(&context.store).await;
    let environment_a = create_environment(&router, &context.admin_key).await;
    let environment_b = create_environment(&router, &admin_b).await;
    for (key, environment_id) in [
        (&context.admin_key, &environment_a),
        (&admin_b, &environment_b),
    ] {
        let (status, body) = put_desired(
            &router,
            key,
            environment_id,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    let (status, _, snapshot) = launcher_snapshot(&router, &token, "").await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    let rows = snapshot["launches"]
        .as_array()
        .expect("snapshot launches array");
    assert_eq!(rows.len(), 2, "{snapshot}");
    for row in rows {
        assert_object_keys(row, &SNAPSHOT_ROW_KEYS);
    }
    let workspaces: std::collections::BTreeSet<&str> = rows
        .iter()
        .filter_map(|row| row["workspace_id"].as_str())
        .collect();
    assert!(workspaces.contains(context.workspace_id.as_str()), "{snapshot}");
    assert!(workspaces.contains(workspace_b.as_str()), "{snapshot}");

    // A Workspace still cannot see another Workspace's Environment or launch.
    let (status, body) = get_status(&router, &context.admin_key, &environment_b).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, _, claimed) =
        launcher_post(&router, "/internal/launcher/claims", &token, json!({"limit": 8})).await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let launch_a = claimed["launches"]
        .as_array()
        .expect("claims")
        .iter()
        .find(|item| item["workspace_id"] == context.workspace_id)
        .expect("launch a");
    let launch_b = claimed["launches"]
        .as_array()
        .expect("claims")
        .iter()
        .find(|item| item["workspace_id"] == workspace_b)
        .expect("launch b");
    let launch_a_id = launch_a["launch_request_id"].as_str().expect("launch a id");
    let lease_a = launch_a["lease_token"].as_str().expect("lease a");
    assert_ne!(launch_b["launch_request_id"], launch_a_id);

    let (status, headers, issued) = launcher_post(
        &router,
        &format!("/internal/launcher/launches/{launch_a_id}/credentials"),
        &token,
        json!({"lease_token": lease_a}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    assert_no_store(&headers);
    let launch_key = issued["environment_key"].as_str().expect("env key");
    let manual_key = create_env_key(&router, &context.admin_key, &environment_a).await;

    assert_eq!(
        poll_with_key(&router, &environment_a, &manual_key, "manual-worker").await,
        StatusCode::OK
    );
    // Rotating the launch credential leaves manual keys untouched and revokes only the old launch key.
    let (status, _, rotated) = launcher_post(
        &router,
        &format!("/internal/launcher/launches/{launch_a_id}/credentials"),
        &token,
        json!({"lease_token": lease_a}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rotated}");
    assert_eq!(rotated["revoked_credential_id"], issued["credential_id"]);
    let new_launch_key = rotated["environment_key"].as_str().expect("new key");
    assert_eq!(
        poll_with_key(&router, &environment_a, launch_key, "auto-worker").await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        poll_with_key(&router, &environment_a, new_launch_key, "auto-worker").await,
        StatusCode::OK
    );
    let (status, _, snapshot) = launcher_snapshot(&router, &token, "").await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    let row = snapshot["launches"]
        .as_array()
        .expect("rows")
        .iter()
        .find(|row| row["launch_request_id"] == launch_a_id)
        .expect("launch a row");
    assert_eq!(row["state"], "online", "{row}");
    assert!(row["presence_last_seen_at"].is_string(), "{row}");
    assert_eq!(
        poll_with_key(&router, &environment_a, &manual_key, "manual-worker").await,
        StatusCode::OK
    );

    let manual_id: String = sqlx::query_scalar("SELECT id FROM environment_keys WHERE key_hash = $1")
        .bind(ma_store::identity::hash_secret(&manual_key))
        .fetch_one(context.store.pool())
        .await
        .expect("manual key id");
    let mut tx = app_store
        .begin_launcher_tx("default")
        .await
        .expect("launcher lane tx");
    let manual_visible: i64 =
        sqlx::query_scalar("SELECT count(*) FROM environment_keys WHERE id = $1")
            .bind(&manual_id)
            .fetch_one(&mut *tx)
            .await
            .expect("manual key visibility");
    assert_eq!(manual_visible, 0, "manual keys are invisible to the launcher lane");
    let launch_bound: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM environment_keys WHERE launch_request_id = $1",
    )
    .bind(launch_a_id)
    .fetch_one(&mut *tx)
    .await
    .expect("launch key visibility");
    assert_eq!(launch_bound, 2, "launch-bound rows stay visible");
    let revoked_manual = sqlx::query(
        "UPDATE environment_keys SET revoked_at = now() \
         WHERE workspace_id = $1 AND launch_request_id IS NULL",
    )
    .bind(&context.workspace_id)
    .execute(&mut *tx)
    .await
    .expect("manual revoke attempt");
    assert_eq!(revoked_manual.rows_affected(), 0);
    let environment_rows: i64 =
        sqlx::query_scalar("SELECT count(*) FROM environments WHERE id = $1")
            .bind(&environment_a)
            .fetch_one(&mut *tx)
            .await
            .expect("environment visibility");
    assert_eq!(environment_rows, 0);
    let audit_rows_visible: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log")
        .fetch_one(&mut *tx)
        .await
        .expect("audit visibility");
    assert_eq!(audit_rows_visible, 0);
    let insert = sqlx::query(
        "INSERT INTO environment_work_workers (workspace_id, environment_id, worker_id, last_polled_at) \
         VALUES ($1, $2, 'launcher-lane-write', now())",
    )
    .bind(&context.workspace_id)
    .bind(&environment_a)
    .execute(&mut *tx)
    .await;
    let code = match insert {
        Err(sqlx::Error::Database(error)) => error.code().map(|code| code.to_string()),
        other => panic!("presence insert must fail closed: {other:?}"),
    };
    assert_eq!(code.as_deref(), Some("42501"));
    tx.rollback().await.expect("rollback failed launcher tx");
    let mut tx = app_store
        .begin_launcher_tx("default")
        .await
        .expect("second launcher lane tx");
    let updated_presence = sqlx::query(
        "UPDATE environment_work_workers SET worker_id = 'rewritten' WHERE workspace_id = $1",
    )
    .bind(&context.workspace_id)
    .execute(&mut *tx)
    .await
    .expect("presence update attempt");
    assert_eq!(updated_presence.rows_affected(), 0);
    let deleted_presence = sqlx::query(
        "DELETE FROM environment_work_workers WHERE workspace_id = $1",
    )
    .bind(&context.workspace_id)
    .execute(&mut *tx)
    .await
    .expect("presence delete attempt");
    assert_eq!(deleted_presence.rows_affected(), 0);
    tx.rollback().await.expect("rollback launcher tx");
    Ok::<(), String>(())
    })
    .await;
    })
    .await;
    crate::support::rls::drop_role(&admin, &role).await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}
