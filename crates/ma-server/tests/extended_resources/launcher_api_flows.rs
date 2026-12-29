// SPDX-License-Identifier: Apache-2.0

//! Internal launcher API end-to-end flows: claim, credential issue/rotate,
//! report events, cleanup claims, snapshot pagination, caps, doctor, and metrics.

use axum::http::StatusCode;
use ma_store::identity::hash_secret;
use serde_json::{Value, json};

use crate::common::{Auth, send};
use crate::worker_launch_support::{
    assert_launcher_error, assert_no_store, assert_object_keys, create_environment, launcher_post,
    launcher_router, launcher_snapshot, launcher_token, put_desired, with_isolated_context,
};

const REPORT_KEYS: [&str; 10] = [
    "state",
    "attempt_count",
    "consecutive_failures",
    "next_attempt_at",
    "lease_ttl_seconds",
    "lease_expires_at",
    "lease_generation",
    "cleanup_required",
    "last_error_code",
    "last_error_message",
];
const CREDENTIAL_KEYS: [&str; 6] = [
    "launch_request_id",
    "credential_id",
    "environment_key",
    "environment_id",
    "revoked_credential_id",
    "issued_at",
];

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

async fn snapshot_row(router: &axum::Router, token: &str, launch_request_id: &str) -> Value {
    let (status, _, snapshot) = launcher_snapshot(router, token, "limit=500").await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    snapshot["launches"]
        .as_array()
        .expect("launches")
        .iter()
        .find(|row| row["launch_request_id"] == launch_request_id)
        .cloned()
        .unwrap_or_else(|| panic!("missing launch {launch_request_id} in {snapshot}"))
}

#[tokio::test]
async fn claim_credential_report_snapshot_end_to_end() {
    with_isolated_context("runtide_wl_launcher_flow", |context| async move {
        let token = launcher_token('A');
        let router = launcher_router(&context, &[&token]);
        let environment_id = create_environment(&router, &context.admin_key).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &environment_id,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, headers, claims) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 0, "lease_owner": "launcher-a"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{claims}");
        assert_no_store(&headers);
        assert_eq!(claims["launches"].as_array().expect("launches").len(), 1);
        let launch = &claims["launches"][0];
        assert_eq!(launch["state"], "provisioning");
        assert_eq!(launch["lease_owner"], "launcher-a");
        assert_eq!(launch["lease_ttl_seconds"], 60);
        assert_eq!(launch["lease_generation"], 1);
        assert_eq!(launch["cleanup_only"], false);
        assert_eq!(launch["credential_active"], false);
        assert!(launch["lease_token"]
            .as_str()
            .expect("lease token")
            .starts_with("ltr_"));
        let launch_id = launch["launch_request_id"].as_str().expect("launch id").to_owned();
        let lease_token = launch["lease_token"].as_str().expect("lease token").to_owned();

        let (status, headers, empty) =
            launcher_post(&router, "/internal/launcher/claims", &token, json!({"limit": 4})).await;
        assert_eq!(status, StatusCode::OK, "{empty}");
        assert_no_store(&headers);
        assert!(empty["launches"].as_array().expect("launches").is_empty());
        assert_eq!(empty["queue_depth"], 0);
        assert_eq!(empty["global_active"], 1);
        assert_eq!(empty["global_cap"], 32);

        let credentials_uri = format!("/internal/launcher/launches/{launch_id}/credentials");
        let reports_uri = format!("/internal/launcher/launches/{launch_id}/reports");

        let (status, headers, issued) = launcher_post(
            &router,
            &credentials_uri,
            &token,
            json!({"lease_token": lease_token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{issued}");
        assert_no_store(&headers);
        assert_object_keys(&issued, &CREDENTIAL_KEYS);
        assert_eq!(issued["launch_request_id"], launch_id);
        assert_eq!(issued["environment_id"], environment_id);
        assert!(issued["revoked_credential_id"].is_null());
        let credential_id = issued["credential_id"].as_str().expect("credential id").to_owned();
        let first_key = issued["environment_key"].as_str().expect("env key").to_owned();
        assert!(first_key.starts_with("ma_env_"));
        assert_eq!(first_key.len(), "ma_env_".len() + 43);
        let stored_hash: Vec<u8> =
            sqlx::query_scalar("SELECT key_hash FROM environment_keys WHERE id = $1")
                .bind(&credential_id)
                .fetch_one(context.store.pool())
                .await
                .expect("stored key hash");
        assert_eq!(stored_hash, hash_secret(&first_key));

        let (status, _, started) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({
                "lease_token": lease_token,
                "event": "worker_started",
                "worker_id": "worker-1",
                "provider_ref": "prov-1"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{started}");
        assert_object_keys(&started, &REPORT_KEYS);
        assert_eq!(started["state"], "provisioning");
        assert_eq!(started["attempt_count"], 0);
        assert_eq!(started["consecutive_failures"], 0);
        assert_eq!(started["cleanup_required"], false);
        assert!(started["lease_expires_at"].is_string(), "{started}");

        let (status, _, progress) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": lease_token, "event": "progress"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{progress}");
        assert_eq!(progress["state"], "provisioning");
        for invalid in [
            json!({"lease_token": lease_token, "worker_id": "worker-1"}),
            json!({"lease_token": lease_token, "rotate": true}),
        ] {
            let (status, headers, body) =
                launcher_post(&router, &credentials_uri, &token, invalid).await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                Some("launch_event_invalid"),
            );
            assert_no_store(&headers);
        }

        for invalid in [
            json!({"lease_token": lease_token, "event": "bogus"}),
            json!({"lease_token": lease_token, "event": "worker_started", "worker_id": "bad worker"}),
            json!({"lease_token": lease_token, "event": "worker_started", "unknown": true}),
            json!({"lease_token": lease_token}),
        ] {
            let (status, headers, body) =
                launcher_post(&router, &reports_uri, &token, invalid).await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                Some("launch_event_invalid"),
            );
            assert_no_store(&headers);
        }
        let (status, _, body) = launcher_post(
            &router,
            "/internal/launcher/launches/launch_00000000000000000000000000000000/reports",
            &token,
            json!({"lease_token": lease_token, "event": "progress"}),
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::NOT_FOUND,
            "not_found_error",
            Some("launch_not_found"),
        );
        let (status, _, body) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": "ltr_wrong", "event": "progress"}),
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::CONFLICT,
            "conflict_error",
            Some("launch_lease_lost"),
        );

        let row = snapshot_row(&router, &token, &launch_id).await;
        assert_eq!(row["state"], "provisioning", "{row}");
        assert_eq!(row["credential_active"], true, "{row}");
        assert_eq!(row["worker_id"], "worker-1", "{row}");
        assert_eq!(row["provider_ref"], "prov-1", "{row}");
        assert!(row["presence_last_seen_at"].is_null(), "{row}");
        assert_object_keys(
            &row["labels"],
            &["runtide-launch-request-id", "runtide-environment-id"],
        );

        let (status, _, rotated) = launcher_post(
            &router,
            &credentials_uri,
            &token,
            json!({"lease_token": lease_token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{rotated}");
        assert_eq!(rotated["revoked_credential_id"], credential_id);
        let second_key = rotated["environment_key"].as_str().expect("new key").to_owned();
        assert_ne!(second_key, first_key);
        assert_eq!(
            poll_with_key(&router, &environment_id, &first_key, "worker-1").await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            poll_with_key(&router, &environment_id, &second_key, "worker-1").await,
            StatusCode::OK
        );
        let active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_keys WHERE launch_request_id = $1 AND revoked_at IS NULL",
        )
        .bind(&launch_id)
        .fetch_one(context.store.pool())
        .await
        .expect("active credential count");
        assert_eq!(active, 1);

        let row = snapshot_row(&router, &token, &launch_id).await;
        assert_eq!(row["state"], "online", "{row}");
        assert!(row["presence_last_seen_at"].is_string(), "{row}");
        assert_eq!(row["credential_active"], true, "{row}");
        let (status, _, body) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": lease_token, "event": "progress"}),
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::CONFLICT,
            "conflict_error",
            Some("launch_lease_lost"),
        );

        let (status, _, reclaimed) =
            launcher_post(&router, "/internal/launcher/claims", &token, json!({"limit": 1})).await;
        assert_eq!(status, StatusCode::OK, "{reclaimed}");
        let reclaimed_launch = &reclaimed["launches"][0];
        assert_eq!(reclaimed_launch["launch_request_id"], launch_id);
        assert_eq!(reclaimed_launch["lease_generation"], 3);
        assert_eq!(reclaimed_launch["state"], "online");
        assert_eq!(reclaimed_launch["credential_active"], true);
        assert_eq!(reclaimed_launch["lease_owner"], "default");
        let second_lease = reclaimed_launch["lease_token"].as_str().expect("lease").to_owned();
        assert_ne!(second_lease, lease_token);

        let (status, _, released) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": second_lease, "event": "release"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{released}");
        assert!(released["lease_expires_at"].is_null(), "{released}");
        assert_eq!(released["state"], "online");

        let (status, _, fourth_claim) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 1, "lease_owner": "launcher-b"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{fourth_claim}");
        let fourth = &fourth_claim["launches"][0];
        assert_eq!(fourth["launch_request_id"], launch_id);
        assert_eq!(fourth["lease_generation"], 4);
        assert_eq!(fourth["lease_owner"], "launcher-b");
        let third_lease = fourth["lease_token"].as_str().expect("third lease").to_owned();
        let (status, _, body) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": second_lease, "event": "progress"}),
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::CONFLICT,
            "conflict_error",
            Some("launch_lease_lost"),
        );

        let backdated = sqlx::query(
            "UPDATE environment_worker_launches \
             SET lease_expires_at = TIMESTAMPTZ '2000-01-01T00:00:00Z' WHERE id = $1",
        )
        .bind(&launch_id)
        .execute(context.store.pool())
        .await
        .expect("backdate lease");
        assert_eq!(backdated.rows_affected(), 1, "lease row must be backdated");
        let (status, _, body) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": third_lease, "event": "progress"}),
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::CONFLICT,
            "conflict_error",
            Some("launch_lease_lost"),
        );
        let (status, _, fifth_claim) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 1, "lease_owner": "launcher-c"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{fifth_claim}");
        let fifth = &fifth_claim["launches"][0];
        assert_eq!(fifth["launch_request_id"], launch_id);
        assert_eq!(fifth["lease_generation"], 5);
        assert_eq!(fifth["lease_owner"], "launcher-c");
        let final_lease = fifth["lease_token"].as_str().expect("fifth lease").to_owned();
        let (status, _, body) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": third_lease, "event": "progress"}),
        )
        .await;
        assert_launcher_error(
            status,
            &body,
            StatusCode::CONFLICT,
            "conflict_error",
            Some("launch_lease_lost"),
        );

        let (status, headers, failed) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({
                "lease_token": final_lease,
                "event": "worker_failed",
                "worker_id": "worker-1",
                "error_code": "unknown_profile",
                "error_message": "profile missing"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{failed}");
        assert_no_store(&headers);
        assert_eq!(failed["state"], "failed");
        assert_eq!(failed["cleanup_required"], true);
        assert_eq!(failed["last_error_code"], "unknown_profile");
        assert_eq!(failed["attempt_count"], 1);
        assert_eq!(failed["consecutive_failures"], 1);
        assert!(failed["next_attempt_at"].is_null(), "{failed}");
        assert!(failed["lease_expires_at"].is_null(), "{failed}");
        assert_eq!(
            poll_with_key(&router, &environment_id, &second_key, "worker-1").await,
            StatusCode::UNAUTHORIZED
        );

        let (status, _, cleanup) =
            launcher_post(&router, "/internal/launcher/claims", &token, json!({"limit": 4})).await;
        assert_eq!(status, StatusCode::OK, "{cleanup}");
        let cleanup_launch = &cleanup["launches"][0];
        assert_eq!(cleanup_launch["launch_request_id"], launch_id);
        assert_eq!(cleanup_launch["cleanup_only"], true);
        assert_eq!(cleanup_launch["state"], "failed");
        assert_eq!(cleanup_launch["credential_active"], false);
        let cleanup_lease = cleanup_launch["lease_token"].as_str().expect("cleanup lease").to_owned();
        for (uri, body) in [
            (
                credentials_uri.as_str(),
                json!({"lease_token": cleanup_lease}),
            ),
            (
                reports_uri.as_str(),
                json!({"lease_token": cleanup_lease, "event": "worker_started", "worker_id": "worker-1"}),
            ),
        ] {
            let (status, _, body) = launcher_post(&router, uri, &token, body).await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::CONFLICT,
                "conflict_error",
                Some("launch_not_claimable"),
            );
        }
        let (status, _, stopped) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({"lease_token": cleanup_lease, "event": "stopped"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{stopped}");
        assert_eq!(stopped["state"], "failed");
        assert_eq!(stopped["cleanup_required"], false);
        assert_eq!(stopped["last_error_code"], "unknown_profile");
        assert_eq!(stopped["attempt_count"], 1);
        assert_eq!(stopped["consecutive_failures"], 1);
        assert!(stopped["lease_expires_at"].is_null(), "{stopped}");
        let (terminal_reason, cleanup_required): (Option<String>, bool) = sqlx::query_as(
            "SELECT terminal_reason, cleanup_required FROM environment_worker_launches WHERE id = $1",
        )
        .bind(&launch_id)
        .fetch_one(context.store.pool())
        .await
        .expect("terminal launch row");
        assert_eq!(terminal_reason.as_deref(), Some("launcher_reported"));
        assert!(!cleanup_required);
        let (status, _, after_cleanup) =
            launcher_post(&router, "/internal/launcher/claims", &token, json!({"limit": 4})).await;
        assert_eq!(status, StatusCode::OK, "{after_cleanup}");
        assert!(after_cleanup["launches"].as_array().expect("launches").is_empty());
    })
    .await;
}

#[tokio::test]
async fn cleanup_claims_cover_stopped_and_failed_and_failures_back_off() {
    with_isolated_context("runtide_wl_launcher_cleanup", |context| async move {
        let token = launcher_token('B');
        let router = launcher_router(&context, &[&token]);

        let stopped_env = create_environment(&router, &context.admin_key).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &stopped_env,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, _, claims) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 1}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{claims}");
        let stopped_launch = &claims["launches"][0];
        let stopped_id = stopped_launch["launch_request_id"]
            .as_str()
            .expect("stopped id")
            .to_owned();
        let stopped_lease = stopped_launch["lease_token"]
            .as_str()
            .expect("stopped lease")
            .to_owned();
        let (status, _, _) = launcher_post(
            &router,
            &format!("/internal/launcher/launches/{stopped_id}/reports"),
            &token,
            json!({
                "lease_token": stopped_lease,
                "event": "worker_started",
                "worker_id": "worker-stopped",
                "provider_ref": "prov-stopped"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let failed_env = create_environment(&router, &context.admin_key).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &failed_env,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, _, claims) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 1}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{claims}");
        let failed_launch = &claims["launches"][0];
        let failed_id = failed_launch["launch_request_id"]
            .as_str()
            .expect("failed id")
            .to_owned();
        let failed_lease = failed_launch["lease_token"]
            .as_str()
            .expect("failed lease")
            .to_owned();
        let reports_uri = format!("/internal/launcher/launches/{failed_id}/reports");
        let (status, _, _) = launcher_post(
            &router,
            &reports_uri,
            &token,
            json!({
                "lease_token": failed_lease,
                "event": "worker_started",
                "worker_id": "worker-failed",
                "provider_ref": "prov-failed"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        for attempt in 1..=5 {
            let (status, _, report) = launcher_post(
                &router,
                &reports_uri,
                &token,
                json!({
                    "lease_token": failed_lease,
                    "event": "worker_failed",
                    "error_code": "process_exit",
                    "error_message": "worker exited with status 1"
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{report}");
            assert_eq!(report["attempt_count"], attempt);
            assert_eq!(report["consecutive_failures"], attempt);
            if attempt < 5 {
                assert_eq!(report["state"], "provisioning");
                assert!(report["next_attempt_at"].is_string(), "{report}");
                assert!(report["lease_expires_at"].is_string(), "{report}");
            } else {
                assert_eq!(report["state"], "failed");
                assert_eq!(report["cleanup_required"], true);
                assert_eq!(report["last_error_code"], "process_exit");
                assert!(
                    report["last_error_message"]
                        .as_str()
                        .is_some_and(|message| message.contains("worker exited")),
                    "{report}"
                );
                assert!(report["next_attempt_at"].is_null(), "{report}");
                assert!(report["lease_expires_at"].is_null(), "{report}");
            }
        }
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &stopped_env,
            json!({"desired_state": "stopped"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, _, cleanup) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 4}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{cleanup}");
        let cleanup_launches = cleanup["launches"].as_array().expect("cleanup launches");
        assert_eq!(cleanup_launches.len(), 2, "{cleanup}");
        let cleanup_stopped = cleanup_launches
            .iter()
            .find(|item| item["launch_request_id"] == stopped_id)
            .expect("stopped cleanup");
        let cleanup_failed = cleanup_launches
            .iter()
            .find(|item| item["launch_request_id"] == failed_id)
            .expect("failed cleanup");
        assert_eq!(cleanup_stopped["cleanup_only"], true);
        assert_eq!(cleanup_stopped["state"], "stopped");
        assert_eq!(cleanup_failed["cleanup_only"], true);
        assert_eq!(cleanup_failed["state"], "failed");

        for (launch_id, state) in [(&stopped_id, "stopped"), (&failed_id, "failed")] {
            let lease = cleanup_launches
                .iter()
                .find(|item| item["launch_request_id"] == launch_id.as_str())
                .and_then(|item| item["lease_token"].as_str())
                .expect("cleanup lease");
            let (status, _, report) = launcher_post(
                &router,
                &format!("/internal/launcher/launches/{launch_id}/reports"),
                &token,
                json!({"lease_token": lease, "event": "stopped"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{report}");
            assert_eq!(report["state"], state);
            assert_eq!(report["cleanup_required"], false);
            assert!(report["lease_expires_at"].is_null(), "{report}");
            if state == "failed" {
                assert_eq!(report["last_error_code"], "process_exit");
                assert_eq!(report["attempt_count"], 5);
                assert_eq!(report["consecutive_failures"], 5);
            }
        }
        let (status, _, empty) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 4}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{empty}");
        assert!(empty["launches"].as_array().expect("launches").is_empty());
    })
    .await;
}
