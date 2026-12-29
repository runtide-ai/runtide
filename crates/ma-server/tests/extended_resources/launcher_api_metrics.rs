// SPDX-License-Identifier: Apache-2.0

//! Internal launcher snapshot pagination, claim caps, metrics, and doctor stats.

use axum::http::StatusCode;
use serde_json::json;

use crate::common::{SetupOptions, TestContext};
use crate::worker_launch_support::{
    SNAPSHOT_ROW_KEYS, assert_launcher_error, assert_no_store, assert_object_keys, launcher_post,
    launcher_router, launcher_router_with_config, launcher_snapshot, launcher_token, metrics_text,
    put_desired, with_isolated_context,
};

#[tokio::test]
async fn snapshot_pagination_cursor_and_limit_clamp() {
    with_isolated_context("runtide_wl_launcher_snapshot", |context| async move {
        let token = launcher_token('C');
        let router = launcher_router(&context, &[&token]);
        for index in 0..3 {
            let environment_id = create_env(&router, &context).await;
            let (status, body) = put_desired(
                &router,
                &context.admin_key,
                &environment_id,
                json!({"desired_state": "running", "profile": format!("profile-{index}")}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }

        let (status, headers, first) = launcher_snapshot(&router, &token, "limit=1").await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_no_store(&headers);
        assert_eq!(first["launches"].as_array().expect("launches").len(), 1);
        assert_object_keys(&first["launches"][0], &SNAPSHOT_ROW_KEYS);
        let mut cursor = first["next_cursor"]
            .as_str()
            .expect("next cursor")
            .to_owned();
        let mut ids: Vec<String> = first["launches"]
            .as_array()
            .expect("launches")
            .iter()
            .map(|row| row["launch_request_id"].as_str().expect("id").to_owned())
            .collect();
        for _ in 0..5 {
            let (status, _, page) =
                launcher_snapshot(&router, &token, &format!("limit=1&cursor={cursor}")).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            ids.extend(
                page["launches"]
                    .as_array()
                    .expect("launches")
                    .iter()
                    .map(|row| row["launch_request_id"].as_str().expect("id").to_owned()),
            );
            match page["next_cursor"].as_str() {
                Some(next) => cursor = next.to_owned(),
                None => break,
            }
        }
        let unique: std::collections::BTreeSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), 3, "{ids:?}");
        assert_eq!(ids.len(), 3, "{ids:?}");

        let (status, _, minimum) = launcher_snapshot(&router, &token, "limit=0").await;
        assert_eq!(status, StatusCode::OK, "{minimum}");
        assert_eq!(minimum["launches"].as_array().expect("launches").len(), 1);
        assert!(minimum["next_cursor"].is_string());
        let (status, _, maximum) = launcher_snapshot(&router, &token, "limit=1000").await;
        assert_eq!(status, StatusCode::OK, "{maximum}");
        assert_eq!(maximum["launches"].as_array().expect("launches").len(), 3);
        assert!(maximum["next_cursor"].is_null());

        for query in [
            "limit=x",
            "cursor=not-a-cursor",
            "bogus=1",
            "limit=1&limit=2",
            "cursor=abc&cursor=def",
        ] {
            let (status, headers, body) = launcher_snapshot(&router, &token, query).await;
            assert_launcher_error(
                status,
                &body,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                Some("launch_event_invalid"),
            );
            assert_no_store(&headers);
        }
    })
    .await;
}

async fn create_env(router: &axum::Router, context: &TestContext) -> String {
    crate::worker_launch_support::create_environment(router, &context.admin_key).await
}

#[tokio::test]
async fn claims_limit_clamp_global_cap_and_metrics() {
    with_isolated_context("runtide_wl_launcher_cap", |context| async move {
        let token = launcher_token('D');
        let router = launcher_router_with_config(&context, &[&token], |config| {
            config.max_active_per_workspace = 20;
        });
        for _ in 0..9 {
            let environment_id = create_env(&router, &context).await;
            let (status, body) = put_desired(
                &router,
                &context.admin_key,
                &environment_id,
                json!({"desired_state": "running"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        let (status, _, one) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 0}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{one}");
        assert_eq!(one["launches"].as_array().expect("launches").len(), 1);
        let (status, _, eight) = launcher_post(
            &router,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 99}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{eight}");
        assert_eq!(eight["launches"].as_array().expect("launches").len(), 8);
        assert_eq!(eight["global_active"], 9);
        assert_eq!(eight["queue_depth"], 0);

        let queued_env = create_env(&router, &context).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &queued_env,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let capped = launcher_router_with_config(&context, &[&token], |config| {
            config.global_cap = 1;
        });
        let (status, _, capped_claim) = launcher_post(
            &capped,
            "/internal/launcher/claims",
            &token,
            json!({"limit": 4}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{capped_claim}");
        assert!(
            capped_claim["launches"]
                .as_array()
                .expect("launches")
                .is_empty()
        );
        assert_eq!(capped_claim["global_active"], 9);
        assert_eq!(capped_claim["global_cap"], 1);
        assert_eq!(capped_claim["queue_depth"], 1);

        let metrics = metrics_text(&capped).await;
        for expected in [
            "runtide_launcher_operations_total{operation=\"claims\",outcome=\"ok\"}",
            "runtide_worker_launch_claims_total{outcome=\"claimed\"}",
            "runtide_worker_launch_claims_total{outcome=\"no_headroom\"}",
            "runtide_worker_launch_requests_total{route=\"desired_state\",outcome=\"ok\"}",
            "runtide_worker_launch_admission_total{outcome=\"allowed\"}",
            "runtide_worker_launch_transitions_total{from=\"requested\",to=\"provisioning\"}",
            "runtide_worker_launch_active 10\n",
            "runtide_worker_launch_state{state=\"requested\"} 1\n",
            "runtide_worker_launch_state{state=\"provisioning\"} 9\n",
        ] {
            assert!(
                metrics.contains(expected),
                "missing {expected:?} in:\n{metrics}"
            );
        }
    })
    .await;
}

#[tokio::test]
async fn doctor_and_metrics_report_worker_launch_state() {
    crate::support::db::with_temp_database("runtide_wl_doctor", |fresh_url| async move {
            let context =
                TestContext::connect_at(&fresh_url, SetupOptions::new(true, 4 * 1024 * 1024)).await;
            let token = launcher_token('E');
            let router = launcher_router(&context, &[&token]);

            let failed_env = create_env(&router, &context).await;
            let (status, body) = put_desired(
                &router,
                &context.admin_key,
                &failed_env,
                json!({"desired_state": "running"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let (status, _, claims) =
                launcher_post(&router, "/internal/launcher/claims", &token, json!({"limit": 1}))
                    .await;
            assert_eq!(status, StatusCode::OK, "{claims}");
            let failed_launch = &claims["launches"][0];
            let failed_id =
                failed_launch["launch_request_id"].as_str().expect("launch").to_owned();
            let failed_lease = failed_launch["lease_token"].as_str().expect("lease").to_owned();
            let credentials_uri =
                format!("/internal/launcher/launches/{failed_id}/credentials");
            let (status, _, _) = launcher_post(
                &router,
                &credentials_uri,
                &token,
                json!({"lease_token": failed_lease}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let (status, _, _) = launcher_post(
                &router,
                &format!("/internal/launcher/launches/{failed_id}/reports"),
                &token,
                json!({
                    "lease_token": failed_lease,
                    "event": "worker_failed",
                    "error_code": "process_exit",
                    "error_message": "worker exited with status 1"
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let (status, _, _) = launcher_post(
                &router,
                &format!("/internal/launcher/launches/{failed_id}/reports"),
                &token,
                json!({
                    "lease_token": failed_lease,
                    "event": "worker_failed",
                    "worker_id": "worker-1",
                    "error_code": "unknown_profile"
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            sqlx::query(
                "UPDATE environment_worker_launches SET finished_at = now() - interval '1 hour' WHERE id = $1",
            )
            .bind(&failed_id)
            .execute(context.store.pool())
            .await
            .expect("backdate cleanup");

            let stuck_env = create_env(&router, &context).await;
            let (status, body) = put_desired(
                &router,
                &context.admin_key,
                &stuck_env,
                json!({"desired_state": "running"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            sqlx::query(
                "UPDATE environment_worker_launches \
                 SET requested_at = now() - interval '1 hour' \
                 WHERE environment_id = $1 AND state = 'requested'",
            )
            .bind(&stuck_env)
            .execute(context.store.pool())
            .await
            .expect("backdate requested");

            let metrics = metrics_text(&router).await;
            for expected in [
                "runtide_launcher_operations_total{operation=\"claims\",outcome=\"ok\"}",
                "runtide_worker_launch_claims_total{outcome=\"claimed\"}",
                "runtide_worker_launch_report_total{event=\"worker_failed\",outcome=\"accepted\"}",
                "runtide_worker_launch_credentials_total{action=\"issue\"}",
                "runtide_worker_launch_transitions_total{from=\"requested\",to=\"provisioning\"}",
                "runtide_worker_launch_transitions_total{from=\"provisioning\",to=\"failed\"}",
                "runtide_worker_launch_backoff_seconds_bucket{le=\"1\"}",
                "runtide_worker_launch_active 1\n",
                "runtide_worker_launch_state{state=\"requested\"} 1\n",
                "runtide_worker_launch_state{state=\"failed\"} 1\n",
                "runtide_worker_launch_stuck{kind=\"requested\"} 1\n",
                "runtide_worker_launch_stuck{kind=\"cleanup\"} 1\n",
            ] {
                assert!(metrics.contains(expected), "missing {expected:?} in:\n{metrics}");
            }
            let backoff_count_line = metrics
                .lines()
                .find(|line| line.starts_with("runtide_worker_launch_backoff_seconds_count "))
                .expect("backoff histogram count");
            let backoff_count: u64 = backoff_count_line
                .split_whitespace()
                .nth(1)
                .expect("count value")
                .parse()
                .expect("numeric count");
            assert!(backoff_count >= 1, "{backoff_count_line}");

            let dir = std::env::temp_dir().join(format!(
                "runtide-wl-doctor-{}",
                uuid::Uuid::now_v7().simple()
            ));
            tokio::fs::create_dir_all(&dir).await.expect("temp dir");
            let credential_path = dir.join("launcher.credential");
            tokio::fs::write(&credential_path, format!("{token}\n"))
                .await
                .expect("write credential file");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                tokio::fs::set_permissions(
                    &credential_path,
                    std::fs::Permissions::from_mode(0o600),
                )
                .await
                .expect("credential mode");
            }
            let blob_dir = dir.join("blobs");
            tokio::fs::create_dir_all(&blob_dir).await.expect("blob dir");
            let credential_path_string = credential_path.display().to_string();
            let blob_dir_string = blob_dir.display().to_string();
            let database_url = fresh_url.clone();
            let loaded = ma_server::config::Config::load_detailed_with(None, move |name| {
                match name {
                    "MA_DATABASE_URL" => Some(database_url.clone()),
                    "MA_DEPLOYMENT_PROFILE" => Some("development".to_owned()),
                    "MA_KMS_PROVIDER" => Some("local".to_owned()),
                    "MA_KMS_MASTER_KEY" => Some("doctor-test-master-key".to_owned()),
                    "MA_BLOB_BACKEND" => Some("local".to_owned()),
                    "MA_BLOB_DIR" => Some(blob_dir_string.clone()),
                    "MA_WORKER_LAUNCH_ENABLED" => Some("true".to_owned()),
                    "MA_WORKER_LAUNCH_CREDENTIAL_FILE" => {
                        Some(credential_path_string.clone())
                    }
                    _ => None,
                }
            })
            .await
            .expect("load doctor config");
            let report = ma_server::doctor::diagnose_loaded(Ok(loaded)).await;
            let worker_launch = report
                .checks
                .iter()
                .find(|check| check.name == "worker_launch")
                .expect("worker_launch check");
            assert!(
                worker_launch.message.contains("accepted launcher credentials: 1"),
                "{}",
                worker_launch.message
            );
            assert!(
                worker_launch.message.contains("launches: requested=1")
                    && worker_launch.message.contains("failed=1"),
                "{}",
                worker_launch.message
            );
            assert!(
                worker_launch.message.contains("stuck requested: 1")
                    && worker_launch.message.contains("stuck cleanup: 1"),
                "{}",
                worker_launch.message
            );
            assert_eq!(worker_launch.status, ma_server::doctor::CheckStatus::Warn);
            assert!(worker_launch.remediation.is_some());
            let rendered = format!(
                "{}\n{}",
                ma_server::doctor::render_text(&report),
                ma_server::doctor::render_json(&report).expect("json")
            );
            assert!(!rendered.contains(&token), "{rendered}");
            let _ = tokio::fs::remove_dir_all(&dir).await;
            Ok::<(), String>(())
        })
        .await;
}
