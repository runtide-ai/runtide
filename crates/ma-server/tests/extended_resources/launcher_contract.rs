// SPDX-License-Identifier: Apache-2.0

//! Real server/launcher contract test: the `ma-worker-launcher` HTTP client
//! against an axum-served internal launcher API, covering desired state,
//! claim, credential issuance, reports, snapshot, and worker-presence
//! visibility.

use axum::http::StatusCode;
use ma_worker_launcher::client::{
    ClaimRequest, CredentialRequest, LauncherApi, LauncherClient, ReportEvent, ReportRequest,
    SnapshotQuery,
};
use ma_worker_launcher::credential::LauncherCredential;
use secrecy::ExposeSecret;
use serde_json::json;
use tokio::net::TcpListener;

use crate::common::{Auth, send};
use crate::worker_launch_support::{
    create_environment, get_status, launcher_token, put_desired, with_isolated_context,
};

#[tokio::test]
async fn launcher_client_real_contract_flow_marks_launch_online() {
    with_isolated_context("runtide_wl_launcher_contract", |context| async move {
        let token = launcher_token('D');
        let router = ma_server::build_router(context.state_with_worker_launch(|config| {
            config.enabled = true;
            config.change_limit_per_minute = 1_000;
            config
                .add_launcher_credential(&token)
                .expect("add launcher credential");
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind server");
        let addr = listener.local_addr().expect("server addr");
        let serving = router.clone();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, serving).await;
        });

        let environment_id = create_environment(&router, &context.admin_key).await;
        let (status, body) = put_desired(
            &router,
            &context.admin_key,
            &environment_id,
            json!({"desired_state": "running"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["desired_state"], "running");
        assert_eq!(body["profile"], "default");
        assert_eq!(body["revision"], 1);
        let (status, initial_status) =
            get_status(&router, &context.admin_key, &environment_id).await;
        assert_eq!(status, StatusCode::OK, "{initial_status}");
        assert_eq!(initial_status["effective_state"], "running");
        assert_eq!(initial_status["launch"]["state"], "requested");

        let credential = LauncherCredential::from_plaintext(&token).expect("launcher credential");
        let client =
            LauncherClient::new(&format!("http://{addr}"), credential).expect("launcher client");

        let claims = client
            .claims(ClaimRequest {
                limit: 4,
                lease_owner: "launcher-contract".to_owned(),
            })
            .await
            .expect("claim launch");
        assert_eq!(claims.queue_depth, 0);
        assert_eq!(claims.global_active, 1);
        assert_eq!(claims.global_cap, 32);
        assert_eq!(claims.launches.len(), 1);
        let launch = &claims.launches[0];
        assert_eq!(launch.environment_id, environment_id);
        assert_eq!(launch.workspace_id, context.workspace_id);
        assert_eq!(launch.profile, "default");
        assert_eq!(launch.state.as_str(), "provisioning");
        assert_eq!(launch.lease_owner.as_deref(), Some("launcher-contract"));
        assert_eq!(launch.lease_ttl_seconds, 60);
        assert_eq!(launch.lease_generation, 1);
        assert!(!launch.cleanup_only);
        assert!(!launch.credential_active);
        assert!(launch.lease_token.expose_secret().starts_with("ltr_"));
        let launch_request_id = launch.launch_request_id.clone();

        let second = client
            .claims(ClaimRequest {
                limit: 4,
                lease_owner: "launcher-contract".to_owned(),
            })
            .await
            .expect("second claim");
        assert!(second.launches.is_empty());
        assert_eq!(second.global_active, 1);

        let worker_id = format!("ma-worker-launcher-{}", &launch_request_id[7..19]);
        let issued = client
            .issue_credential(
                &launch_request_id,
                CredentialRequest {
                    lease_token: launch.lease_token.clone(),
                    worker_id: Some(worker_id.clone()),
                    rotate: true,
                },
            )
            .await
            .expect("issue credential");
        assert_eq!(issued.launch_request_id, launch_request_id);
        assert_eq!(issued.environment_id, environment_id);
        assert!(
            issued
                .environment_key
                .expose_secret()
                .starts_with("ma_env_")
        );
        assert!(issued.revoked_credential_id.is_none());
        let environment_key = issued.environment_key.expose_secret().to_owned();

        let report = client
            .report(
                &launch_request_id,
                ReportRequest {
                    lease_token: launch.lease_token.clone(),
                    event: ReportEvent::WorkerStarted,
                    worker_id: Some(worker_id.clone()),
                    provider_ref: Some("contract-provider-ref".to_owned()),
                    error_code: None,
                    error_message: None,
                },
            )
            .await
            .expect("worker_started report");
        assert_eq!(report.state.as_str(), "provisioning");
        assert_eq!(report.lease_ttl_seconds, 60);
        assert!(!report.cleanup_required);

        let snapshot = client
            .snapshot(SnapshotQuery {
                limit: 50,
                cursor: None,
            })
            .await
            .expect("snapshot");
        assert!(snapshot.next_cursor.is_none());
        let row = snapshot
            .launches
            .iter()
            .find(|row| row.launch_request_id == launch_request_id)
            .expect("launch row in snapshot");
        assert_eq!(row.state.as_str(), "provisioning");
        assert_eq!(row.worker_id.as_deref(), Some(worker_id.as_str()));
        assert_eq!(row.provider_ref.as_deref(), Some("contract-provider-ref"));
        assert!(row.credential_active);
        assert_eq!(row.effective_desired_state.as_str(), "running");
        assert!(row.presence_last_seen_at.is_none());

        let progress = client
            .report(
                &launch_request_id,
                ReportRequest {
                    lease_token: launch.lease_token.clone(),
                    event: ReportEvent::Progress,
                    worker_id: Some(worker_id.clone()),
                    provider_ref: Some("contract-provider-ref".to_owned()),
                    error_code: None,
                    error_message: None,
                },
            )
            .await
            .expect("progress report");
        assert_eq!(progress.state.as_str(), "provisioning");

        let (status, polled) = send(
            &router,
            "GET",
            &format!("/v1/environments/{environment_id}/work/poll"),
            Auth::Bearer(&environment_key),
            None,
            &[("anthropic-worker-id", worker_id.as_str())],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{polled}");
        assert!(polled.is_null());

        let (status, status_body) = get_status(&router, &context.admin_key, &environment_id).await;
        assert_eq!(status, StatusCode::OK, "{status_body}");
        assert_eq!(status_body["launch"]["state"], "online");
        assert_eq!(status_body["launch"]["worker_id"], worker_id);
        assert_eq!(
            status_body["launch"]["provider_ref"],
            "contract-provider-ref"
        );
        assert_eq!(status_body["launch"]["credential_active"], true);
        assert_eq!(status_body["launch"]["presence_fresh"], true);
        assert!(status_body["launch"]["first_online_at"].is_string());
        assert!(status_body["launch"]["terminal_reason"].is_null());

        let snapshot = client
            .snapshot(SnapshotQuery {
                limit: 50,
                cursor: None,
            })
            .await
            .expect("snapshot after poll");
        let row = snapshot
            .launches
            .iter()
            .find(|row| row.launch_request_id == launch_request_id)
            .expect("launch row after poll");
        assert_eq!(row.state.as_str(), "online");
        assert!(row.presence_last_seen_at.is_some());

        // Presence-backed `online` transition clears the server lease; a stale
        // launcher lease token is fenced off with `launch_lease_lost`.
        let error = client
            .report(
                &launch_request_id,
                ReportRequest {
                    lease_token: launch.lease_token.clone(),
                    event: ReportEvent::Progress,
                    worker_id: Some(worker_id),
                    provider_ref: Some("contract-provider-ref".to_owned()),
                    error_code: None,
                    error_message: None,
                },
            )
            .await
            .expect_err("online presence cleared the claim lease");
        assert_eq!(error.error_code(), Some("launch_lease_lost"));

        server.abort();
        let _ = server.await;
    })
    .await;
}
