// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use ma_domain::{
    Binding, LaunchTerminalReason, LauncherReportEvent, Principal, WorkerDesiredState,
    WorkerLaunchState,
};
use ma_store::StoreError;
use ma_store::identity::hash_secret;
use ma_store::worker_launch::IssueWorkerLaunchCredential;
use tokio::sync::Barrier;

use super::*;

#[tokio::test]
async fn credential_issue_rotate_stores_hash_and_authenticates_once() {
    with_store("runtide_wl_credentials", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_cred").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim(&store, "default", "launcher-a", 4, 32).await;
        let launch_id = claimed.launches[0].launch.launch_request_id.clone();
        let token = claimed.launches[0].lease_token.clone();

        let issued = store
            .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                launcher_id: "default",
                launch_request_id: &launch_id,
                lease_token: &token,
                rotate: false,
            })
            .await
            .expect("issue");
        assert_eq!(issued.launch_request_id, launch_id);
        assert_eq!(issued.environment_id, env);
        assert!(issued.environment_key.starts_with("ma_env_"));
        assert_eq!(issued.environment_key.len(), "ma_env_".len() + 43);
        assert!(issued.revoked_credential_id.is_none());
        let debug = format!("{issued:?}");
        assert!(debug.contains("<redacted>"));
        assert!(!debug.contains(&issued.environment_key));

        let context = store
            .authenticate_environment_key(&issued.environment_key)
            .await
            .expect("authenticate")
            .expect("active credential");
        assert_eq!(context.workspace_id.as_str(), ws);
        assert!(matches!(
            context.principal,
            Principal::EnvironmentKey { ref id } if id == &issued.credential_id
        ));
        assert!(matches!(
            context.binding,
            Binding::Environment { ref environment_id } if environment_id == &env
        ));

        let (stored_hash, launch_column, prefix): (Vec<u8>, Option<String>, String) =
            sqlx::query_as(
                "SELECT key_hash, launch_request_id, key_prefix \
                 FROM environment_keys WHERE id = $1",
            )
            .bind(&issued.credential_id)
            .fetch_one(store.pool())
            .await
            .expect("stored key");
        assert_eq!(stored_hash, hash_secret(&issued.environment_key));
        assert_ne!(stored_hash, issued.environment_key.as_bytes());
        assert_eq!(launch_column.as_deref(), Some(launch_id.as_str()));
        assert_eq!(
            prefix,
            issued.environment_key.chars().take(12).collect::<String>()
        );

        // The partial unique index rejects a second active credential for the launch.
        let duplicate = sqlx::query(
            "INSERT INTO environment_keys \
                 (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
             VALUES ($1, $2, $3, 'ma_env_dup', $4, $5)",
        )
        .bind(unique("envkey_dup"))
        .bind(&ws)
        .bind(&env)
        .bind(hash_secret("ma_env_duplicate"))
        .bind(&launch_id)
        .execute(store.pool())
        .await;
        assert_eq!(
            pg_code(&duplicate.expect_err("duplicate active key")),
            Some("23505".to_owned())
        );

        let rotated = store
            .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                launcher_id: "default",
                launch_request_id: &launch_id,
                lease_token: &token,
                rotate: true,
            })
            .await
            .expect("rotate");
        assert_eq!(
            rotated.revoked_credential_id.as_deref(),
            Some(issued.credential_id.as_str())
        );
        assert_ne!(rotated.environment_key, issued.environment_key);
        assert!(
            store
                .authenticate_environment_key(&issued.environment_key)
                .await
                .expect("old auth")
                .is_none()
        );
        assert!(
            store
                .authenticate_environment_key(&rotated.environment_key)
                .await
                .expect("new auth")
                .is_some()
        );
        let active_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_keys \
             WHERE launch_request_id = $1 AND revoked_at IS NULL",
        )
        .bind(&launch_id)
        .fetch_one(store.pool())
        .await
        .expect("active count");
        assert_eq!(active_count, 1);
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.credential_revoked").await,
            1
        );
        let leaked_audit: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM audit_log \
             WHERE workspace_id = $1 \
               AND (details::text LIKE '%ma_env_%' OR details::text LIKE '%ltr_%')",
        )
        .bind(&ws)
        .fetch_one(store.pool())
        .await
        .expect("audit secret scan");
        assert_eq!(
            leaked_audit, 0,
            "audit details must never carry credentials"
        );

        // Concurrent issues serialize on the launch row and leave one active key.
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let store = store.clone();
            let launch_id = launch_id.clone();
            let token = token.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                store
                    .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                        launcher_id: "default",
                        launch_request_id: &launch_id,
                        lease_token: &token,
                        rotate: true,
                    })
                    .await
            }));
        }
        let mut keys = Vec::new();
        for handle in handles {
            match handle.await.expect("join") {
                Ok(issued) => keys.push(issued.environment_key),
                Err(StoreError::ConflictCoded { code, .. }) => {
                    assert_eq!(code, "launch_state_conflict")
                }
                Err(other) => panic!("unexpected concurrent issue error: {other:?}"),
            }
        }
        assert!(!keys.is_empty());
        let final_active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_keys \
             WHERE launch_request_id = $1 AND revoked_at IS NULL",
        )
        .bind(&launch_id)
        .fetch_one(store.pool())
        .await
        .expect("final active count");
        assert_eq!(final_active, 1);
        let mut authenticating = 0;
        for key in keys {
            if store
                .authenticate_environment_key(&key)
                .await
                .expect("auth")
                .is_some()
            {
                authenticating += 1;
            }
        }
        assert_eq!(authenticating, 1);
    })
    .await;
}

#[tokio::test]
async fn credential_issue_requires_live_lease_and_live_launch_state() {
    with_store("runtide_wl_cred_guard", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_cred_guard").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim(&store, "default", "launcher-a", 4, 32).await;
        let launch_id = claimed.launches[0].launch.launch_request_id.clone();
        let token = claimed.launches[0].lease_token.clone();

        let wrong_token = store
            .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                launcher_id: "default",
                launch_request_id: &launch_id,
                lease_token: "ltr_wrong",
                rotate: false,
            })
            .await;
        assert!(matches!(
            wrong_token,
            Err(StoreError::ConflictCoded {
                code: "launch_lease_lost",
                ..
            })
        ));

        // A stopped launch rejects credential issue even with a previously claimed lease.
        let stopped = put_desired(
            &store,
            &ws,
            &env,
            WorkerDesiredState::Stopped,
            Some("default"),
            &admission(),
        )
        .await
        .expect("stop desired");
        assert_eq!(stopped.desired_state, WorkerDesiredState::Stopped);
        let after_stop = store
            .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                launcher_id: "default",
                launch_request_id: &launch_id,
                lease_token: &token,
                rotate: false,
            })
            .await;
        assert!(matches!(
            after_stop,
            Err(StoreError::ConflictCoded {
                code: "launch_lease_lost",
                ..
            })
        ));

        // A failed cleanup lease is a live lease but a non-issuable state.
        let (ws2, env2) = new_workspace_environment(&store, "ws_wl_cred_failed").await;
        put_running(&store, &ws2, &env2, "default").await;
        let claimed2 = claim(&store, "default", "launcher-a", 4, 32).await;
        let launch2 = claimed2
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws2)
            .expect("launch2")
            .clone();
        let id2 = launch2.launch.launch_request_id.clone();
        let token2 = launch2.lease_token.clone();
        report_full(
            &store,
            "default",
            &id2,
            &token2,
            LauncherReportEvent::WorkerStarted,
            Some("worker-x"),
            Some("provider-x"),
            None,
            None,
        )
        .await
        .expect("started");
        let failed = report_full(
            &store,
            "default",
            &id2,
            &token2,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("unknown_profile"),
            Some("missing"),
        )
        .await
        .expect("unknown profile terminal");
        assert_eq!(failed.launch.state, WorkerLaunchState::Failed);
        assert_eq!(
            failed.launch.terminal_reason,
            Some(LaunchTerminalReason::LauncherReported)
        );
        assert!(failed.launch.cleanup_required);
        assert_eq!(
            audit_count(&store, &ws2, "worker_launch.unknown_profile").await,
            1
        );
        assert_eq!(audit_count(&store, &ws2, "worker_launch.failed").await, 1);
        let cleanup = claim(&store, "default", "launcher-b", 4, 32).await;
        let cleanup_claim = cleanup
            .launches
            .iter()
            .find(|item| item.launch.launch_request_id == id2)
            .expect("cleanup claim");
        assert!(cleanup_claim.cleanup_only);
        assert_eq!(cleanup_claim.launch.state, WorkerLaunchState::Failed);
        let rejected = store
            .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                launcher_id: "default",
                launch_request_id: &id2,
                lease_token: &cleanup_claim.lease_token,
                rotate: false,
            })
            .await;
        assert!(matches!(
            rejected,
            Err(StoreError::ConflictCoded {
                code: "launch_not_claimable",
                ..
            })
        ));
        let started_again = report_full(
            &store,
            "default",
            &id2,
            &cleanup_claim.lease_token,
            LauncherReportEvent::WorkerStarted,
            Some("worker-y"),
            None,
            None,
            None,
        )
        .await;
        assert!(matches!(
            started_again,
            Err(StoreError::ConflictCoded {
                code: "launch_not_claimable",
                ..
            })
        ));
        let missing = store
            .issue_worker_launch_credential(IssueWorkerLaunchCredential {
                launcher_id: "default",
                launch_request_id: &unique("launch_missing"),
                lease_token: "ltr_missing",
                rotate: false,
            })
            .await;
        assert!(matches!(missing, Err(StoreError::NotFound)));
    })
    .await;
}

#[tokio::test]
async fn launch_credential_revokes_on_stop_supersede_archive_and_failure() {
    with_store("runtide_wl_cred_revoke", |store| async move {
        // Supersede by profile change revokes the old credential.
        let (ws, env) = new_workspace_environment(&store, "ws_wl_rev_sup").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim(&store, "default", "launcher-a", 4, 32).await;
        let launch_id = claimed.launches[0].launch.launch_request_id.clone();
        let token = claimed.launches[0].lease_token.clone();
        let issued = issue_credential(&store, "default", &launch_id, &token)
            .await
            .expect("issue");
        put_running(&store, &ws, &env, "docker").await;
        assert!(
            store
                .authenticate_environment_key(&issued.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        let superseded = status_launch(&store, &ws, &env).await.expect("current");
        assert_eq!(superseded.profile, "docker");
        assert!(!superseded.credential_active);

        // Desired stopped revokes the active credential.
        let (ws_stop, env_stop) = new_workspace_environment(&store, "ws_wl_rev_stop").await;
        put_running(&store, &ws_stop, &env_stop, "default").await;
        let stop_claim = claim(&store, "default", "launcher-a", 4, 32).await;
        let stop_launch = stop_claim
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws_stop)
            .expect("stop claim")
            .clone();
        let stop_id = stop_launch.launch.launch_request_id.clone();
        let stop_cred = issue_credential(&store, "default", &stop_id, &stop_launch.lease_token)
            .await
            .expect("stop cred");
        put_desired(
            &store,
            &ws_stop,
            &env_stop,
            WorkerDesiredState::Stopped,
            Some("default"),
            &admission(),
        )
        .await
        .expect("stop desired");
        assert!(
            store
                .authenticate_environment_key(&stop_cred.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        let stopped_view = status_launch(&store, &ws_stop, &env_stop)
            .await
            .expect("stopped");
        assert_eq!(stopped_view.state, WorkerLaunchState::Stopped);
        assert_eq!(
            stopped_view.terminal_reason,
            Some(LaunchTerminalReason::DesiredStopped)
        );
        assert!(!stopped_view.credential_active);

        // Environment archive revokes the active credential and gates claims.
        let (ws_arch, env_arch) = new_workspace_environment(&store, "ws_wl_rev_arch").await;
        put_running(&store, &ws_arch, &env_arch, "default").await;
        let arch_claim = claim(&store, "default", "launcher-a", 4, 32).await;
        let arch_launch = arch_claim
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws_arch)
            .expect("arch claim")
            .clone();
        let arch_id = arch_launch.launch.launch_request_id.clone();
        let arch_cred = issue_credential(&store, "default", &arch_id, &arch_launch.lease_token)
            .await
            .expect("arch cred");
        store
            .archive_environment(&ws_arch, &env_arch, "test:archive")
            .await
            .expect("archive environment");
        assert!(
            store
                .authenticate_environment_key(&arch_cred.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        let archived = status(&store, &ws_arch, &env_arch).await;
        assert_eq!(archived.state_gate, "environment_archived");
        assert_eq!(archived.effective_state, WorkerDesiredState::Stopped);
        assert_eq!(
            archived.launch.as_ref().expect("archived launch").state,
            WorkerLaunchState::Stopped
        );

        // Failure at the threshold revokes the active credential.
        let (ws_fail, env_fail) = new_workspace_environment(&store, "ws_wl_rev_fail").await;
        let config = admission();
        put_desired(
            &store,
            &ws_fail,
            &env_fail,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await
        .expect("running");
        let fail_claim = claim(&store, "default", "launcher-a", 4, 32).await;
        let fail_launch = fail_claim
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws_fail)
            .expect("fail claim")
            .clone();
        let fail_id = fail_launch.launch.launch_request_id.clone();
        let fail_token = fail_launch.lease_token.clone();
        let fail_cred = issue_credential(&store, "default", &fail_id, &fail_token)
            .await
            .expect("fail cred");
        report_full(
            &store,
            "default",
            &fail_id,
            &fail_token,
            LauncherReportEvent::WorkerStarted,
            Some("worker-f"),
            None,
            None,
            None,
        )
        .await
        .expect("started");
        for _ in 0..5 {
            report_full(
                &store,
                "default",
                &fail_id,
                &fail_token,
                LauncherReportEvent::WorkerFailed,
                None,
                None,
                Some("boot_failure"),
                Some("boot"),
            )
            .await
            .expect("failure");
        }
        assert!(
            store
                .authenticate_environment_key(&fail_cred.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        let failed_status = status_launch(&store, &ws_fail, &env_fail)
            .await
            .expect("failed status");
        assert_eq!(failed_status.state, WorkerLaunchState::Failed);
        assert_eq!(
            failed_status.terminal_reason,
            Some(LaunchTerminalReason::FailureThreshold)
        );
        assert!(failed_status.cleanup_required);
        assert!(!failed_status.credential_active);
    })
    .await;
}
