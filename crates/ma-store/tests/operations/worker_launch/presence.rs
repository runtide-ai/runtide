// SPDX-License-Identifier: Apache-2.0

use ma_domain::{LaunchTerminalReason, LauncherReportEvent, WorkerDesiredState, WorkerLaunchState};
use ma_store::StoreError;
use ma_store::identity::hash_secret;
use ma_store::worker_launch::{ObservedWorkerSource, WorkerPollAttribution};

use super::*;

async fn activate_launch_key(store: &Store, launch_id: &str) -> String {
    let row: (String, String) = sqlx::query_as(
        "SELECT workspace_id, environment_id FROM environment_worker_launches WHERE id = $1",
    )
    .bind(launch_id)
    .fetch_one(store.pool())
    .await
    .expect("launch target");
    let key_id = format!("envkey_{}", uuid::Uuid::now_v7().simple());
    let synthetic = format!("ma_env_{key_id}");
    sqlx::query(
        "INSERT INTO environment_keys \
             (id, workspace_id, environment_id, key_prefix, key_hash, launch_request_id) \
         VALUES ($1, $2, $3, 'ma_env_test', $4, $5)",
    )
    .bind(&key_id)
    .bind(&row.0)
    .bind(&row.1)
    .bind(hash_secret(&synthetic))
    .bind(launch_id)
    .execute(store.pool())
    .await
    .expect("insert active launch key");
    key_id
}

pub(super) async fn failed_launch_with_worker(store: &Store, ws: &str, env: &str) -> String {
    put_running(store, ws, env, "default").await;
    let claimed = claim_for(store, ws, env, "launcher-a").await;
    let launch_id = claimed.launch.launch_request_id.clone();
    let token = claimed.lease_token.clone();
    report_full(
        store,
        "default",
        &launch_id,
        &token,
        LauncherReportEvent::WorkerStarted,
        Some("worker-failed"),
        Some("provider-failed"),
        None,
        None,
    )
    .await
    .expect("worker started");
    for _ in 0..5 {
        report_full(
            store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("process_exit"),
            Some("worker exited"),
        )
        .await
        .expect("failure report");
    }
    let launch = status_launch(store, ws, env).await.expect("failed launch");
    assert_eq!(launch.state, WorkerLaunchState::Failed);
    assert_eq!(
        launch.terminal_reason,
        Some(LaunchTerminalReason::FailureThreshold)
    );
    assert!(launch.cleanup_required);
    launch_id
}

#[tokio::test]
async fn poll_attribution_marks_online_records_labels_and_isolates_manual_polls() {
    with_store("runtide_wl_presence", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_press").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
        let launch_id = claimed.launch.launch_request_id.clone();
        let token = claimed.lease_token.clone();
        let issued = issue_credential(&store, "default", &launch_id, &token)
            .await
            .expect("credential");

        let matching = WorkerPollAttribution {
            environment_key_id: Some(&issued.credential_id),
            launch_request_id_header: Some(&launch_id),
            worker_type: Some("managed"),
            sandbox_provider: Some("container"),
            runtime_version: Some("0.1.0"),
        };
        let polled = poll_attributed(&store, &ws, &env, Some("auto-1"), &matching)
            .await
            .expect("auto poll");
        assert!(polled.is_none(), "idle auto worker poll must still succeed");

        let view = status(&store, &ws, &env).await;
        let launch = view.launch.as_ref().expect("launch");
        assert_eq!(launch.state, WorkerLaunchState::Online);
        assert!(launch.first_online_at.is_some());
        assert!(launch.last_online_at.is_some());
        assert!(launch.presence_last_seen_at.is_some());
        assert!(launch.presence_fresh);
        assert!(launch.credential_active);
        assert_eq!(launch.consecutive_failures, 0);
        assert!(view.workers.auto_online);
        assert_eq!(view.workers.total, 1);
        assert_eq!(view.workers.active, 1);
        let observed = &view.workers.observed[0];
        assert_eq!(observed.worker_id, "auto-1");
        assert_eq!(observed.source, ObservedWorkerSource::Auto);
        assert_eq!(
            observed.launch_request_id.as_deref(),
            Some(launch_id.as_str())
        );
        assert_eq!(observed.worker_type.as_deref(), Some("managed"));
        assert_eq!(observed.sandbox_provider.as_deref(), Some("container"));
        assert_eq!(observed.runtime_version.as_deref(), Some("0.1.0"));

        // Mismatching extension header keeps credential authority and logs, labels
        // over bounds/non-printable are dropped.
        let mismatched = WorkerPollAttribution {
            environment_key_id: Some(&issued.credential_id),
            launch_request_id_header: Some("launch_other"),
            worker_type: Some(&"x".repeat(65)),
            sandbox_provider: Some("bad\nprovider"),
            runtime_version: Some("v2"),
        };
        poll_attributed(&store, &ws, &env, Some("auto-2"), &mismatched)
            .await
            .expect("mismatched header poll still succeeds");
        let view2 = status(&store, &ws, &env).await;
        let auto_two = view2
            .workers
            .observed
            .iter()
            .find(|worker| worker.worker_id == "auto-2")
            .expect("auto-2 row");
        assert_eq!(
            auto_two.launch_request_id.as_deref(),
            Some(launch_id.as_str())
        );
        assert!(auto_two.worker_type.is_none());
        assert!(auto_two.sandbox_provider.is_none());
        assert_eq!(auto_two.runtime_version.as_deref(), Some("v2"));

        // Manual poll on the same worker id cannot erase launch attribution.
        let manual_key_id = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        store
            .create_environment_key(&ws, &env, &manual_key_id, "test:manual")
            .await
            .expect("manual key");
        let manual_attribution = WorkerPollAttribution {
            environment_key_id: Some(&manual_key_id),
            ..WorkerPollAttribution::default()
        };
        poll_attributed(&store, &ws, &env, Some("auto-1"), &manual_attribution)
            .await
            .expect("manual poll same worker");
        let (attributed_launch, worker_type): (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT launch_request_id, worker_type FROM environment_work_workers \
             WHERE workspace_id = $1 AND environment_id = $2 AND worker_id = 'auto-1'",
        )
        .bind(&ws)
        .bind(&env)
        .fetch_one(store.pool())
        .await
        .expect("worker row");
        assert_eq!(attributed_launch.as_deref(), Some(launch_id.as_str()));
        assert_eq!(worker_type.as_deref(), Some("managed"));

        // Launch credential poll without worker id records nothing and never marks.
        let (ws_no_worker, env_no_worker) =
            new_workspace_environment(&store, "ws_wl_press_noworker").await;
        put_running(&store, &ws_no_worker, &env_no_worker, "default").await;
        let claimed_no_worker =
            claim_for(&store, &ws_no_worker, &env_no_worker, "launcher-a").await;
        let no_worker_id = claimed_no_worker.launch.launch_request_id.clone();
        let cred_no_worker = issue_credential(
            &store,
            "default",
            &no_worker_id,
            &claimed_no_worker.lease_token,
        )
        .await
        .expect("cred no worker");
        let no_worker_attr = WorkerPollAttribution {
            environment_key_id: Some(&cred_no_worker.credential_id),
            ..WorkerPollAttribution::default()
        };
        poll_attributed(&store, &ws_no_worker, &env_no_worker, None, &no_worker_attr)
            .await
            .expect("poll without worker id");
        let no_worker_view = status(&store, &ws_no_worker, &env_no_worker).await;
        assert_eq!(
            no_worker_view.launch.as_ref().expect("launch").state,
            WorkerLaunchState::Provisioning
        );
        assert!(no_worker_view.workers.observed.is_empty());

        // Manual poll never marks an auto launch online nor resets its crash counter.
        let (ws_manual, env_manual) = new_workspace_environment(&store, "ws_wl_press_manual").await;
        put_running(&store, &ws_manual, &env_manual, "default").await;
        let manual_claim = claim_for(&store, &ws_manual, &env_manual, "launcher-a").await;
        let manual_launch_id = manual_claim.launch.launch_request_id.clone();
        report_full(
            &store,
            "default",
            &manual_launch_id,
            &manual_claim.lease_token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("boot_failure"),
            Some("boot"),
        )
        .await
        .expect("failure");
        let manual_worker_key = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        store
            .create_environment_key(&ws_manual, &env_manual, &manual_worker_key, "test:manual")
            .await
            .expect("manual key");
        let manual_worker_attr = WorkerPollAttribution {
            environment_key_id: Some(&manual_worker_key),
            ..WorkerPollAttribution::default()
        };
        poll_attributed(
            &store,
            &ws_manual,
            &env_manual,
            Some("manual-1"),
            &manual_worker_attr,
        )
        .await
        .expect("manual poll");
        let manual_view = status(&store, &ws_manual, &env_manual).await;
        let manual_launch = manual_view.launch.as_ref().expect("launch");
        assert_eq!(manual_launch.state, WorkerLaunchState::Provisioning);
        assert_eq!(manual_launch.consecutive_failures, 1);
        assert!(manual_launch.first_online_at.is_none());
        assert!(!manual_view.workers.auto_online);
        let manual_observed: Vec<_> = manual_view
            .workers
            .observed
            .iter()
            .filter(|worker| worker.worker_id == "manual-1")
            .collect();
        assert_eq!(manual_observed.len(), 1);
        assert_eq!(manual_observed[0].source, ObservedWorkerSource::Manual);
        assert!(manual_observed[0].launch_request_id.is_none());

        // A stale launch credential on a stopped launch leaves it stopped.
        put_desired(
            &store,
            &ws_no_worker,
            &env_no_worker,
            WorkerDesiredState::Stopped,
            Some("default"),
            &admission(),
        )
        .await
        .expect("stop desired");
        assert!(
            store
                .authenticate_environment_key(&cred_no_worker.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        poll_attributed(
            &store,
            &ws_no_worker,
            &env_no_worker,
            Some("stale-worker"),
            &no_worker_attr,
        )
        .await
        .expect("stale poll");
        let stopped_view = status(&store, &ws_no_worker, &env_no_worker).await;
        assert_eq!(
            stopped_view.launch.as_ref().expect("stopped").state,
            WorkerLaunchState::Stopped
        );
    })
    .await;
}

#[tokio::test]
async fn failed_launch_presence_revives_to_online_and_unleased() {
    with_store("runtide_wl_revival", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_revival").await;
        let launch_id = failed_launch_with_worker(&store, &ws, &env).await;
        let failed = status_launch(&store, &ws, &env).await.expect("failed");
        assert!(failed.cleanup_required);
        assert!(!failed.credential_active);
        assert!(failed.finished_at.is_some());
        let generation_before = failed.lease_generation;
        let key_id = activate_launch_key(&store, &launch_id).await;
        let attribution = WorkerPollAttribution {
            environment_key_id: Some(&key_id),
            ..WorkerPollAttribution::default()
        };
        poll_attributed(&store, &ws, &env, Some("revived-worker"), &attribution)
            .await
            .expect("reviving poll");
        let revived = status(&store, &ws, &env).await;
        let launch = revived.launch.as_ref().expect("launch");
        assert_eq!(launch.state, WorkerLaunchState::Online);
        assert_eq!(launch.terminal_reason, None);
        assert_eq!(launch.finished_at, None);
        assert!(!launch.cleanup_required);
        assert_eq!(launch.consecutive_failures, 0);
        assert_eq!(launch.attempt_count, 5);
        assert!(launch.lease_owner.is_none());
        assert!(launch.lease_expires_at.is_none());
        assert_eq!(launch.lease_generation, generation_before + 1);
        assert!(launch.first_online_at.is_some());
        assert!(launch.credential_active);
        assert!(!launch.waiting_for_cleanup);
        assert!(revived.workers.auto_online);

        let reclaimed = claim_for(&store, &ws, &env, "launcher-b").await;
        assert_eq!(reclaimed.launch.launch_request_id, launch_id);
        assert_eq!(reclaimed.launch.state, WorkerLaunchState::Online);
        assert!(!reclaimed.cleanup_only);
        assert_eq!(reclaimed.launch.lease_generation, generation_before + 2);
    })
    .await;
}

#[tokio::test]
async fn revival_versus_cleanup_holder_both_orders() {
    with_store("runtide_wl_revival_race", |store| async move {
        // Order A: presence revival wins first, fencing the cleanup holder.
        let (ws_a, env_a) = new_workspace_environment(&store, "ws_wl_rev_a").await;
        let launch_a = failed_launch_with_worker(&store, &ws_a, &env_a).await;
        let cleanup_claim = claim_for(&store, &ws_a, &env_a, "launcher-cleanup").await;
        assert!(cleanup_claim.cleanup_only);
        assert_eq!(cleanup_claim.launch.launch_request_id, launch_a);
        let key_a = activate_launch_key(&store, &launch_a).await;
        let attr_a = WorkerPollAttribution {
            environment_key_id: Some(&key_a),
            ..WorkerPollAttribution::default()
        };
        poll_attributed(&store, &ws_a, &env_a, Some("revive-a"), &attr_a)
            .await
            .expect("poll first");
        let fenced_stopped = report_event(
            &store,
            "default",
            &launch_a,
            &cleanup_claim.lease_token,
            LauncherReportEvent::Stopped,
        )
        .await;
        assert!(matches!(
            fenced_stopped,
            Err(StoreError::ConflictCoded {
                code: "launch_lease_lost",
                ..
            })
        ));
        let fenced_progress = report_event(
            &store,
            "default",
            &launch_a,
            &cleanup_claim.lease_token,
            LauncherReportEvent::Progress,
        )
        .await;
        assert!(matches!(
            fenced_progress,
            Err(StoreError::ConflictCoded {
                code: "launch_lease_lost",
                ..
            })
        ));
        let view_a = status(&store, &ws_a, &env_a).await;
        let launch_view_a = view_a.launch.as_ref().expect("launch");
        assert_eq!(launch_view_a.state, WorkerLaunchState::Online);
        assert!(launch_view_a.lease_owner.is_none());
        assert!(!launch_view_a.cleanup_required);
        assert_eq!(
            audit_count(&store, &ws_a, "worker_launch.cleanup_completed").await,
            0
        );

        // Order B: cleanup holder keeps the row lock; poll skips, holder confirms
        // cleanup, and the following poll revives the launch.
        let (ws_b, env_b) = new_workspace_environment(&store, "ws_wl_rev_b").await;
        let launch_b = failed_launch_with_worker(&store, &ws_b, &env_b).await;
        let cleanup_b = claim_for(&store, &ws_b, &env_b, "launcher-cleanup").await;
        assert!(cleanup_b.cleanup_only);
        let key_b = activate_launch_key(&store, &launch_b).await;
        let attr_b = WorkerPollAttribution {
            environment_key_id: Some(&key_b),
            ..WorkerPollAttribution::default()
        };
        let mut holder_tx = store.begin_launcher_tx("default").await.expect("holder tx");
        sqlx::query("SELECT id FROM environment_worker_launches WHERE id = $1 FOR UPDATE")
            .bind(&launch_b)
            .fetch_one(&mut *holder_tx)
            .await
            .expect("holder row lock");
        poll_attributed(&store, &ws_b, &env_b, Some("revive-b"), &attr_b)
            .await
            .expect("poll while holder locks");
        let still_failed = status_launch(&store, &ws_b, &env_b)
            .await
            .expect("still failed");
        assert_eq!(still_failed.state, WorkerLaunchState::Failed);
        assert!(still_failed.cleanup_required);
        holder_tx.rollback().await.expect("release holder lock");
        let confirmed = report_event(
            &store,
            "default",
            &launch_b,
            &cleanup_b.lease_token,
            LauncherReportEvent::Stopped,
        )
        .await
        .expect("cleanup confirmation");
        assert_eq!(confirmed.launch.state, WorkerLaunchState::Failed);
        assert!(!confirmed.launch.cleanup_required);
        assert!(confirmed.launch.lease_owner.is_none());
        assert_eq!(confirmed.launch.attempt_count, 5);
        assert_eq!(confirmed.launch.consecutive_failures, 5);
        assert_eq!(
            confirmed.launch.last_error_code.as_deref(),
            Some("process_exit")
        );
        poll_attributed(&store, &ws_b, &env_b, Some("revive-b-again"), &attr_b)
            .await
            .expect("reviving poll");
        let revived_b = status(&store, &ws_b, &env_b).await;
        let launch_b_view = revived_b.launch.as_ref().expect("launch");
        assert_eq!(launch_b_view.state, WorkerLaunchState::Online);
        assert!(launch_b_view.lease_owner.is_none());
        assert!(!launch_b_view.cleanup_required);
        assert_eq!(
            audit_count(&store, &ws_b, "worker_launch.cleanup_completed").await,
            1
        );
    })
    .await;
}

#[tokio::test]
async fn presence_expiry_sweep_transitions_threshold_and_batch_bound() {
    with_store("runtide_wl_sweep", |store| async move {
        let mut envs = Vec::new();
        for index in 0..3 {
            let (ws, env) =
                new_workspace_environment(&store, &format!("ws_wl_sweep_{index}")).await;
            put_running(&store, &ws, &env, "default").await;
            let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
            let launch_id = claimed.launch.launch_request_id.clone();
            report_full(
                &store,
                "default",
                &launch_id,
                &claimed.lease_token,
                LauncherReportEvent::WorkerStarted,
                Some("worker-sweep"),
                Some("provider-sweep"),
                None,
                None,
            )
            .await
            .expect("started");
            let issued = issue_credential(&store, "default", &launch_id, &claimed.lease_token)
                .await
                .expect("credential");
            let attribution = WorkerPollAttribution {
                environment_key_id: Some(&issued.credential_id),
                ..WorkerPollAttribution::default()
            };
            poll_attributed(&store, &ws, &env, Some("worker-sweep"), &attribution)
                .await
                .expect("poll");
            envs.push((ws, env, launch_id, issued.environment_key));
        }
        // Backdate presence for envs 0 and 1; keep env 2 fresh.
        for (ws, env, _, _) in &envs[..2] {
            sqlx::query(
                "UPDATE environment_work_workers \
                 SET last_polled_at = now() - interval '2 hours' \
                 WHERE workspace_id = $1 AND environment_id = $2",
            )
            .bind(ws)
            .bind(env)
            .execute(store.pool())
            .await
            .expect("backdate presence");
        }
        let stale_view = status(&store, &envs[0].0, &envs[0].1).await;
        assert!(!stale_view.launch.as_ref().expect("launch").presence_fresh);
        let fresh_view = status(&store, &envs[2].0, &envs[2].1).await;
        assert!(fresh_view.launch.as_ref().expect("launch").presence_fresh);

        let first = sweep(&store, 5, PRESENCE_TIMEOUT_SECONDS, 1).await;
        assert_eq!(first.expired, 1);
        assert_eq!(first.failed, 0);
        let second = sweep(&store, 5, PRESENCE_TIMEOUT_SECONDS, 1).await;
        assert_eq!(second.expired, 1);
        assert_eq!(second.failed, 0);
        for (ws, env, _, _) in envs.iter().take(2) {
            let view = status_launch(&store, ws, env).await.expect("launch");
            assert_eq!(view.state, WorkerLaunchState::Provisioning);
            assert_eq!(view.attempt_count, 0);
            assert!(view.first_online_at.is_some());
        }
        let untouched = status_launch(&store, &envs[2].0, &envs[2].1)
            .await
            .expect("launch");
        assert_eq!(untouched.state, WorkerLaunchState::Online);

        // Third environment reaches the failure threshold on stale presence.
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET consecutive_failures = 5 WHERE id = $1",
        )
        .bind(&envs[2].2)
        .execute(store.pool())
        .await
        .expect("set failures");
        sqlx::query(
            "UPDATE environment_work_workers \
             SET last_polled_at = now() - interval '2 hours' \
             WHERE workspace_id = $1 AND environment_id = $2",
        )
        .bind(&envs[2].0)
        .bind(&envs[2].1)
        .execute(store.pool())
        .await
        .expect("backdate presence");
        let failed_sweep = sweep(&store, 5, PRESENCE_TIMEOUT_SECONDS, 10).await;
        assert_eq!(failed_sweep.failed, 1);
        let failed_view = status(&store, &envs[2].0, &envs[2].1).await;
        let launch = failed_view.launch.as_ref().expect("failed launch");
        assert_eq!(launch.state, WorkerLaunchState::Failed);
        assert_eq!(
            launch.terminal_reason,
            Some(LaunchTerminalReason::FailureThreshold)
        );
        assert!(launch.cleanup_required);
        assert!(launch.lease_owner.is_none());
        assert!(!launch.credential_active);
        assert!(
            store
                .authenticate_environment_key(&envs[2].3)
                .await
                .expect("auth")
                .is_none()
        );
        assert_eq!(
            audit_count(&store, &envs[2].0, "worker_launch.failed").await,
            1
        );
    })
    .await;
}

#[tokio::test]
async fn failed_cleanup_report_blocks_replacement_until_confirmed() {
    with_store("runtide_wl_cleanup", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_cleanup").await;
        let launch_id = failed_launch_with_worker(&store, &ws, &env).await;
        let replacement = retry(&store, &ws, &env).await.expect("retry");
        assert_eq!(
            replacement.blocked_by_launch_id.as_deref(),
            Some(launch_id.as_str())
        );
        let waiting = status(&store, &ws, &env).await;
        let launch = waiting.launch.as_ref().expect("replacement");
        assert_eq!(launch.launch_request_id, replacement.launch_request_id);
        assert!(launch.waiting_for_cleanup);
        assert_eq!(waiting.revision, 1);

        let cleanup = claim(&store, "default", "launcher-cleanup", 4, 32).await;
        let cleanup_only: Vec<_> = cleanup
            .launches
            .iter()
            .filter(|item| item.cleanup_only)
            .map(|item| item.launch.launch_request_id.clone())
            .collect();
        assert!(cleanup_only.contains(&launch_id));
        assert!(
            cleanup
                .launches
                .iter()
                .all(|item| item.launch.launch_request_id != replacement.launch_request_id)
        );
        let cleanup_claim = cleanup
            .launches
            .iter()
            .find(|item| item.launch.launch_request_id == launch_id)
            .expect("cleanup claim");
        assert_eq!(cleanup_claim.launch.state, WorkerLaunchState::Failed);

        let started = report_event(
            &store,
            "default",
            &launch_id,
            &cleanup_claim.lease_token,
            LauncherReportEvent::WorkerStarted,
        )
        .await;
        assert!(matches!(
            started,
            Err(StoreError::ConflictCoded {
                code: "launch_not_claimable",
                ..
            })
        ));
        let confirmed = report_event(
            &store,
            "default",
            &launch_id,
            &cleanup_claim.lease_token,
            LauncherReportEvent::Stopped,
        )
        .await
        .expect("cleanup confirmed");
        assert_eq!(confirmed.launch.state, WorkerLaunchState::Failed);
        assert_eq!(
            confirmed.launch.terminal_reason,
            Some(LaunchTerminalReason::FailureThreshold)
        );
        assert_eq!(confirmed.launch.attempt_count, 5);
        assert_eq!(confirmed.launch.consecutive_failures, 5);
        assert_eq!(
            confirmed.launch.last_error_code.as_deref(),
            Some("process_exit")
        );
        assert_eq!(
            confirmed.launch.last_error_message.as_deref(),
            Some("worker exited")
        );
        assert!(!confirmed.launch.cleanup_required);
        assert!(confirmed.launch.lease_owner.is_none());
        assert!(confirmed.launch.next_attempt_at.is_none());
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.cleanup_completed").await,
            1
        );
        let waiting_now = status(&store, &ws, &env).await;
        assert!(
            !waiting_now
                .launch
                .as_ref()
                .expect("replacement")
                .waiting_for_cleanup
        );
        let next = claim(&store, "default", "launcher-next", 4, 32).await;
        let next_claim = next
            .launches
            .iter()
            .find(|item| item.launch.launch_request_id == replacement.launch_request_id)
            .expect("replacement claimable");
        assert!(!next_claim.cleanup_only);
        assert_eq!(next_claim.launch.state, WorkerLaunchState::Provisioning);
        let second_cleanup = claim(&store, "default", "launcher-cleanup-2", 4, 32).await;
        assert!(
            second_cleanup
                .launches
                .iter()
                .all(|item| item.launch.launch_request_id != launch_id)
        );

        // A failed launch that never started a worker is not blocked.
        let (ws2, env2) = new_workspace_environment(&store, "ws_wl_cleanup_plain").await;
        put_running(&store, &ws2, &env2, "default").await;
        let claimed2 = claim_for(&store, &ws2, &env2, "launcher-a").await;
        for _ in 0..5 {
            report_full(
                &store,
                "default",
                &claimed2.launch.launch_request_id,
                &claimed2.lease_token,
                LauncherReportEvent::WorkerFailed,
                None,
                None,
                Some("boot_failure"),
                Some("boot"),
            )
            .await
            .expect("failure");
        }
        let plain_failed = status_launch(&store, &ws2, &env2)
            .await
            .expect("failed plain");
        assert!(!plain_failed.cleanup_required);
        let plain_retry = retry(&store, &ws2, &env2).await.expect("retry plain");
        assert!(plain_retry.blocked_by_launch_id.is_none());
        let plain_claim = claim_for(&store, &ws2, &env2, "launcher-b").await;
        assert_eq!(
            plain_claim.launch.launch_request_id,
            plain_retry.launch_request_id
        );
        assert!(!plain_claim.cleanup_only);
    })
    .await;
}

#[tokio::test]
async fn manual_and_auto_workers_coexist_and_manual_claims_work() {
    with_store("runtide_wl_coexist", |store| async move {
        let ws = new_workspace(&store, "ws_wl_coexist").await;
        let (agent_id, env) = super::super::seed_agent_and_environment(&store, &ws).await;
        let session_id = super::super::create_session(&store, &ws, &agent_id, &env).await;
        let manual_poll = store
            .poll_environment_work(&ws, &env, Some("manual-1"), 5000)
            .await
            .expect("manual poll");
        let (work, _secret) = manual_poll.expect("manual worker claims queued work");
        assert_eq!(work.data_id, session_id);

        put_running(&store, &ws, &env, "default").await;
        let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
        let launch_id = claimed.launch.launch_request_id.clone();
        let token = claimed.lease_token.clone();
        let issued = issue_credential(&store, "default", &launch_id, &token)
            .await
            .expect("credential");
        let auto_attr = WorkerPollAttribution {
            environment_key_id: Some(&issued.credential_id),
            ..WorkerPollAttribution::default()
        };
        poll_attributed(&store, &ws, &env, Some("auto-1"), &auto_attr)
            .await
            .expect("auto poll");
        let reclaimed = claim_for(&store, &ws, &env, "launcher-fail").await;
        for _ in 0..5 {
            report_full(
                &store,
                "default",
                &launch_id,
                &reclaimed.lease_token,
                LauncherReportEvent::WorkerFailed,
                None,
                None,
                Some("process_exit"),
                Some("exit"),
            )
            .await
            .expect("auto failure");
        }
        let _ = token;
        store
            .ack_environment_work(&ws, &env, &work.id, Some("manual-1"))
            .await
            .expect("ack manual work");
        let heartbeat = store
            .heartbeat_environment_work(&ws, &env, &work.id, None, None, None)
            .await;
        assert!(heartbeat.is_ok(), "heartbeat still works: {heartbeat:?}");
        let view = status(&store, &ws, &env).await;
        let launch = view.launch.as_ref().expect("launch");
        assert_eq!(launch.state, WorkerLaunchState::Failed);
        assert!(!view.workers.auto_online);
        assert_eq!(view.workers.total, 2);
        assert_eq!(view.workers.active, 2);
        let manual = view
            .workers
            .observed
            .iter()
            .find(|worker| worker.worker_id == "manual-1")
            .expect("manual observed");
        assert_eq!(manual.source, ObservedWorkerSource::Manual);
        assert!(manual.launch_request_id.is_none());
        let auto = view
            .workers
            .observed
            .iter()
            .find(|worker| worker.worker_id == "auto-1")
            .expect("auto observed");
        assert_eq!(auto.source, ObservedWorkerSource::Auto);

        // A manual worker can still claim a new queued work item while auto failed.
        super::super::create_session(&store, &ws, &agent_id, &env).await;
        let manual_poll_again = store
            .poll_environment_work(&ws, &env, Some("manual-1"), 5000)
            .await
            .expect("manual poll again");
        assert!(manual_poll_again.is_some());
    })
    .await;
}
