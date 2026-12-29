// SPDX-License-Identifier: Apache-2.0

use ma_domain::{LaunchTerminalReason, LauncherReportEvent, WorkerDesiredState, WorkerLaunchState};
use ma_store::StoreError;

use super::presence::failed_launch_with_worker;
use super::*;

#[tokio::test]
async fn environment_archive_gates_revokes_and_delete_cascades() {
    with_store("runtide_wl_env_archive", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_env_arch").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
        let launch_id = claimed.launch.launch_request_id.clone();
        let issued = issue_credential(&store, "default", &launch_id, &claimed.lease_token)
            .await
            .expect("credential");
        let manual_key_id = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        let manual = store
            .create_environment_key(&ws, &env, &manual_key_id, "test:manual")
            .await
            .expect("manual environment key");
        assert!(
            store
                .authenticate_environment_key(&manual.key)
                .await
                .expect("auth")
                .is_some()
        );

        store
            .archive_environment(&ws, &env, "test:archive")
            .await
            .expect("archive environment");
        let view = status(&store, &ws, &env).await;
        assert_eq!(view.state_gate, "environment_archived");
        assert_eq!(view.effective_state, WorkerDesiredState::Stopped);
        let launch = view.launch.as_ref().expect("launch");
        assert_eq!(launch.state, WorkerLaunchState::Stopped);
        assert_eq!(
            launch.terminal_reason,
            Some(LaunchTerminalReason::EnvironmentArchived)
        );
        assert!(!launch.cleanup_required);
        assert!(launch.lease_owner.is_none());
        assert!(!launch.credential_active);
        assert!(
            store
                .authenticate_environment_key(&issued.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        assert!(
            store
                .authenticate_environment_key(&manual.key)
                .await
                .expect("auth")
                .is_none()
        );
        let listed = store
            .list_environment_keys(&ws, &env)
            .await
            .expect("list environment keys");
        let manual_row = listed
            .iter()
            .find(|row| row.id == manual_key_id)
            .expect("manual key row");
        assert!(manual_row.revoked_at.is_some());
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.credential_revoked").await,
            2
        );
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.stopped").await,
            1
        );
        let claimed_after_archive = claim(&store, "default", "launcher-b", 4, 32).await;
        assert!(claimed_after_archive.launches.is_empty());
        let gated_put = put_desired(
            &store,
            &ws,
            &env,
            WorkerDesiredState::Running,
            Some("default"),
            &admission(),
        )
        .await;
        assert!(matches!(
            gated_put,
            Err(StoreError::ConflictCoded {
                code: "environment_archived",
                ..
            })
        ));
        // Re-archive is idempotent for worker-launch state.
        store
            .archive_environment(&ws, &env, "test:archive-again")
            .await
            .expect("re-archive");
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.stopped").await,
            1
        );
        let after_rearchive = status_launch(&store, &ws, &env).await.expect("launch");
        assert_eq!(after_rearchive.state, WorkerLaunchState::Stopped);

        // An archived launch with a started worker stays collectable as cleanup-only.
        let (ws_cleanup, env_cleanup) =
            new_workspace_environment(&store, "ws_wl_env_arch_cleanup").await;
        put_running(&store, &ws_cleanup, &env_cleanup, "default").await;
        let claimed_cleanup = claim_for(&store, &ws_cleanup, &env_cleanup, "launcher-a").await;
        report_full(
            &store,
            "default",
            &claimed_cleanup.launch.launch_request_id,
            &claimed_cleanup.lease_token,
            LauncherReportEvent::WorkerStarted,
            Some("worker-arch"),
            Some("provider-arch"),
            None,
            None,
        )
        .await
        .expect("started");
        store
            .archive_environment(&ws_cleanup, &env_cleanup, "test:archive")
            .await
            .expect("archive cleanup env");
        let cleanup_claim = claim(&store, "default", "launcher-cleanup", 4, 32).await;
        let archived_cleanup = cleanup_claim
            .launches
            .iter()
            .find(|item| item.launch.launch_request_id == claimed_cleanup.launch.launch_request_id)
            .expect("archived cleanup row claimable");
        assert!(archived_cleanup.cleanup_only);
        assert_eq!(archived_cleanup.launch.state, WorkerLaunchState::Stopped);
        assert!(archived_cleanup.launch.cleanup_required);

        // Environment delete cascades desired, launch, credential, and presence rows.
        let (ws_del, env_del) = new_workspace_environment(&store, "ws_wl_env_delete").await;
        put_running(&store, &ws_del, &env_del, "default").await;
        let deleted_claim = claim_for(&store, &ws_del, &env_del, "launcher-a").await;
        let _ = issue_credential(
            &store,
            "default",
            &deleted_claim.launch.launch_request_id,
            &deleted_claim.lease_token,
        )
        .await
        .expect("delete credential");
        let manual_delete_id = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        let _ = store
            .create_environment_key(&ws_del, &env_del, &manual_delete_id, "test:manual")
            .await
            .expect("delete manual credential");
        let _ = store
            .poll_environment_work(&ws_del, &env_del, Some("delete-worker"), 5000)
            .await
            .expect("presence row");
        store
            .delete_environment(&ws_del, &env_del, "test:delete")
            .await
            .expect("delete environment");
        let (desired, launches, keys, workers): (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT \
                 (SELECT count(*) FROM environment_worker_desired_state WHERE environment_id = $1), \
                 (SELECT count(*) FROM environment_worker_launches WHERE environment_id = $1), \
                 (SELECT count(*) FROM environment_keys WHERE environment_id = $1), \
                 (SELECT count(*) FROM environment_work_workers WHERE environment_id = $1)",
        )
        .bind(&env_del)
        .fetch_one(store.pool())
        .await
        .expect("cascade counts");
        assert_eq!((desired, launches, keys, workers), (0, 0, 0, 0));
    })
    .await;
}

#[tokio::test]
async fn workspace_archive_gates_every_row_and_terminalizes_current_launches() {
    with_store("runtide_wl_ws_archive", |store| async move {
        let ws = new_workspace(&store, "ws_wl_ws_arch").await;
        let env1 = new_environment(&store, &ws).await;
        let env2 = new_environment(&store, &ws).await;
        put_running(&store, &ws, &env1, "default").await;
        put_running(&store, &ws, &env2, "default").await;
        let claimed = claim_for(&store, &ws, &env1, "launcher-a").await;
        let launch1 = claimed.launch.launch_request_id.clone();
        let issued = issue_credential(&store, "default", &launch1, &claimed.lease_token)
            .await
            .expect("credential");
        let manual_env2_id = format!("envkey_{}", uuid::Uuid::now_v7().simple());
        let manual_env2 = store
            .create_environment_key(&ws, &env2, &manual_env2_id, "test:manual")
            .await
            .expect("manual environment key");

        store
            .archive_workspace(&ws, "test:archive")
            .await
            .expect("archive workspace");
        for (env, expected_state) in [
            (&env1, WorkerLaunchState::Stopped),
            (&env2, WorkerLaunchState::Stopped),
        ] {
            let view = status(&store, &ws, env).await;
            assert_eq!(view.state_gate, "workspace_archived");
            assert_eq!(view.effective_state, WorkerDesiredState::Stopped);
            assert_eq!(view.launch.as_ref().expect("launch").state, expected_state);
            assert_eq!(
                view.launch.as_ref().expect("launch").terminal_reason,
                Some(LaunchTerminalReason::WorkspaceArchived)
            );
        }
        assert!(
            store
                .authenticate_environment_key(&issued.environment_key)
                .await
                .expect("auth")
                .is_none()
        );
        assert!(
            store
                .authenticate_environment_key(&manual_env2.key)
                .await
                .expect("auth")
                .is_none()
        );
        assert_eq!(audit_count(&store, &ws, "worker_launch.stopped").await, 2);
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.credential_revoked").await,
            2
        );
        let claimed_after = claim(&store, "default", "launcher-b", 4, 32).await;
        assert!(claimed_after.launches.is_empty());
        let gated = put_desired(
            &store,
            &ws,
            &env1,
            WorkerDesiredState::Running,
            Some("default"),
            &admission(),
        )
        .await;
        assert!(matches!(
            gated,
            Err(StoreError::ForbiddenCoded {
                code: "workspace_archived",
                ..
            })
        ));
        let repeated = store.archive_workspace(&ws, "test:repeat").await;
        assert!(matches!(
            repeated,
            Err(StoreError::ForbiddenCoded {
                code: "workspace_archived",
                ..
            })
        ));
        assert_eq!(audit_count(&store, &ws, "worker_launch.stopped").await, 2);
    })
    .await;
}

#[tokio::test]
async fn retention_deletes_launch_history_revoked_credentials_rate_windows_and_unblocks() {
    with_store("runtide_wl_retention", |store| async move {
        // Old and recent non-current terminal launches with revoked credentials.
        let ws = new_workspace(&store, "ws_wl_retention").await;
        let env_old = new_environment(&store, &ws).await;
        put_running(&store, &ws, &env_old, "default").await;
        let claimed = claim_for(&store, &ws, &env_old, "launcher-a").await;
        let old_launch = claimed.launch.launch_request_id.clone();
        let issued = issue_credential(&store, "default", &old_launch, &claimed.lease_token)
            .await
            .expect("credential");
        put_running(&store, &ws, &env_old, "docker").await;
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET finished_at = now() - interval '40 days' WHERE id = $1",
        )
        .bind(&old_launch)
        .execute(store.pool())
        .await
        .expect("backdate old launch");
        sqlx::query(
            "UPDATE environment_keys SET revoked_at = now() - interval '40 days' WHERE id = $1",
        )
        .bind(&issued.credential_id)
        .execute(store.pool())
        .await
        .expect("backdate old credential");

        let env_recent = new_environment(&store, &ws).await;
        put_running(&store, &ws, &env_recent, "default").await;
        let recent_claimed = claim_for(&store, &ws, &env_recent, "launcher-a").await;
        let recent_launch = recent_claimed.launch.launch_request_id.clone();
        put_running(&store, &ws, &env_recent, "docker").await;
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET finished_at = now() - interval '10 days' WHERE id = $1",
        )
        .bind(&recent_launch)
        .execute(store.pool())
        .await
        .expect("backdate recent launch");

        // Blocked replacement is released when the blocking failed row is deleted.
        let env_blocked = new_environment(&store, &ws).await;
        let blocking_launch = failed_launch_with_worker(&store, &ws, &env_blocked).await;
        let replacement = retry(&store, &ws, &env_blocked).await.expect("retry");
        assert_eq!(
            replacement.blocked_by_launch_id.as_deref(),
            Some(blocking_launch.as_str())
        );
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET finished_at = now() - interval '40 days' WHERE id = $1",
        )
        .bind(&blocking_launch)
        .execute(store.pool())
        .await
        .expect("backdate blocking failed launch");

        // Expired and fresh churn lane windows.
        store
            .check_worker_launch_rate_limit(&ws, 5)
            .await
            .expect("rate lane");
        sqlx::query(
            "UPDATE workspace_rate_lane_windows \
             SET window_start = now() - interval '2 days' WHERE workspace_id = $1",
        )
        .bind(&ws)
        .execute(store.pool())
        .await
        .expect("backdate rate lane");

        // Idle worker presence row past the 7-day window.
        let _ = store
            .poll_environment_work(&ws, &env_old, Some("idle-worker"), 5000)
            .await
            .expect("presence");
        sqlx::query(
            "UPDATE environment_work_workers \
             SET last_polled_at = now() - interval '10 days' \
             WHERE workspace_id = $1 AND environment_id = $2",
        )
        .bind(&ws)
        .bind(&env_old)
        .execute(store.pool())
        .await
        .expect("backdate worker");

        // Bounded oldest-first: batch limit 1 deletes one launch per sweep.
        let first = store
            .sweep_retention(1)
            .await
            .expect("first retention sweep");
        assert_eq!(first.worker_launches_deleted, 1);
        assert_eq!(first.worker_launch_credentials_deleted, 1);
        assert_eq!(first.worker_rate_lane_windows_deleted, 1);
        assert_eq!(first.work_workers_deleted, 1);
        let second = store
            .sweep_retention(100)
            .await
            .expect("second retention sweep");
        assert_eq!(second.worker_launches_deleted, 1);
        assert_eq!(second.worker_launch_credentials_deleted, 0);
        assert_eq!(second.worker_rate_lane_windows_deleted, 0);

        let old_exists = row_count(
            &store,
            "SELECT count(*) FROM environment_worker_launches WHERE id = $1",
            &old_launch,
        )
        .await;
        let recent_exists = row_count(
            &store,
            "SELECT count(*) FROM environment_worker_launches WHERE id = $1",
            &recent_launch,
        )
        .await;
        let blocking_exists = row_count(
            &store,
            "SELECT count(*) FROM environment_worker_launches WHERE id = $1",
            &blocking_launch,
        )
        .await;
        assert_eq!((old_exists, recent_exists, blocking_exists), (0, 1, 0));
        let credential_exists = row_count(
            &store,
            "SELECT count(*) FROM environment_keys WHERE id = $1",
            &issued.credential_id,
        )
        .await;
        assert_eq!(credential_exists, 0);
        let worker_exists = row_count(
            &store,
            "SELECT count(*) FROM environment_work_workers \
             WHERE workspace_id = $1 AND worker_id = 'idle-worker'",
            &ws,
        )
        .await;
        assert_eq!(worker_exists, 0);
        let released = status_launch(&store, &ws, &env_blocked)
            .await
            .expect("replacement");
        assert!(released.blocked_by_launch_id.is_none());
        assert!(!released.waiting_for_cleanup);
        let replacement_claim = claim_for(&store, &ws, &env_blocked, "launcher-b").await;
        assert_eq!(
            replacement_claim.launch.launch_request_id,
            replacement.launch_request_id
        );
    })
    .await;
}

#[tokio::test]
async fn worker_launch_stats_count_current_rows_and_stuck_windows() {
    with_store("runtide_wl_stats", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_stats").await;
        put_running(&store, &ws, &env, "default").await;
        put_running(&store, &ws, &env, "other-profile").await;
        let stats = store
            .worker_launch_stats("default", 60)
            .await
            .expect("stats");
        assert_eq!(stats.counts.requested, 1);
        assert_eq!(
            stats.counts.stopped, 0,
            "superseded non-current rows are excluded"
        );
        assert_eq!(stats.stuck_requested, 0);
        assert_eq!(stats.stuck_cleanup, 0);

        let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
        assert_eq!(claimed.previous_state, WorkerLaunchState::Requested);
        let stats = store
            .worker_launch_stats("default", 60)
            .await
            .expect("stats");
        assert_eq!(stats.counts.requested, 0);
        assert_eq!(stats.counts.provisioning, 1);
        assert_eq!(stats.counts.stopped, 0);

        let launch_id = claimed.launch.launch_request_id.clone();
        let failed = report_full(
            &store,
            "default",
            &launch_id,
            &claimed.lease_token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("process_exit"),
            Some("worker exited with status 1"),
        )
        .await
        .expect("non-terminal failure");
        assert_eq!(failed.previous_state, WorkerLaunchState::Provisioning);
        assert_eq!(failed.launch.state, WorkerLaunchState::Provisioning);
        let expected_backoff = backoff().delay_ms(&launch_id, 1);
        assert_eq!(failed.backoff_ms, Some(expected_backoff));

        let terminal = report_event(
            &store,
            "default",
            &launch_id,
            &claimed.lease_token,
            LauncherReportEvent::WorkerFailed,
        )
        .await
        .expect("second failure still below threshold");
        assert_eq!(terminal.backoff_ms, Some(backoff().delay_ms(&launch_id, 2)));
        let terminal = report_full(
            &store,
            "default",
            &launch_id,
            &claimed.lease_token,
            LauncherReportEvent::WorkerFailed,
            Some("worker-1"),
            None,
            Some("unknown_profile"),
            None,
        )
        .await
        .expect("terminal failure");
        assert_eq!(terminal.previous_state, WorkerLaunchState::Provisioning);
        assert_eq!(terminal.launch.state, WorkerLaunchState::Failed);
        assert_eq!(terminal.backoff_ms, None);
        assert!(terminal.launch.cleanup_required);

        let (ws2, env2) = new_workspace_environment(&store, "ws_wl_stats_queued").await;
        put_running(&store, &ws2, &env2, "default").await;
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET requested_at = now() - interval '2 minutes' \
             WHERE environment_id = $1 AND state = 'requested'",
        )
        .bind(&env2)
        .execute(store.pool())
        .await
        .expect("backdate requested");
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET finished_at = now() - interval '2 minutes' WHERE id = $1",
        )
        .bind(&launch_id)
        .execute(store.pool())
        .await
        .expect("backdate cleanup");
        let stats = store
            .worker_launch_stats("default", 60)
            .await
            .expect("stats");
        assert_eq!(stats.counts.requested, 1);
        assert_eq!(stats.counts.provisioning, 0);
        assert_eq!(stats.counts.failed, 1);
        assert_eq!(stats.counts.stopped, 0);
        assert_eq!(stats.stuck_requested, 1);
        assert_eq!(stats.stuck_cleanup, 1);
    })
    .await;
}
