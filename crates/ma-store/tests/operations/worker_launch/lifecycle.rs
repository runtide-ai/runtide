// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use ma_domain::{LaunchTerminalReason, LauncherReportEvent, WorkerDesiredState, WorkerLaunchState};
use ma_store::StoreError;
use ma_store::identity::hash_secret;
use ma_store::worker_launch::{
    SetWorkerDesiredState, WorkerLaunchAdmissionConfig, WorkerLaunchSnapshotCursor,
    WorkerLaunchSnapshotQuery,
};
use tokio::sync::Barrier;

use super::*;

#[tokio::test]
async fn desired_state_crud_equivalence_profile_change_and_concurrent_writers() {
    with_store("runtide_wl_desired", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_desired").await;
        let initial = store
            .get_worker_desired_state(&ws, &env, DEFAULT_PROFILE)
            .await
            .expect("desired");
        assert_eq!(initial.revision, 0);
        assert_eq!(initial.desired_state, WorkerDesiredState::Stopped);
        assert_eq!(initial.profile, DEFAULT_PROFILE);
        assert_eq!(initial.state_gate, "active");

        let first = put_running(&store, &ws, &env, DEFAULT_PROFILE).await;
        assert_eq!(first.revision, 1);
        assert_eq!(first.desired_state, WorkerDesiredState::Running);
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.desired_state_update").await,
            1
        );
        assert_eq!(audit_count(&store, &ws, "worker_launch.requested").await, 1);
        let launch = status_launch(&store, &ws, &env).await.expect("launch");
        assert_eq!(launch.state, WorkerLaunchState::Requested);
        assert_eq!(launch.revision, 1);

        let equivalent = put_running(&store, &ws, &env, DEFAULT_PROFILE).await;
        assert_eq!(equivalent.revision, 1);
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.desired_state_update").await,
            1
        );
        assert_eq!(audit_count(&store, &ws, "worker_launch.requested").await, 1);
        assert_eq!(
            row_count(
                &store,
                "SELECT count(*) FROM environment_worker_launches WHERE workspace_id = $1",
                &ws,
            )
            .await,
            1
        );
        assert_eq!(
            row_count(
                &store,
                "SELECT count(*) FROM environment_keys WHERE workspace_id = $1",
                &ws,
            )
            .await,
            0
        );

        let second = put_running(&store, &ws, &env, "docker-python").await;
        assert_eq!(second.revision, 2);
        assert_eq!(second.profile, "docker-python");
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.superseded").await,
            1
        );
        assert_eq!(audit_count(&store, &ws, "worker_launch.requested").await, 2);
        let launches: Vec<(String, String, bool, Option<String>)> = sqlx::query_as(
            "SELECT id, state, is_current, terminal_reason \
             FROM environment_worker_launches WHERE workspace_id = $1 ORDER BY requested_at, id",
        )
        .bind(&ws)
        .fetch_all(store.pool())
        .await
        .expect("launch rows");
        assert_eq!(launches.len(), 2);
        assert_eq!(
            launches
                .iter()
                .filter(|(_, _, current, _)| *current)
                .count(),
            1
        );
        let superseded = launches
            .iter()
            .find(|(_, _, current, _)| !*current)
            .expect("superseded row");
        assert_eq!(superseded.1, "stopped");
        assert_eq!(superseded.3.as_deref(), Some("superseded"));

        // Two racing writers serialize through the admission lock and produce
        // consecutive revisions with exactly one current launch.
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for profile in ["racer-a", "racer-b"] {
            let store = store.clone();
            let ws = ws.clone();
            let env = env.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                let config = WorkerLaunchAdmissionConfig {
                    default_max_active_per_workspace: 8,
                    global_cap: 32,
                    queue_cap: 128,
                };
                barrier.wait().await;
                store
                    .set_worker_desired_state(SetWorkerDesiredState {
                        workspace_id: &ws,
                        environment_id: &env,
                        desired_state: WorkerDesiredState::Running,
                        profile: Some(profile),
                        default_profile: "default",
                        actor: "test:race",
                        principal_id: Some("prin_test"),
                        admission: &config,
                    })
                    .await
                    .map(|view| view.revision)
            }));
        }
        let mut revisions = Vec::new();
        for handle in handles {
            revisions.push(handle.await.expect("join").expect("put"));
        }
        revisions.sort_unstable();
        assert_eq!(revisions, vec![3, 4]);
        let final_state = store
            .get_worker_desired_state(&ws, &env, DEFAULT_PROFILE)
            .await
            .expect("desired final");
        assert_eq!(final_state.revision, 4);
        let current_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_launches \
             WHERE workspace_id = $1 AND is_current",
        )
        .bind(&ws)
        .fetch_one(store.pool())
        .await
        .expect("current count");
        assert_eq!(current_rows, 1);

        let missing = store
            .get_worker_desired_state(&ws, &unique("env_missing"), DEFAULT_PROFILE)
            .await;
        assert!(matches!(missing, Err(StoreError::NotFound)));
        let other_ws = new_workspace(&store, "ws_wl_desired_other").await;
        let config = admission();
        let cross = put_desired(
            &store,
            &other_ws,
            &env,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await;
        assert!(matches!(cross, Err(StoreError::NotFound)));
    })
    .await;
}

#[tokio::test]
async fn claim_lease_reclaim_release_and_stale_token_fencing() {
    with_store("runtide_wl_lifecycle", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_life").await;
        put_running(&store, &ws, &env, "default").await;
        let first = claim(&store, "default", "launcher-a", 4, 32).await;
        assert_eq!(first.launches.len(), 1);
        assert_eq!(audit_count(&store, &ws, "worker_launch.claimed").await, 1);
        let claimed = &first.launches[0];
        assert!(!claimed.cleanup_only);
        assert_eq!(claimed.lease_token.len(), 47);
        assert!(claimed.lease_token.starts_with("ltr_"));
        assert_eq!(claimed.launch.state, WorkerLaunchState::Provisioning);
        assert_eq!(claimed.launch.lease_generation, 1);
        assert_eq!(claimed.launch.lease_owner.as_deref(), Some("launcher-a"));
        let launch_id = claimed.launch.launch_request_id.clone();
        let token = claimed.lease_token.clone();
        let (stored_hash, owner): (Vec<u8>, Option<String>) = sqlx::query_as(
            "SELECT lease_token_hash, lease_owner FROM environment_worker_launches WHERE id = $1",
        )
        .bind(&launch_id)
        .fetch_one(store.pool())
        .await
        .expect("lease row");
        assert_eq!(owner.as_deref(), Some("launcher-a"));
        assert_eq!(stored_hash, hash_secret(&token));
        assert_ne!(stored_hash, token.as_bytes());

        // A live lease is not claimable by another replica.
        let second = claim(&store, "default", "launcher-b", 4, 32).await;
        assert!(second.launches.is_empty());

        // worker_started records attribution; counters stay zero.
        let started = report_full(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::WorkerStarted,
            Some("worker-1"),
            Some("prov-1"),
            None,
            None,
        )
        .await
        .expect("worker_started");
        assert_eq!(started.launch.state, WorkerLaunchState::Provisioning);
        assert_eq!(started.launch.worker_id.as_deref(), Some("worker-1"));
        assert_eq!(started.launch.provider_ref.as_deref(), Some("prov-1"));
        assert!(started.launch.claimed_at.is_some());
        assert_eq!(started.launch.attempt_count, 0);
        assert_eq!(started.launch.consecutive_failures, 0);

        let overlong = "p".repeat(129);
        for (worker_id, provider_ref) in [
            (None, Some(overlong.as_str())),
            (None, Some("bad ref")),
            (Some("bad/id"), None),
        ] {
            let error = report_full(
                &store,
                "default",
                &launch_id,
                &token,
                LauncherReportEvent::Progress,
                worker_id,
                provider_ref,
                None,
                None,
            )
            .await
            .expect_err("invalid report label");
            assert!(
                matches!(
                    error,
                    StoreError::InvalidCoded { code, .. } if code == "launch_event_invalid"
                ),
                "unexpected error: {error:?}"
            );
        }
        let max_provider_ref = "p".repeat(128);
        let progress = report_full(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::Progress,
            Some("worker-1"),
            Some(&max_provider_ref),
            None,
            None,
        )
        .await
        .expect("128-byte provider_ref accepted");
        assert_eq!(
            progress.launch.provider_ref.as_deref(),
            Some(max_provider_ref.as_str())
        );
        assert_eq!(progress.launch.attempt_count, 0);
        assert_eq!(progress.launch.consecutive_failures, 0);

        let released = report_event(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::Release,
        )
        .await
        .expect("release");
        assert_eq!(released.launch.state, WorkerLaunchState::Provisioning);
        assert!(released.launch.lease_owner.is_none());
        assert!(released.launch.lease_expires_at.is_none());
        let released_view = status_launch(&store, &ws, &env).await.expect("status");
        assert!(released_view.lease_owner.is_none());

        let reclaimed = claim(&store, "default", "launcher-b", 4, 32).await;
        assert_eq!(reclaimed.launches.len(), 1);
        let second_claim = &reclaimed.launches[0];
        assert_eq!(second_claim.launch.launch_request_id, launch_id);
        assert_eq!(second_claim.launch.lease_generation, 2);
        assert_eq!(
            second_claim.launch.lease_owner.as_deref(),
            Some("launcher-b")
        );
        assert!(!second_claim.cleanup_only);

        // The stale owner's token is fenced with zero writes.
        let stale = report_full(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("process_exit"),
            Some("stale"),
        )
        .await;
        match stale {
            Err(StoreError::ConflictCoded { code, .. }) => assert_eq!(code, "launch_lease_lost"),
            other => panic!("expected launch_lease_lost, got {other:?}"),
        }
        let after_stale = status_launch(&store, &ws, &env).await.expect("status");
        assert_eq!(after_stale.attempt_count, 0);
        assert_eq!(after_stale.last_error_code, None);
        assert_eq!(after_stale.lease_owner.as_deref(), Some("launcher-b"));

        // Persisted attempt/backoff state survives a lease reclaim.
        let new_token = second_claim.lease_token.clone();
        let failed = report_full(
            &store,
            "default",
            &launch_id,
            &new_token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("process_exit"),
            Some("exited 1"),
        )
        .await
        .expect("failure below threshold");
        assert_eq!(failed.launch.state, WorkerLaunchState::Provisioning);
        assert_eq!(failed.launch.attempt_count, 1);
        assert_eq!(failed.launch.consecutive_failures, 1);
        assert_eq!(
            failed.launch.last_error_code.as_deref(),
            Some("process_exit")
        );
        assert_eq!(
            failed.launch.last_error_message.as_deref(),
            Some("exited 1")
        );
        assert!(failed.launch.next_attempt_at.is_some());
        backdate_lease_expiry(store.pool(), &launch_id).await;
        let blocked_by_backoff = claim(&store, "default", "launcher-c", 4, 32).await;
        assert!(
            blocked_by_backoff
                .launches
                .iter()
                .all(|item| item.launch.launch_request_id != launch_id)
        );
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET next_attempt_at = now() - interval '1 second' WHERE id = $1",
        )
        .bind(&launch_id)
        .execute(store.pool())
        .await
        .expect("expire backoff");
        let third = claim(&store, "default", "launcher-c", 4, 32).await;
        assert_eq!(third.launches.len(), 1);
        let third_claim = &third.launches[0];
        assert_eq!(third_claim.launch.lease_generation, 3);
        assert_eq!(
            third_claim.launch.lease_owner.as_deref(),
            Some("launcher-c")
        );
        assert_eq!(third_claim.launch.attempt_count, 1);
        assert_eq!(third_claim.launch.consecutive_failures, 1);
        assert_eq!(
            third_claim.launch.last_error_code.as_deref(),
            Some("process_exit")
        );
        assert_eq!(
            third_claim.launch.last_error_message.as_deref(),
            Some("exited 1")
        );
        assert!(third_claim.launch.next_attempt_at.is_some());
    })
    .await;
}

#[tokio::test]
async fn backoff_threshold_retry_and_counters() {
    with_store("runtide_wl_backoff", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_backoff").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim(&store, "default", "launcher-a", 4, 32).await;
        let launch_id = claimed.launches[0].launch.launch_request_id.clone();
        let token = claimed.launches[0].lease_token.clone();

        let adversarial = report_full(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("custom_failure"),
            Some("boom"),
        )
        .await
        .expect("unknown code normalized");
        assert_eq!(
            adversarial.launch.last_error_code.as_deref(),
            Some("provider_error")
        );
        assert_eq!(
            adversarial.launch.last_error_message.as_deref(),
            Some("custom_failure: boom")
        );
        let mut previous_next = adversarial.launch.next_attempt_at.expect("next attempt");
        assert_eq!(adversarial.launch.consecutive_failures, 1);
        for failures in 2..=4 {
            let result = report_full(
                &store,
                "default",
                &launch_id,
                &token,
                LauncherReportEvent::WorkerFailed,
                None,
                None,
                Some("process_exit"),
                Some("exit"),
            )
            .await
            .expect("failure below threshold");
            assert_eq!(result.launch.state, WorkerLaunchState::Provisioning);
            assert_eq!(result.launch.attempt_count, failures);
            assert_eq!(result.launch.consecutive_failures, failures);
            let next = result.launch.next_attempt_at.expect("next attempt");
            assert!(
                next > previous_next,
                "delay must increase: {next} <= {previous_next}"
            );
            previous_next = next;
        }
        assert_eq!(
            audit_count(&store, &ws, "worker_launch.report_failed").await,
            4
        );
        assert_eq!(audit_count(&store, &ws, "worker_launch.failed").await, 0);

        let terminal = report_full(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("process_exit"),
            Some("exit"),
        )
        .await
        .expect("threshold failure");
        assert_eq!(terminal.launch.state, WorkerLaunchState::Failed);
        assert_eq!(
            terminal.launch.terminal_reason,
            Some(LaunchTerminalReason::FailureThreshold)
        );
        assert_eq!(terminal.launch.attempt_count, 5);
        assert_eq!(terminal.launch.consecutive_failures, 5);
        assert!(terminal.launch.next_attempt_at.is_none());
        assert!(terminal.launch.lease_owner.is_none());
        assert!(terminal.launch.lease_expires_at.is_none());
        assert!(!terminal.launch.cleanup_required);
        assert_eq!(audit_count(&store, &ws, "worker_launch.failed").await, 1);

        let retry_row = retry(&store, &ws, &env).await.expect("retry");
        assert_eq!(retry_row.state, WorkerLaunchState::Requested);
        assert_eq!(retry_row.revision, 1);
        assert_eq!(retry_row.attempt_count, 0);
        assert_eq!(retry_row.consecutive_failures, 0);
        assert!(retry_row.next_attempt_at.is_none());
        assert!(retry_row.last_error_code.is_none());
        assert!(retry_row.blocked_by_launch_id.is_none());
        assert_ne!(retry_row.launch_request_id, launch_id);
        let old_current: bool =
            sqlx::query_scalar("SELECT is_current FROM environment_worker_launches WHERE id = $1")
                .bind(&launch_id)
                .fetch_one(store.pool())
                .await
                .expect("old row");
        assert!(!old_current);
        let idempotent = retry(&store, &ws, &env).await.expect("idempotent retry");
        assert_eq!(idempotent.launch_request_id, retry_row.launch_request_id);
        assert_eq!(idempotent.revision, 1);
        assert_eq!(audit_count(&store, &ws, "worker_launch.retry").await, 2);
        let idempotent_detail: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT details FROM audit_log \
             WHERE workspace_id = $1 AND action = 'worker_launch.retry' \
               AND resource_id = $2 ORDER BY id DESC LIMIT 1",
        )
        .bind(&ws)
        .bind(&retry_row.launch_request_id)
        .fetch_one(store.pool())
        .await
        .expect("retry audit");
        assert_eq!(
            idempotent_detail
                .as_ref()
                .and_then(|value| value.get("idempotent"))
                .and_then(serde_json::Value::as_bool),
            Some(true)
        );

        // A claim waits out next_attempt_at even when the lease has expired.
        let (ws2, env2) = new_workspace_environment(&store, "ws_wl_backoff_2").await;
        put_running(&store, &ws2, &env2, "default").await;
        let second = claim(&store, "default", "launcher-a", 4, 32).await;
        let second_launch = second
            .launches
            .iter()
            .find(|item| item.launch.workspace_id == ws2)
            .expect("second launch")
            .clone();
        let second_id = second_launch.launch.launch_request_id.clone();
        let second_token = second_launch.lease_token.clone();
        report_full(
            &store,
            "default",
            &second_id,
            &second_token,
            LauncherReportEvent::WorkerFailed,
            None,
            None,
            Some("provider_error"),
            Some("wait"),
        )
        .await
        .expect("backoff report");
        backdate_lease_expiry(store.pool(), &second_id).await;
        let empty = claim(&store, "default", "launcher-b", 4, 32).await;
        assert!(
            empty
                .launches
                .iter()
                .all(|item| item.launch.launch_request_id != second_id)
        );
        sqlx::query(
            "UPDATE environment_worker_launches \
             SET next_attempt_at = now() - interval '1 second' WHERE id = $1",
        )
        .bind(&second_id)
        .execute(store.pool())
        .await
        .expect("expire backoff");
        let ready = claim(&store, "launcher-b", "launcher-b", 4, 32).await;
        let ready_claim = ready
            .launches
            .iter()
            .find(|item| item.launch.launch_request_id == second_id)
            .expect("claimable after backoff");
        assert_eq!(ready_claim.launch.state, WorkerLaunchState::Provisioning);
        assert_eq!(ready_claim.launch.attempt_count, 1);

        // worker_started/progress/adopted never change counters.
        report_full(
            &store,
            "launcher-b",
            &second_id,
            &ready_claim.lease_token,
            LauncherReportEvent::WorkerStarted,
            Some("w-counts"),
            None,
            None,
            None,
        )
        .await
        .expect("started");
        let progress = report_full(
            &store,
            "launcher-b",
            &second_id,
            &ready_claim.lease_token,
            LauncherReportEvent::Progress,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("progress");
        assert_eq!(progress.launch.attempt_count, 1);
        assert_eq!(progress.launch.consecutive_failures, 1);
        let adopted = report_full(
            &store,
            "launcher-b",
            &second_id,
            &ready_claim.lease_token,
            LauncherReportEvent::Adopted,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("adopted");
        assert_eq!(adopted.launch.attempt_count, 1);
        assert_eq!(adopted.launch.consecutive_failures, 1);
    })
    .await;
}

#[tokio::test]
async fn snapshot_pages_by_keyset_with_launch_adjacent_fields() {
    with_store("runtide_wl_snapshot", |store| async move {
        let (ws_a, env_a) = new_workspace_environment(&store, "ws_wl_snap_a").await;
        let (ws_b, env_b) = new_workspace_environment(&store, "ws_wl_snap_b").await;
        put_running(&store, &ws_a, &env_a, "default").await;
        put_running(&store, &ws_b, &env_b, "docker").await;
        let first_page = store
            .worker_launch_snapshot(WorkerLaunchSnapshotQuery {
                launcher_id: "default",
                limit: 1,
                cursor: None,
            })
            .await
            .expect("page one");
        assert_eq!(first_page.launches.len(), 1);
        let cursor = first_page.next_cursor.expect("next cursor");
        assert!(first_page.launches[0].effective_desired_state == WorkerDesiredState::Running);
        assert_eq!(first_page.launches[0].state, WorkerLaunchState::Requested);
        assert!(!first_page.launches[0].credential_active);
        assert!(first_page.launches[0].presence_last_seen_at.is_none());
        let second_page = store
            .worker_launch_snapshot(WorkerLaunchSnapshotQuery {
                launcher_id: "default",
                limit: 10,
                cursor: Some(&WorkerLaunchSnapshotCursor {
                    requested_at: cursor.requested_at,
                    id: cursor.id,
                }),
            })
            .await
            .expect("page two");
        assert_eq!(second_page.launches.len(), 1);
        assert_ne!(
            second_page.launches[0].workspace_id,
            first_page.launches[0].workspace_id
        );
        assert!(second_page.next_cursor.is_none());
    })
    .await;
}

#[tokio::test]
async fn claim_batch_limits_cleanup_first_and_clamps_limit() {
    with_store("runtide_wl_claim_batch", |store| async move {
        let mut launches = Vec::new();
        for index in 0..3 {
            let (ws, env) =
                new_workspace_environment(&store, &format!("ws_wl_batch_{index}")).await;
            put_running(&store, &ws, &env, "default").await;
            launches.push((ws, env));
        }
        let batch = claim(&store, "default", "launcher-a", 0, 32).await;
        assert_eq!(batch.launches.len(), 1, "limit clamps up to 1");
        assert_eq!(batch.queue_depth, 2);
        assert_eq!(batch.global_active, 1);
        assert_eq!(batch.global_cap, 32);
        assert_eq!(batch.lease_ttl_seconds, LEASE_TTL_SECONDS);
        let rest = claim(&store, "default", "launcher-a", 99, 32).await;
        assert_eq!(rest.launches.len(), 2, "limit clamps down to batch size");
        assert_eq!(rest.queue_depth, 0);
        assert_eq!(rest.global_active, 3);

        // At global cap with no cleanup, a claim returns nothing.
        let capped = claim(&store, "default", "launcher-a", 4, 3).await;
        assert!(capped.launches.is_empty());
        assert_eq!(capped.global_cap, 3);
    })
    .await;
}
