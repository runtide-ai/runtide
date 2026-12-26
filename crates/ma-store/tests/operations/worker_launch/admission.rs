// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use ma_domain::{LauncherReportEvent, WorkerDesiredState};
use ma_store::StoreError;
use ma_store::usage::WorkspaceLimitsUpdate;
use ma_store::worker_launch::{
    ClaimWorkerLaunches, SetWorkerDesiredState, WorkerLaunchAdmissionConfig,
};
use tokio::sync::Barrier;

use super::*;

async fn set_workspace_cap(store: &Store, workspace_id: &str, cap: Option<i32>) {
    sqlx::query(
        "INSERT INTO workspace_limits (workspace_id, max_active_workers) \
         VALUES ($1, $2) \
         ON CONFLICT (workspace_id) DO UPDATE SET max_active_workers = EXCLUDED.max_active_workers",
    )
    .bind(workspace_id)
    .bind(cap)
    .execute(store.pool())
    .await
    .expect("set workspace cap");
}

fn admission_with_cap(cap: i32, global_cap: i64, queue_cap: i64) -> WorkerLaunchAdmissionConfig {
    WorkerLaunchAdmissionConfig {
        default_max_active_per_workspace: cap,
        global_cap,
        queue_cap,
    }
}

#[tokio::test]
async fn workspace_cap_admission_replaces_slots_and_releases_terminal() {
    with_store("runtide_wl_cap", |store| async move {
        let ws = new_workspace(&store, "ws_wl_cap").await;
        let env1 = new_environment(&store, &ws).await;
        let env2 = new_environment(&store, &ws).await;
        let env3 = new_environment(&store, &ws).await;
        set_workspace_cap(&store, &ws, Some(1)).await;
        let config = admission();

        put_running(&store, &ws, &env1, "default").await;
        let rejected = put_desired(
            &store,
            &ws,
            &env2,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await;
        assert!(matches!(
            rejected,
            Err(StoreError::RateLimitedCoded {
                code: "worker_active_quota_exceeded",
                ..
            })
        ));
        // Equivalent PUT performs no admission and does not re-run the cap check.
        let equivalent = put_desired(
            &store,
            &ws,
            &env1,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await
        .expect("equivalent put");
        assert_eq!(equivalent.revision, 1);
        // A profile change on an active launch replaces the same slot.
        let changed = put_desired(
            &store,
            &ws,
            &env1,
            WorkerDesiredState::Running,
            Some("docker"),
            &config,
        )
        .await
        .expect("profile change replaces slot");
        assert_eq!(changed.revision, 2);
        // Stopping releases the slot, and failed/stopped occupy none.
        put_desired(
            &store,
            &ws,
            &env1,
            WorkerDesiredState::Stopped,
            Some("docker"),
            &config,
        )
        .await
        .expect("stop releases slot");
        put_desired(
            &store,
            &ws,
            &env2,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await
        .expect("env2 admitted");
        put_desired(
            &store,
            &ws,
            &env2,
            WorkerDesiredState::Stopped,
            Some("default"),
            &config,
        )
        .await
        .expect("stop env2");
        put_desired(
            &store,
            &ws,
            &env3,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await
        .expect("env3 admitted after release");

        // A cap of zero rejects every running allocation.
        set_workspace_cap(&store, &ws, Some(0)).await;
        let env4 = new_environment(&store, &ws).await;
        put_desired(
            &store,
            &ws,
            &env3,
            WorkerDesiredState::Stopped,
            Some("default"),
            &config,
        )
        .await
        .expect("stop env3");
        let zero = put_desired(
            &store,
            &ws,
            &env4,
            WorkerDesiredState::Running,
            Some("default"),
            &config,
        )
        .await;
        assert!(matches!(
            zero,
            Err(StoreError::RateLimitedCoded {
                code: "worker_active_quota_exceeded",
                ..
            })
        ));
    })
    .await;
}

#[tokio::test]
async fn concurrent_running_puts_admit_exactly_the_remaining_cap() {
    with_store("runtide_wl_cap_race", |store| async move {
        let workspaces: Vec<(String, Vec<String>)> = {
            let ws = new_workspace(&store, "ws_wl_cap_race").await;
            let mut envs = Vec::new();
            for _ in 0..3 {
                envs.push(new_environment(&store, &ws).await);
            }
            vec![(ws, envs)]
        };
        let (ws, envs) = workspaces.into_iter().next().expect("workspace");
        let barrier = Arc::new(Barrier::new(3));
        let mut handles = Vec::new();
        for env in envs {
            let store = store.clone();
            let ws = ws.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                let config = admission_with_cap(2, 32, 128);
                barrier.wait().await;
                store
                    .set_worker_desired_state(SetWorkerDesiredState {
                        workspace_id: &ws,
                        environment_id: &env,
                        desired_state: WorkerDesiredState::Running,
                        profile: Some("default"),
                        default_profile: "default",
                        actor: "test:race",
                        principal_id: None,
                        admission: &config,
                    })
                    .await
            }));
        }
        let mut allowed = 0;
        let mut quota = 0;
        for handle in handles {
            match handle.await.expect("join") {
                Ok(_) => allowed += 1,
                Err(StoreError::RateLimitedCoded {
                    code: "worker_active_quota_exceeded",
                    ..
                }) => quota += 1,
                Err(other) => panic!("unexpected concurrent admission error: {other:?}"),
            }
        }
        assert_eq!(allowed, 2);
        assert_eq!(quota, 1);
        let active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_launches \
             WHERE workspace_id = $1 AND is_current \
               AND state IN ('requested','provisioning','online')",
        )
        .bind(&ws)
        .fetch_one(store.pool())
        .await
        .expect("active count");
        assert_eq!(active, 2);
    })
    .await;
}

#[tokio::test]
async fn global_queue_bound_is_enforced_across_workspaces() {
    with_store("runtide_wl_queue", |store| async move {
        let (ws_a, env_a) = new_workspace_environment(&store, "ws_wl_queue_a").await;
        let (ws_b, env_b) = new_workspace_environment(&store, "ws_wl_queue_b").await;
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for (ws, env) in [(ws_a.clone(), env_a.clone()), (ws_b.clone(), env_b.clone())] {
            let store = store.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                let config = admission_with_cap(8, 32, 1);
                barrier.wait().await;
                store
                    .set_worker_desired_state(SetWorkerDesiredState {
                        workspace_id: &ws,
                        environment_id: &env,
                        desired_state: WorkerDesiredState::Running,
                        profile: Some("default"),
                        default_profile: "default",
                        actor: "test:queue",
                        principal_id: None,
                        admission: &config,
                    })
                    .await
            }));
        }
        let mut allowed = 0;
        let mut full = 0;
        for handle in handles {
            match handle.await.expect("join") {
                Ok(_) => allowed += 1,
                Err(StoreError::RateLimitedCoded {
                    code: "worker_launch_queue_full",
                    ..
                }) => full += 1,
                Err(other) => panic!("unexpected queue error: {other:?}"),
            }
        }
        assert_eq!(allowed, 1);
        assert_eq!(full, 1);
        let total: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_launches WHERE is_current AND state = 'requested'",
        )
        .fetch_one(store.pool())
        .await
        .expect("total requested");
        assert_eq!(total, 1);
    })
    .await;
}

#[tokio::test]
async fn rate_lane_is_independent_of_workspace_rate_windows() {
    with_store("runtide_wl_rate_lane", |store| async move {
        let ws_a = new_workspace(&store, "ws_wl_rate_a").await;
        let ws_b = new_workspace(&store, "ws_wl_rate_b").await;
        for expected in [1, 2] {
            let decision = store
                .check_worker_launch_rate_limit(&ws_a, 2)
                .await
                .expect("lane check");
            assert!(decision.allowed);
            assert_eq!(decision.limit, Some(2));
            assert_eq!(decision.request_count, Some(expected));
            assert!(decision.retry_after_seconds.is_none());
        }
        let rejected = store
            .check_worker_launch_rate_limit(&ws_a, 2)
            .await
            .expect("lane rejection");
        assert!(!rejected.allowed);
        assert_eq!(rejected.request_count, Some(3));
        assert!(
            rejected
                .retry_after_seconds
                .is_some_and(|seconds| (1..=60).contains(&seconds))
        );
        let other = store
            .check_worker_launch_rate_limit(&ws_b, 2)
            .await
            .expect("other workspace");
        assert!(other.allowed);
        assert_eq!(other.request_count, Some(1));

        let ordinary_windows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_rate_windows WHERE workspace_id = $1",
        )
        .bind(&ws_a)
        .fetch_one(store.pool())
        .await
        .expect("ordinary windows");
        assert_eq!(ordinary_windows, 0);
        let lane_windows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_rate_lane_windows WHERE workspace_id = $1",
        )
        .bind(&ws_a)
        .fetch_one(store.pool())
        .await
        .expect("lane windows");
        assert_eq!(lane_windows, 1);

        // Ordinary limiter writes only its own table.
        store
            .set_workspace_limits(
                &ws_b,
                WorkspaceLimitsUpdate {
                    requests_per_minute: Some(5),
                    monthly_token_budget: None,
                    max_active_sessions: None,
                    max_active_workers: None,
                },
                "test",
            )
            .await
            .expect("limits");
        let ordinary = store.check_rate_limit(&ws_b).await.expect("ordinary rate");
        assert!(ordinary.allowed);
        let lane_after_ordinary: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_rate_lane_windows WHERE workspace_id = $1",
        )
        .bind(&ws_b)
        .fetch_one(store.pool())
        .await
        .expect("lane for b");
        assert_eq!(
            lane_after_ordinary, 1,
            "ordinary limiter must not touch lane"
        );

        // Window rollover admits again.
        sqlx::query(
            "UPDATE workspace_rate_lane_windows \
             SET window_start = window_start - interval '2 minutes' \
             WHERE workspace_id = $1",
        )
        .bind(&ws_a)
        .execute(store.pool())
        .await
        .expect("roll window");
        let rolled = store
            .check_worker_launch_rate_limit(&ws_a, 2)
            .await
            .expect("rolled window");
        assert!(rolled.allowed);
        assert_eq!(rolled.request_count, Some(1));
    })
    .await;
}

#[tokio::test]
async fn admission_lock_contention_is_retryable_and_reports_are_not_serialized() {
    with_store("runtide_wl_admission_lock", |store| async move {
        let (ws, env) = new_workspace_environment(&store, "ws_wl_lock").await;
        put_running(&store, &ws, &env, "default").await;
        let claimed = claim_for(&store, &ws, &env, "launcher-a").await;
        let launch_id = claimed.launch.launch_request_id.clone();
        let token = claimed.lease_token.clone();
        let (other_ws, other_env) = new_workspace_environment(&store, "ws_wl_lock_other").await;

        let mut blocker = store.pool().begin().await.expect("blocker tx");
        sqlx::query(
            "SELECT pg_advisory_xact_lock(\
                 hashtextextended('runtide:worker_launch_admission', 0))",
        )
        .execute(&mut *blocker)
        .await
        .expect("hold admission lock");

        // Reports never take the admission lock and proceed while it is held.
        let progress = report_event(
            &store,
            "default",
            &launch_id,
            &token,
            LauncherReportEvent::Progress,
        )
        .await;
        assert!(
            progress.is_ok(),
            "report must not block on admission: {progress:?}"
        );

        let contended = put_desired(
            &store,
            &other_ws,
            &other_env,
            WorkerDesiredState::Running,
            Some("default"),
            &admission(),
        )
        .await;
        assert!(matches!(
            contended,
            Err(StoreError::ConflictCoded {
                code: "worker_launch_contended",
                ..
            })
        ));

        // Claim lock timeout is an empty batch rather than an error.
        let empty = store
            .claim_worker_launches(ClaimWorkerLaunches {
                launcher_id: "default",
                lease_owner: "launcher-b",
                limit: 4,
                global_cap: 32,
                lease_ttl_seconds: 60,
            })
            .await
            .expect("claim under contention");
        assert!(empty.launches.is_empty());
        blocker.rollback().await.expect("release admission lock");
    })
    .await;
}

#[tokio::test]
async fn concurrent_claims_respect_global_cap_and_singleflight() {
    with_store("runtide_wl_claim_race", |store| async move {
        // Two claims for two Environments never exceed the global cap.
        let mut envs = Vec::new();
        for index in 0..4 {
            let (ws, env) =
                new_workspace_environment(&store, &format!("ws_wl_claim_{index}")).await;
            put_running(&store, &ws, &env, "default").await;
            envs.push((ws, env));
        }
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for owner in ["launcher-a", "launcher-b"] {
            let store = store.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                store
                    .claim_worker_launches(ClaimWorkerLaunches {
                        launcher_id: "default",
                        lease_owner: owner,
                        limit: 4,
                        global_cap: 2,
                        lease_ttl_seconds: 60,
                    })
                    .await
            }));
        }
        let mut claimed_items = Vec::new();
        for handle in handles {
            let batch = handle.await.expect("join").expect("claim");
            assert!(batch.global_active <= 2);
            claimed_items.extend(batch.launches);
        }
        let claimed_ids: Vec<String> = claimed_items
            .iter()
            .map(|item| item.launch.launch_request_id.clone())
            .collect();
        let unique: std::collections::HashSet<_> = claimed_ids.iter().collect();
        assert_eq!(unique.len(), claimed_ids.len());
        assert_eq!(claimed_ids.len(), 2, "global cap limits concurrent claims");
        let third = store
            .claim_worker_launches(ClaimWorkerLaunches {
                launcher_id: "default",
                lease_owner: "launcher-c",
                limit: 4,
                global_cap: 2,
                lease_ttl_seconds: 60,
            })
            .await
            .expect("capped claim");
        assert!(third.launches.is_empty());
        assert_eq!(third.global_active, 2);

        // Two racing claims for the same launch yield exactly one lease.
        let (ws_single, env_single) = new_workspace_environment(&store, "ws_wl_claim_single").await;
        put_running(&store, &ws_single, &env_single, "default").await;
        let barrier = Arc::new(Barrier::new(2));
        let mut handles = Vec::new();
        for owner in ["launcher-a", "launcher-b"] {
            let store = store.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                store
                    .claim_worker_launches(ClaimWorkerLaunches {
                        launcher_id: "default",
                        lease_owner: owner,
                        limit: 4,
                        global_cap: 32,
                        lease_ttl_seconds: 60,
                    })
                    .await
            }));
        }
        let mut single_ids = Vec::new();
        for handle in handles {
            let batch = handle.await.expect("join").expect("claim");
            for item in batch.launches {
                if item.launch.workspace_id == ws_single {
                    single_ids.push(item.launch.launch_request_id);
                }
            }
        }
        assert_eq!(single_ids.len(), 1);
        let generation: i64 = sqlx::query_scalar(
            "SELECT lease_generation FROM environment_worker_launches WHERE id = $1",
        )
        .bind(&single_ids[0])
        .fetch_one(store.pool())
        .await
        .expect("lease generation");
        assert_eq!(generation, 1);

        // A release keeps the state counted in the active cap and claimable again.
        let released_claim = claimed_items
            .first()
            .expect("initial claimed launch")
            .clone();
        report_event(
            &store,
            "default",
            &released_claim.launch.launch_request_id,
            &released_claim.lease_token,
            LauncherReportEvent::Release,
        )
        .await
        .expect("release");
        let released_view = status(
            &store,
            &released_claim.launch.workspace_id,
            &released_claim.launch.environment_id,
        )
        .await;
        assert_eq!(
            released_view.launch.as_ref().expect("launch").state,
            ma_domain::WorkerLaunchState::Provisioning
        );
        assert!(
            released_view
                .launch
                .as_ref()
                .expect("launch")
                .lease_owner
                .is_none()
        );
        let global_active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM environment_worker_launches \
             WHERE is_current AND state IN ('provisioning','online')",
        )
        .fetch_one(store.pool())
        .await
        .expect("active count");
        assert!(global_active >= 3, "claimed rows occupy active slots");
        let reclaimed = store
            .claim_worker_launches(ClaimWorkerLaunches {
                launcher_id: "default",
                lease_owner: "launcher-d",
                limit: 8,
                global_cap: 32,
                lease_ttl_seconds: 60,
            })
            .await
            .expect("reclaim released");
        let reclaimed_same = reclaimed
            .launches
            .iter()
            .find(|item| item.launch.launch_request_id == released_claim.launch.launch_request_id)
            .expect("released row claimable");
        assert_eq!(
            reclaimed_same.launch.lease_generation,
            released_claim.launch.lease_generation + 1
        );
    })
    .await;
}
