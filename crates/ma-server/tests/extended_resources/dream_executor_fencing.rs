// SPDX-License-Identifier: Apache-2.0

//! Dream lease renewal, reclaim fencing, cancellation, archive, and isolation.

use std::sync::Arc;
use std::time::Instant;

use ma_api::ids::{IdPrefix, new_id};
use ma_domain::authorization::IsolationProfile;
use ma_runtime::isolation::{IsolationGuard, IsolationObservation};
use ma_server::dream_executor::{DreamExecutionOutcome, DreamExecutor, DreamExecutorSummary};
use ma_store::StoreError;
use ma_store::dream_execution::{DreamOutputIds, MAX_DREAM_CLAIM_ATTEMPTS};
use ma_store::dreams::NewDream;
use time::Duration;

use super::dream_executor_support::*;
use super::*;

#[tokio::test]
async fn dream_leases_renew_reclaim_and_fence_stale_writers() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let now = OffsetDateTime::now_utc();
    let leases = server
        .store
        .claim_dreams_for_workspace(&workspace_id, "owner-a", 30, now, 10)
        .await
        .expect("claim");
    assert_eq!(leases.len(), 1);
    let old = leases[0].clone();
    assert_eq!(old.generation, 1);
    assert_eq!(old.attempt_count, 1);

    let state = dream_state(&server, &workspace_id, &dream_id).await;
    assert_eq!(state.status, "running");
    assert_eq!(state.lease_owner.as_deref(), Some("owner-a"));
    assert!(state.started_at.is_some());
    assert!(state.lease_expires_at.is_some());

    let early = server
        .store
        .claim_dreams_for_workspace(
            &workspace_id,
            "owner-b",
            30,
            now + Duration::seconds(29),
            10,
        )
        .await
        .expect("claim before expiry");
    assert!(early.is_empty());
    assert!(
        server
            .store
            .renew_dream_lease(&old, 30, now + Duration::seconds(10))
            .await
            .expect("renew")
    );
    let renewed = dream_state(&server, &workspace_id, &dream_id).await;
    assert!(
        renewed.lease_expires_at.expect("lease expiry") > now + Duration::seconds(30),
        "renewal should extend the lease"
    );
    assert!(
        !server
            .store
            .renew_dream_lease(&old, 30, now + Duration::seconds(41))
            .await
            .expect("renew expired")
    );

    let reclaimed = server
        .store
        .claim_dreams_for_workspace(
            &workspace_id,
            "owner-b",
            30,
            now + Duration::seconds(41),
            10,
        )
        .await
        .expect("reclaim");
    assert_eq!(reclaimed.len(), 1);
    let new_lease = reclaimed[0].clone();
    assert_eq!(new_lease.generation, 2);
    assert_eq!(new_lease.attempt_count, 2);
    assert_eq!(new_lease.owner, "owner-b");
    assert!(
        !server
            .store
            .renew_dream_lease(&old, 30, now + Duration::seconds(42))
            .await
            .expect("stale renew")
    );
    assert!(
        !server
            .store
            .dream_lease_active(&old)
            .await
            .expect("stale active")
    );
    assert!(
        server
            .store
            .dream_lease_active(&new_lease)
            .await
            .expect("new active")
    );

    let usage = zero_usage();
    let old_store = new_id(IdPrefix::MemoryStore);
    let old_memory = new_id(IdPrefix::Memory);
    let old_version = new_id(IdPrefix::MemoryVersion);
    let old_ids = DreamOutputIds {
        memory_store_id: &old_store,
        memory_id: &old_memory,
        memory_version_id: &old_version,
    };
    let stale = server
        .store
        .complete_dream(&old, old_ids, "stale result", &usage)
        .await;
    assert!(
        matches!(stale, Err(StoreError::DreamLeaseLost)),
        "{stale:?}"
    );
    let stale_fail = server
        .store
        .fail_dream(&old, "dream_model_error", "stale failure", &usage)
        .await;
    assert!(
        matches!(stale_fail, Err(StoreError::DreamLeaseLost)),
        "{stale_fail:?}"
    );
    assert_eq!(memory_store_count(&server, &workspace_id).await, 0);
    let state = dream_state(&server, &workspace_id, &dream_id).await;
    assert_eq!(state.status, "running");
    assert_eq!(state.claim_generation, 2);
    assert_eq!(state.lease_owner.as_deref(), Some("owner-b"));

    let new_store = new_id(IdPrefix::MemoryStore);
    let new_memory = new_id(IdPrefix::Memory);
    let new_version = new_id(IdPrefix::MemoryVersion);
    let new_ids = DreamOutputIds {
        memory_store_id: &new_store,
        memory_id: &new_memory,
        memory_version_id: &new_version,
    };
    server
        .store
        .complete_dream(&new_lease, new_ids, "fresh result", &usage)
        .await
        .expect("complete new lease");
    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "completed", "{dream}");
    assert_eq!(dream["outputs"][0]["memory_store_id"], new_store);
    assert_eq!(memory_store_count(&server, &workspace_id).await, 1);
    let stale_again = server
        .store
        .complete_dream(&old, old_ids, "stale result", &usage)
        .await;
    assert!(
        matches!(stale_again, Err(StoreError::DreamLeaseLost)),
        "{stale_again:?}"
    );
    assert_eq!(memory_store_count(&server, &workspace_id).await, 1);
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.complete", Some(&dream_id)).await,
        1
    );
}

#[tokio::test]
async fn dream_claims_exhaust_after_max_expired_attempts() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let now = OffsetDateTime::now_utc();
    for (expected_generation, offset) in [(1, 0), (2, 11), (3, 22)] {
        let leases = server
            .store
            .claim_dreams_for_workspace(
                &workspace_id,
                "owner-a",
                10,
                now + Duration::seconds(offset),
                10,
            )
            .await
            .expect("claim");
        assert_eq!(leases.len(), 1, "generation {expected_generation}");
        assert_eq!(leases[0].generation, expected_generation);
        assert_eq!(leases[0].attempt_count, expected_generation as i32);
    }
    assert_eq!(MAX_DREAM_CLAIM_ATTEMPTS, 3);
    let exhausted = server
        .store
        .claim_dreams_for_workspace(
            &workspace_id,
            "owner-a",
            10,
            now + Duration::seconds(33),
            10,
        )
        .await
        .expect("exhaust claim");
    assert!(exhausted.is_empty());
    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(
        dream["error"]["type"], "dream_execution_exhausted",
        "{dream}"
    );
    assert_eq!(dream["outputs"], json!([]));
    let state = dream_state(&server, &workspace_id, &dream_id).await;
    assert!(state.lease_owner.is_none());
    assert!(state.lease_expires_at.is_none());
    assert_eq!(state.claim_generation, 3);
    assert_eq!(state.attempt_count, 3);
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.fail", Some(&dream_id)).await,
        1
    );
    assert_eq!(
        audit_actor(&server, &workspace_id, "dream.fail", Some(&dream_id)).await,
        Some("system:dream_executor".to_owned())
    );
    let later = server
        .store
        .claim_dreams_for_workspace(
            &workspace_id,
            "owner-a",
            10,
            now + Duration::seconds(44),
            10,
        )
        .await
        .expect("later claim");
    assert!(later.is_empty());
    assert_eq!(memory_store_count(&server, &workspace_id).await, 0);
}

#[tokio::test]
async fn dream_cancel_races_are_not_overwritten_and_leave_no_output() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();

    let pending_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let (status, canceled) = srv_send(
        &server,
        "POST",
        &format!("/v1/dreams/{pending_id}/cancel?beta=true"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    assert_eq!(canceled["status"], "canceled");
    let provider = MockProvider::scripted(successful_events("unused"));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let summary = executor
        .run_workspace_tick(&workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("pending cancel tick");
    assert_eq!(summary.claimed, 0, "{summary:?}");
    assert_eq!(provider.calls(), 0);
    let dream = fetch_dream(&server, &pending_id).await;
    assert_eq!(dream["status"], "canceled", "{dream}");
    assert_eq!(dream["outputs"], json!([]));

    let claimed_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let leases = server
        .store
        .claim_dreams_for_workspace(&workspace_id, "owner-a", 30, OffsetDateTime::now_utc(), 10)
        .await
        .expect("claim for cancel");
    assert_eq!(leases.len(), 1);
    let (status, canceled) = srv_send(
        &server,
        "POST",
        &format!("/v1/dreams/{claimed_id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    let outcome = executor
        .execute_lease(leases[0].clone())
        .await
        .expect("execute canceled lease");
    assert_eq!(outcome, DreamExecutionOutcome::Abandoned);
    assert_eq!(provider.calls(), 0);
    let dream = fetch_dream(&server, &claimed_id).await;
    assert_eq!(dream["status"], "canceled", "{dream}");
    assert_eq!(dream["outputs"], json!([]));

    let gated_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let leases = server
        .store
        .claim_dreams_for_workspace(&workspace_id, "owner-a", 30, OffsetDateTime::now_utc(), 10)
        .await
        .expect("claim gated");
    assert_eq!(leases.len(), 1);
    let gate = Gate::new();
    let provider = MockProvider::gated(gate.clone(), successful_events("late result"));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let task_executor = executor.clone();
    let lease = leases[0].clone();
    let task = tokio::spawn(async move { task_executor.execute_lease(lease).await });
    gate.wait_entered().await;
    let (status, canceled) = srv_send(
        &server,
        "POST",
        &format!("/v1/dreams/{gated_id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{canceled}");
    gate.release();
    let outcome = task.await.expect("join gated task").expect("gated execute");
    assert_eq!(outcome, DreamExecutionOutcome::Abandoned);
    assert_eq!(provider.calls(), 1);
    let dream = fetch_dream(&server, &gated_id).await;
    assert_eq!(dream["status"], "canceled", "{dream}");
    assert_eq!(dream["outputs"], json!([]));
    assert_eq!(memory_store_count(&server, &workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &workspace_id).await, 0);
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.complete", Some(&gated_id)).await,
        0
    );
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.fail", Some(&gated_id)).await,
        0
    );
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.cancel", Some(&gated_id)).await,
        1
    );
}

#[tokio::test]
async fn archive_workspace_cancels_dreams_and_prevents_execution() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();
    let running_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let leases = server
        .store
        .claim_dreams_for_workspace(&workspace_id, "owner-a", 30, OffsetDateTime::now_utc(), 10)
        .await
        .expect("claim running dream");
    assert_eq!(leases.len(), 1);
    let pending_id = create_dream(&server, json!([]), json!("dream-model"), None).await;

    server
        .store
        .archive_workspace(&workspace_id, "archive-actor")
        .await
        .expect("archive workspace");
    for dream_id in [&running_id, &pending_id] {
        let dream = server
            .store
            .get_dream(&workspace_id, dream_id)
            .await
            .expect("archived dream");
        assert_eq!(dream.status, "canceled");
        assert!(dream.ended_at.is_some());
        assert_eq!(dream.outputs, json!([]));
        assert!(dream.error.is_none());
        let state = dream_state(&server, &workspace_id, dream_id).await;
        assert!(state.lease_owner.is_none());
        assert!(state.lease_expires_at.is_none());
    }
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.cancel", None).await,
        2
    );
    assert_eq!(
        audit_actor(
            &server,
            &workspace_id,
            "workspace.archive",
            Some(&workspace_id)
        )
        .await,
        Some("archive-actor".to_owned())
    );
    let claims = server
        .store
        .claim_dreams_for_workspace(&workspace_id, "owner-b", 30, OffsetDateTime::now_utc(), 10)
        .await
        .expect("claim archived workspace");
    assert!(claims.is_empty());
    let provider = MockProvider::scripted(successful_events("should not run"));
    let executor = dream_executor(&server, &provider, dream_settings(1));
    let summary = executor
        .run_workspace_tick(&workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("archived tick");
    assert_eq!(summary.claimed, 0, "{summary:?}");
    assert_eq!(provider.calls(), 0);
    let usage = zero_usage();
    let stale = server
        .store
        .complete_dream(
            &leases[0],
            DreamOutputIds {
                memory_store_id: "memstore_archived",
                memory_id: "mem_archived",
                memory_version_id: "memver_archived",
            },
            "late result",
            &usage,
        )
        .await;
    assert!(
        matches!(stale, Err(StoreError::DreamLeaseLost)),
        "{stale:?}"
    );
    let stale_fail = server
        .store
        .fail_dream(&leases[0], "dream_model_error", "late failure", &usage)
        .await;
    assert!(
        matches!(stale_fail, Err(StoreError::DreamLeaseLost)),
        "{stale_fail:?}"
    );
    assert_eq!(memory_store_count(&server, &workspace_id).await, 0);
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.complete", None).await,
        0
    );
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.fail", None).await,
        0
    );
}

#[tokio::test]
async fn dream_execution_is_workspace_isolated() {
    let server_a = setup().await;
    let server_b = setup().await;
    let store_b = seed_memory_store(&server_b, "b-source").await;
    add_memory(&server_b, &store_b, "/b.md", "B_SECRET_DATA").await;

    let cross_id = new_id(IdPrefix::Dream);
    let created = server_a
        .store
        .create_dream(
            &cross_id,
            &server_a.workspace_id,
            &NewDream {
                inputs: json!([{"type": "memory_store", "memory_store_id": store_b}]),
                model: json!({"id": "dream-model", "speed": "standard"}),
                instructions: None,
            },
            "test",
        )
        .await
        .expect("create cross workspace dream");
    assert_eq!(created.status, "pending");
    let provider = MockProvider::scripted(successful_events("unused"));
    let executor_a = dream_executor(&server_a, &provider, dream_settings(1));
    let summary = executor_a
        .run_workspace_tick(&server_a.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("cross workspace tick");
    assert_eq!(summary.failed, 1, "{summary:?}");
    assert_eq!(provider.calls(), 0);
    let dream = fetch_dream(&server_a, &cross_id).await;
    assert_eq!(dream["status"], "failed", "{dream}");
    assert_eq!(dream["error"]["type"], "dream_input_missing", "{dream}");
    assert_eq!(
        memory_store_count(&server_a, &server_a.workspace_id).await,
        0
    );
    assert_eq!(
        memory_store_count(&server_b, &server_b.workspace_id).await,
        1
    );

    let pending_a = create_dream(&server_a, json!([]), json!("dream-model"), None).await;
    let pending_b = create_dream(&server_b, json!([]), json!("dream-model"), None).await;
    let provider_b = MockProvider::scripted(successful_events("b result"));
    let executor_b = dream_executor(&server_b, &provider_b, dream_settings(1));
    let summary = executor_b
        .run_workspace_tick(&server_b.workspace_id, OffsetDateTime::now_utc())
        .await
        .expect("b tick");
    assert_eq!(summary.claimed, 1, "{summary:?}");
    assert_eq!(summary.completed, 1, "{summary:?}");
    assert_eq!(provider_b.calls(), 1);
    assert_eq!(
        fetch_dream(&server_a, &pending_a).await["status"],
        "pending"
    );
    assert_eq!(
        fetch_dream(&server_b, &pending_b).await["status"],
        "completed"
    );
}

/// A replica that has not yet observed a stricter marker skips claiming and
/// executing Dreams, leaving them pending until the guard observes a match.
#[tokio::test]
async fn dream_claims_wait_for_a_matched_isolation_marker() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let guard = Arc::new(IsolationGuard::new(IsolationProfile::OwnerScoped));
    let provider = MockProvider::scripted(successful_events("# recovered output"));
    let executor = DreamExecutor::new(
        server.store.clone(),
        provider.resolver(),
        "test-dream-executor",
        dream_settings(1),
        guard.clone(),
    );

    guard.observe(
        IsolationObservation::Stale {
            db_marker: IsolationProfile::OwnerScopedStrict,
        },
        Instant::now(),
    );
    let now = OffsetDateTime::now_utc();
    let stale_tick = executor.run_tick(now).await.expect("stale tick");
    assert_eq!(stale_tick, DreamExecutorSummary::default());
    let stale_workspace = executor
        .run_workspace_tick(&workspace_id, now)
        .await
        .expect("stale workspace tick");
    assert_eq!(stale_workspace, DreamExecutorSummary::default());
    assert_eq!(provider.resolutions(), 0);
    assert_eq!(provider.calls(), 0);
    let state = dream_state(&server, &workspace_id, &dream_id).await;
    assert_eq!(state.status, "pending");
    assert_eq!(state.lease_owner, None);
    assert_eq!(state.claim_generation, 0);
    assert_eq!(state.attempt_count, 0);
    assert!(state.started_at.is_none());

    guard.observe(
        IsolationObservation::MarkerWeaker {
            db_marker: IsolationProfile::WorkspaceShared,
        },
        Instant::now(),
    );
    let unavailable = executor
        .run_workspace_tick(&workspace_id, now)
        .await
        .expect("unavailable tick");
    assert_eq!(unavailable, DreamExecutorSummary::default());
    assert_eq!(provider.resolutions(), 0);
    assert_eq!(provider.calls(), 0);
    let state = dream_state(&server, &workspace_id, &dream_id).await;
    assert_eq!(state.status, "pending");
    assert_eq!(state.claim_generation, 0);
    assert_eq!(state.attempt_count, 0);
    assert_eq!(memory_store_count(&server, &workspace_id).await, 0);
    assert_eq!(ledger_count(&server, &workspace_id).await, 0);
    for action in ["dream.fail", "dream.complete", "dream.use"] {
        assert_eq!(
            audit_count(&server, &workspace_id, action, Some(&dream_id)).await,
            0,
            "no {action} audit while the marker is not matched"
        );
    }

    guard.observe(IsolationObservation::Matched, Instant::now());
    let recovered = executor
        .run_workspace_tick(&workspace_id, now)
        .await
        .expect("recovered tick");
    assert_eq!(recovered.claimed, 1, "{recovered:?}");
    assert_eq!(recovered.completed, 1, "{recovered:?}");
    assert_eq!(provider.resolutions(), 1);
    assert_eq!(provider.calls(), 1);
    let dream = fetch_dream(&server, &dream_id).await;
    assert_eq!(dream["status"], "completed", "{dream}");
    assert_eq!(memory_store_count(&server, &workspace_id).await, 1);
}

/// A lease that was already claimed before the guard observed a stricter marker
/// is abandoned without reading inputs, calling the model, or writing a result.
#[tokio::test]
async fn stale_guard_abandons_a_claimed_dream_without_reading_inputs() {
    let server = setup().await;
    let workspace_id = server.workspace_id.clone();
    let dream_id = create_dream(&server, json!([]), json!("dream-model"), None).await;
    let leases = server
        .store
        .claim_dreams_for_workspace(&workspace_id, "owner-a", 30, OffsetDateTime::now_utc(), 10)
        .await
        .expect("claim");
    assert_eq!(leases.len(), 1);
    let guard = Arc::new(IsolationGuard::new(IsolationProfile::OwnerScoped));
    guard.observe(
        IsolationObservation::Stale {
            db_marker: IsolationProfile::OwnerScopedStrict,
        },
        Instant::now(),
    );
    let provider = MockProvider::scripted(successful_events("unused"));
    let executor = DreamExecutor::new(
        server.store.clone(),
        provider.resolver(),
        "test-dream-executor",
        dream_settings(1),
        guard,
    );
    let outcome = executor
        .execute_lease(leases[0].clone())
        .await
        .expect("execute stale lease");
    assert_eq!(outcome, DreamExecutionOutcome::Abandoned);
    assert_eq!(provider.resolutions(), 0);
    assert_eq!(provider.calls(), 0);
    let state = dream_state(&server, &workspace_id, &dream_id).await;
    assert_eq!(state.status, "running");
    assert_eq!(state.lease_owner.as_deref(), Some("owner-a"));
    assert_eq!(state.claim_generation, 1);
    assert_eq!(memory_store_count(&server, &workspace_id).await, 0);
    assert_eq!(
        audit_count(&server, &workspace_id, "dream.fail", Some(&dream_id)).await,
        0
    );
}
