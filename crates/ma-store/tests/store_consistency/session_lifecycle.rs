// SPDX-License-Identifier: Apache-2.0

//! Session termination and archive cascades, terminal-versus-wake handling
//! in `commit_harness`, and `renew_harness_lease` boundaries: terminating or
//! archiving a session stops worker work, revokes session tokens, and
//! cancels every non-terminal harness run in the same transaction; a terminal
//! commit keeps a concurrent user follow-up wake claimable unless the session
//! itself terminated.

use ma_store::Store;
use ma_store::StoreError;
use ma_store::harness::{HarnessCommit, HarnessRunUpdate, HarnessSessionUpdate};
use ma_store::identity::hash_secret;
use ma_store::sessions::{NewSessionEvent, SessionUpdate};
use ma_store::work::SessionFence;
use serde_json::json;
use time::OffsetDateTime;

use super::default_agent_config;
use super::kms;
use super::new_session_input;
use super::seed_workspace;
use super::setup;
use super::unique;

/// Creates a session whose initial user message queues a harness run and a
/// session work item, and returns `(workspace_id, session_id, env_id)`.
pub(super) async fn claimable_session(store: &Store) -> (String, String, String) {
    let workspace_id = unique("ws_lifecycle");
    let agent_id = unique("agt_lifecycle");
    let env_id = unique("env_lifecycle");
    seed_workspace(
        store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    let mut input = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let event_id = unique("sevt");
    input.initial_events = vec![NewSessionEvent {
        payload: json!({
            "type": "user.message",
            "id": event_id,
            "content": [{"type": "text", "text": "go"}]
        }),
        id: event_id,
        event_type: "user.message".to_owned(),
        thread_id: None,
        outcome: None,
    }];
    let session_id = input.id.clone();
    store
        .create_session(&input, &kms(), "test")
        .await
        .expect("create session");
    (workspace_id, session_id, env_id)
}

/// Drives the auto-queued session work item to an active claim with a live
/// token and returns the matching claim fence.
async fn activate_work(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    label: &str,
) -> SessionFence {
    let (work_id, generation): (String, i64) = sqlx::query_as(
        "SELECT id, claim_generation FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(store.pool())
    .await
    .expect("queued session work");
    sqlx::query(
        "UPDATE environment_work SET state = 'active', claim_worker_id = 'worker', \
                claimed_at = now(), acknowledged_at = now(), started_at = now(), \
                latest_heartbeat_at = now(), heartbeat_ttl_seconds = 90 \
         WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("activate work");
    let token_id = unique(&format!("stok_{label}"));
    let token = format!("ma_st_test_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO session_tokens \
         (id, workspace_id, session_id, work_id, claim_generation, token_hash) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&token_id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(&work_id)
    .bind(generation)
    .bind(hash_secret(&token))
    .execute(store.pool())
    .await
    .expect("seed session token");
    SessionFence {
        workspace_id: workspace_id.to_owned(),
        session_id: session_id.to_owned(),
        work_id,
        token_id,
        claim_generation: generation,
    }
}

async fn work_row(
    store: &Store,
    work_id: &str,
) -> (String, bool, bool, Option<String>, Option<OffsetDateTime>) {
    sqlx::query_as(
        "SELECT state, stop_requested_at IS NOT NULL, stopped_at IS NOT NULL, \
                claim_worker_id, claimed_at \
         FROM environment_work WHERE id = $1",
    )
    .bind(work_id)
    .fetch_one(store.pool())
    .await
    .expect("work row")
}

async fn run_row(
    store: &Store,
    run_id: &str,
) -> (
    String,
    bool,
    Option<String>,
    Option<String>,
    Option<OffsetDateTime>,
) {
    sqlx::query_as(
        "SELECT state, runnable, wake_reason, lease_owner, completed_at \
         FROM harness_runs WHERE id = $1",
    )
    .bind(run_id)
    .fetch_one(store.pool())
    .await
    .expect("run row")
}

async fn token_revoked(store: &Store, token_id: &str) -> bool {
    sqlx::query_scalar("SELECT revoked_at IS NOT NULL FROM session_tokens WHERE id = $1")
        .bind(token_id)
        .fetch_one(store.pool())
        .await
        .expect("token row")
}

#[tokio::test]
async fn terminating_a_session_stops_work_revokes_tokens_and_cancels_runs() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let fence = activate_work(&store, &workspace_id, &session_id, "term").await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "term-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");
    let memory_store_id = unique("memstore_term");
    store
        .create_memory_store(
            &memory_store_id,
            &workspace_id,
            "term store",
            "",
            &json!({}),
            "test",
        )
        .await
        .expect("create memory store");
    let memory = store
        .create_memory(
            &unique("mem_term"),
            &unique("mver_term"),
            &workspace_id,
            &memory_store_id,
            "notes/term.md",
            "before",
            "test",
            None,
        )
        .await
        .expect("create memory");
    assert!(
        store
            .is_session_fence_alive(&fence)
            .await
            .expect("fence alive before terminate")
    );

    store
        .set_session_status(
            &workspace_id,
            &session_id,
            "terminated",
            Some(json!({"type": "user_confirmed"})),
            "test",
        )
        .await
        .expect("terminate session");

    let (state, stop_requested, stopped, worker, claimed_at) =
        work_row(&store, &fence.work_id).await;
    assert_eq!(state, "stopped");
    assert!(stop_requested && stopped);
    assert_eq!(worker, None);
    assert_eq!(claimed_at, None);
    assert!(token_revoked(&store, &fence.token_id).await);
    let (run_state, runnable, wake_reason, lease_owner, completed_at) =
        run_row(&store, &claimed.lease.run_id).await;
    assert_eq!(run_state, "cancelled");
    assert!(!runnable);
    assert_eq!(wake_reason, None);
    assert_eq!(lease_owner, None);
    assert!(completed_at.is_some());

    // The canonical lifecycle event and its outbox row land atomically.
    let (event_count, outbox_count): (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM session_events WHERE workspace_id = $1 \
                        AND session_id = $2 AND type = 'session.status_terminated'), \
                (SELECT count(*) FROM event_outbox o \
                   WHERE o.workspace_id = $1 AND o.session_id = $2 \
                     AND o.event_type = 'session.status_terminated' \
                     AND o.event_id = (SELECT id FROM session_events e \
                          WHERE e.workspace_id = $1 AND e.session_id = $2 \
                            AND e.type = 'session.status_terminated'))",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("lifecycle event");
    assert_eq!((event_count, outbox_count), (1, 1));

    // A revoked token kills the claim fence: liveness flips and writes made
    // with the stale fence fail with the dedicated stale-token error.
    assert!(
        !store
            .is_session_fence_alive(&fence)
            .await
            .expect("fence check after terminate")
    );
    let stale_write = store
        .update_memory(
            &workspace_id,
            &memory_store_id,
            &memory.id,
            &unique("mver_stale"),
            Some("after".to_owned()),
            None,
            None,
            "worker",
            Some(&fence),
        )
        .await;
    assert!(
        matches!(stale_write, Err(StoreError::SessionTokenStale)),
        "terminated session must reject stale-fence memory writes, got {stale_write:?}"
    );
}

#[tokio::test]
async fn commit_harness_termination_cancels_other_runs_and_revokes_tokens() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let fence = activate_work(&store, &workspace_id, &session_id, "cterm").await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "cterm-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");

    // A second, non-terminal run queued on a child thread of the same session.
    let main_thread: String = sqlx::query_scalar(
        "SELECT id FROM session_threads WHERE session_id = $1 AND parent_thread_id IS NULL",
    )
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("primary thread");
    let child_thread = unique("thrd_child");
    let other_run = unique("hrun_other");
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_seq, status, agent_snapshot) \
         VALUES ($1, $2, $3, $4, 1, 'idle', '{}'::jsonb)",
    )
    .bind(&child_thread)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&main_thread)
    .execute(store.pool())
    .await
    .expect("child thread");
    sqlx::query(
        "INSERT INTO harness_runs \
         (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, \
          wake_reason, cursor_seq) \
         VALUES ($1, $2, $3, $4, 1, 'queued', true, 'user.message', 0)",
    )
    .bind(&other_run)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&child_thread)
    .execute(store.pool())
    .await
    .expect("queued sibling run");

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("terminated".to_owned()),
                            stop_reason: Some(json!({"type": "user_confirmed"})),
                            usage: None,
                        }),
                        run: HarnessRunUpdate {
                            state: Some("completed".to_owned()),
                            release_lease: true,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .expect("commit terminated")
        })
        .await;

    // The committing run keeps its requested terminal state; the sibling
    // non-terminal run is cancelled by the cascade; work stops and tokens die.
    let (run_state, runnable, wake_reason, lease_owner, completed_at) =
        run_row(&store, &claimed.lease.run_id).await;
    assert_eq!(run_state, "completed");
    assert!(!runnable);
    assert_eq!(wake_reason, None);
    assert_eq!(lease_owner, None);
    assert!(completed_at.is_some());
    let (other_state, other_runnable, other_wake, _, other_completed) =
        run_row(&store, &other_run).await;
    assert_eq!(other_state, "cancelled");
    assert!(!other_runnable);
    assert_eq!(other_wake, None);
    assert!(other_completed.is_some());
    let (state, _, _, _, _) = work_row(&store, &fence.work_id).await;
    assert_eq!(state, "stopped");
    assert!(token_revoked(&store, &fence.token_id).await);
    let session_status: String = sqlx::query_scalar("SELECT status FROM sessions WHERE id = $1")
        .bind(&session_id)
        .fetch_one(store.pool())
        .await
        .expect("session status");
    assert_eq!(session_status, "terminated");
}

#[tokio::test]
async fn commit_harness_keeps_concurrent_user_follow_up_claimable() {
    let store = setup().await;
    let (workspace_id, _session_id, _env_id) = claimable_session(&store).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "wake-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");

    // A concurrent append wakes the active run after the owner snapshotted it.
    sqlx::query(
        "UPDATE harness_runs SET runnable = true, wake_reason = 'user.message', \
                updated_at = now() WHERE id = $1",
    )
    .bind(&claimed.lease.run_id)
    .execute(store.pool())
    .await
    .expect("simulated concurrent wake");

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        session: Some(HarnessSessionUpdate {
                            status: Some("idle".to_owned()),
                            stop_reason: Some(json!({"type": "end_turn"})),
                            usage: None,
                        }),
                        run: HarnessRunUpdate {
                            state: Some("completed".to_owned()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .expect("commit with pending follow-up")
        })
        .await;

    // The requested terminal state is demoted to a re-queue so the accepted
    // input still gets processed, with the wake preserved and the lease free.
    let (run_state, runnable, wake_reason, lease_owner, completed_at) =
        run_row(&store, &claimed.lease.run_id).await;
    assert_eq!(run_state, "queued");
    assert!(runnable);
    assert_eq!(wake_reason.as_deref(), Some("user.message"));
    assert_eq!(lease_owner, None);
    assert_eq!(completed_at, None);
    let reclaim = store
        .claim_harness_run(Some(&workspace_id), "next-owner", 300)
        .await
        .expect("reclaim");
    assert_eq!(
        reclaim.map(|claimed| claimed.run.id),
        Some(claimed.lease.run_id.clone()),
        "the follow-up wake must stay claimable on the same run"
    );
}

#[tokio::test]
async fn commit_harness_terminal_state_wins_over_non_user_wake() {
    let store = setup().await;
    let (workspace_id, _session_id, _env_id) = claimable_session(&store).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "expire-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");
    sqlx::query(
        "UPDATE harness_runs SET runnable = true, wake_reason = 'work_expired', \
                updated_at = now() WHERE id = $1",
    )
    .bind(&claimed.lease.run_id)
    .execute(store.pool())
    .await
    .expect("simulate expiry wake");

    store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        run: HarnessRunUpdate {
                            state: Some("completed".to_owned()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .expect("commit completed")
        })
        .await;

    // Only user follow-ups defer the terminal state; a stale expiry wake must
    // not keep the run claimable forever.
    let (run_state, runnable, wake_reason, lease_owner, completed_at) =
        run_row(&store, &claimed.lease.run_id).await;
    assert_eq!(run_state, "completed");
    assert!(!runnable);
    assert_eq!(wake_reason, None);
    assert_eq!(lease_owner, None);
    assert!(completed_at.is_some());
}

#[tokio::test]
async fn archived_session_rejects_commit_update_and_status_and_stops_work() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let fence = activate_work(&store, &workspace_id, &session_id, "arch").await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "arch-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");

    let access = super::shared_access(&workspace_id);
    store
        .authorized_archive_session(&access.as_access(), &session_id)
        .await
        .expect("archive session");

    // Archiving stops work, revokes tokens, and cancels runs just like a
    // termination.
    let (state, _, _, _, _) = work_row(&store, &fence.work_id).await;
    assert_eq!(state, "stopped");
    assert!(token_revoked(&store, &fence.token_id).await);
    let (run_state, runnable, _, lease_owner, completed_at) =
        run_row(&store, &claimed.lease.run_id).await;
    assert_eq!(run_state, "cancelled");
    assert!(!runnable);
    assert_eq!(lease_owner, None);
    assert!(completed_at.is_some());

    let commit = store
        .with_workspace_context(&workspace_id, async {
            store
                .commit_harness(
                    &claimed.lease,
                    HarnessCommit {
                        run: HarnessRunUpdate {
                            state: Some("completed".to_owned()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
        })
        .await;
    assert!(
        matches!(&commit, Err(StoreError::Invalid(message)) if message == "session is archived"),
        "commit_harness must reject archived sessions, got {commit:?}"
    );

    let update = store
        .authorized_update_session(
            &access.as_access(),
            &session_id,
            &SessionUpdate {
                title: Some(Some("renamed".to_owned())),
                metadata: None,
                tools: None,
                mcp_servers: None,
            },
        )
        .await;
    assert!(
        matches!(&update, Err(StoreError::Conflict(message)) if message == "session is archived"),
        "update_session must reject archived sessions, got {update:?}"
    );

    let status = store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await;
    assert!(
        matches!(&status, Err(StoreError::Conflict(message)) if message == "session is archived"),
        "set_session_status must reject archived sessions, got {status:?}"
    );
}

#[tokio::test]
async fn renew_harness_lease_rejects_bad_ttl_and_stale_ownership() {
    let store = setup().await;
    let (workspace_id, _session_id, _env_id) = claimable_session(&store).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "lease-owner", 300)
        .await
        .expect("claim")
        .expect("queued run");
    let lease = claimed.lease.clone();

    // Non-positive TTLs never extend anything.
    for bad_ttl in [0, -5] {
        assert!(
            matches!(
                store.renew_harness_lease(&lease, bad_ttl).await,
                Err(StoreError::Invalid(message))
                    if message == "lease_ttl_seconds must be positive"
            ),
            "ttl {bad_ttl} must be rejected"
        );
    }
    // A TTL that overflows the expiry timestamp is rejected instead of
    // wrapping.
    assert!(
        matches!(
            store.renew_harness_lease(&lease, i64::MAX).await,
            Err(StoreError::Invalid(message)) if message == "lease ttl is out of range"
        ),
        "ttl overflow must be rejected"
    );
    // A different owner or epoch cannot renew someone else's lease.
    let impersonator = ma_store::harness::HarnessLease {
        owner_id: "intruder".to_owned(),
        ..lease.clone()
    };
    assert!(
        !store
            .renew_harness_lease(&impersonator, 60)
            .await
            .expect("impersonated renewal")
    );
    let stale_epoch = ma_store::harness::HarnessLease {
        epoch: lease.epoch + 1,
        ..lease.clone()
    };
    assert!(
        !store
            .renew_harness_lease(&stale_epoch, 60)
            .await
            .expect("stale-epoch renewal")
    );

    // The live owner extends the lease...
    let before: OffsetDateTime =
        sqlx::query_scalar("SELECT lease_expires_at FROM harness_runs WHERE id = $1")
            .bind(&lease.run_id)
            .fetch_one(store.pool())
            .await
            .expect("lease expiry");
    assert!(
        store
            .renew_harness_lease(&lease, 600)
            .await
            .expect("owner renewal")
    );
    let after: OffsetDateTime =
        sqlx::query_scalar("SELECT lease_expires_at FROM harness_runs WHERE id = $1")
            .bind(&lease.run_id)
            .fetch_one(store.pool())
            .await
            .expect("lease expiry after renewal");
    assert!(
        after > before,
        "renewal must extend the lease: {before} -> {after}"
    );

    // ...but an expired lease can never be renewed in place.
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 minute' WHERE id = $1",
    )
    .bind(&lease.run_id)
    .execute(store.pool())
    .await
    .expect("expire lease");
    assert!(
        !store
            .renew_harness_lease(&lease, 600)
            .await
            .expect("expired-lease renewal")
    );
}

#[tokio::test]
async fn max_active_sessions_admission_blocks_at_limit_and_releases_on_termination() {
    let store = setup().await;
    let workspace_id = unique("ws_active_limit");
    let agent_id = unique("agt_active_limit");
    let env_id = unique("env_active_limit");
    seed_workspace(
        &store,
        &workspace_id,
        &agent_id,
        &env_id,
        &default_agent_config(),
    )
    .await;
    store
        .set_workspace_limits(
            &workspace_id,
            ma_store::usage::WorkspaceLimitsUpdate {
                max_active_sessions: Some(1),
                ..ma_store::usage::WorkspaceLimitsUpdate::default()
            },
            "test",
        )
        .await
        .expect("set limits");
    let first = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    let first_id = first.id.clone();
    store
        .create_session(&first, &kms(), "test")
        .await
        .expect("first active session");
    let second = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    assert!(matches!(
        store.create_session(&second, &kms(), "test").await,
        Err(StoreError::RateLimited(_))
    ));
    store
        .set_session_status(&workspace_id, &first_id, "terminated", None, "test")
        .await
        .expect("terminate first session");
    let replacement = new_session_input(&workspace_id, &agent_id, &env_id, Vec::new());
    store
        .create_session(&replacement, &kms(), "test")
        .await
        .expect("admission after termination");
}
