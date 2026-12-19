// SPDX-License-Identifier: Apache-2.0

//! Focused regression tests for the work-queue hot-path refactors: shared-lock
//! token fencing, claim rotation, exclusive polling, and heartbeat/stop/ack
//! outcome semantics. Each test runs against a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::future::Future;
use std::time::Duration;

use base64::Engine;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::kms::LocalKms;
use ma_store::sessions::{AgentSelection, NewSession, NewSessionEvent, SessionUpdate};
use ma_store::work::{EnvironmentWorkRow, SessionFence, WorkHeartbeat};
use serde_json::{Value, json};
use support::db::unique;
use support::wait::wait_until_ok;
use time::format_description::well_known::Rfc3339;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error>::from(format!($($arg)*)));
        }
    };
}
#[path = "work_queue_hotpath/reaper_cases.rs"]
mod reaper_cases;

async fn connect_migrated(url: &str) -> TestResult<Store> {
    Ok(support::db::connect_migrated(url).await?)
}

async fn with_temp_database<F, Fut>(prefix: &str, run: F)
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = TestResult>,
{
    support::db::with_temp_database(prefix, run).await;
}

struct Seeded {
    workspace_id: String,
    agent_id: String,
    env_id: String,
}

async fn seed_workspace(store: &Store) -> TestResult<Seeded> {
    let workspace_id = unique("ws_work");
    let agent_id = unique("agt");
    let env_id = unique("env");
    sqlx::query("INSERT INTO workspaces (id, name) VALUES ($1, $1)")
        .bind(&workspace_id)
        .execute(store.pool())
        .await?;
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(&agent_id)
    .bind(&workspace_id)
    .bind(&agent_id)
    .execute(store.pool())
    .await?;
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config) \
         VALUES ($1, 1, $2, $3)",
    )
    .bind(&agent_id)
    .bind(&workspace_id)
    .bind(json!({
        "name": "agent",
        "model": "mock-model",
        "tools": [],
        "mcp_servers": []
    }))
    .execute(store.pool())
    .await?;
    sqlx::query(
        "INSERT INTO environments (id, workspace_id, name, config) VALUES ($1, $2, $3, $4)",
    )
    .bind(&env_id)
    .bind(&workspace_id)
    .bind(&env_id)
    .bind(json!({"type": "self_hosted"}))
    .execute(store.pool())
    .await?;
    Ok(Seeded {
        workspace_id,
        agent_id,
        env_id,
    })
}

fn new_event(event_type: &str) -> NewSessionEvent {
    let id = unique("sevt");
    NewSessionEvent {
        payload: json!({
            "type": event_type,
            "id": id,
            "content": [{"type": "text", "text": "hello"}]
        }),
        id,
        event_type: event_type.to_owned(),
        thread_id: None,
        outcome: None,
    }
}

async fn create_session(
    store: &Store,
    seeded: &Seeded,
    event_types: &[&str],
) -> TestResult<String> {
    let initial_events = event_types
        .iter()
        .map(|event_type| new_event(event_type))
        .collect();
    let input = NewSession {
        id: unique("sesn"),
        primary_thread_id: unique("thrd"),
        workspace_id: seeded.workspace_id.clone(),
        agent: AgentSelection {
            id: seeded.agent_id.clone(),
            version: None,
            overrides: None,
        },
        environment_id: seeded.env_id.clone(),
        deployment_id: None,
        title: None,
        metadata: json!({}),
        vault_ids: Vec::new(),
        resources: Vec::new(),
        initial_events,
    };
    let session_id = input.id.clone();
    store
        .create_session(&input, &LocalKms::new("work-queue-hotpath-test"), "test")
        .await?;
    Ok(session_id)
}

fn decode_token(secret: &str) -> TestResult<String> {
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(secret)?;
    let parsed: Value = serde_json::from_slice(&decoded)?;
    let token = parsed["sessions_token"]
        .as_str()
        .ok_or("secret is missing sessions_token")?;
    Ok(token.to_owned())
}

async fn authenticate_fence(store: &Store, secret: &str) -> TestResult<(String, SessionFence)> {
    let token = decode_token(secret)?;
    let auth = store
        .authenticate_session_token(&token)
        .await?
        .ok_or("session token was not found")?;
    let fence = SessionFence {
        workspace_id: auth.workspace_id.clone(),
        session_id: auth.session_id.clone(),
        work_id: auth.work_id.clone(),
        token_id: auth.token_id.clone(),
        claim_generation: auth.claim_generation,
    };
    Ok((token, fence))
}

async fn expect_stale_write(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    fence: &SessionFence,
    context: &str,
) -> TestResult {
    let event = new_event("user.message");
    let error = store
        .append_events(
            workspace_id,
            session_id,
            std::slice::from_ref(&event),
            None,
            Some(fence),
            "test",
        )
        .await
        .err()
        .ok_or_else(|| format!("{context}: token-fenced write unexpectedly succeeded"))?;
    ensure!(
        matches!(&error, StoreError::SessionTokenStale),
        "{context}: expected SessionTokenStale, got {error:?}"
    );
    Ok(())
}

async fn expect_precondition(
    store: &Store,
    workspace_id: &str,
    env_id: &str,
    work_id: &str,
    expected_last_heartbeat: Option<&str>,
    fence: Option<&SessionFence>,
    context: &str,
) -> TestResult {
    let error = store
        .heartbeat_environment_work(
            workspace_id,
            env_id,
            work_id,
            expected_last_heartbeat,
            None,
            fence,
        )
        .await
        .err()
        .ok_or_else(|| format!("{context}: heartbeat unexpectedly succeeded"))?;
    ensure!(
        matches!(&error, StoreError::PreconditionFailed(_)),
        "{context}: expected PreconditionFailed, got {error:?}"
    );
    Ok(())
}

async fn expect_stale_stop(
    store: &Store,
    workspace_id: &str,
    env_id: &str,
    work_id: &str,
    fence: &SessionFence,
    context: &str,
) -> TestResult {
    let error = store
        .stop_environment_work(workspace_id, env_id, work_id, false, Some(fence))
        .await
        .err()
        .ok_or_else(|| format!("{context}: stop unexpectedly succeeded"))?;
    ensure!(
        matches!(&error, StoreError::SessionTokenStale),
        "{context}: expected SessionTokenStale, got {error:?}"
    );
    Ok(())
}

fn expect_conflict<T: std::fmt::Debug>(result: Result<T, StoreError>, context: &str) -> TestResult {
    match result {
        Err(StoreError::Conflict(_)) => Ok(()),
        other => Err(format!("{context}: expected Conflict, got {other:?}").into()),
    }
}

fn expect_not_found<T: std::fmt::Debug>(
    result: Result<T, StoreError>,
    context: &str,
) -> TestResult {
    match result {
        Err(StoreError::NotFound) => Ok(()),
        other => Err(format!("{context}: expected NotFound, got {other:?}").into()),
    }
}

#[tokio::test]
async fn token_fenced_writes_share_work_lock_while_stop_waits() {
    with_temp_database("runtide_work_shared_lock", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = &seeded.workspace_id;
        let env_id = &seeded.env_id;
        let session_id = create_session(&store, &seeded, &["user.message"]).await?;

        let (claimed, secret) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-a"), 5_000)
            .await?
            .ok_or("expected queued work to claim")?;
        ensure!(
            claimed.state == "queued",
            "unexpected claim state {}",
            claimed.state
        );
        let acked = store
            .ack_environment_work(workspace_id, env_id, &claimed.id, Some("worker-a"))
            .await?;
        ensure!(
            acked.state == "starting",
            "unexpected ack state {}",
            acked.state
        );
        let (_token, fence) = authenticate_fence(&store, &secret).await?;

        // Hold a shared row lock as another concurrent token-fenced writer would.
        let mut hold = store.pool().begin().await?;
        let locked: Option<String> = sqlx::query_scalar(
            "SELECT id FROM environment_work \
             WHERE workspace_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(workspace_id)
        .bind(&claimed.id)
        .fetch_optional(&mut *hold)
        .await?;
        ensure!(
            locked.as_deref() == Some(claimed.id.as_str()),
            "failed to hold shared lock on work row"
        );

        // Two fenced writes on the same claim must both proceed under FOR SHARE.
        let event_a = new_event("user.message");
        let event_b = new_event("user.message");
        let store_a = store.clone();
        let store_b = store.clone();
        let ws_a = workspace_id.clone();
        let ws_b = workspace_id.clone();
        let session_a = session_id.clone();
        let session_b = session_id.clone();
        let fence_a = fence.clone();
        let fence_b = fence.clone();
        let writes = async move {
            tokio::join!(
                store_a.append_events(
                    &ws_a,
                    &session_a,
                    std::slice::from_ref(&event_a),
                    None,
                    Some(&fence_a),
                    "test"
                ),
                store_b.append_events(
                    &ws_b,
                    &session_b,
                    std::slice::from_ref(&event_b),
                    None,
                    Some(&fence_b),
                    "test"
                ),
            )
        };
        let (write_a, write_b) = timeout(Duration::from_secs(3), writes)
            .await
            .map_err(|_| "token-fenced writes blocked on the held shared lock")?;
        let rows_a = write_a?;
        let rows_b = write_b?;
        ensure!(rows_a.len() == 1, "expected one row from first write");
        ensure!(rows_b.len() == 1, "expected one row from second write");

        // A fenced stop needs FOR UPDATE and must wait for the shared lock.
        let store_stop = store.clone();
        let ws_stop = workspace_id.clone();
        let env_stop = env_id.clone();
        let work_stop = claimed.id.clone();
        let fence_stop = fence.clone();
        let stop_handle = tokio::spawn(async move {
            store_stop
                .stop_environment_work(&ws_stop, &env_stop, &work_stop, false, Some(&fence_stop))
                .await
        });

        let settled = wait_until_ok(Duration::from_secs(10), || async {
            if stop_handle.is_finished() {
                return Ok::<bool, sqlx::Error>(true);
            }
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                    SELECT 1 FROM pg_stat_activity \
                    WHERE datname = current_database() \
                      AND pid <> pg_backend_pid() \
                      AND wait_event_type = 'Lock' \
                      AND query ILIKE 'select%from environment_work%for update%' \
                )",
            )
            .fetch_one(store.pool())
            .await?;
            Ok(waiting)
        })
        .await?;
        let observed_wait = settled && !stop_handle.is_finished();
        ensure!(
            observed_wait,
            "stop did not wait on the shared work-row lock"
        );
        ensure!(
            !stop_handle.is_finished(),
            "stop finished while the shared work-row lock was still held"
        );

        hold.rollback().await?;
        let joined = timeout(Duration::from_secs(3), stop_handle)
            .await
            .map_err(|_| "stop did not complete after shared lock release")?;
        let stopped = joined.map_err(|error| format!("stop task join failed: {error}"))??;
        ensure!(
            stopped.state == "stopping",
            "unexpected stop state {}",
            stopped.state
        );
        ensure!(
            stopped.stop_requested_at.is_some(),
            "stop request timestamp was not recorded"
        );

        expect_stale_write(
            &store,
            workspace_id,
            &session_id,
            &fence,
            "write after stopping",
        )
        .await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn claim_rotation_fences_stale_tokens_and_preserves_outcomes() {
    with_temp_database("runtide_work_rotation_fence", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = &seeded.workspace_id;
        let env_id = &seeded.env_id;
        let session_id = create_session(&store, &seeded, &["user.message"]).await?;

        let (first_claim, first_secret) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-a"), 5_000)
            .await?
            .ok_or("expected initial claim")?;
        let work_id = first_claim.id.clone();
        let first_generation = first_claim.claim_generation;
        ensure!(
            first_generation == 1,
            "unexpected first generation {first_generation}"
        );
        let (first_token, first_fence) = authenticate_fence(&store, &first_secret).await?;
        let acked = store
            .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
            .await?;
        ensure!(
            acked.state == "starting",
            "unexpected ack state {}",
            acked.state
        );
        let heartbeat = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                None,
                None,
                Some(&first_fence),
            )
            .await?;
        ensure!(
            heartbeat.state == "active" && heartbeat.lease_extended,
            "unexpected initial heartbeat: {heartbeat:?}"
        );
        ensure!(
            store.is_session_fence_alive(&first_fence).await?,
            "active fence must be alive before rotation"
        );

        // Expire the lease so a second worker reclaims and rotates the claim.
        sqlx::query(
            "UPDATE environment_work \
             SET claimed_at = now() - interval '1 hour', \
                 acknowledged_at = now() - interval '1 hour', \
                 latest_heartbeat_at = now() - interval '1 hour' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&work_id)
        .execute(store.pool())
        .await?;
        let (second_claim, second_secret) = store
            .poll_environment_work(workspace_id, env_id, Some("worker-b"), 1_000)
            .await?
            .ok_or("expected reclaimed work")?;
        ensure!(
            second_claim.id == work_id,
            "reclaim returned a different work id"
        );
        ensure!(
            second_claim.claim_generation == first_generation + 1,
            "claim generation did not rotate: {}",
            second_claim.claim_generation
        );
        ensure!(
            second_claim.claim_worker_id.as_deref() == Some("worker-b"),
            "reclaim worker mismatch: {:?}",
            second_claim.claim_worker_id
        );
        ensure!(second_claim.state == "queued", "unexpected reclaim state");

        let old_auth = store
            .authenticate_session_token(&first_token)
            .await?
            .ok_or("old token row missing after rotation")?;
        ensure!(
            old_auth.revoked_at.is_some(),
            "old token was not revoked on claim rotation"
        );
        let (second_token, second_fence) = authenticate_fence(&store, &second_secret).await?;
        ensure!(
            second_token != first_token,
            "rotation reused the bearer token"
        );
        ensure!(
            second_fence.claim_generation == second_claim.claim_generation,
            "new fence generation mismatch"
        );
        ensure!(
            !store.is_session_fence_alive(&first_fence).await?,
            "old fence must not be alive after rotation"
        );

        let stale_generation_fence = SessionFence {
            claim_generation: first_fence.claim_generation,
            ..second_fence.clone()
        };
        let missing_token_fence = SessionFence {
            token_id: unique("stok_missing"),
            ..second_fence.clone()
        };

        for (context, fence) in [
            ("old revoked token", &first_fence),
            ("stale generation with live token", &stale_generation_fence),
            ("missing token", &missing_token_fence),
        ] {
            expect_stale_write(&store, workspace_id, &session_id, fence, context).await?;
            expect_precondition(
                &store,
                workspace_id,
                env_id,
                &work_id,
                None,
                Some(fence),
                context,
            )
            .await?;
            expect_stale_stop(&store, workspace_id, env_id, &work_id, fence, context).await?;
        }

        // Queued work must be acknowledged before heartbeating, even with a live fence.
        let error = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                None,
                None,
                Some(&second_fence),
            )
            .await
            .err()
            .ok_or("queued heartbeat unexpectedly succeeded")?;
        match &error {
            StoreError::PreconditionFailed(message) => {
                ensure!(
                    message.contains("acknowledged"),
                    "unexpected queued heartbeat message: {message}"
                );
            }
            other => return Err(format!("queued heartbeat: {other:?}").into()),
        }

        // Rotation also fences the old worker's acknowledgement.
        expect_conflict(
            store
                .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
                .await,
            "stale worker ack",
        )?;
        let acked = store
            .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-b"))
            .await?;
        ensure!(acked.state == "starting", "unexpected reclaimed ack state");
        expect_conflict(
            store
                .ack_environment_work(workspace_id, env_id, &work_id, Some("worker-a"))
                .await,
            "stale worker ack after new ack",
        )?;

        // The new token remains valid for writes and heartbeats.
        let valid_event = new_event("user.message");
        let rows = store
            .append_events(
                workspace_id,
                &session_id,
                std::slice::from_ref(&valid_event),
                None,
                Some(&second_fence),
                "test",
            )
            .await?;
        ensure!(rows.len() == 1, "new fence write failed");

        let first_heartbeat = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                Some("NO_HEARTBEAT"),
                Some(60),
                Some(&second_fence),
            )
            .await?;
        ensure!(
            first_heartbeat.state == "active"
                && first_heartbeat.lease_extended
                && first_heartbeat.ttl_seconds == 60,
            "unexpected active heartbeat: {first_heartbeat:?}"
        );
        expect_precondition(
            &store,
            workspace_id,
            env_id,
            &work_id,
            Some("NO_HEARTBEAT"),
            Some(&second_fence),
            "repeated NO_HEARTBEAT",
        )
        .await?;
        let expected = first_heartbeat.last_heartbeat.format(&Rfc3339)?;
        let second_heartbeat = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                Some(&expected),
                None,
                Some(&second_fence),
            )
            .await?;
        ensure!(
            second_heartbeat.state == "active" && second_heartbeat.lease_extended,
            "unexpected matching-precondition heartbeat: {second_heartbeat:?}"
        );
        let error = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                Some("2020-01-01T00:00:00.000Z"),
                None,
                Some(&second_fence),
            )
            .await
            .err()
            .ok_or("mismatched heartbeat precondition unexpectedly succeeded")?;
        ensure!(
            matches!(&error, StoreError::PreconditionFailed(_)),
            "mismatched heartbeat precondition: {error:?}"
        );

        let stopping = store
            .stop_environment_work(workspace_id, env_id, &work_id, false, Some(&second_fence))
            .await?;
        ensure!(stopping.state == "stopping", "unexpected stopping state");
        ensure!(
            stopping.stop_requested_at.is_some(),
            "stop request time missing"
        );
        ensure!(
            stopping.stopped_at.is_none(),
            "graceful stop must not mark stopped_at"
        );
        ensure!(
            !store.is_session_fence_alive(&second_fence).await?,
            "stopping work must not report a live fence"
        );
        expect_stale_write(
            &store,
            workspace_id,
            &session_id,
            &second_fence,
            "write while stopping",
        )
        .await?;

        let stopping_heartbeat = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                None,
                Some(45),
                Some(&second_fence),
            )
            .await?;
        ensure!(
            stopping_heartbeat.state == "stopping"
                && !stopping_heartbeat.lease_extended
                && stopping_heartbeat.ttl_seconds == 45,
            "unexpected stopping heartbeat: {stopping_heartbeat:?}"
        );

        let stopped = store
            .stop_environment_work(workspace_id, env_id, &work_id, true, Some(&second_fence))
            .await?;
        ensure!(stopped.state == "stopped", "unexpected forced stop state");
        ensure!(
            stopped.stopped_at.is_some(),
            "forced stop must set stopped_at"
        );
        ensure!(
            stopped.claim_worker_id.is_none() && stopped.claimed_at.is_none(),
            "forced stop must release claim fields"
        );
        let stopped_heartbeat = store
            .heartbeat_environment_work(
                workspace_id,
                env_id,
                &work_id,
                None,
                None,
                Some(&second_fence),
            )
            .await?;
        ensure!(
            stopped_heartbeat.state == "stopped"
                && !stopped_heartbeat.lease_extended
                && stopped_heartbeat.ttl_seconds == 45,
            "unexpected stopped heartbeat: {stopped_heartbeat:?}"
        );
        expect_stale_stop(
            &store,
            workspace_id,
            env_id,
            &work_id,
            &second_fence,
            "stale-token stop after stopped",
        )
        .await?;
        expect_conflict(
            store
                .stop_environment_work(workspace_id, env_id, &work_id, false, None)
                .await,
            "stop already stopped without fence",
        )?;
        expect_stale_write(
            &store,
            workspace_id,
            &session_id,
            &second_fence,
            "write after stopped",
        )
        .await?;
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn concurrent_poll_claims_remain_exclusive_and_rotate_tokens() {
    with_temp_database("runtide_work_concurrent_poll", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = &seeded.workspace_id;
        let env_id = &seeded.env_id;

        for _ in 0..5 {
            create_session(&store, &seeded, &["user.message"]).await?;
        }
        let queued = store
            .list_environment_work(workspace_id, env_id, None, 100)
            .await?;
        ensure!(
            queued.len() == 5,
            "expected five queued work rows, got {}",
            queued.len()
        );
        let expected_ids: HashSet<String> = queued.iter().map(|row| row.id.clone()).collect();

        let mut handles = Vec::new();
        for index in 0..8 {
            let store = store.clone();
            let workspace_id = workspace_id.clone();
            let env_id = env_id.clone();
            let worker = format!("poll-{index}");
            handles.push(tokio::spawn(async move {
                let worker_for_call = worker.clone();
                let result = store
                    .poll_environment_work(&workspace_id, &env_id, Some(&worker_for_call), 1_000)
                    .await;
                (worker, result)
            }));
        }

        let mut claimed: HashMap<String, (String, SessionFence, EnvironmentWorkRow)> =
            HashMap::new();
        let mut tokens: HashSet<String> = HashSet::new();
        let mut empty = 0usize;
        for handle in handles {
            let (worker, result) = handle
                .await
                .map_err(|error| format!("poll task: {error}"))?;
            let Some((row, secret)) = result? else {
                empty += 1;
                continue;
            };
            ensure!(row.state == "queued", "polled row state {}", row.state);
            ensure!(row.claim_generation == 1, "unexpected polled generation");
            ensure!(
                row.claim_worker_id.as_deref() == Some(worker.as_str()),
                "poll worker mismatch: {:?} != {worker}",
                row.claim_worker_id
            );
            ensure!(
                expected_ids.contains(&row.id),
                "poll returned unknown work id {}",
                row.id
            );
            let (token, fence) = authenticate_fence(&store, &secret).await?;
            ensure!(
                fence.work_id == row.id
                    && fence.session_id == row.data_id
                    && fence.claim_generation == row.claim_generation,
                "token fence does not match claimed work"
            );
            ensure!(
                tokens.insert(token.clone()),
                "poll issued a duplicate bearer token"
            );
            ensure!(
                claimed
                    .insert(row.id.clone(), (token, fence, row))
                    .is_none(),
                "concurrent poll claimed the same work twice"
            );
        }
        ensure!(
            claimed.len() == 5,
            "expected five claims, got {}",
            claimed.len()
        );
        ensure!(empty == 3, "expected three empty polls, got {empty}");
        ensure!(
            claimed.keys().cloned().collect::<HashSet<_>>() == expected_ids,
            "claims did not cover every queued work row"
        );
        let extra = store
            .poll_environment_work(workspace_id, env_id, Some("poll-extra"), 1_000)
            .await?;
        ensure!(extra.is_none(), "fully claimed queue still returned work");

        // Concurrent reclaim of one expired claim: only one worker may win.
        let (target_id, (old_token, old_fence, _)) = claimed
            .iter()
            .next()
            .map(|(id, value)| (id.clone(), value.clone()))
            .ok_or("no claimed work available for reclaim")?;
        sqlx::query(
            "UPDATE environment_work \
             SET claimed_at = now() - interval '1 hour', \
                 acknowledged_at = CASE WHEN acknowledged_at IS NOT NULL THEN now() - interval '1 hour' END, \
                 latest_heartbeat_at = CASE WHEN latest_heartbeat_at IS NOT NULL THEN now() - interval '1 hour' END \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(workspace_id)
        .bind(&target_id)
        .execute(store.pool())
        .await?;

        let mut reclaim_handles = Vec::new();
        for index in 0..4 {
            let store = store.clone();
            let workspace_id = workspace_id.clone();
            let env_id = env_id.clone();
            let worker = format!("reclaim-{index}");
            reclaim_handles.push(tokio::spawn(async move {
                let result = store
                    .poll_environment_work(&workspace_id, &env_id, Some(&worker), 60_000)
                    .await;
                (worker, result)
            }));
        }
        let mut reclaimed = Vec::new();
        let mut reclaim_empty = 0usize;
        for handle in reclaim_handles {
            let (worker, result) = handle
                .await
                .map_err(|error| format!("reclaim task: {error}"))?;
            match result? {
                Some((row, secret)) => reclaimed.push((worker, row, secret)),
                None => reclaim_empty += 1,
            }
        }
        ensure!(
            reclaimed.len() == 1,
            "expected exactly one reclaim, got {}",
            reclaimed.len()
        );
        ensure!(
            reclaim_empty == 3,
            "expected three empty reclaim polls, got {reclaim_empty}"
        );
        let (winner, reclaimed_row, reclaimed_secret) = reclaimed.remove(0);
        ensure!(
            reclaimed_row.id == target_id,
            "reclaimed unexpected work id"
        );
        ensure!(
            reclaimed_row.claim_generation == 2,
            "reclaim did not rotate generation: {}",
            reclaimed_row.claim_generation
        );
        ensure!(
            reclaimed_row.claim_worker_id.as_deref() == Some(winner.as_str()),
            "reclaim worker mismatch"
        );
        let (new_token, new_fence) = authenticate_fence(&store, &reclaimed_secret).await?;
        ensure!(new_token != old_token, "reclaim reused token");
        ensure!(
            new_fence.claim_generation == 2,
            "new fence generation mismatch: {}",
            new_fence.claim_generation
        );
        let old_auth = store
            .authenticate_session_token(&old_token)
            .await?
            .ok_or("old reclaim token missing")?;
        ensure!(
            old_auth.revoked_at.is_some(),
            "old token must be revoked on reclaim"
        );

        let session_id = reclaimed_row.data_id.clone();
        expect_stale_write(
            &store,
            workspace_id,
            &session_id,
            &old_fence,
            "stale fence after concurrent reclaim",
        )
        .await?;
        let acked = store
            .ack_environment_work(workspace_id, env_id, &target_id, Some(&winner))
            .await?;
        ensure!(acked.state == "starting", "unexpected reclaim ack state");
        let event = new_event("user.message");
        let rows = store
            .append_events(
                workspace_id,
                &session_id,
                std::slice::from_ref(&event),
                None,
                Some(&new_fence),
                "test",
            )
            .await?;
        ensure!(rows.len() == 1, "new reclaim fence write failed");
        Ok(())
    })
    .await;
}
