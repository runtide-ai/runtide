// SPDX-License-Identifier: Apache-2.0

//! Fault-injection and concurrency regression tests for session-token claim
//! fences: the shared fence-liveness monitor (`FenceMonitor` via
//! `SessionEventFanout::watch_fence`), trigger-injected database failures
//! during work transitions and token-fenced event appends, and concurrent
//! stop/heartbeat races with explicit terminal-state and exactly-once
//! transition assertions. Each test runs against a fresh temporary database.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::error::Error;
use std::future::Future;
use std::time::Duration;

use base64::Engine;
use ma_server::session_fanout::SessionEventFanout;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::kms::LocalKms;
use ma_store::sessions::{AgentSelection, NewSession, NewSessionEvent};
use ma_store::work::{EnvironmentWorkRow, SessionFence};
use serde_json::{Value, json};
use support::db::unique;
use time::OffsetDateTime;
use tokio::sync::watch;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Grace period in which a watch is expected to flip to `false`. The monitor
/// polls every second; three seconds tolerates two missed ticks.
const FLIP_TIMEOUT: Duration = Duration::from_secs(3);
/// Window (slightly over two monitor intervals) used to prove a watch keeps
/// reporting `true` while an unrelated fence changes.
const SETTLE_TRUE: Duration = Duration::from_millis(1_600);
/// Upper bound for any individual spawned work-queue call.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

macro_rules! ensure {
    ($condition:expr, $($arg:tt)*) => {
        if !$condition {
            return Err(Box::<dyn Error>::from(format!($($arg)*)));
        }
    };
}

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
    let workspace_id = unique("ws_fence");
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
        .create_session(&input, &LocalKms::new("work-fence-faults-test"), "test")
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

struct ActiveWork {
    work: EnvironmentWorkRow,
    #[allow(dead_code)]
    token: String,
    fence: SessionFence,
}

/// Creates a session with a claimed, acknowledged, and active work item plus
/// a live session-token fence.
async fn active_work(store: &Store, seeded: &Seeded, worker: &str) -> TestResult<ActiveWork> {
    let session_id = create_session(store, seeded, &[]).await?;
    let ensured = store
        .ensure_harness_work(&seeded.workspace_id, &session_id, &seeded.env_id)
        .await?
        .ok_or("expected enqueued session work")?;
    let (claimed, secret) = store
        .poll_environment_work(&seeded.workspace_id, &seeded.env_id, Some(worker), 5_000)
        .await?
        .ok_or("expected claimable work")?;
    ensure!(
        claimed.id == ensured.id,
        "polled unrelated work item {}",
        claimed.id
    );
    let acked = store
        .ack_environment_work(
            &seeded.workspace_id,
            &seeded.env_id,
            &claimed.id,
            Some(worker),
        )
        .await?;
    ensure!(acked.state == "starting", "unexpected ack state");
    let (token, fence) = authenticate_fence(store, &secret).await?;
    let heartbeat = store
        .heartbeat_environment_work(
            &seeded.workspace_id,
            &seeded.env_id,
            &claimed.id,
            None,
            None,
            Some(&fence),
        )
        .await?;
    ensure!(
        heartbeat.state == "active" && heartbeat.lease_extended,
        "unexpected initial heartbeat: {heartbeat:?}"
    );
    Ok(ActiveWork {
        work: claimed,
        token,
        fence,
    })
}

/// Installs a trigger on `table` that raises `message` when `condition` holds.
async fn inject_write_fault(
    store: &Store,
    name: &str,
    table: &str,
    event: &str,
    condition: &str,
    message: &str,
) -> TestResult {
    let function = format!("ma_test_fail_{name}");
    sqlx::query(&format!(
        "CREATE OR REPLACE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $fn$ \
         BEGIN IF {condition} THEN RAISE EXCEPTION '{message}'; END IF; \
         RETURN NEW; END $fn$"
    ))
    .execute(store.pool())
    .await?;
    sqlx::query(&format!(
        "CREATE TRIGGER {name} BEFORE {event} ON {table} \
         FOR EACH ROW EXECUTE FUNCTION {function}()"
    ))
    .execute(store.pool())
    .await?;
    Ok(())
}

async fn remove_write_fault(store: &Store, name: &str, table: &str) -> TestResult {
    let function = format!("ma_test_fail_{name}");
    sqlx::query(&format!("DROP TRIGGER IF EXISTS {name} ON {table}"))
        .execute(store.pool())
        .await?;
    sqlx::query(&format!("DROP FUNCTION IF EXISTS {function}()"))
        .execute(store.pool())
        .await?;
    Ok(())
}

fn expect_injected(error: &StoreError, marker: &str, context: &str) -> TestResult {
    match error {
        StoreError::Database(source) => {
            let text = source.to_string();
            ensure!(
                text.contains(marker),
                "{context}: expected injected failure {marker:?}, got {text}"
            );
            Ok(())
        }
        other => {
            Err(format!("{context}: expected injected database failure, got {other:?}").into())
        }
    }
}

#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
struct WorkSnapshot {
    state: String,
    revision: i64,
    claim_worker_id: Option<String>,
    claimed_at: Option<OffsetDateTime>,
    acknowledged_at: Option<OffsetDateTime>,
    started_at: Option<OffsetDateTime>,
    latest_heartbeat_at: Option<OffsetDateTime>,
    stop_requested_at: Option<OffsetDateTime>,
    heartbeat_ttl_seconds: i32,
    stopped_at: Option<OffsetDateTime>,
    updated_at: Option<OffsetDateTime>,
}

async fn work_snapshot(
    store: &Store,
    workspace_id: &str,
    work_id: &str,
) -> TestResult<WorkSnapshot> {
    Ok(sqlx::query_as::<_, WorkSnapshot>(
        "SELECT state, revision, claim_worker_id, claimed_at, acknowledged_at, started_at, \
                latest_heartbeat_at, stop_requested_at, heartbeat_ttl_seconds, stopped_at, \
                updated_at \
         FROM environment_work WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(work_id)
    .fetch_one(store.pool())
    .await?)
}

async fn token_revoked_at(
    store: &Store,
    workspace_id: &str,
    token_id: &str,
) -> TestResult<Option<OffsetDateTime>> {
    Ok(sqlx::query_scalar(
        "SELECT revoked_at FROM session_tokens WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(token_id)
    .fetch_one(store.pool())
    .await?)
}

fn assert_watch_true(alive: bool, context: &str) -> TestResult {
    ensure!(alive, "{context}: watch flipped to false too early");
    Ok(())
}

async fn expect_watch_flip_false(rx: &mut watch::Receiver<bool>, context: &str) -> TestResult {
    if !*rx.borrow_and_update() {
        return Ok(());
    }
    timeout(FLIP_TIMEOUT, rx.changed())
        .await
        .map_err(|_| format!("{context}: watch did not flip to false within {FLIP_TIMEOUT:?}"))?
        .map_err(|_| format!("{context}: watch channel closed unexpectedly"))?;
    ensure!(
        !*rx.borrow_and_update(),
        "{context}: watch changed but still reports alive"
    );
    Ok(())
}

async fn expect_watch_stays_true(rx: &mut watch::Receiver<bool>, context: &str) -> TestResult {
    assert_watch_true(*rx.borrow_and_update(), context)?;
    match timeout(SETTLE_TRUE, rx.changed()).await {
        Err(_elapsed) => Ok(()),
        Ok(Ok(())) => {
            let alive = *rx.borrow_and_update();
            assert_watch_true(alive, context)
        }
        Ok(Err(_closed)) => Err(format!("{context}: watch channel closed unexpectedly").into()),
    }
}

// ---------------------------------------------------------------------------
// 1. FenceMonitor multi-fence liveness across workspaces
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fence_monitor_tracks_each_fence_independently_across_workspaces() {
    with_temp_database("runtide_fence_monitor_liveness", |url| async move {
        let store = connect_migrated(&url).await?;
        let workspace_one = seed_workspace(&store).await?;
        let workspace_two = seed_workspace(&store).await?;

        // Two live fences share workspace one's batch; a third lives in a
        // separate workspace group.
        let work_a = active_work(&store, &workspace_one, "worker-a").await?;
        let work_b = active_work(&store, &workspace_one, "worker-b").await?;
        let work_c = active_work(&store, &workspace_two, "worker-c").await?;

        let fanout = SessionEventFanout::new(store.clone());
        let mut watch_a = fanout.watch_fence(&work_a.fence).await?;
        // A second subscriber on the same fence shares the same watch state.
        let mut watch_a_shared = fanout.watch_fence(&work_a.fence).await?;
        let mut watch_b = fanout.watch_fence(&work_b.fence).await?;
        let mut watch_c = fanout.watch_fence(&work_c.fence).await?;

        // The monitor gets at least one full tick; none of these live fences
        // may be reported dead. Each watch must stay unchanged across a full
        // settle window; a flip wakes `changed()` immediately.
        let (a, a_shared, b, c) = tokio::join!(
            expect_watch_stays_true(&mut watch_a, "watch a initial"),
            expect_watch_stays_true(&mut watch_a_shared, "watch a shared initial"),
            expect_watch_stays_true(&mut watch_b, "watch b initial"),
            expect_watch_stays_true(&mut watch_c, "watch c initial"),
        );
        a?;
        a_shared?;
        b?;
        c?;

        // Change one: a graceful stop moves work A to `stopping`. Only A's
        // watches (both subscribers) may flip; B shares A's batch query and
        // must stay alive, C lives in another workspace group.
        let stopping = store
            .stop_environment_work(
                &workspace_one.workspace_id,
                &workspace_one.env_id,
                &work_a.work.id,
                false,
                Some(&work_a.fence),
            )
            .await?;
        ensure!(
            stopping.state == "stopping"
                && stopping.stop_requested_at.is_some()
                && stopping.stopped_at.is_none(),
            "unexpected graceful stop: {stopping:?}"
        );
        expect_watch_flip_false(&mut watch_a, "stopping work a").await?;
        expect_watch_flip_false(&mut watch_a_shared, "stopping work a (shared watch)").await?;
        expect_watch_stays_true(&mut watch_b, "work b while work a stops").await?;
        expect_watch_stays_true(&mut watch_c, "work c while work a stops").await?;

        // The stopped work then reaches the terminal `stopped` state; the
        // watch stays false (no resurrection).
        let stopped = store
            .stop_environment_work(
                &workspace_one.workspace_id,
                &workspace_one.env_id,
                &work_a.work.id,
                true,
                None,
            )
            .await?;
        ensure!(
            stopped.state == "stopped" && stopped.stopped_at.is_some(),
            "unexpected forced stop: {stopped:?}"
        );
        expect_watch_stays_true(&mut watch_b, "work b while work a finalizes").await?;
        ensure!(
            !*watch_a.borrow_and_update(),
            "work a watch came back after forced stop"
        );

        // Change two: revoking work B's token flips only B's watch.
        sqlx::query(
            "UPDATE session_tokens SET revoked_at = now() \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_one.workspace_id)
        .bind(&work_b.fence.token_id)
        .execute(store.pool())
        .await?;
        expect_watch_flip_false(&mut watch_b, "revoked token for work b").await?;
        expect_watch_stays_true(&mut watch_c, "work c while token b revoked").await?;
        ensure!(
            !*watch_a.borrow_and_update(),
            "work a watch came back after token b revocation"
        );

        // Change three: work C's lease expires under its heartbeat TTL.
        sqlx::query(
            "UPDATE environment_work SET latest_heartbeat_at = now() - interval '2 hours' \
             WHERE workspace_id = $1 AND id = $2",
        )
        .bind(&workspace_two.workspace_id)
        .bind(&work_c.work.id)
        .execute(store.pool())
        .await?;
        expect_watch_flip_false(&mut watch_c, "expired lease for work c").await?;

        // The store-level view agrees with every monitor decision.
        ensure!(
            !store.is_session_fence_alive(&work_a.fence).await?,
            "store reports stopping/stopped fence a alive"
        );
        ensure!(
            !store.is_session_fence_alive(&work_b.fence).await?,
            "store reports revoked fence b alive"
        );
        ensure!(
            !store.is_session_fence_alive(&work_c.fence).await?,
            "store reports expired fence c alive"
        );
        Ok(())
    })
    .await;
}

// ---------------------------------------------------------------------------
// 2. FenceMonitor query-failure injection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fence_monitor_flips_every_watch_when_liveness_query_fails() {
    with_temp_database("runtide_fence_monitor_query_fail", |url| async move {
        let store = connect_migrated(&url).await?;
        let workspace_one = seed_workspace(&store).await?;
        let workspace_two = seed_workspace(&store).await?;
        let work_a = active_work(&store, &workspace_one, "worker-a").await?;
        let work_b = active_work(&store, &workspace_one, "worker-b").await?;
        let work_c = active_work(&store, &workspace_two, "worker-c").await?;

        let fanout = SessionEventFanout::new(store.clone());
        let mut watch_a = fanout.watch_fence(&work_a.fence).await?;
        let mut watch_b = fanout.watch_fence(&work_b.fence).await?;
        let mut watch_c = fanout.watch_fence(&work_c.fence).await?;
        let (a, b, c) = tokio::join!(
            expect_watch_stays_true(&mut watch_a, "watch a pre-fault"),
            expect_watch_stays_true(&mut watch_b, "watch b pre-fault"),
            expect_watch_stays_true(&mut watch_c, "watch c pre-fault"),
        );
        a?;
        b?;
        c?;

        // Fault: make the batched liveness query fail for every workspace by
        // renaming `session_tokens` inside the temp database.
        sqlx::query("ALTER TABLE session_tokens RENAME TO session_tokens_poisoned")
            .execute(store.pool())
            .await?;
        expect_watch_flip_false(&mut watch_a, "watch a under poisoned schema").await?;
        expect_watch_flip_false(&mut watch_b, "watch b under poisoned schema").await?;
        expect_watch_flip_false(&mut watch_c, "watch c under poisoned schema").await?;
        // A query on the same missing relation fails at the store level too;
        // the injected fault is real, not a monitor false positive.
        let fault = store
            .is_session_fence_alive(&work_a.fence)
            .await
            .err()
            .ok_or("store read unexpectedly succeeded under poisoned schema")?;
        ensure!(
            matches!(&fault, StoreError::Database(_)),
            "expected database error under poisoned schema, got {fault:?}"
        );

        // Heal the schema: a fresh watch must start alive and stay alive,
        // proving the monitor loop survived the failing ticks.
        sqlx::query("ALTER TABLE session_tokens_poisoned RENAME TO session_tokens")
            .execute(store.pool())
            .await?;
        ensure!(
            store.is_session_fence_alive(&work_b.fence).await?,
            "fence b should be alive again after schema heal"
        );
        let mut revived_watch = fanout.watch_fence(&work_b.fence).await?;
        assert_watch_true(*revived_watch.borrow_and_update(), "revived watch initial")?;
        expect_watch_stays_true(&mut revived_watch, "revived watch after schema heal").await?;
        ensure!(
            !*watch_a.borrow_and_update()
                && !*watch_b.borrow_and_update()
                && !*watch_c.borrow_and_update(),
            "faulted watches must stay false after the schema heals"
        );

        // And the monitor is still driving flips: stopping work B must flip
        // the revived watch within the usual bound.
        store
            .stop_environment_work(
                &workspace_one.workspace_id,
                &workspace_one.env_id,
                &work_b.work.id,
                false,
                Some(&work_b.fence),
            )
            .await?;
        expect_watch_flip_false(&mut revived_watch, "revived watch after work b stops").await?;
        Ok(())
    })
    .await;
}

// ---------------------------------------------------------------------------
// 3a. work.rs transition fault atomicity
// ---------------------------------------------------------------------------

#[tokio::test]
async fn injected_stop_and_heartbeat_faults_roll_back_completely_and_retry_succeeds() {
    with_temp_database("runtide_work_transition_fault", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = &seeded.workspace_id;
        let env_id = &seeded.env_id;
        let active = active_work(&store, &seeded, "worker-a").await?;
        let work_id = &active.work.id;
        let fence = &active.fence;

        let baseline = work_snapshot(&store, workspace_id, work_id).await?;
        ensure!(
            baseline.state == "active" && baseline.stop_requested_at.is_none(),
            "unexpected baseline work: {baseline:?}"
        );
        ensure!(
            store.is_session_fence_alive(fence).await?,
            "fence must be alive before fault injection"
        );

        // Fault 1: every heartbeat lease-extension write aborts.
        inject_write_fault(
            &store,
            "fail_hb_write",
            "environment_work",
            "UPDATE",
            "NEW.latest_heartbeat_at IS DISTINCT FROM OLD.latest_heartbeat_at \
             OR NEW.heartbeat_ttl_seconds IS DISTINCT FROM OLD.heartbeat_ttl_seconds",
            "injected heartbeat failure",
        )
        .await?;
        let fault = store
            .heartbeat_environment_work(workspace_id, env_id, work_id, None, Some(45), Some(fence))
            .await
            .err()
            .ok_or("heartbeat unexpectedly succeeded under injected fault")?;
        expect_injected(&fault, "injected heartbeat failure", "failing heartbeat")?;
        ensure!(
            work_snapshot(&store, workspace_id, work_id).await? == baseline,
            "failed heartbeat left a partially updated work row"
        );
        ensure!(
            token_revoked_at(&store, workspace_id, &fence.token_id)
                .await?
                .is_none(),
            "failed heartbeat revoked the session token"
        );
        ensure!(
            store.is_session_fence_alive(fence).await?,
            "fence must survive a rolled-back heartbeat"
        );
        remove_write_fault(&store, "fail_hb_write", "environment_work").await?;

        // Retry after removing the trigger: accepted and observable.
        let retry = store
            .heartbeat_environment_work(workspace_id, env_id, work_id, None, Some(45), Some(fence))
            .await?;
        ensure!(
            retry.state == "active" && retry.lease_extended && retry.ttl_seconds == 45,
            "unexpected post-fault heartbeat: {retry:?}"
        );
        let after_heartbeat = work_snapshot(&store, workspace_id, work_id).await?;
        ensure!(
            after_heartbeat.revision == baseline.revision + 1
                && after_heartbeat.heartbeat_ttl_seconds == 45
                && after_heartbeat.latest_heartbeat_at.is_some(),
            "post-fault heartbeat did not commit exactly once: {after_heartbeat:?}"
        );

        // Fault 2: every stop transition write aborts.
        inject_write_fault(
            &store,
            "fail_stop_write",
            "environment_work",
            "UPDATE",
            "NEW.state IN ('stopping', 'stopped') \
             AND OLD.state IS DISTINCT FROM NEW.state",
            "injected stop failure",
        )
        .await?;
        let fault = store
            .stop_environment_work(workspace_id, env_id, work_id, false, Some(fence))
            .await
            .err()
            .ok_or("stop unexpectedly succeeded under injected fault")?;
        expect_injected(&fault, "injected stop failure", "failing stop")?;
        ensure!(
            work_snapshot(&store, workspace_id, work_id).await? == after_heartbeat,
            "failed stop left a partially updated work row"
        );
        ensure!(
            token_revoked_at(&store, workspace_id, &fence.token_id)
                .await?
                .is_none(),
            "failed stop revoked the session token"
        );
        ensure!(
            store.is_session_fence_alive(fence).await?,
            "fence must survive a rolled-back stop"
        );
        remove_write_fault(&store, "fail_stop_write", "environment_work").await?;

        // Retry succeeds and drives the normal stopping -> stopped tail.
        let stopping = store
            .stop_environment_work(workspace_id, env_id, work_id, false, Some(fence))
            .await?;
        ensure!(
            stopping.state == "stopping" && stopping.stopped_at.is_none(),
            "unexpected post-fault graceful stop: {stopping:?}"
        );
        let stopped = store
            .stop_environment_work(workspace_id, env_id, work_id, true, None)
            .await?;
        ensure!(
            stopped.state == "stopped"
                && stopped.stopped_at.is_some()
                && stopped.claim_worker_id.is_none()
                && stopped.claimed_at.is_none(),
            "unexpected post-fault forced stop: {stopped:?}"
        );
        Ok(())
    })
    .await;
}

// ---------------------------------------------------------------------------
// 3b. Concurrent graceful stop vs heartbeat
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_graceful_stop_and_heartbeat_commit_exactly_one_write_each() {
    with_temp_database("runtide_work_concurrent_stop_heartbeat", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = seeded.workspace_id.clone();
        let env_id = seeded.env_id.clone();
        let active = active_work(&store, &seeded, "worker-a").await?;
        let work_id = active.work.id.clone();
        let before = work_snapshot(&store, &workspace_id, &work_id).await?;
        ensure!(
            before.state == "active"
                && before.stop_requested_at.is_none()
                && before.heartbeat_ttl_seconds != 120,
            "unexpected pre-race work: {before:?}"
        );

        let stop_store = store.clone();
        let stop_ws = workspace_id.clone();
        let stop_env = env_id.clone();
        let stop_work = work_id.clone();
        let stop_fence = active.fence.clone();
        let stop_handle = tokio::spawn(async move {
            timeout(
                CALL_TIMEOUT,
                stop_store.stop_environment_work(
                    &stop_ws,
                    &stop_env,
                    &stop_work,
                    false,
                    Some(&stop_fence),
                ),
            )
            .await
        });

        let hb_store = store.clone();
        let hb_ws = workspace_id.clone();
        let hb_env = env_id.clone();
        let hb_work = work_id.clone();
        let hb_fence = active.fence.clone();
        let heartbeat_handle = tokio::spawn(async move {
            timeout(
                CALL_TIMEOUT,
                hb_store.heartbeat_environment_work(
                    &hb_ws,
                    &hb_env,
                    &hb_work,
                    None,
                    Some(120),
                    Some(&hb_fence),
                ),
            )
            .await
        });

        let stop_result = stop_handle
            .await
            .map_err(|error| format!("stop task join failed: {error}"))?
            .map_err(|_| "concurrent stop did not finish in time")?;
        let heartbeat_result = heartbeat_handle
            .await
            .map_err(|error| format!("heartbeat task join failed: {error}"))?
            .map_err(|_| "concurrent heartbeat did not finish in time")?;

        // A graceful stop and a fenced heartbeat commute: whichever order the
        // row lock resolves in, both calls must succeed.
        let stopping = stop_result?;
        ensure!(
            stopping.state == "stopping" && stopping.stop_requested_at.is_some(),
            "unexpected concurrent stop outcome: {stopping:?}"
        );
        let heartbeat = heartbeat_result?;
        match heartbeat.state {
            "active" => ensure!(
                heartbeat.lease_extended,
                "pre-stop heartbeat must have extended the lease: {heartbeat:?}"
            ),
            "stopping" => ensure!(
                !heartbeat.lease_extended,
                "post-stop heartbeat must not extend a lease: {heartbeat:?}"
            ),
            other => return Err(format!("unexpected concurrent heartbeat state {other}").into()),
        }

        // Terminal state and exactly-once accounting: each call wrote the row
        // exactly once, so revision advanced by two with a single transition
        // into `stopping` and no stop completion.
        let after = work_snapshot(&store, &workspace_id, &work_id).await?;
        ensure!(
            after.state == "stopping"
                && after.stop_requested_at.is_some()
                && after.stopped_at.is_none(),
            "unexpected terminal state after stop/heartbeat race: {after:?}"
        );
        ensure!(
            after.revision == before.revision + 2,
            "expected exactly one row write per racing call, revision went {} -> {}",
            before.revision,
            after.revision
        );
        ensure!(
            after.heartbeat_ttl_seconds == 120 && after.latest_heartbeat_at.is_some(),
            "heartbeat from the race was not persisted: {after:?}"
        );
        ensure!(
            after.claim_worker_id.as_deref() == Some("worker-a")
                && after.claimed_at.is_some()
                && after.claimed_at == before.claimed_at,
            "graceful stop must not release the claim: {after:?}"
        );
        ensure!(
            !store.is_session_fence_alive(&active.fence).await?,
            "stopping work must not keep the fence alive"
        );
        Ok(())
    })
    .await;
}

// ---------------------------------------------------------------------------
// 3c. Concurrent forced stops
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_forced_stops_elect_one_winner_with_a_single_transition() {
    with_temp_database("runtide_work_concurrent_forced_stop", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = seeded.workspace_id.clone();
        let env_id = seeded.env_id.clone();
        let active = active_work(&store, &seeded, "worker-a").await?;
        let work_id = active.work.id.clone();
        let before = work_snapshot(&store, &workspace_id, &work_id).await?;
        ensure!(before.state == "active", "unexpected pre-race work");

        let mut handles = Vec::new();
        for index in 0..3 {
            let stop_store = store.clone();
            let stop_ws = workspace_id.clone();
            let stop_env = env_id.clone();
            let stop_work = work_id.clone();
            handles.push(tokio::spawn(async move {
                let worker = format!("racer-{index}");
                let result = timeout(
                    CALL_TIMEOUT,
                    stop_store.stop_environment_work(&stop_ws, &stop_env, &stop_work, true, None),
                )
                .await;
                (worker, result)
            }));
        }

        let mut accepted = 0usize;
        let mut conflicts = 0usize;
        for handle in handles {
            let (worker, result) = handle
                .await
                .map_err(|error| format!("racer task join failed: {error}"))?;
            let result = result.map_err(|_| format!("{worker} stop did not finish in time"))?;
            match result {
                Ok(row) => {
                    ensure!(
                        row.state == "stopped" && row.stopped_at.is_some(),
                        "{worker}: accepted stop must be terminal: {row:?}"
                    );
                    accepted += 1;
                }
                Err(StoreError::Conflict(message)) => {
                    ensure!(
                        message.contains("already stopped"),
                        "{worker}: unexpected conflict message: {message}"
                    );
                    conflicts += 1;
                }
                Err(other) => {
                    return Err(format!("{worker}: unexpected stop error: {other:?}").into());
                }
            }
        }
        ensure!(
            accepted == 1 && conflicts == 2,
            "expected one accepted forced stop and two conflicts, got {accepted}/{conflicts}"
        );

        // The single winner produced exactly one row transition: one extra
        // revision, terminal state, and the claim released.
        let after = work_snapshot(&store, &workspace_id, &work_id).await?;
        ensure!(
            after.state == "stopped"
                && after.stopped_at.is_some()
                && after.claim_worker_id.is_none()
                && after.claimed_at.is_none(),
            "unexpected terminal forced-stop state: {after:?}"
        );
        ensure!(
            after.revision == before.revision + 1,
            "forced stop transitioned more than once, revision went {} -> {}",
            before.revision,
            after.revision
        );
        ensure!(
            !store.is_session_fence_alive(&active.fence).await?,
            "stopped work must not keep the fence alive"
        );
        Ok(())
    })
    .await;
}

// ---------------------------------------------------------------------------
// 4. Aborted token-fenced append_events transaction
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
struct AppendSnapshot {
    event_count: i64,
    max_seq: i64,
    outbox_count: i64,
    session_revision: i64,
    audit_count: i64,
    harness_count: i64,
}

async fn append_snapshot(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> TestResult<AppendSnapshot> {
    Ok(sqlx::query_as::<_, AppendSnapshot>(
        "SELECT \
            (SELECT COUNT(*) FROM session_events WHERE session_id = $1) AS event_count, \
            (SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = $1) AS max_seq, \
            (SELECT COUNT(*) FROM event_outbox WHERE session_id = $1) AS outbox_count, \
            (SELECT revision FROM sessions WHERE workspace_id = $2 AND id = $1) AS session_revision, \
            (SELECT COUNT(*) FROM audit_log \
              WHERE workspace_id = $2 AND resource_id = $1) AS audit_count, \
            (SELECT COUNT(*) FROM harness_runs WHERE session_id = $1) AS harness_count",
    )
    .bind(session_id)
    .bind(workspace_id)
    .fetch_one(store.pool())
    .await?)
}

#[tokio::test]
async fn aborted_outbox_insert_in_fenced_append_leaves_no_trace_and_retries_cleanly() {
    with_temp_database("runtide_append_outbox_abort", |url| async move {
        let store = connect_migrated(&url).await?;
        let seeded = seed_workspace(&store).await?;
        let workspace_id = &seeded.workspace_id;
        let session_id = create_session(&store, &seeded, &["user.message"]).await?;
        let (claimed, secret) = store
            .poll_environment_work(workspace_id, &seeded.env_id, Some("worker-a"), 5_000)
            .await?
            .ok_or("expected claimable work")?;
        store
            .ack_environment_work(workspace_id, &seeded.env_id, &claimed.id, Some("worker-a"))
            .await?;
        let (_token, fence) = authenticate_fence(&store, &secret).await?;

        let baseline = append_snapshot(&store, workspace_id, &session_id).await?;
        ensure!(
            baseline.event_count >= 1 && baseline.max_seq >= 1,
            "expected seeded events in baseline: {baseline:?}"
        );

        let batch = vec![new_event("user.message"), new_event("user.message")];
        let ids: Vec<String> = batch.iter().map(|event| event.id.clone()).collect();
        // The injected fault fails the SECOND outbox row of this batch: the
        // canonical event rows and the first outbox row were already written
        // inside the same transaction, so only a real rollback can erase
        // every trace.
        let fail_seq = baseline.max_seq + 2;
        inject_write_fault(
            &store,
            "fail_outbox_row",
            "event_outbox",
            "INSERT",
            &format!("NEW.event_seq = {fail_seq}"),
            "injected outbox failure",
        )
        .await?;
        let fault = store
            .append_events(
                workspace_id,
                &session_id,
                &batch,
                None,
                Some(&fence),
                "test",
            )
            .await
            .err()
            .ok_or("append unexpectedly succeeded under injected fault")?;
        expect_injected(&fault, "injected outbox failure", "failing append")?;

        // Complete rollback: no session events, no outbox rows, no sequence
        // consumption, no session revision bump, no audit or harness wake.
        ensure!(
            append_snapshot(&store, workspace_id, &session_id).await? == baseline,
            "aborted append left partial writes behind"
        );
        for event_id in &ids {
            let stored: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND id = $3)",
            )
            .bind(workspace_id)
            .bind(&session_id)
            .bind(event_id)
            .fetch_one(store.pool())
            .await?;
            ensure!(!stored, "aborted append persisted event row {event_id}");
            let outboxed: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM event_outbox \
                 WHERE workspace_id = $1 AND session_id = $2 AND event_id = $3)",
            )
            .bind(workspace_id)
            .bind(&session_id)
            .bind(event_id)
            .fetch_one(store.pool())
            .await?;
            ensure!(
                !outboxed,
                "aborted append persisted outbox row for event {event_id}"
            );
        }
        ensure!(
            store.is_session_fence_alive(&fence).await?,
            "aborted append must not disturb the claim fence"
        );
        remove_write_fault(&store, "fail_outbox_row", "event_outbox").await?;

        // Retry of the identical batch succeeds and each event lands exactly
        // once, continuing the sequence without a gap from the aborted call.
        let rows = store
            .append_events(
                workspace_id,
                &session_id,
                &batch,
                None,
                Some(&fence),
                "test",
            )
            .await?;
        ensure!(
            rows.len() == 2,
            "expected two retried rows, got {}",
            rows.len()
        );
        ensure!(
            rows[0].seq == baseline.max_seq + 1 && rows[1].seq == baseline.max_seq + 2,
            "retry did not continue the sequence gaplessly: [{}, {}] after {}",
            rows[0].seq,
            rows[1].seq,
            baseline.max_seq
        );
        let after = append_snapshot(&store, workspace_id, &session_id).await?;
        ensure!(
            after.event_count == baseline.event_count + 2
                && after.outbox_count == baseline.outbox_count + 2
                && after.max_seq == baseline.max_seq + 2,
            "retry did not land exactly one canonical and outbox row per event: {after:?}"
        );
        ensure!(
            after.session_revision == baseline.session_revision + 1,
            "retry must bump the session revision exactly once: {after:?}"
        );
        for event_id in &ids {
            let duplicates: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM session_events \
                 WHERE workspace_id = $1 AND session_id = $2 AND id = $3",
            )
            .bind(workspace_id)
            .bind(&session_id)
            .bind(event_id)
            .fetch_one(store.pool())
            .await?;
            ensure!(
                duplicates == 1,
                "event {event_id} stored {duplicates} times after retry"
            );
            let outbox_rows: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM event_outbox \
                 WHERE workspace_id = $1 AND session_id = $2 AND event_id = $3",
            )
            .bind(workspace_id)
            .bind(&session_id)
            .bind(event_id)
            .fetch_one(store.pool())
            .await?;
            ensure!(
                outbox_rows == 1,
                "event {event_id} outboxed {outbox_rows} times after retry"
            );
        }
        Ok(())
    })
    .await;
}
