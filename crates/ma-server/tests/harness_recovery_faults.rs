// SPDX-License-Identifier: Apache-2.0

//! Crash-recovery and fault-injection tests for the native harness runtime.
//!
//! Every test runs against a freshly migrated temporary database so the
//! injected PostgreSQL trigger (the fault) cannot leak into other suites. The
//! faults abort the *recovery* commit; the assertions then check that the
//! rolled-back run left no partial artifacts behind, that the work stays
//! recoverable, and that a later owner settles it exactly once.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "harness_recovery_faults/pending_confirmation_recovery.rs"]
mod pending_confirmation_recovery;
#[path = "../../../tests/support/mod.rs"]
mod support;
#[path = "harness_recovery_faults/usage_ledger_recovery.rs"]
mod usage_ledger_recovery;
#[path = "harness_recovery_faults/wake_suite.rs"]
mod wake_suite;

use std::collections::VecDeque;
use std::error::Error;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, KMS_KEY};
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::events;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, TextDeltaEvent, TextEndEvent,
    TextStartEvent, ToolCallEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_server::{AppState, build_router};
use ma_store::blob::LocalBlobStore;
use ma_store::harness::{
    HarnessAttemptWrite, HarnessCommit, HarnessLease, HarnessModelAttemptRow, HarnessRunUpdate,
    HarnessSessionUpdate, HarnessToolCallRow, HarnessToolCallWrite,
};
use ma_store::kms::LocalKms;
use ma_store::sessions::{NewSessionEvent, SessionEventRow};
use ma_store::{Store, StoreError};
use serde_json::{Value, json};
use support::db::{create_temp_database, drop_temp_database};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Unknown-outcome text the harness must emit for a lost worker claim.
const UNKNOWN_TOOL_RESULT: &str = "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.";
/// Result text the harness must emit for a call abandoned by an interrupt.
const INTERRUPTED_RESULT: &str = "interrupted: the execution was lost before this tool finished; it was not re-run automatically";
/// Trigger name of the injected commit fault.
const FAULT_TRIGGER: &str = "harness_recovery_fault_test";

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

/// A bootstrapped workspace wired to a fresh temporary database.
struct Env {
    store: Store,
    router: Router,
    workspace_id: String,
    admin_key: String,
    blob_dir: PathBuf,
}

impl Env {
    async fn connect(url: &str) -> TestResult<Self> {
        let store = connect_migrated(url).await?;
        let workspace_id = new_id(IdPrefix::Workspace);
        let (workspace, issued) = store
            .bootstrap_workspace(
                &workspace_id,
                &new_id(IdPrefix::ApiKey),
                &workspace_id,
                true,
            )
            .await?;
        let blob_dir =
            std::env::temp_dir().join(format!("runtide-recovery-faults-{}", workspace.id));
        let mut state = AppState::for_tests(store.clone());
        state.blob = Arc::new(LocalBlobStore::new(blob_dir.clone()));
        state.kms = Arc::new(LocalKms::new(KMS_KEY));
        state.max_body_bytes = 4 * 1024 * 1024;
        Ok(Self {
            store,
            router: build_router(state),
            workspace_id: workspace.id,
            admin_key: issued.key,
            blob_dir,
        })
    }

    fn cleanup_dir(&self) {
        let _ = std::fs::remove_dir_all(&self.blob_dir);
    }
}

/// Runs `run` against a dedicated temporary database and always drops it.
async fn with_env<F, Fut>(prefix: &str, run: F)
where
    F: FnOnce(Env) -> Fut,
    Fut: Future<Output = TestResult>,
{
    let admin = support::db::connect_admin().await;
    let (name, fresh_url) = create_temp_database(&admin, prefix).await;
    let outcome = match Env::connect(&fresh_url).await {
        Ok(env) => run(env).await,
        Err(error) => Err(error),
    };
    drop_temp_database(&admin, &name).await;
    drop(admin);
    if let Err(error) = outcome {
        panic!("{prefix} failed: {error}");
    }
}

// ---------------------------------------------------------------------------
// Wire setup helpers (the same flows the production server exposes).
// ---------------------------------------------------------------------------

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, &[]).await
}

fn builtin_toolset() -> Value {
    json!([{"type": "agent_toolset_20260401"}])
}

fn confirmation_toolset() -> Value {
    json!([
        {"type": "agent_toolset_20260401", "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]},
        {"type": "custom", "name": "lookup", "description": "lookup", "input_schema": {"type": "object"}}
    ])
}

async fn create_agent(router: &Router, key: &str, tools: Value) -> TestResult<String> {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": format!("agent-{}", new_id(IdPrefix::Agent)),
            "model": "claude-sonnet-4-6",
            "tools": tools,
        })),
    )
    .await;
    ensure!(status == StatusCode::OK, "create agent: {agent}");
    Ok(agent["id"].as_str().expect("agent id").to_owned())
}

async fn create_environment(router: &Router, key: &str) -> TestResult<String> {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({
            "name": format!("env-{}", new_id(IdPrefix::Environment)),
            "config": {"type": "self_hosted"},
        })),
    )
    .await;
    ensure!(
        status == StatusCode::OK,
        "create environment: {environment}"
    );
    Ok(environment["id"].as_str().expect("env id").to_owned())
}

async fn create_env_key(router: &Router, admin_key: &str, env_id: &str) -> TestResult<String> {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
    )
    .await;
    ensure!(status == StatusCode::OK, "create environment key: {issued}");
    Ok(issued["key"].as_str().expect("key").to_owned())
}

async fn create_session(
    router: &Router,
    key: &str,
    agent_id: &str,
    env_id: &str,
) -> TestResult<String> {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "run"}]
            }],
        })),
    )
    .await;
    ensure!(status == StatusCode::OK, "create session: {session}");
    Ok(session["id"].as_str().expect("session id").to_owned())
}

fn parsed_secret_token(work: &Value) -> String {
    let secret = work["secret"].as_str().expect("secret string");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    parsed["sessions_token"]
        .as_str()
        .expect("sessions_token")
        .to_owned()
}

async fn claim_work(router: &Router, env_key: &str, env_id: &str) -> TestResult<(String, String)> {
    let (status, claimed) = send(
        router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(env_key),
        None,
    )
    .await;
    ensure!(status == StatusCode::OK, "poll work: {claimed}");
    ensure!(
        claimed.get("id").and_then(Value::as_str).is_some(),
        "the worker poll must return a work item: {claimed}"
    );
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let (status, acked) = send(
        router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(env_key),
        None,
    )
    .await;
    ensure!(status == StatusCode::OK, "ack work: {acked}");
    Ok((work_id, token))
}

async fn post_session_events(
    router: &Router,
    auth: Auth<'_>,
    session_id: &str,
    events: Value,
) -> TestResult {
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        auth,
        Some(json!({"events": events})),
    )
    .await;
    ensure!(status == StatusCode::OK, "append session events: {body}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Direct database observation helpers.
// ---------------------------------------------------------------------------

async fn event_rows(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> TestResult<Vec<SessionEventRow>> {
    Ok(store
        .load_all_session_events(workspace_id, session_id)
        .await?)
}

fn count_type(rows: &[SessionEventRow], event_type: &str) -> usize {
    rows.iter()
        .filter(|row| row.event_type == event_type)
        .count()
}

fn data_of<'a>(rows: &'a [SessionEventRow], event_type: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| row.event_type == event_type)
        .map(|row| &row.data)
        .collect()
}

fn row_id(rows: &[SessionEventRow], event_type: &str) -> String {
    rows.iter()
        .find(|row| row.event_type == event_type)
        .map(|row| row.id.clone())
        .unwrap_or_default()
}

fn text_at(data: &Value) -> String {
    data["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

fn field(data: &Value, key: &str) -> String {
    data.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn ends_for_start<'a>(rows: &'a [SessionEventRow], start_id: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| {
            row.event_type == "span.model_request_end"
                && row
                    .data
                    .get("model_request_start_id")
                    .and_then(Value::as_str)
                    == Some(start_id)
        })
        .map(|row| &row.data)
        .collect()
}

/// Fails unless the session's canonical event sequence is gap-free.
async fn assert_gap_free_sequence(store: &Store, session_id: &str) -> TestResult<i64> {
    let (count, min_seq, max_seq): (i64, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT count(*), min(seq), max(seq) FROM session_events WHERE session_id = $1",
    )
    .bind(session_id)
    .fetch_one(store.pool())
    .await?;
    ensure!(
        min_seq == Some(1) && max_seq == Some(count),
        "canonical event sequence is not contiguous: count={count} min={min_seq:?} max={max_seq:?}"
    );
    Ok(count)
}

#[derive(Debug)]
struct RunRow {
    id: String,
    state: String,
    runnable: bool,
    lease_owner: Option<String>,
}

async fn run_row(store: &Store, workspace_id: &str, session_id: &str) -> TestResult<RunRow> {
    let (id, state, runnable, lease_owner): (String, String, bool, Option<String>) =
        sqlx::query_as(
            "SELECT id, state, runnable, lease_owner FROM harness_runs \
             WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(session_id)
        .fetch_one(store.pool())
        .await?;
    Ok(RunRow {
        id,
        state,
        runnable,
        lease_owner,
    })
}

async fn session_row(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> TestResult<(String, Option<Value>)> {
    let (status, stop_reason): (String, Option<Value>) = sqlx::query_as(
        "SELECT status, stop_reason FROM sessions WHERE workspace_id = $1 AND id = $2",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(store.pool())
    .await?;
    Ok((status, stop_reason))
}

async fn call_state(store: &Store, tool_use_id: &str) -> TestResult<(String, Option<String>)> {
    let row: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT state, result_event_id FROM harness_tool_calls WHERE tool_use_id = $1",
    )
    .bind(tool_use_id)
    .fetch_optional(store.pool())
    .await?;
    Ok(row.unwrap_or_else(|| ("missing".to_owned(), None)))
}

async fn open_calls(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> TestResult<Vec<HarnessToolCallRow>> {
    Ok(store
        .list_session_tool_calls(workspace_id, session_id)
        .await?)
}

async fn attempts(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> TestResult<Vec<HarnessModelAttemptRow>> {
    Ok(store
        .list_harness_attempts(workspace_id, session_id)
        .await?)
}

/// Simulates the owner process dying: its lease stops protecting the run.
async fn expire_harness_lease(store: &Store, run_id: &str) -> TestResult {
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
    )
    .bind(run_id)
    .execute(store.pool())
    .await?;
    Ok(())
}

/// Simulates a worker that claimed work and then died without heartbeating.
async fn expire_worker_heartbeat(store: &Store, work_id: &str) -> TestResult {
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '2 seconds', \
             latest_heartbeat_at = now() - interval '2 seconds', \
             acknowledged_at = now() - interval '2 seconds', \
             heartbeat_ttl_seconds = 1 \
         WHERE id = $1",
    )
    .bind(work_id)
    .execute(store.pool())
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Fault injection.
// ---------------------------------------------------------------------------

const FAULT_FUNCTION: &str = "CREATE OR REPLACE FUNCTION harness_recovery_fault_test() \
     RETURNS trigger LANGUAGE plpgsql AS $$ \
     BEGIN \
       RAISE EXCEPTION 'injected harness recovery commit failure'; \
     END \
     $$";

async fn install_fault_function(store: &Store) -> TestResult {
    sqlx::query(FAULT_FUNCTION).execute(store.pool()).await?;
    Ok(())
}

/// Fails every canonical append of `event_type` while armed.
async fn arm_event_fault(store: &Store, event_type: &str) -> TestResult {
    disarm_fault(store).await?;
    install_fault_function(store).await?;
    sqlx::query(&format!(
        "CREATE TRIGGER {FAULT_TRIGGER} BEFORE INSERT ON session_events \
         FOR EACH ROW WHEN (NEW.type = '{event_type}') \
         EXECUTE FUNCTION harness_recovery_fault_test()"
    ))
    .execute(store.pool())
    .await?;
    Ok(())
}

/// Fails every tool-call projection write that completes a call.
async fn arm_projection_fault(store: &Store) -> TestResult {
    disarm_fault(store).await?;
    install_fault_function(store).await?;
    sqlx::query(&format!(
        "CREATE TRIGGER {FAULT_TRIGGER} BEFORE UPDATE ON harness_tool_calls \
         FOR EACH ROW WHEN (NEW.state = 'completed') \
         EXECUTE FUNCTION harness_recovery_fault_test()"
    ))
    .execute(store.pool())
    .await?;
    Ok(())
}

async fn disarm_fault(store: &Store) -> TestResult {
    for table in ["session_events", "harness_tool_calls"] {
        sqlx::query(&format!(
            "DROP TRIGGER IF EXISTS {FAULT_TRIGGER} ON {table}"
        ))
        .execute(store.pool())
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Scripted model provider.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum MockReply {
    Text(String),
    Tool { name: String, input: Value },
    Tools { calls: Vec<(String, Value)> },
}

#[derive(Debug, Default)]
struct MockState {
    replies: VecDeque<MockReply>,
    requests: usize,
}

#[derive(Debug)]
struct MockRoute {
    state: Mutex<MockState>,
}

impl MockRoute {
    fn new(replies: Vec<MockReply>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockState {
                replies: replies.into(),
                requests: 0,
            }),
        })
    }

    fn requests(&self) -> usize {
        self.state.lock().unwrap().requests
    }
}

fn reply_stream(reply: MockReply) -> Result<EventStream, ProviderFailure> {
    match reply {
        MockReply::Text(text) => {
            let mut events = text_events(&text);
            events.push(finish_event(FinishReason::Stop));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        MockReply::Tool { name, input } => {
            let events = vec![
                Ok(StreamEvent::ToolCall(ToolCallEvent {
                    id: "toolu_mock".to_owned(),
                    name,
                    namespace: None,
                    input,
                    provider_executed: None,
                    native: None,
                })),
                finish_event(FinishReason::ToolCalls),
            ];
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        MockReply::Tools { calls } => {
            let mut events: Vec<Result<StreamEvent, ProviderFailure>> = Vec::new();
            for (index, (name, input)) in calls.into_iter().enumerate() {
                events.push(Ok(StreamEvent::ToolCall(ToolCallEvent {
                    id: format!("toolu_mock_{index}"),
                    name,
                    namespace: None,
                    input,
                    provider_executed: None,
                    native: None,
                })));
            }
            events.push(finish_event(FinishReason::ToolCalls));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
    }
}

fn text_events(text: &str) -> Vec<Result<StreamEvent, ProviderFailure>> {
    if text.is_empty() {
        return Vec::new();
    }
    vec![
        Ok(StreamEvent::TextStart(TextStartEvent {
            id: "text_1".to_owned(),
            native: None,
        })),
        Ok(StreamEvent::TextDelta(TextDeltaEvent {
            id: "text_1".to_owned(),
            text: text.to_owned(),
            native: None,
        })),
        Ok(StreamEvent::TextEnd(TextEndEvent {
            id: "text_1".to_owned(),
            text: None,
            native: None,
        })),
    ]
}

fn finish_event(reason: FinishReason) -> Result<StreamEvent, ProviderFailure> {
    Ok(StreamEvent::Finish(FinishEvent {
        finish: FinishDetails::new(reason),
        usage: Some(Usage {
            input_tokens: Some(10),
            output_tokens: Some(5),
            ..Default::default()
        }),
        message: None,
        native: None,
    }))
}

#[async_trait]
impl ModelProviderRoute for MockRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let reply = {
            let mut state = self.state.lock().unwrap();
            state.requests += 1;
            state.replies.pop_front()
        };
        let Some(reply) = reply else {
            return Err(ProviderFailure {
                message: "no scripted reply left".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        reply_stream(reply)
    }
}

struct MockResolver(Arc<MockRoute>);

impl ModelRouteResolver for MockResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn runtime(store: &Store, route: &Arc<MockRoute>, owner_id: &str) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(MockResolver(route.clone())),
        owner_id.to_owned(),
        30,
        3,
        10,
    )
}

// ---------------------------------------------------------------------------
// Seeded crash states.
// ---------------------------------------------------------------------------

fn model_request_start_event(id: &str) -> NewSessionEvent {
    NewSessionEvent {
        payload: json!({
            "type": "span.model_request_start",
            "id": id,
            "processed_at": events::now_timestamp(),
        }),
        id: id.to_owned(),
        event_type: "span.model_request_start".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

fn user_interrupt_event() -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({"type": "user.interrupt", "id": id}),
        id,
        event_type: "user.interrupt".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

fn duplicate_tool_result_event(tool_use_id: &str) -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({
            "type": "agent.tool_result",
            "id": id,
            "tool_use_id": tool_use_id,
            "content": [{"type": "text", "text": "written by a stale owner"}],
            "is_error": true,
            "processed_at": events::now_timestamp(),
        }),
        id,
        event_type: "agent.tool_result".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

fn completed_write(
    tool_use_id: &str,
    family: &str,
    name: &str,
    result_event_id: &str,
) -> HarnessToolCallWrite {
    HarnessToolCallWrite {
        tool_use_id: tool_use_id.to_owned(),
        family: family.to_owned(),
        name: name.to_owned(),
        state: "completed".to_owned(),
        result_event_id: Some(result_event_id.to_owned()),
        ..Default::default()
    }
}

/// The state a crashed owner leaves behind: a model attempt that started but
/// never finished, committed under a lease nobody renews.
struct CrashedStream {
    lease: HarnessLease,
    run_id: String,
    start_id: String,
    attempt_id: String,
}

async fn seed_crashed_model_stream(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
    owner_id: &str,
) -> TestResult<CrashedStream> {
    // A crashing owner only ever leaves a run behind that it had claimed, so
    // wake the parked run first, exactly as follow-up input would.
    sqlx::query(
        "UPDATE harness_runs SET runnable = true, wake_reason = 'user.message', updated_at = now() \
         WHERE workspace_id = $1 AND session_id = $2 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(workspace_id)
    .bind(session_id)
    .execute(store.pool())
    .await?;
    let claimed = store
        .claim_harness_run(Some(workspace_id), owner_id, 30)
        .await?
        .ok_or("a freshly created session must expose a claimable harness run")?;
    let start_id = new_id(IdPrefix::Event);
    let attempt_id = format!("matt_{}", uuid::Uuid::now_v7().simple());
    store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                events: vec![model_request_start_event(&start_id)],
                session: Some(HarnessSessionUpdate {
                    status: Some("running".to_owned()),
                    stop_reason: Some(Value::Null),
                    usage: None,
                }),
                run: HarnessRunUpdate {
                    state: Some("running".to_owned()),
                    ..Default::default()
                },
                attempts: vec![HarnessAttemptWrite {
                    id: attempt_id.clone(),
                    start_event_id: start_id.clone(),
                    provider_id: "mock".to_owned(),
                    wire_model: "mock-model".to_owned(),
                    request_manifest: json!({"provider_id": "mock", "wire_model": "mock-model"}),
                    state: "started".to_owned(),
                    provider_state: json!({}),
                    usage: json!({
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "cache_creation_input_tokens": 0,
                        "cache_read_input_tokens": 0,
                    }),
                    error: None,
                }],
                ..Default::default()
            },
        )
        .await?;
    // The owner is now "dead": its lease stops protecting the run, so any
    // other runtime may take the abandoned work over.
    expire_harness_lease(store, &claimed.run.id).await?;
    Ok(CrashedStream {
        lease: claimed.lease,
        run_id: claimed.run.id,
        start_id,
        attempt_id,
    })
}

/// A builtin tool call dispatched to a worker that is still holding its claim.
struct DispatchedCall {
    session_id: String,
    tool_use_id: String,
    work_id: String,
}

async fn dispatch_builtin_call(
    env: &Env,
    agent_id: &str,
    env_id: &str,
    env_key: &str,
    route: &Arc<MockRoute>,
    owner_id: &str,
) -> TestResult<DispatchedCall> {
    let session_id = create_session(&env.router, &env.admin_key, agent_id, env_id).await?;
    let harness = runtime(&env.store, route, owner_id);
    ensure!(
        harness.run_once(Some(&env.workspace_id)).await?,
        "the first pass must claim the freshly created run"
    );
    let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
    let tool_uses = data_of(&rows, "agent.tool_use");
    ensure!(
        tool_uses.len() == 1,
        "expected exactly one dispatched tool call: {rows:?}"
    );
    let tool_use_id = field(tool_uses[0], "id");
    ensure!(
        !tool_use_id.is_empty(),
        "the tool_use event must carry its canonical id"
    );
    let (work_id, _token) = claim_work(&env.router, env_key, env_id).await?;
    let (state, result_event_id) = call_state(&env.store, &tool_use_id).await?;
    ensure!(
        state == "dispatched" && result_event_id.is_none(),
        "the tool call must be dispatched with no result yet: {state} {result_event_id:?}"
    );
    Ok(DispatchedCall {
        session_id,
        tool_use_id,
        work_id,
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// A recovery commit that dies halfway (injected as a failing canonical event
/// append) must roll back completely, keep the run recoverable, and let the
/// next pass settle the lost call exactly once with unknown-outcome semantics.
#[tokio::test]
async fn recovery_commit_fault_rolls_back_and_settles_the_call_once() {
    with_env("runtide_hrf_events", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;
        let route = MockRoute::new(vec![
            MockReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            MockReply::Text("after-recovery".to_owned()),
        ]);
        let dispatch = dispatch_builtin_call(
            &env,
            &agent_id,
            &env_id,
            &env_key,
            &route,
            "owner-crashed",
        )
        .await?;
        expire_worker_heartbeat(&env.store, &dispatch.work_id).await?;
        let session_id = dispatch.session_id;
        let tool_use_id = dispatch.tool_use_id;

        let before = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let before_count = assert_gap_free_sequence(&env.store, &session_id).await?;
        ensure!(
            count_type(&before, "agent.tool_result") == 0,
            "the dispatch pass must not materialize a tool result"
        );
        let run_before = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            run_before.state == "waiting_worker" && run_before.lease_owner.is_none(),
            "the dispatch pass must park on the worker with a released lease: {run_before:?}"
        );
        let (session_status, stop_reason) =
            session_row(&env.store, &env.workspace_id, &session_id).await?;

        // Inject the fault into the recovery commit, then wake the parked run.
        arm_event_fault(&env.store, "agent.tool_result").await?;
        let harness = runtime(&env.store, &route, "owner-crashed");
        let woken = harness
            .reap_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            woken >= 1,
            "the expired worker claim must wake the run, got {woken}"
        );

        // `run_once` swallows processing errors: it still reports that a run
        // was claimed even though the recovery commit aborted.
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "a claimed run with a faulted commit must still report work"
        );

        // Nothing partial may survive the rolled-back commit.
        let after = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            after.len() == before.len(),
            "a faulted recovery commit must append no canonical events: {} -> {}",
            before.len(),
            after.len()
        );
        ensure!(
            assert_gap_free_sequence(&env.store, &session_id).await? == before_count,
            "the faulted commit must not consume event sequences"
        );
        ensure!(
            count_type(&after, "agent.tool_result") == 0,
            "no partial tool result may be committed"
        );
        let (state, result_event_id) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "dispatched" && result_event_id.is_none(),
            "the tool-call projection must not advance on a faulted commit: {state} {result_event_id:?}"
        );
        let run_after = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            !matches!(
                run_after.state.as_str(),
                "completed" | "cancelled" | "failed"
            ),
            "the run must stay recoverable after a faulted commit: {:?}",
            run_after.state
        );
        ensure!(
            run_after.lease_owner.as_deref() == Some("owner-crashed"),
            "the crashed owner keeps its lease until it expires: {:?}",
            run_after.lease_owner
        );
        let (still_status, still_stop) =
            session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            still_status == session_status && still_stop == stop_reason,
            "the session projection must be untouched: {still_status} {still_stop:?} vs \
             {session_status} {stop_reason:?}"
        );
        let work = env
            .store
            .get_environment_work(&env.workspace_id, &env_id, &dispatch.work_id)
            .await?;
        ensure!(
            work.state == "stopped",
            "recovery stops the dead claim before committing, got {}",
            work.state
        );

        // With the fault removed and the crashed owner's lease expired, the
        // work must be settled exactly once.
        disarm_fault(&env.store).await?;
        expire_harness_lease(&env.store, &run_after.id).await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the run must be claimable again once its lease expires"
        );

        let final_rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&final_rows, "agent.tool_result");
        ensure!(
            results.len() == 1,
            "recovery must settle the lost call exactly once: {} results",
            results.len()
        );
        ensure!(
            field(results[0], "tool_use_id") == tool_use_id,
            "the settled result must belong to the lost call"
        );
        ensure!(
            text_at(results[0]) == UNKNOWN_TOOL_RESULT,
            "a lost worker claim keeps unknown-outcome semantics: {}",
            text_at(results[0])
        );
        ensure!(
            results[0]["is_error"] == json!(true),
            "an unknown outcome must be reported as an error"
        );
        let result_event_id = row_id(&final_rows, "agent.tool_result");
        let (state, projection_result) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed"
                && projection_result.as_deref() == Some(result_event_id.as_str()),
            "the projection must point at the single canonical result: {state} {projection_result:?}"
        );
        ensure!(
            open_calls(&env.store, &env.workspace_id, &session_id)
                .await?
                .is_empty(),
            "no tool call may stay open after recovery"
        );

        // One model round before the crash, one after: balanced spans, no
        // dangling attempt.
        ensure!(
            count_type(&final_rows, "span.model_request_start") == 2,
            "one dispatch round plus one recovery round"
        );
        ensure!(
            count_type(&final_rows, "span.model_request_end") == 2,
            "every model request span must be closed exactly once"
        );
        ensure!(
            route.requests() == 2,
            "the faulted run must not burn an extra model request, got {}",
            route.requests()
        );
        let attempt_rows = attempts(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            attempt_rows.len() == 2
                && attempt_rows.iter().all(|attempt| attempt.state == "completed"
                    && attempt.ended_at.is_some()),
            "no model attempt may be left open: {:?}",
            attempt_rows
                .iter()
                .map(|attempt| (&attempt.id, &attempt.state))
                .collect::<Vec<_>>()
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "the recovered session must reach idle/end_turn: {status} {stop_reason:?}"
        );
        let messages = data_of(&final_rows, "agent.message");
        ensure!(
            messages
                .iter()
                .any(|data| text_at(data) == "after-recovery"),
            "the recovered turn must produce the model answer"
        );
        let run = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            run.state == "completed" && !run.runnable && run.lease_owner.is_none(),
            "the recovered run must finish cleanly: {run:?}"
        );

        // Repeating the sweep is a no-op: settled work stays settled.
        ensure!(
            !harness.run_once(Some(&env.workspace_id)).await?,
            "a completed run must not be claimable again"
        );
        let repeated = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            repeated.len() == final_rows.len(),
            "an idempotent sweep must not append events"
        );
        ensure!(
            count_type(&repeated, "agent.tool_result") == 1,
            "the canonical result stays unique across repeated recovery"
        );
        assert_gap_free_sequence(&env.store, &session_id).await?;
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// Two runtimes racing for the same expired work must produce one settlement,
/// and the owner that lost the lease may never overwrite the new one.
#[tokio::test]
async fn concurrent_recoverers_settle_once_and_a_stale_owner_cannot_commit() {
    with_env("runtide_hrf_race", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;
        let route = MockRoute::new(vec![
            MockReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            MockReply::Text("after-race".to_owned()),
        ]);
        let dispatch =
            dispatch_builtin_call(&env, &agent_id, &env_id, &env_key, &route, "owner-seed").await?;
        expire_worker_heartbeat(&env.store, &dispatch.work_id).await?;
        let session_id = dispatch.session_id;
        let tool_use_id = dispatch.tool_use_id;
        let run_before = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            run_before.lease_owner.is_none(),
            "the parked run must be claimable by any owner: {run_before:?}"
        );

        let owner_a = runtime(&env.store, &route, "owner-a");
        let owner_b = runtime(&env.store, &route, "owner-b");
        let woken = owner_a
            .reap_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(woken >= 1, "the expired claim must wake the run");
        let (claimed_a, claimed_b) = tokio::join!(
            owner_a.run_once(Some(&env.workspace_id)),
            owner_b.run_once(Some(&env.workspace_id))
        );
        let (claimed_a, claimed_b) = (claimed_a?, claimed_b?);
        ensure!(
            claimed_a != claimed_b,
            "exactly one owner may take the run: a={claimed_a} b={claimed_b}"
        );

        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1,
            "concurrent recoverers must settle the call exactly once: {} results",
            results.len()
        );
        ensure!(
            text_at(results[0]) == UNKNOWN_TOOL_RESULT,
            "the raced settlement must keep unknown-outcome semantics"
        );
        ensure!(
            count_type(&rows, "session.status_idle") == 1,
            "only one owner may close the turn"
        );
        ensure!(
            count_type(&rows, "span.model_request_start") == 2
                && count_type(&rows, "span.model_request_end") == 2,
            "the race must not duplicate model request spans: {:?}",
            rows.iter()
                .map(|row| row.event_type.as_str())
                .collect::<Vec<_>>()
        );
        ensure!(
            route.requests() == 2,
            "only one owner may run the model round, got {}",
            route.requests()
        );
        let attempt_rows = attempts(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            attempt_rows.len() == 2
                && attempt_rows
                    .iter()
                    .all(|attempt| attempt.state == "completed" && attempt.ended_at.is_some()),
            "the race must leave exactly two finished attempts: {:?}",
            attempt_rows
                .iter()
                .map(|attempt| (&attempt.id, &attempt.state))
                .collect::<Vec<_>>()
        );
        let (state, projection_result) = call_state(&env.store, &tool_use_id).await?;
        ensure!(
            state == "completed" && projection_result.is_some(),
            "the winner must finish the projection: {state} {projection_result:?}"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "the raced session must reach a single idle/end_turn: {status} {stop_reason:?}"
        );
        let run = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            run.state == "completed" && run.lease_owner.is_none(),
            "the raced run must end in one terminal state: {run:?}"
        );
        assert_gap_free_sequence(&env.store, &session_id).await?;

        // Lease fencing: an owner whose lease was taken over may not commit
        // over the new owner's settlement.
        let stale_route = MockRoute::new(vec![
            MockReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            MockReply::Text("after-takeover".to_owned()),
        ]);
        let takeover = dispatch_builtin_call(
            &env,
            &agent_id,
            &env_id,
            &env_key,
            &stale_route,
            "owner-seed-2",
        )
        .await?;
        expire_worker_heartbeat(&env.store, &takeover.work_id).await?;
        let sweeper = runtime(&env.store, &stale_route, "sweeper");
        let woken = sweeper
            .reap_expired_worker_runs(Some(&env.workspace_id))
            .await?;
        ensure!(
            woken >= 1,
            "the takeover session's expired claim must wake its run"
        );
        let stale = env
            .store
            .claim_harness_run(Some(&env.workspace_id), "stale-owner", 30)
            .await?
            .ok_or("the woken run must be claimable by the stale owner")?;
        ensure!(
            stale.run.session_id == takeover.session_id
                && stale.run.lease_owner.as_deref() == Some("stale-owner"),
            "the stale owner must hold the run before the takeover: {:?}",
            stale.run
        );
        expire_harness_lease(&env.store, &stale.run.id).await?;
        let fresh = runtime(&env.store, &stale_route, "fresh-owner");
        ensure!(
            fresh.run_once(Some(&env.workspace_id)).await?,
            "the fresh owner must recover the run whose lease expired"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &takeover.session_id).await?;
        let canonical_id = row_id(&rows, "agent.tool_result");
        ensure!(
            count_type(&rows, "agent.tool_result") == 1,
            "the new owner must commit exactly one canonical result"
        );
        let count_before = assert_gap_free_sequence(&env.store, &takeover.session_id).await?;

        let attempt = env
            .store
            .commit_harness(
                &stale.lease,
                HarnessCommit {
                    events: vec![duplicate_tool_result_event(&takeover.tool_use_id)],
                    tool_calls: vec![completed_write(
                        &takeover.tool_use_id,
                        "builtin",
                        "bash",
                        "sevt_forged_result",
                    )],
                    run: HarnessRunUpdate {
                        state: Some("running".to_owned()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await;
        ensure!(
            matches!(attempt, Err(StoreError::HarnessLeaseLost)),
            "a stale owner commit must be rejected by lease fencing, got {attempt:?}"
        );

        let count_after = assert_gap_free_sequence(&env.store, &takeover.session_id).await?;
        ensure!(
            count_after == count_before,
            "a stale owner must not append canonical events"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &takeover.session_id).await?;
        ensure!(
            count_type(&rows, "agent.tool_result") == 1,
            "a stale owner must not duplicate the canonical tool result"
        );
        let (state, projection_result) = call_state(&env.store, &takeover.tool_use_id).await?;
        ensure!(
            state == "completed" && projection_result.as_deref() == Some(canonical_id.as_str()),
            "the new owner's projection must survive: {state} {projection_result:?}"
        );
        let run = run_row(&env.store, &env.workspace_id, &takeover.session_id).await?;
        ensure!(
            run.state == "completed" && run.lease_owner.is_none(),
            "a stale owner must not resurrect the finished run: {run:?}"
        );
        let (status, stop_reason) =
            session_row(&env.store, &env.workspace_id, &takeover.session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "the takeover session must stay consistent: {status} {stop_reason:?}"
        );
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// Recovery with one already-resolved call and one unresolved call must settle
/// the resolved call exactly once, even when its commit is injected to fail.
#[tokio::test]
async fn partial_multi_call_recovery_settles_only_the_unresolved_call_once() {
    with_env("runtide_hrf_partial", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, confirmation_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let route = MockRoute::new(vec![
            MockReply::Tools {
                calls: vec![
                    ("bash".to_owned(), json!({"command": "echo hi"})),
                    ("lookup".to_owned(), json!({"q": "x"})),
                ],
            },
            MockReply::Text("partial-done".to_owned()),
        ]);
        let harness = runtime(&env.store, &route, "owner-partial");
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the first pass must claim the run"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let tool_uses = data_of(&rows, "agent.tool_use");
        let custom_uses = data_of(&rows, "agent.custom_tool_use");
        ensure!(
            tool_uses.len() == 1 && custom_uses.len() == 1,
            "the model must open one builtin and one custom call: {rows:?}"
        );
        let bash_id = field(tool_uses[0], "id");
        let lookup_id = field(custom_uses[0], "id");
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle"
                && stop_reason == Some(json!({"type": "requires_action", "event_ids": [bash_id, lookup_id]})),
            "both calls must block the turn: {status} {stop_reason:?}"
        );

        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([{"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow"}]),
        )
        .await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the confirmation must wake the run"
        );
        let (bash_state, bash_result) = call_state(&env.store, &bash_id).await?;
        ensure!(
            bash_state == "dispatched" && bash_result.is_none(),
            "the confirmed call must be dispatched: {bash_state} {bash_result:?}"
        );
        let (_work_id, token) = claim_work(&env.router, &env_key, &env_id).await?;
        post_session_events(
            &env.router,
            Auth::Bearer(&token),
            &session_id,
            json!([{
                "type": "user.tool_result",
                "tool_use_id": bash_id,
                "content": [{"type": "text", "text": "worker-output"}],
                "is_error": false
            }]),
        )
        .await?;
        let (lookup_state, lookup_result) = call_state(&env.store, &lookup_id).await?;
        ensure!(
            lookup_state == "waiting_custom_result" && lookup_result.is_none(),
            "the custom call must still wait for its result: {lookup_state} {lookup_result:?}"
        );

        // Fault the recovery commit on the projection side: the resolved call
        // must not be half-settled.
        arm_projection_fault(&env.store).await?;
        let before = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let before_count = assert_gap_free_sequence(&env.store, &session_id).await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the settled worker result must wake the run"
        );
        let after = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            after.len() == before.len(),
            "a faulted settlement must append no events: {} -> {}",
            before.len(),
            after.len()
        );
        ensure!(
            assert_gap_free_sequence(&env.store, &session_id).await? == before_count,
            "a faulted settlement must not consume event sequences"
        );
        ensure!(
            count_type(&after, "agent.tool_result") == 0,
            "the canonical materialization must be rolled back with the projection"
        );
        let (bash_state, bash_result) = call_state(&env.store, &bash_id).await?;
        ensure!(
            bash_state == "dispatched" && bash_result.is_none(),
            "the resolved call must stay untouched after the fault: {bash_state} {bash_result:?}"
        );
        let (lookup_state, _) = call_state(&env.store, &lookup_id).await?;
        ensure!(
            lookup_state == "waiting_custom_result",
            "the unresolved call must stay unresolved: {lookup_state}"
        );
        let run_after = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            !matches!(
                run_after.state.as_str(),
                "completed" | "cancelled" | "failed"
            ),
            "the run must stay recoverable: {run_after:?}"
        );
        ensure!(
            run_after.lease_owner.as_deref() == Some("owner-partial"),
            "the faulted settlement must abort the pass and leave the lease held: {run_after:?}"
        );

        // Retry: only the resolved call may settle, exactly once.
        disarm_fault(&env.store).await?;
        expire_harness_lease(&env.store, &run_after.id).await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "recovery must be retried once the lease expires"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1,
            "the resolved call must settle exactly once: {} results",
            results.len()
        );
        ensure!(
            field(results[0], "tool_use_id") == bash_id
                && text_at(results[0]) == "worker-output"
                && results[0]["is_error"] == json!(false),
            "the resolved call must be materialized from the worker result: {:?}",
            results[0]
        );
        let bash_result = row_id(&rows, "agent.tool_result");
        let (bash_state, projection) = call_state(&env.store, &bash_id).await?;
        ensure!(
            bash_state == "completed" && projection.as_deref() == Some(bash_result.as_str()),
            "the resolved projection must point at its canonical result: {bash_state} {projection:?}"
        );
        let open = open_calls(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            open.len() == 1 && open[0].tool_use_id == lookup_id,
            "only the unresolved call may stay open: {:?}",
            open.iter()
                .map(|call| (&call.tool_use_id, &call.state))
                .collect::<Vec<_>>()
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle"
                && stop_reason == Some(json!({"type": "requires_action", "event_ids": [lookup_id]})),
            "the turn must wait only on the unresolved call: {status} {stop_reason:?}"
        );
        ensure!(
            route.requests() == 1,
            "no model round may run while a call is unresolved, got {}",
            route.requests()
        );
        assert_gap_free_sequence(&env.store, &session_id).await?;

        // Third pass: the unresolved call settles once and the turn completes.
        post_session_events(
            &env.router,
            Auth::ApiKey(&env.admin_key),
            &session_id,
            json!([{
                "type": "user.custom_tool_result",
                "custom_tool_use_id": lookup_id,
                "content": [{"type": "text", "text": "custom-output"}]
            }]),
        )
        .await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the custom result must wake the run"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 2,
            "each call may produce one canonical result: {} results",
            results.len()
        );
        let bash_results = results
            .iter()
            .filter(|data| field(data, "tool_use_id") == bash_id)
            .count();
        let lookup_results = results
            .iter()
            .filter(|data| field(data, "tool_use_id") == lookup_id)
            .count();
        ensure!(
            bash_results == 1 && lookup_results == 1,
            "no call result may be duplicated: bash={bash_results} lookup={lookup_results}"
        );
        ensure!(
            results
                .iter()
                .any(|data| text_at(data) == "custom-output"),
            "the custom result must be materialized"
        );
        ensure!(
            open_calls(&env.store, &env.workspace_id, &session_id)
                .await?
                .is_empty(),
            "both calls must be closed"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "the completed turn must end the session turn: {status} {stop_reason:?}"
        );
        ensure!(
            route.requests() == 2,
            "exactly one model round may run after all calls settle, got {}",
            route.requests()
        );
        ensure!(
            !harness.run_once(Some(&env.workspace_id)).await?,
            "the completed run must not be claimable again"
        );
        let repeated = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            count_type(&repeated, "agent.tool_result") == 2,
            "a repeated recovery pass must not duplicate results"
        );
        assert_gap_free_sequence(&env.store, &session_id).await?;
        env.cleanup_dir();
        Ok(())
    })
    .await;
}

/// A stale started model attempt must be aborted exactly once, whether the run
/// then continues with a fresh round or cancels on a pending interrupt.
#[tokio::test]
async fn stale_attempt_recovery_fault_aborts_the_attempt_once() {
    with_env("runtide_hrf_stale_attempt", |env| async move {
        let agent_id = create_agent(&env.router, &env.admin_key, builtin_toolset()).await?;
        let env_id = create_environment(&env.router, &env.admin_key).await?;
        let env_key = create_env_key(&env.router, &env.admin_key, &env_id).await?;

        // Phase 1: stale attempt, faulty abort commit, then a normal recovery.
        let session_id = create_session(&env.router, &env.admin_key, &agent_id, &env_id).await?;
        let crashed =
            seed_crashed_model_stream(&env.store, &env.workspace_id, &session_id, "dead-owner")
                .await?;
        let route = MockRoute::new(vec![MockReply::Text("after-crash".to_owned())]);
        let harness = runtime(&env.store, &route, "recoverer");

        arm_event_fault(&env.store, "span.model_request_end").await?;
        let before = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let before_count = assert_gap_free_sequence(&env.store, &session_id).await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "the recoverer must claim the run whose owner died"
        );
        let after = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            after.len() == before.len(),
            "a faulted abort commit must append no events: {} -> {}",
            before.len(),
            after.len()
        );
        ensure!(
            assert_gap_free_sequence(&env.store, &session_id).await? == before_count,
            "a faulted abort commit must not consume event sequences"
        );
        ensure!(
            count_type(&after, "span.model_request_end") == 0,
            "no terminal span may be committed while the fault fires"
        );
        let attempt_rows = attempts(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            attempt_rows.len() == 1
                && attempt_rows[0].id == crashed.attempt_id
                && attempt_rows[0].state == "started"
                && attempt_rows[0].ended_at.is_none(),
            "the stale attempt must stay open until its abort commit succeeds: {:?}",
            attempt_rows
                .iter()
                .map(|attempt| (&attempt.id, &attempt.state))
                .collect::<Vec<_>>()
        );
        ensure!(
            route.requests() == 0,
            "a stale attempt must be closed before any new model round, got {}",
            route.requests()
        );

        disarm_fault(&env.store).await?;
        let run = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            run.lease_owner.as_deref() == Some("recoverer"),
            "the recoverer holds the lease it just claimed: {run:?}"
        );
        expire_harness_lease(&env.store, &run.id).await?;
        ensure!(
            harness.run_once(Some(&env.workspace_id)).await?,
            "recovery must resume once the lease expires"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        let ends = ends_for_start(&rows, &crashed.start_id);
        ensure!(
            ends.len() == 1,
            "the stale attempt must be terminated exactly once: {} ends",
            ends.len()
        );
        ensure!(
            ends[0]["is_error"] == json!(true),
            "an aborted attempt must close its span as an error"
        );
        let attempt_rows = attempts(&env.store, &env.workspace_id, &session_id).await?;
        let stale = attempt_rows
            .iter()
            .find(|attempt| attempt.id == crashed.attempt_id)
            .expect("the stale attempt row");
        ensure!(
            stale.state == "aborted" && stale.ended_at.is_some(),
            "the stale attempt must end in the aborted state: {:?}",
            stale.state
        );
        ensure!(
            stale
                .error
                .as_ref()
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                == Some("model attempt was interrupted before completion"),
            "the abort reason must be recorded: {:?}",
            stale.error
        );
        ensure!(
            count_type(&rows, "span.model_request_start") == 2
                && count_type(&rows, "span.model_request_end") == 2,
            "each model request span must close exactly once: {:?}",
            rows.iter()
                .map(|row| row.event_type.as_str())
                .collect::<Vec<_>>()
        );
        ensure!(
            count_type(&rows, "session.status_idle") == 1,
            "the recovered turn must idle exactly once"
        );
        let messages = data_of(&rows, "agent.message");
        ensure!(
            messages.iter().any(|data| text_at(data) == "after-crash"),
            "recovery must produce the model answer"
        );
        let (status, stop_reason) = session_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "the recovered session must reach idle/end_turn: {status} {stop_reason:?}"
        );
        let run = run_row(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            run.state == "completed" && run.lease_owner.is_none(),
            "the recovered run must finish: {run:?}"
        );
        ensure!(
            run.id == crashed.run_id,
            "recovery must finish the run its owner abandoned, not replace it: {} vs {}",
            run.id,
            crashed.run_id
        );
        let stale_commit = env
            .store
            .commit_harness(&crashed.lease, HarnessCommit::default())
            .await;
        ensure!(
            matches!(stale_commit, Err(StoreError::HarnessLeaseLost)),
            "the crashed owner may never commit again: {stale_commit:?}"
        );
        ensure!(
            !harness.run_once(Some(&env.workspace_id)).await?,
            "a completed run must not be claimable again"
        );
        let repeated = event_rows(&env.store, &env.workspace_id, &session_id).await?;
        ensure!(
            ends_for_start(&repeated, &crashed.start_id).len() == 1 && repeated.len() == rows.len(),
            "a repeated recovery must not duplicate the terminal span"
        );

        // Phase 2: stale attempt plus a pending interrupt on a session that
        // also has a dispatched call; the abort commit faults once again.
        let dispatch_route = MockRoute::new(vec![MockReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "echo hi"}),
        }]);
        let dispatch = dispatch_builtin_call(
            &env,
            &agent_id,
            &env_id,
            &env_key,
            &dispatch_route,
            "owner-crashed-2",
        )
        .await?;
        let interrupted = seed_crashed_model_stream(
            &env.store,
            &env.workspace_id,
            &dispatch.session_id,
            "dead-2",
        )
        .await?;
        env.store
            .append_events(
                &env.workspace_id,
                &dispatch.session_id,
                &[user_interrupt_event()],
                None,
                None,
                "test",
            )
            .await?;
        let cancel_route = MockRoute::new(vec![]);
        let canceller = runtime(&env.store, &cancel_route, "canceller");
        let before = event_rows(&env.store, &env.workspace_id, &dispatch.session_id).await?;

        arm_event_fault(&env.store, "span.model_request_end").await?;
        ensure!(
            canceller.run_once(Some(&env.workspace_id)).await?,
            "the canceller must claim the run whose owner died"
        );
        let after = event_rows(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            after.len() == before.len(),
            "the faulted abort commit must roll back the whole cancellation: {} -> {}",
            before.len(),
            after.len()
        );
        ensure!(
            count_type(&after, "session.status_idle") == 0
                && count_type(&after, "agent.tool_result") == 0,
            "a faulted cancellation may not close the turn or the open call"
        );
        let (dispatch_state, _) = call_state(&env.store, &dispatch.tool_use_id).await?;
        ensure!(
            dispatch_state == "dispatched",
            "the open call must stay open while the fault fires: {dispatch_state}"
        );

        disarm_fault(&env.store).await?;
        let run = run_row(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            run.lease_owner.as_deref() == Some("canceller"),
            "the canceller holds the lease it just claimed: {run:?}"
        );
        expire_harness_lease(&env.store, &run.id).await?;
        ensure!(
            canceller.run_once(Some(&env.workspace_id)).await?,
            "cancellation must resume once the lease expires"
        );
        let rows = event_rows(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            ends_for_start(&rows, &interrupted.start_id).len() == 1,
            "the stale attempt span must close exactly once"
        );
        let attempt_rows = attempts(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            attempt_rows.len() == 2
                && attempt_rows
                    .iter()
                    .filter(|attempt| attempt.state == "aborted")
                    .count()
                    == 1,
            "exactly one aborted attempt may exist: {:?}",
            attempt_rows
                .iter()
                .map(|attempt| (&attempt.id, &attempt.state))
                .collect::<Vec<_>>()
        );
        let results = data_of(&rows, "agent.tool_result");
        ensure!(
            results.len() == 1
                && field(results[0], "tool_use_id") == dispatch.tool_use_id
                && text_at(results[0]) == INTERRUPTED_RESULT
                && results[0]["is_error"] == json!(true),
            "the abandoned call must be closed once with the interrupted result: {results:?}"
        );
        ensure!(
            count_type(&rows, "session.status_idle") == 1,
            "the cancellation must idle exactly once"
        );
        let (status, stop_reason) =
            session_row(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            status == "idle" && stop_reason == Some(json!({"type": "end_turn"})),
            "an interrupted run must end idle with end_turn: {status} {stop_reason:?}"
        );
        ensure!(
            count_type(&rows, "span.model_request_start") == 2,
            "cancellation must not start another model round"
        );
        ensure!(
            cancel_route.requests() == 0,
            "an interrupted recovery must not call the provider"
        );
        let (call_state_name, result_id) = call_state(&env.store, &dispatch.tool_use_id).await?;
        ensure!(
            call_state_name == "completed" && result_id.is_some(),
            "the abandoned call projection must be closed: {call_state_name} {result_id:?}"
        );
        let run = run_row(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            run.state == "cancelled" && !run.runnable && run.lease_owner.is_none(),
            "an interrupted run must stay cancelled and unqueued: {run:?}"
        );
        ensure!(
            run.id == interrupted.run_id,
            "cancellation must finish the run its owner abandoned: {} vs {}",
            run.id,
            interrupted.run_id
        );
        let stale_commit = env
            .store
            .commit_harness(&interrupted.lease, HarnessCommit::default())
            .await;
        ensure!(
            matches!(stale_commit, Err(StoreError::HarnessLeaseLost)),
            "the second crashed owner may never commit again: {stale_commit:?}"
        );
        ensure!(
            !canceller.run_once(Some(&env.workspace_id)).await?,
            "a cancelled run must not be claimable again"
        );
        let repeated = event_rows(&env.store, &env.workspace_id, &dispatch.session_id).await?;
        ensure!(
            count_type(&repeated, "agent.tool_result") == 1
                && ends_for_start(&repeated, &interrupted.start_id).len() == 1,
            "repeated recovery must not duplicate the cancellation artifacts"
        );
        assert_gap_free_sequence(&env.store, &dispatch.session_id).await?;
        env.cleanup_dir();
        Ok(())
    })
    .await;
}
