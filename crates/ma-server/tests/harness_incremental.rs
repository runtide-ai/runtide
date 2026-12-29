// SPDX-License-Identifier: Apache-2.0

//! Integration tests for incremental harness history/attempt caching across
//! multi-round loops and externally appended events.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

#[path = "harness_incremental/acp_bridge.rs"]
mod acp_bridge;
#[path = "harness_incremental/attempt_usage.rs"]
mod attempt_usage;
mod common;
#[path = "harness_incremental/compaction_commit.rs"]
mod compaction_commit;
#[path = "harness_incremental/idle_interrupt.rs"]
mod idle_interrupt;
#[path = "harness_incremental/idle_requires_action_broadcast.rs"]
mod idle_requires_action_broadcast;
#[path = "harness_incremental/idle_requires_action_interrupt.rs"]
mod idle_requires_action_interrupt;
#[path = "harness_incremental/interrupt_next_turn.rs"]
mod interrupt_next_turn;
#[path = "harness_incremental/interrupt_stream.rs"]
mod interrupt_stream;
#[path = "harness_incremental/media.rs"]
mod media;
#[path = "harness_incremental/model_options.rs"]
mod model_options;
#[path = "harness_incremental/multiagent.rs"]
mod multiagent;
#[path = "harness_incremental/multiagent_20261001.rs"]
mod multiagent_20261001;
#[path = "harness_incremental/multiagent_20261001_edge.rs"]
mod multiagent_20261001_edge;
#[path = "harness_incremental/multiagent_events.rs"]
mod multiagent_events;
#[path = "harness_incremental/multiagent_interrupts.rs"]
mod multiagent_interrupts;
#[path = "harness_incremental/multiagent_lifecycle.rs"]
mod multiagent_lifecycle;
#[path = "harness_incremental/outcomes.rs"]
mod outcomes;
#[path = "harness_incremental/outcomes_multiagent.rs"]
mod outcomes_multiagent;
#[path = "harness_incremental/outcomes_recovery.rs"]
mod outcomes_recovery;
#[path = "harness_incremental/outcomes_reevaluation.rs"]
mod outcomes_reevaluation;
#[path = "harness_incremental/outcomes_states.rs"]
mod outcomes_states;
#[path = "harness_incremental/outcomes_stream.rs"]
mod outcomes_stream;
#[path = "harness_incremental/pluggable_harness.rs"]
mod pluggable_harness;
#[path = "harness_incremental/runtime_settings.rs"]
mod runtime_settings;
#[path = "harness_incremental/session_active.rs"]
mod session_active;
#[path = "harness_incremental/skills.rs"]
mod skills;
#[path = "harness_incremental/thinking_content.rs"]
mod thinking_content;
#[path = "harness_incremental/timeout_attempt_closure.rs"]
mod timeout_attempt_closure;
#[path = "harness_incremental/web_tools.rs"]
mod web_tools;
#[path = "harness_incremental/work_secret.rs"]
mod work_secret;
#[path = "harness_incremental/worker_result_fencing.rs"]
mod worker_result_fencing;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, SetupOptions, TestServer, send};
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, StepFinishEvent, TextDeltaEvent,
    TextEndEvent, TextStartEvent, ToolCallEvent, ToolInputErrorEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use tokio_stream::StreamExt as _;

async fn setup() -> (Router, Store, String, String) {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    (
        server.router,
        server.store,
        server.workspace_id,
        server.admin_key,
    )
}

fn builtin_toolset() -> Value {
    json!([{"type": "agent_toolset_20260401"}])
}

async fn create_agent(router: &Router, key: &str) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": "incremental-agent",
            "model": "claude-sonnet-4-6",
            "tools": builtin_toolset(),
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({"name": format!("env-{}", new_id(IdPrefix::Environment)), "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

async fn create_session(router: &Router, key: &str, agent_id: &str, env_id: &str) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "run"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

async fn create_env_key(router: &Router, admin_key: &str, env_id: &str) -> String {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    issued["key"].as_str().expect("key").to_owned()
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

async fn claim_work(
    router: &Router,
    env_key: &str,
    env_id: &str,
    worker_id: &str,
) -> (String, String) {
    let (status, claimed) = send(
        router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(env_key),
        None,
        &[("anthropic-worker-id", worker_id)],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let (status, _) = send(
        router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    (work_id, token)
}

async fn events(router: &Router, key: &str, session_id: &str) -> Vec<Value> {
    let (status, listing) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("data").clone()
}

fn event_types(events: &[Value]) -> Vec<String> {
    events
        .iter()
        .map(|event| event["type"].as_str().expect("type").to_owned())
        .collect()
}

#[derive(Debug, Clone)]
enum ScriptedReply {
    Tool { name: String, input: Value },
    InvalidTool { name: String, raw: String },
    Text(String),
    StepFinishThenError { usage: Usage, message: String },
    StepFinishThenStall { usage: Usage },
}

fn text_events(text: &str) -> Vec<Result<StreamEvent, ProviderFailure>> {
    let mut events: Vec<Result<StreamEvent, ProviderFailure>> = Vec::new();
    if !text.is_empty() {
        events.push(Ok(StreamEvent::TextStart(TextStartEvent {
            id: "text_1".to_owned(),
            native: None,
        })));
        events.push(Ok(StreamEvent::TextDelta(TextDeltaEvent {
            id: "text_1".to_owned(),
            text: text.to_owned(),
            native: None,
        })));
        events.push(Ok(StreamEvent::TextEnd(TextEndEvent {
            id: "text_1".to_owned(),
            text: None,
            native: None,
        })));
    }
    events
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

fn reply_stream(reply: ScriptedReply) -> Result<EventStream, ProviderFailure> {
    match reply {
        ScriptedReply::Text(text) => {
            let mut events = text_events(&text);
            events.push(finish_event(FinishReason::Stop));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        ScriptedReply::Tool { name, input } => {
            let events = vec![
                Ok(StreamEvent::ToolCall(ToolCallEvent {
                    id: "toolu_scripted".to_owned(),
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
        ScriptedReply::InvalidTool { name, raw } => {
            let events = vec![
                Ok(StreamEvent::ToolInputError(ToolInputErrorEvent {
                    id: "toolu_invalid".to_owned(),
                    name,
                    namespace: None,
                    raw,
                })),
                finish_event(FinishReason::ToolCalls),
            ];
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        ScriptedReply::StepFinishThenError { usage, message } => {
            let mut events = text_events("partial");
            events.push(Ok(StreamEvent::StepFinish(StepFinishEvent {
                usage: Some(usage),
            })));
            events.push(Err(ProviderFailure {
                message,
                retryable: true,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            }));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        ScriptedReply::StepFinishThenStall { usage } => {
            let mut events = text_events("partial");
            events.push(Ok(StreamEvent::StepFinish(StepFinishEvent {
                usage: Some(usage),
            })));
            Ok(EventStream::new(tokio_stream::iter(events).chain(
                tokio_stream::pending::<Result<StreamEvent, ProviderFailure>>(),
            )))
        }
    }
}

#[derive(Debug)]
struct ScriptedRoute {
    store: Store,
    workspace_id: String,
    session_id: String,
    replies: Mutex<VecDeque<ScriptedReply>>,
    requests: Mutex<Vec<ModelRequest>>,
    interrupt_on_request: Option<usize>,
}

impl ScriptedRoute {
    fn new(
        store: &Store,
        workspace_id: &str,
        session_id: &str,
        replies: Vec<ScriptedReply>,
        interrupt_on_request: Option<usize>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store: store.clone(),
            workspace_id: workspace_id.to_owned(),
            session_id: session_id.to_owned(),
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
            interrupt_on_request,
        })
    }

    fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProviderRoute for ScriptedRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://local"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let (reply, request_index) = {
            let mut requests = self.requests.lock().unwrap();
            requests.push((*request).clone());
            let request_index = requests.len() - 1;
            let reply =
                self.replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .ok_or_else(|| ProviderFailure {
                        message: "no scripted reply left".to_owned(),
                        retryable: false,
                        retry_after: None,
                        error_type: "model_request_failed_error".to_owned(),
                        context_overflow: false,
                    })?;
            (reply, request_index)
        };
        if self.interrupt_on_request == Some(request_index) {
            let id = new_id(IdPrefix::Event);
            let interrupt = NewSessionEvent {
                payload: json!({
                    "type": "user.interrupt",
                    "id": id,
                    "processed_at": "2026-01-01T00:00:00.000Z",
                }),
                id,
                event_type: "user.interrupt".to_owned(),
                thread_id: None,
                outcome: None,
            };
            self.store
                .append_events(
                    &self.workspace_id,
                    &self.session_id,
                    &[interrupt],
                    None,
                    None,
                    "test",
                )
                .await
                .map_err(|error| ProviderFailure {
                    message: format!("failed to append external interrupt: {error}"),
                    retryable: false,
                    retry_after: None,
                    error_type: "model_request_failed_error".to_owned(),
                    context_overflow: false,
                })?;
        }
        reply_stream(reply)
    }
}

struct ScriptedResolver(Arc<ScriptedRoute>);

impl ModelRouteResolver for ScriptedResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn scripted_runtime(store: &Store, route: &Arc<ScriptedRoute>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(ScriptedResolver(route.clone())),
        "incremental-owner".to_owned(),
        30,
        3,
        10,
    )
}

#[tokio::test]
async fn multi_round_tool_loop_merges_worker_result_and_incremental_events() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "bash".to_owned(),
                input: json!({"command": "echo hi"}),
            },
            ScriptedReply::InvalidTool {
                name: "bash".to_owned(),
                raw: "{not json".to_owned(),
            },
            ScriptedReply::Text("done".to_owned()),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);

    // Round 1: the model dispatches a worker tool call.
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let tool_use_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("tool use id")
        .to_owned();
    let (_work_id, token) = claim_work(&router, &env_key, &env_id, "worker-incremental").await;
    let (status, accepted) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{
            "type": "user.tool_result",
            "tool_use_id": tool_use_id,
            "content": [{"type": "text", "text": "worker-finished"}],
            "is_error": false
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");

    // Round 2: settle the worker result, continue through an invalid tool
    // input round, then answer in the same run loop.
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        event_types(&listing),
        vec![
            "user.message",
            "session.status_running",
            "span.model_request_start",
            "agent.tool_use",
            "span.model_request_end",
            "user.tool_result",
            "agent.tool_result",
            "span.model_request_start",
            "agent.tool_use",
            "agent.tool_result",
            "span.model_request_end",
            "span.model_request_start",
            "agent.message",
            "span.model_request_end",
            "session.status_idle",
        ]
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "agent.tool_result")
            .count(),
        2
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "span.model_request_start")
            .count(),
        3
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));

    let requests = route.requests();
    assert_eq!(requests.len(), 3);
    let second_request = serde_json::to_string(&requests[1].messages).expect("messages");
    assert!(
        second_request.contains("worker-finished"),
        "settled worker result must be visible to the next model round: {second_request}"
    );
    let third_request = serde_json::to_string(&requests[2].messages).expect("messages");
    assert!(
        third_request.contains("Invalid tool arguments"),
        "incremental event refresh must expose the invalid tool result: {third_request}"
    );
}

#[tokio::test]
async fn single_agent_primary_thread_reports_live_status_usage_and_stats() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    sqlx::query(
        "UPDATE session_threads SET created_at = now() - interval '3 seconds' \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("backdate primary thread");

    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Text("done".to_owned())],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let (status, listing) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    let threads = listing["data"].as_array().expect("threads");
    assert_eq!(threads.len(), 1);
    let primary = &threads[0];
    assert!(primary["parent_thread_id"].is_null());
    assert_eq!(primary["status"], "idle");
    assert!(primary["usage"]["input_tokens"].as_i64().unwrap_or(0) > 0);
    assert!(primary["stats"]["duration_seconds"].as_f64().is_some());
    assert!(
        primary["stats"]["startup_seconds"]
            .as_f64()
            .is_some_and(|seconds| seconds >= 3.0),
        "single-agent primary startup_seconds must be live: {primary}"
    );
}

#[tokio::test]
async fn external_interrupt_between_tool_loop_rounds_cancels_incrementally() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::InvalidTool {
                name: "bash".to_owned(),
                raw: "{not json".to_owned(),
            },
            ScriptedReply::Text("must not run".to_owned()),
        ],
        Some(1),
    );
    let runtime = scripted_runtime(&store, &route);

    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        event_types(&listing),
        vec![
            "user.message",
            "session.status_running",
            "span.model_request_start",
            "agent.tool_use",
            "agent.tool_result",
            "span.model_request_end",
            "span.model_request_start",
            "user.interrupt",
            "span.model_request_end",
            "session.status_idle",
        ]
    );
    assert_eq!(
        route.requests().len(),
        2,
        "interrupt during the second round must prevent any later model call"
    );
    let status = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status.0, StatusCode::OK, "{}", status.1);
    assert_eq!(status.1["status"], "idle");
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
    assert!(
        !runtime.run_once(Some(&workspace_id)).await.expect("run"),
        "cancelled run must not be claimable again"
    );
}
