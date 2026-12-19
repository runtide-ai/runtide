// SPDX-License-Identifier: Apache-2.0

//! Native harness turn integration tests against Postgres with a mock provider.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "../../../tests/support/mod.rs"]
mod support;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, SetupOptions, TestServer};
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, ReasoningDeltaEvent, ReasoningEndEvent,
    ReasoningStartEvent, TextDeltaEvent, TextEndEvent, TextStartEvent, ToolCallEvent,
    ToolInputErrorEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::harness::{HarnessCommit, HarnessSessionUpdate, INTERRUPT_PENDING_CONFLICT};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};
use sha2::Digest;

async fn setup() -> (Router, Store, String, String) {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    (
        server.router,
        server.store,
        server.workspace_id,
        server.admin_key,
    )
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, headers).await
}

async fn create_agent(router: &Router, key: &str, tools: Value) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": "harness-agent",
            "model": "claude-sonnet-4-6",
            "tools": tools,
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
    let (status, heartbeat) = send(
        router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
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

type StreamSender = tokio::sync::mpsc::Receiver<Result<StreamEvent, ProviderFailure>>;

#[derive(Debug, Clone)]
enum MockReply {
    Text(String),
    Tool {
        text: Option<String>,
        name: String,
        input: Value,
    },
    Tools {
        text: Option<String>,
        calls: Vec<(String, Value)>,
    },
    ReasoningTool {
        reasoning: String,
        signature: String,
        name: String,
        input: Value,
    },
    InvalidTool {
        name: String,
        raw: String,
    },
    Channel(Arc<Mutex<Option<StreamSender>>>),
    Error {
        message: String,
        retryable: bool,
        retry_after: Option<Duration>,
        error_type: String,
    },
}

#[derive(Debug, Default)]
struct MockState {
    replies: VecDeque<MockReply>,
    requests: Vec<ModelRequest>,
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
                requests: Vec::new(),
            }),
        })
    }

    fn requests(&self) -> Vec<ModelRequest> {
        self.state.lock().unwrap().requests.clone()
    }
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

fn reply_stream(reply: MockReply) -> Result<EventStream, ProviderFailure> {
    match reply {
        MockReply::Error {
            message,
            retryable,
            retry_after,
            error_type,
        } => Err(ProviderFailure {
            message,
            retryable,
            retry_after,
            error_type,
            context_overflow: false,
        }),
        MockReply::Text(text) => {
            let mut events = text_events(&text);
            events.push(finish_event(FinishReason::Stop));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        MockReply::Tool { text, name, input } => {
            let mut events = text_events(text.as_deref().unwrap_or(""));
            events.push(Ok(StreamEvent::ToolCall(ToolCallEvent {
                id: "toolu_mock".to_owned(),
                name,
                namespace: None,
                input,
                provider_executed: None,
                native: None,
            })));
            events.push(finish_event(FinishReason::ToolCalls));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        MockReply::ReasoningTool {
            reasoning,
            signature,
            name,
            input,
        } => {
            let native = json!({ "anthropic": { "signature": signature } });
            let mut events = vec![
                Ok(StreamEvent::ReasoningStart(ReasoningStartEvent {
                    id: "reasoning_1".to_owned(),
                    native: None,
                })),
                Ok(StreamEvent::ReasoningDelta(ReasoningDeltaEvent {
                    id: "reasoning_1".to_owned(),
                    text: reasoning,
                    native: None,
                })),
                Ok(StreamEvent::ReasoningEnd(ReasoningEndEvent {
                    id: "reasoning_1".to_owned(),
                    text: None,
                    native: Some(native),
                })),
                Ok(StreamEvent::ToolCall(ToolCallEvent {
                    id: "toolu_mock".to_owned(),
                    name,
                    namespace: None,
                    input,
                    provider_executed: None,
                    native: None,
                })),
            ];
            events.push(finish_event(FinishReason::ToolCalls));
            Ok(EventStream::new(tokio_stream::iter(events)))
        }
        MockReply::Channel(receiver) => {
            let rx = receiver.lock().unwrap().take().expect("channel receiver");
            Ok(EventStream::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
        MockReply::InvalidTool { name, raw } => {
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
        MockReply::Tools { text, calls } => {
            let mut events = text_events(text.as_deref().unwrap_or(""));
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

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let reply = {
            let mut state = self.state.lock().unwrap();
            state.requests.push((*request).clone());
            state.replies.pop_front()
        };
        let Some(reply) = reply else {
            return Err(ProviderFailure {
                message: "no recorded mock response".to_owned(),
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

fn make_runtime(store: &Store, route: &Arc<MockRoute>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(MockResolver(route.clone())),
        "test-owner".to_owned(),
        30,
        3,
        10,
    )
}

fn builtin_toolset() -> Value {
    json!([{"type": "agent_toolset_20260401"}])
}

#[tokio::test]
async fn turn_flow_produces_canonical_events_and_worker_result_materialization() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            text: Some("running".to_owned()),
            name: "bash".to_owned(),
            input: json!({"command": "echo hi"}),
        },
        MockReply::Text("done".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);

    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let first_events = events(&router, &admin_key, &session_id).await;
    let first_types = event_types(&first_events);
    assert_eq!(
        first_types,
        vec![
            "user.message",
            "session.status_running",
            "span.model_request_start",
            "agent.message",
            "agent.tool_use",
            "span.model_request_end",
        ]
    );
    let tool_use = first_events
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("tool use");
    let tool_use_id = tool_use["id"].as_str().expect("tool id").to_owned();
    assert_eq!(tool_use["evaluated_permission"], "allow");

    let (_work_id, token) = claim_work(&router, &env_key, &env_id, "worker-1").await;
    let (status, accepted) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{
            "type": "user.tool_result",
            "tool_use_id": tool_use_id,
            "content": [{"type": "text", "text": "hi"}],
            "is_error": false
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{accepted}");

    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let final_events = events(&router, &admin_key, &session_id).await;
    let types = event_types(&final_events);
    assert_eq!(
        types,
        vec![
            "user.message",
            "session.status_running",
            "span.model_request_start",
            "agent.message",
            "agent.tool_use",
            "span.model_request_end",
            "user.tool_result",
            "agent.tool_result",
            "span.model_request_start",
            "agent.message",
            "span.model_request_end",
            "session.status_idle",
        ]
    );
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event["type"] == "agent.tool_result")
            .count(),
        1
    );
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["status"], "idle");
    let idle = final_events
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
    let end = final_events
        .iter()
        .rev()
        .find(|event| event["type"] == "span.model_request_end")
        .expect("span end");
    assert_eq!(end["model_usage"]["input_tokens"], 10);
    assert_eq!(end["model_usage"]["output_tokens"], 5);
    assert_eq!(end["model_usage"]["cache_creation_input_tokens"], 0);
    assert_eq!(end["model_usage"]["cache_read_input_tokens"], 0);
    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].messages.iter().any(|message| {
        serde_json::to_value(message)
            .map(|value| value.to_string().contains("hi"))
            .unwrap_or(false)
    }));
}

#[tokio::test]
async fn invalid_tool_input_returns_error_result_and_continues() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::InvalidTool {
            name: "bash".to_owned(),
            raw: "{not json".to_owned(),
        },
        MockReply::Text("fixed".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("error result");
    assert_eq!(result["is_error"], true);
    assert!(
        result["content"][0]["text"]
            .as_str()
            .unwrap_or_default()
            .contains("Invalid tool arguments")
    );
    assert!(listing.iter().any(|event| event["type"] == "agent.message"
        && event["content"][0]["text"] == "fixed"));
    assert_eq!(route.requests().len(), 2);
}

#[tokio::test]
async fn recovery_reclaims_expired_worker_claim() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            text: None,
            name: "bash".to_owned(),
            input: json!({"command": "echo hi"}),
        },
        MockReply::Text("after-expiry".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let (work_id, _token) = claim_work(&router, &env_key, &env_id, "worker-expired").await;
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '2 seconds', \
             acknowledged_at = now() - interval '2 seconds', \
             latest_heartbeat_at = now() - interval '2 seconds', \
             heartbeat_ttl_seconds = 1 \
         WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("expire work heartbeat");
    assert!(
        runtime
            .reap_expired_worker_runs(Some(&workspace_id))
            .await
            .expect("reap")
            > 0
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("unknown result");
    assert_eq!(
        result["content"][0]["text"],
        "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization."
    );
    assert!(
        listing.iter().any(|event| event["type"] == "agent.message"
            && event["content"][0]["text"] == "after-expiry")
    );
    let work = store
        .get_environment_work(&workspace_id, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "stopped");
}

#[tokio::test]
async fn requires_action_partial_resolution_reemits_remaining_and_resumes() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let tools = json!([
        {"type": "agent_toolset_20260401", "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]},
        {"type": "custom", "name": "lookup", "description": "lookup", "input_schema": {"type": "object"}}
    ]);
    let agent_id = create_agent(&router, &admin_key, tools).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Tools {
            text: None,
            calls: vec![
                ("bash".to_owned(), json!({"command": "echo hi"})),
                ("lookup".to_owned(), json!({"q": "x"})),
            ],
        },
        MockReply::Text("finished".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let bash = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("bash tool");
    let bash_id = bash["id"].as_str().expect("id").to_owned();
    let lookup = listing
        .iter()
        .find(|event| event["type"] == "agent.custom_tool_use")
        .expect("lookup tool");
    let lookup_id = lookup["id"].as_str().expect("id").to_owned();
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "idle");
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"]["type"], "requires_action");
    assert_eq!(
        idle["stop_reason"]["event_ids"],
        json!([bash_id, lookup_id])
    );

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let idle_events: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "session.status_idle")
        .collect();
    assert_eq!(idle_events.len(), 2);
    assert_eq!(
        idle_events[1]["stop_reason"]["event_ids"],
        json!([lookup_id])
    );
    let (_work_id, token) = claim_work(&router, &env_key, &env_id, "worker-2").await;
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{
            "type": "user.tool_result",
            "tool_use_id": bash_id,
            "content": [{"type": "text", "text": "hi"}]
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{
            "type": "user.custom_tool_result",
            "custom_tool_use_id": lookup_id,
            "content": [{"type": "text", "text": "found"}]
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.message"
                && event["content"][0]["text"] == "finished")
    );
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "idle");
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
}

#[tokio::test]
async fn interrupt_closes_open_tool_and_idle_requires_action_interrupt_is_noop() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![MockReply::Tool {
        text: None,
        name: "bash".to_owned(),
        input: json!({"command": "sleep 1"}),
    }]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let (_work_id, _token) = claim_work(&router, &env_key, &env_id, "worker-3").await;
    let listing = events(&router, &admin_key, &session_id).await;
    if let Some(tool) = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
    {
        let tool_id = tool["id"].as_str().expect("id");
        let _ = tool_id;
    }
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("interrupted result");
    assert_eq!(result["is_error"], true);
    assert_eq!(
        result["content"][0]["text"],
        "interrupted: the execution was lost before this tool finished; it was not re-run automatically"
    );
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "idle");
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
    let run: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, runnable, lease_owner FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("cancelled run");
    assert_eq!(run.0, "cancelled");
    assert!(
        !run.1,
        "interrupt cancellation must not leave the run runnable"
    );
    assert!(run.2.is_none());
    assert!(
        !runtime.run_once(Some(&workspace_id)).await.expect("run"),
        "interrupt cancellation must not requeue and re-execute the run"
    );

    // Idle requires_action interrupt is a no-op and does not resolve pending event ids.
    let tools = json!([
        {"type": "custom", "name": "lookup", "description": "lookup", "input_schema": {"type": "object"}}
    ]);
    let agent_id = create_agent(&router, &admin_key, tools).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![MockReply::Tool {
        text: None,
        name: "lookup".to_owned(),
        input: json!({"q": "x"}),
    }]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let before = events(&router, &admin_key, &session_id).await;
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let after = events(&router, &admin_key, &session_id).await;
    assert_eq!(before.len() + 1, after.len());
    assert_eq!(after.last().expect("interrupt")["type"], "user.interrupt");
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "idle");
    let idle = after
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"]["type"], "requires_action");
}

#[tokio::test]
async fn retryable_errors_retry_then_recover_and_exhaust() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Error {
            message: "rate limited".to_owned(),
            retryable: true,
            retry_after: Some(Duration::from_millis(0)),
            error_type: "model_rate_limited_error".to_owned(),
        },
        MockReply::Text("recovered".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let errors: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "session.error")
        .collect();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["error"]["retry_status"]["type"], "retrying");
    let rescheduled = listing
        .iter()
        .position(|event| event["type"] == "session.status_rescheduled")
        .expect("rescheduled status");
    assert!(
        listing[rescheduled + 1..]
            .iter()
            .any(|event| event["type"] == "session.status_running"),
        "retry must restore running status before the next model request"
    );
    assert!(listing.iter().any(
        |event| event["type"] == "agent.message" && event["content"][0]["text"] == "recovered"
    ));
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "idle");

    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Error {
            message: "rate limited".to_owned(),
            retryable: true,
            retry_after: Some(Duration::from_millis(0)),
            error_type: "model_rate_limited_error".to_owned(),
        },
        MockReply::Error {
            message: "rate limited".to_owned(),
            retryable: true,
            retry_after: Some(Duration::from_millis(0)),
            error_type: "model_rate_limited_error".to_owned(),
        },
        MockReply::Error {
            message: "rate limited".to_owned(),
            retryable: true,
            retry_after: Some(Duration::from_millis(0)),
            error_type: "model_rate_limited_error".to_owned(),
        },
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let errors: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "session.error")
        .collect();
    assert_eq!(
        errors.last().expect("error")["error"]["retry_status"]["type"],
        "exhausted"
    );
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "idle");
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "retries_exhausted"}));

    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![MockReply::Error {
        message: "bad request".to_owned(),
        retryable: false,
        retry_after: None,
        error_type: "model_request_failed_error".to_owned(),
    }]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(listing.iter().any(|event| event["type"] == "session.error"
        && event["error"]["retry_status"]["type"] == "terminal"));
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated")
    );
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["status"], "terminated");
}

#[tokio::test]
async fn recovery_closes_stopped_work_with_unknown_outcome_and_lease_fencing_rejects_stale_owner() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            text: None,
            name: "bash".to_owned(),
            input: json!({"command": "echo hi"}),
        },
        MockReply::Text("after-recovery".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let (work_id, _token) = claim_work(&router, &env_key, &env_id, "worker-4").await;
    let stopped = store
        .stop_environment_work(&workspace_id, &env_id, &work_id, true, None)
        .await
        .expect("stop work");
    assert_eq!(stopped.state, "stopped");
    let diagnostic: Vec<(String, bool, Option<String>)> = sqlx::query_as(
        "SELECT state, runnable, lease_owner FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_all(store.pool())
    .await
    .expect("diagnostic runs");
    assert!(
        runtime.run_once(Some(&workspace_id)).await.expect("run"),
        "runs before recovery: {diagnostic:?}"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("unknown result");
    assert_eq!(
        result["content"][0]["text"],
        "Tool outcome unknown: operation may have committed; another attempt requires explicit authorization."
    );
    assert!(
        listing.iter().any(|event| event["type"] == "agent.message"
            && event["content"][0]["text"] == "after-recovery")
    );

    // Lease fencing: second owner cannot claim while the first lease is live; stale commits fail.
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "owner-a", 30)
        .await
        .expect("claim")
        .expect("runnable run");
    let second = store
        .claim_harness_run(Some(&workspace_id), "owner-b", 30)
        .await
        .expect("claim second");
    assert!(second.is_none());
    // Expire the lease manually and let owner-b acquire the same run.
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
    )
    .bind(&claimed.run.id)
    .execute(store.pool())
    .await
    .expect("expire lease");
    let stolen = store
        .claim_harness_run(Some(&workspace_id), "owner-b", 30)
        .await
        .expect("claim stolen")
        .expect("run reclaimed");
    assert_eq!(stolen.lease.run_id, claimed.lease.run_id);
    let error = store
        .commit_harness(&claimed.lease, HarnessCommit::default())
        .await
        .expect_err("stale owner must fail");
    assert!(matches!(error, StoreError::HarnessLeaseLost));
    let _ = session_id;
}

#[derive(Debug)]
struct ReplayProvider {
    schema_version: u64,
    provider_id: String,
    wire_model: String,
    manifests: Vec<Value>,
    replies: Vec<MockReply>,
    index: Mutex<usize>,
}

impl ReplayProvider {
    fn from_fixture(fixture: &Value) -> Self {
        let replies = fixture["responses"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|response| match response["type"].as_str() {
                Some("tool") => MockReply::Tool {
                    text: None,
                    name: response["name"].as_str().expect("name").to_owned(),
                    input: response["input"].clone(),
                },
                _ => MockReply::Text(response["text"].as_str().expect("text").to_owned()),
            })
            .collect();
        Self {
            schema_version: fixture["schema_version"].as_u64().unwrap_or(0),
            provider_id: fixture["provider_id"].as_str().unwrap_or("mock").to_owned(),
            wire_model: fixture["wire_model"]
                .as_str()
                .unwrap_or("mock-model")
                .to_owned(),
            manifests: fixture["request_manifests"]
                .as_array()
                .cloned()
                .unwrap_or_default(),
            replies,
            index: Mutex::new(0),
        }
    }
}

fn manifest_for(request: &ModelRequest, provider_id: &str, wire_model: &str) -> Value {
    let mut hasher = sha2::Sha256::new();
    hasher.update(request.system.as_bytes());
    let system_sha256 = hex::encode(hasher.finalize());
    json!({
        "provider_id": provider_id,
        "wire_model": wire_model,
        "system_sha256": system_sha256,
        "message_count": request.messages.len(),
        "tool_count": request.tools.len(),
    })
}

#[async_trait]
impl ModelProviderRoute for ReplayProvider {
    fn provider_id(&self) -> &str {
        &self.provider_id
    }

    fn route(&self) -> &str {
        "replay://offline"
    }

    fn wire_model(&self) -> &str {
        &self.wire_model
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        if self.schema_version != 1 {
            return Err(ProviderFailure {
                message: format!(
                    "unsupported replay fixture schema version {}",
                    self.schema_version
                ),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        }
        let mut index = self.index.lock().unwrap();
        let current = *index;
        let Some(expected) = self.manifests.get(current) else {
            return Err(ProviderFailure {
                message: "replay request manifest mismatch: no recorded manifest".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        let actual = manifest_for(&request, &self.provider_id, &self.wire_model);
        if &actual != expected {
            return Err(ProviderFailure {
                message: format!(
                    "replay request manifest mismatch: expected {expected}, got {actual}"
                ),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        }
        let Some(reply) = self.replies.get(current) else {
            return Err(ProviderFailure {
                message: "missing recorded response".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            });
        };
        let reply = reply.clone();
        *index += 1;
        reply_stream(reply)
    }
}

struct ReplayResolver(Arc<ReplayProvider>);

impl ModelRouteResolver for ReplayResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn replay_runtime(store: &Store, provider: &Arc<ReplayProvider>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(ReplayResolver(provider.clone())),
        "replay-owner".to_owned(),
        30,
        3,
        10,
    )
}

fn normalize_event(event: &Value) -> Value {
    match event["type"].as_str().unwrap_or("") {
        "user.message" | "agent.message" => json!({
            "type": event["type"],
            "content": event["content"],
        }),
        "user.tool_result" | "agent.tool_result" => json!({
            "type": event["type"],
            "content": event["content"],
            "is_error": event["is_error"],
        }),
        "agent.tool_use" => json!({
            "type": event["type"],
            "name": event["name"],
            "input": event["input"],
            "evaluated_permission": event["evaluated_permission"],
        }),
        "span.model_request_end" => json!({
            "type": event["type"],
            "is_error": event["is_error"],
        }),
        "session.status_idle" => json!({
            "type": event["type"],
            "stop_reason": event["stop_reason"],
        }),
        other => json!({"type": other}),
    }
}

async fn run_replay_session(
    router: &Router,
    store: &Store,
    workspace_id: &str,
    admin_key: &str,
    env_id: &str,
    fixture: &Value,
) -> (String, Vec<Value>) {
    let provider = Arc::new(ReplayProvider::from_fixture(fixture));
    let agent_id = create_agent(router, admin_key, builtin_toolset()).await;
    let session_id = create_session(router, admin_key, &agent_id, env_id).await;
    let runtime = replay_runtime(store, &provider);
    assert!(runtime.run_once(Some(workspace_id)).await.expect("run"));
    let listing = events(router, admin_key, &session_id).await;
    if let Some(tool) = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
    {
        let tool_id = tool["id"].as_str().expect("id").to_owned();
        let env_key = create_env_key(router, admin_key, env_id).await;
        let (_work_id, token) = claim_work(router, &env_key, env_id, "replay-worker").await;
        let (status, accepted) = send(
            router,
            "POST",
            &format!("/v1/sessions/{session_id}/events"),
            Auth::Bearer(&token),
            Some(json!({"events": [{
                "type": "user.tool_result",
                "tool_use_id": tool_id,
                "content": [{"type": "text", "text": "hi"}],
                "is_error": false
            }]})),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{accepted}");
        assert!(runtime.run_once(Some(workspace_id)).await.expect("run"));
    }
    let listing = events(router, admin_key, &session_id).await;
    (session_id, listing)
}

#[tokio::test]
async fn lightweight_interrupt_query_matches_event_stream_semantics() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    assert!(
        !store
            .has_unhandled_interrupt(&workspace_id, &session_id, 0)
            .await
            .expect("initial query")
    );
    assert!(
        !store
            .has_unhandled_interrupt("wrk_other", &session_id, 0)
            .await
            .expect("workspace isolation")
    );

    let cases = [
        ("agent.message", false),
        ("user.interrupt", true),
        ("agent.message", true),
        ("session.status_running", false),
        ("user.interrupt", true),
        ("session.status_idle", false),
        ("user.interrupt", true),
        ("session.status_terminated", false),
    ];
    for (index, (event_type, expected)) in cases.into_iter().enumerate() {
        let seq = 1000 + index as i64;
        sqlx::query(
            "INSERT INTO session_events \
             (workspace_id, session_id, seq, id, thread_id, type, data) \
             VALUES ($1, $2, $3, $4, NULL, $5, $6)",
        )
        .bind(&workspace_id)
        .bind(&session_id)
        .bind(seq)
        .bind(format!("evt_{seq}"))
        .bind(event_type)
        .bind(json!({}))
        .execute(store.pool())
        .await
        .expect("insert event");
        assert_eq!(
            store
                .has_unhandled_interrupt(&workspace_id, &session_id, 0)
                .await
                .expect("interrupt query"),
            expected,
            "after {event_type} at seq {seq}"
        );
    }
}

#[tokio::test]
async fn replay_fixture_replays_offline_and_fails_loudly_on_manifest_or_schema_mismatch() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/native_turn.json")).expect("fixture");
    assert_eq!(fixture["schema_version"], 1);
    let (router, store, workspace_id, admin_key) = setup().await;
    let env_id = create_environment(&router, &admin_key).await;
    let (_session_id, listing) = run_replay_session(
        &router,
        &store,
        &workspace_id,
        &admin_key,
        &env_id,
        &fixture,
    )
    .await;
    let normalized: Vec<Value> = listing.iter().map(normalize_event).collect();
    assert_eq!(
        normalized,
        fixture["expected_events"]
            .as_array()
            .expect("expected")
            .clone()
    );

    // Missing recorded response fails loudly rather than falling through to live execution.
    let mut missing = fixture.clone();
    missing["responses"] = json!([]);
    let (session_id, listing) = run_replay_session(
        &router,
        &store,
        &workspace_id,
        &admin_key,
        &env_id,
        &missing,
    )
    .await;
    assert!(
        listing.iter().any(|event| event["type"] == "session.error"
            && event["error"]["message"] == "missing recorded response"),
        "{session_id}: {listing:?}"
    );

    // Changed request manifest fails loudly.
    let mut changed = fixture.clone();
    changed["request_manifests"][0]["message_count"] = json!(99);
    let (_session_id, listing) = run_replay_session(
        &router,
        &store,
        &workspace_id,
        &admin_key,
        &env_id,
        &changed,
    )
    .await;
    assert!(
        listing.iter().any(|event| event["type"] == "session.error"
            && event["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("replay request manifest mismatch")),
        "{listing:?}"
    );

    // Schema-version mismatch fails loudly.
    let mut wrong_version = fixture.clone();
    wrong_version["schema_version"] = json!(2);
    let (_session_id, listing) = run_replay_session(
        &router,
        &store,
        &workspace_id,
        &admin_key,
        &env_id,
        &wrong_version,
    )
    .await;
    assert!(
        listing.iter().any(|event| event["type"] == "session.error"
            && event["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("unsupported replay fixture schema version")),
        "{listing:?}"
    );
}

#[tokio::test]
async fn streaming_previews_are_ephemeral_and_interrupt_aborts_inflight_stream() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let route = MockRoute::new(vec![MockReply::Channel(Arc::new(Mutex::new(Some(rx))))]);
    let runtime = make_runtime(&store, &route);
    let mut previews = store
        .subscribe_session_previews()
        .await
        .expect("preview subscription");
    tx.send(Ok(StreamEvent::ReasoningStart(ReasoningStartEvent {
        id: "reasoning_1".to_owned(),
        native: None,
    })))
    .await
    .expect("thinking start");
    tx.send(Ok(StreamEvent::TextStart(TextStartEvent {
        id: "text_1".to_owned(),
        native: None,
    })))
    .await
    .expect("start");
    tx.send(Ok(StreamEvent::TextDelta(TextDeltaEvent {
        id: "text_1".to_owned(),
        text: "partial".to_owned(),
        native: None,
    })))
    .await
    .expect("delta");
    let run = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    let mut saw_thinking_start = false;
    let mut saw_start = false;
    let mut saw_delta = false;
    let mut message_preview_id = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while (!saw_thinking_start || !saw_start || !saw_delta)
        && tokio::time::Instant::now() < deadline
    {
        let preview = tokio::time::timeout(Duration::from_millis(500), previews.recv())
            .await
            .expect("preview timeout")
            .expect("preview");
        if preview.session_id != session_id {
            continue;
        }
        if preview.event == "event_start" {
            let event_type = preview.data["event"]["type"]
                .as_str()
                .expect("preview type");
            assert!(
                preview.data["event"]["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("sevt_")),
                "preview start must carry its event id: {}",
                preview.data
            );
            match event_type {
                "agent.thinking" => saw_thinking_start = true,
                "agent.message" => {
                    saw_start = true;
                    message_preview_id = preview.data["event"]["id"].as_str().map(str::to_owned);
                }
                other => panic!("unexpected preview type {other}"),
            }
        } else if preview.event == "event_delta" {
            saw_delta = true;
            assert_eq!(preview.data["event_id"], json!(message_preview_id));
            assert_eq!(preview.data["delta"]["type"], "content_delta");
            assert_eq!(preview.data["delta"]["content"]["type"], "text");
            assert_eq!(preview.data["delta"]["content"]["text"], "partial");
        }
    }
    assert!(saw_thinking_start && saw_start && saw_delta);
    // Wait until the model request is committed before interrupting.
    let committed = support::wait::wait_for_value(Duration::from_secs(3), || async {
        events(&router, &admin_key, &session_id)
            .await
            .into_iter()
            .find(|event| event["type"] == "span.model_request_start")
    })
    .await;
    assert!(committed.is_some(), "model request not committed");
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let _ = tokio::time::timeout(Duration::from_secs(3), run)
        .await
        .expect("runtime should abort in-flight stream")
        .expect("join")
        .expect("run");
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(
        !listing.iter().any(|event| event["type"] == "agent.message"),
        "partial assistant output must not be persisted: {listing:?}"
    );
    let end = listing
        .iter()
        .find(|event| event["type"] == "span.model_request_end")
        .expect("span end");
    assert_eq!(end["is_error"], true);
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"], json!({"type": "end_turn"}));
    drop(tx);
}

#[tokio::test]
async fn streaming_preview_ids_reconcile_with_committed_message() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![MockReply::Text("streamed final".to_owned())]);
    let runtime = make_runtime(&store, &route);
    let mut previews = store
        .subscribe_session_previews()
        .await
        .expect("preview subscription");
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let mut start_id = None;
    let mut delta_id = None;
    while let Ok(preview) = previews.try_recv() {
        if preview.session_id != session_id {
            continue;
        }
        if preview.event == "event_start" {
            assert_eq!(preview.data["event"]["type"], "agent.message");
            start_id = preview.data["event"]["id"].as_str().map(str::to_owned);
        } else if preview.event == "event_delta" {
            assert_eq!(preview.data["delta"]["type"], "content_delta");
            delta_id = preview.data["event_id"].as_str().map(str::to_owned);
        }
    }
    let listing = events(&router, &admin_key, &session_id).await;
    let message_id = listing
        .iter()
        .find(|event| event["type"] == "agent.message")
        .expect("message")["id"]
        .as_str()
        .expect("id")
        .to_owned();
    assert_eq!(start_id.as_deref(), Some(message_id.as_str()));
    assert_eq!(delta_id.as_deref(), Some(message_id.as_str()));
}

#[tokio::test]
async fn reasoning_native_metadata_is_preserved_for_provider_replay() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::ReasoningTool {
            reasoning: "checking".to_owned(),
            signature: "sig-deepseek-123".to_owned(),
            name: "bash".to_owned(),
            input: json!({"command": "printf hi"}),
        },
        MockReply::Text("done".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let listing = events(&router, &admin_key, &session_id).await;
    let tool_id = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("tool")["id"]
        .as_str()
        .expect("id")
        .to_owned();
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[NewSessionEvent {
                id: new_id(IdPrefix::Event),
                event_type: "user.tool_result".to_owned(),
                payload: json!({
                    "type": "user.tool_result",
                    "id": new_id(IdPrefix::Event),
                    "tool_use_id": tool_id,
                    "content": [{"type": "text", "text": "hi"}],
                    "is_error": false
                }),
                thread_id: None,
                outcome: None,
            }],
            None,
            None,
            "test",
        )
        .await
        .expect("append result");
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    let messages = serde_json::to_value(&requests[1].messages).expect("messages");
    let assistant = messages
        .as_array()
        .expect("array")
        .iter()
        .find(|message| message["role"] == "assistant")
        .expect("assistant");
    let reasoning = assistant["content"]
        .as_array()
        .expect("content")
        .iter()
        .find(|part| part["type"] == "reasoning")
        .expect("reasoning part");
    assert_eq!(
        reasoning["native"]["anthropic"]["signature"], "sig-deepseek-123",
        "reasoning native metadata must be preserved for replay: {reasoning}"
    );
}

#[tokio::test]
async fn streaming_preview_schema_emits_one_start_per_event_id_and_delta_indices() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let route = MockRoute::new(vec![MockReply::Channel(Arc::new(Mutex::new(Some(rx))))]);
    let runtime = make_runtime(&store, &route);
    let mut previews = store
        .subscribe_session_previews()
        .await
        .expect("preview subscription");
    for event in [
        StreamEvent::ReasoningStart(ReasoningStartEvent {
            id: "reasoning_1".to_owned(),
            native: None,
        }),
        StreamEvent::ReasoningDelta(ReasoningDeltaEvent {
            id: "reasoning_1".to_owned(),
            text: "thinking".to_owned(),
            native: None,
        }),
        StreamEvent::TextStart(TextStartEvent {
            id: "text_1".to_owned(),
            native: None,
        }),
        StreamEvent::TextDelta(TextDeltaEvent {
            id: "text_1".to_owned(),
            text: "one".to_owned(),
            native: None,
        }),
        StreamEvent::TextStart(TextStartEvent {
            id: "text_2".to_owned(),
            native: None,
        }),
        StreamEvent::TextDelta(TextDeltaEvent {
            id: "text_2".to_owned(),
            text: "two".to_owned(),
            native: None,
        }),
    ] {
        tx.send(Ok(event)).await.expect("stream event");
    }
    tx.send(finish_event(FinishReason::Stop))
        .await
        .expect("finish");
    drop(tx);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let mut frames = Vec::new();
    while let Ok(preview) = previews.try_recv() {
        if preview.session_id == session_id {
            frames.push(preview);
        }
    }
    assert!(!frames.is_empty(), "expected preview frames");
    let starts: Vec<&ma_store::SessionPreview> = frames
        .iter()
        .filter(|preview| preview.event == "event_start")
        .collect();
    let message_starts: Vec<&&ma_store::SessionPreview> = starts
        .iter()
        .filter(|preview| preview.data["event"]["type"] == "agent.message")
        .collect();
    let thinking_starts: Vec<&&ma_store::SessionPreview> = starts
        .iter()
        .filter(|preview| preview.data["event"]["type"] == "agent.thinking")
        .collect();
    assert_eq!(
        message_starts.len(),
        1,
        "one event_start per agent.message id"
    );
    assert_eq!(
        thinking_starts.len(),
        1,
        "one event_start per agent.thinking id"
    );
    for preview in &starts {
        let event = preview.data["event"].as_object().expect("event object");
        assert_eq!(
            event.len(),
            2,
            "event_start event only has id and type: {event:?}"
        );
        assert!(event.contains_key("id"));
        assert!(event.contains_key("type"));
        assert!(!event.contains_key("content_index"));
    }
    let message_id = message_starts[0].data["event"]["id"]
        .as_str()
        .expect("message id")
        .to_owned();
    let deltas: Vec<&ma_store::SessionPreview> = frames
        .iter()
        .filter(|preview| preview.event == "event_delta")
        .collect();
    assert_eq!(deltas.len(), 2);
    assert_eq!(deltas[0].data["event_id"], message_id);
    assert_eq!(deltas[1].data["event_id"], message_id);
    assert_eq!(deltas[0].data["delta"]["index"], 0);
    assert_eq!(deltas[1].data["delta"]["index"], 1);
    assert_eq!(deltas[0].data["delta"]["content"]["text"], "one");
    assert_eq!(deltas[1].data["delta"]["content"]["text"], "two");
    let events: Vec<String> = frames
        .iter()
        .map(|preview| {
            format!(
                "{}:{}",
                preview.event,
                preview.data["event"]["type"]
                    .as_str()
                    .or_else(|| preview.data["delta"]["type"].as_str())
                    .unwrap_or("?")
            )
        })
        .collect();
    assert_eq!(
        events,
        vec![
            "event_start:agent.thinking",
            "event_start:agent.message",
            "event_delta:content_delta",
            "event_delta:content_delta",
        ]
    );
}

fn status_running_event() -> NewSessionEvent {
    let id = new_id(IdPrefix::Event);
    NewSessionEvent {
        payload: json!({"type": "session.status_running", "id": id}),
        id,
        event_type: "session.status_running".to_owned(),
        thread_id: None,
        outcome: None,
    }
}

fn status_running_commit() -> HarnessCommit {
    HarnessCommit {
        events: vec![status_running_event()],
        session: Some(HarnessSessionUpdate {
            status: Some("running".to_owned()),
            stop_reason: Some(Value::Null),
            usage: None,
        }),
        ..Default::default()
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

#[tokio::test]
async fn status_running_commit_races_with_interrupt_atomically() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "race-owner", 30)
        .await
        .expect("claim")
        .expect("run");
    assert_eq!(claimed.run.session_id, session_id);
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[user_interrupt_event()],
            None,
            None,
            "test",
        )
        .await
        .expect("interrupt append");
    let error = store
        .commit_harness(&claimed.lease, status_running_commit())
        .await
        .expect_err("status_running must not clear a pending interrupt");
    assert!(
        matches!(error, StoreError::Conflict(ref message) if message == INTERRUPT_PENDING_CONFLICT),
        "{error:?}"
    );

    // An interrupt while idle requires_action is a no-op and may be cleared by a later turn.
    let second_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    store
        .set_session_status(&workspace_id, &second_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(
            &workspace_id,
            &second_id,
            "idle",
            Some(json!({"type": "requires_action", "event_ids": ["sevt_race"]})),
            "test",
        )
        .await
        .expect("idle requires_action");
    let second_claim = store
        .claim_harness_run(Some(&workspace_id), "race-owner-2", 30)
        .await
        .expect("claim second")
        .expect("second run");
    assert_eq!(second_claim.run.session_id, second_id);
    store
        .append_events(
            &workspace_id,
            &second_id,
            &[user_interrupt_event()],
            None,
            None,
            "test",
        )
        .await
        .expect("no-op interrupt append");
    store
        .commit_harness(&second_claim.lease, status_running_commit())
        .await
        .expect("idle requires_action interrupt must be a no-op");
}

struct HangingRoute;

#[async_trait]
impl ModelProviderRoute for HangingRoute {
    fn provider_id(&self) -> &str {
        "hanging"
    }

    fn route(&self) -> &str {
        "hanging://local"
    }

    fn wire_model(&self) -> &str {
        "hanging-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        std::future::pending::<()>().await;
        Err(ProviderFailure {
            message: "unreachable".to_owned(),
            retryable: false,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })
    }
}

struct HangingResolver(Arc<HangingRoute>);

impl ModelRouteResolver for HangingResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

fn hanging_runtime(
    store: &Store,
    owner: &str,
    lease_ttl_seconds: i64,
    model_timeout_seconds: u64,
) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(HangingResolver(Arc::new(HangingRoute))),
        owner.to_owned(),
        lease_ttl_seconds,
        1,
        model_timeout_seconds,
    )
}

async fn wait_for_event_type(router: &Router, key: &str, session_id: &str, event_type: &str) {
    let committed = support::wait::wait_for_value(Duration::from_secs(3), || async {
        events(router, key, session_id)
            .await
            .into_iter()
            .find(|event| event["type"] == event_type)
    })
    .await;
    assert!(committed.is_some(), "{event_type} not committed");
}

#[tokio::test]
async fn provider_connection_phase_polls_for_interrupts() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let runtime = hanging_runtime(&store, "connect-interrupt-owner", 30, 5);
    let run = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    wait_for_event_type(&router, &admin_key, &session_id, "span.model_request_start").await;
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let joined = tokio::time::timeout(Duration::from_secs(3), run)
        .await
        .expect("connection interrupt must abort before model timeout")
        .expect("join")
        .expect("run");
    assert!(joined);
    let listing = events(&router, &admin_key, &session_id).await;
    let end = listing
        .iter()
        .find(|event| event["type"] == "span.model_request_end")
        .expect("span end");
    assert_eq!(end["is_error"], true);
    assert!(
        listing
            .iter()
            .rev()
            .any(|event| event["type"] == "session.status_idle")
    );
}

#[tokio::test]
async fn provider_connection_phase_stops_stale_owner_when_lease_expires() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let runtime = hanging_runtime(&store, "connect-lease-owner", 2, 6);
    let run = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    wait_for_event_type(&router, &admin_key, &session_id, "span.model_request_start").await;
    let before = events(&router, &admin_key, &session_id).await.len();
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' \
         WHERE workspace_id = $1 AND lease_owner = 'connect-lease-owner'",
    )
    .bind(&workspace_id)
    .execute(store.pool())
    .await
    .expect("expire lease");
    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(3), run)
        .await
        .expect("stale owner must stop when lease renewal fails")
        .expect("join")
        .expect("run");
    assert!(started.elapsed() < Duration::from_secs(3));
    let after = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        events(&router, &admin_key, &session_id).await.len(),
        after.len()
    );
    assert_eq!(
        after.len(),
        before,
        "stale owner must not commit after losing its lease"
    );
}

fn stored_event(event_type: &str, id: &str, payload: Value) -> NewSessionEvent {
    NewSessionEvent {
        id: id.to_owned(),
        event_type: event_type.to_owned(),
        payload,
        thread_id: None,
        outcome: None,
    }
}

#[tokio::test]
async fn append_wakes_and_starts_turn_only_from_newly_inserted_rows() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    // Retire the run opened by session creation so new wakes are observable.
    sqlx::query(
        "UPDATE harness_runs SET state = 'cancelled', runnable = false, lease_owner = NULL, \
            lease_expires_at = NULL, completed_at = now() \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("retire run");
    let existing_rows = store
        .load_all_session_events(&workspace_id, &session_id)
        .await
        .expect("events");
    let existing_row = existing_rows
        .iter()
        .find(|row| row.event_type == "user.message")
        .expect("initial user message");
    let existing_event = stored_event(
        &existing_row.event_type,
        &existing_row.id,
        existing_row.data.clone(),
    );

    let system_id = new_id(IdPrefix::Event);
    let system_event = stored_event(
        "system.message",
        &system_id,
        json!({
            "type": "system.message",
            "id": system_id,
            "content": [{"type": "text", "text": "note"}],
        }),
    );
    let mixed = store
        .append_events(
            &workspace_id,
            &session_id,
            &[existing_event.clone(), system_event.clone()],
            None,
            None,
            "test",
        )
        .await
        .expect("mixed append");
    assert_eq!(mixed.len(), 2, "response must preserve request order");
    assert_eq!(mixed[0].id, existing_row.id);
    assert_eq!(mixed[1].id, system_id);
    assert!(mixed[1].seq > mixed[0].seq);
    let runs: Vec<(String, bool, Option<String>, i64)> = sqlx::query_as(
        "SELECT state, runnable, wake_reason, turn_start_seq FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_all(store.pool())
    .await
    .expect("runs");
    assert_eq!(
        runs.len(),
        1,
        "existing user.message must not wake a run for a newly appended system.message"
    );

    // Replaying the same mixed batch is idempotent and still does not wake.
    let replay = store
        .append_events(
            &workspace_id,
            &session_id,
            &[existing_event.clone(), system_event],
            None,
            None,
            "test",
        )
        .await
        .expect("idempotent replay");
    assert_eq!(replay.len(), 2);
    assert_eq!(replay[0].id, mixed[0].id);
    assert_eq!(replay[1].id, mixed[1].id);
    assert_eq!(
        store
            .load_all_session_events(&workspace_id, &session_id)
            .await
            .expect("events")
            .len(),
        2
    );
    let replay_runs: Vec<(String, bool, Option<String>, i64)> = sqlx::query_as(
        "SELECT state, runnable, wake_reason, turn_start_seq FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_all(store.pool())
    .await
    .expect("runs");
    assert_eq!(replay_runs.len(), 1);

    // A trailing new user.message wakes a run whose turn starts at the new row, not the old row.
    let user_id = new_id(IdPrefix::Event);
    let user_event = stored_event(
        "user.message",
        &user_id,
        json!({
            "type": "user.message",
            "id": user_id,
            "content": [{"type": "text", "text": "again"}],
        }),
    );
    let trailing = store
        .append_events(
            &workspace_id,
            &session_id,
            &[existing_event, user_event],
            None,
            None,
            "test",
        )
        .await
        .expect("trailing append");
    assert_eq!(trailing.len(), 2);
    assert_eq!(trailing[0].id, existing_row.id);
    assert_eq!(trailing[1].id, user_id);
    let runs: Vec<(String, bool, Option<String>, i64)> = sqlx::query_as(
        "SELECT state, runnable, wake_reason, turn_start_seq FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_all(store.pool())
    .await
    .expect("runs");
    assert_eq!(runs.len(), 2);
    let new_run = runs.last().expect("new run");
    assert_eq!(new_run.0, "queued");
    assert!(new_run.1);
    assert_eq!(new_run.2.as_deref(), Some("user.message"));
    assert_eq!(
        new_run.3, trailing[1].seq,
        "turn_start_seq must come only from newly inserted rows"
    );
}

#[tokio::test]
async fn model_context_renders_attached_memory_store_metadata() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, memory_store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "Project Notes",
            "description": "Team conventions and house style",
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory_store}");
    let memory_store_id = memory_store["id"].as_str().expect("store id").to_owned();
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [{
                "type": "memory_store",
                "memory_store_id": memory_store_id,
                "access": "read_only",
                "instructions": "Always cite the source note.",
            }],
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "run"}],
            }],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let mount_path = session["resources"][0]["mount_path"]
        .as_str()
        .expect("mount path")
        .to_owned();
    let route = MockRoute::new(vec![MockReply::Text("noted".to_owned())]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let requests = route.requests();
    assert_eq!(requests.len(), 1);
    let system = &requests[0].system;
    for expected in [
        "Project Notes",
        "Team conventions and house style",
        mount_path.as_str(),
        "read_only",
        "Always cite the source note.",
    ] {
        assert!(
            system.contains(expected),
            "system prompt missing {expected:?}: {system}"
        );
    }
    let attempts = store
        .list_harness_attempts(&workspace_id, &session_id)
        .await
        .expect("attempts");
    let manifest = &attempts.last().expect("attempt").request_manifest;
    let expected_manifest = manifest_for(&requests[0], "mock", "mock-model");
    assert_eq!(
        manifest["system_sha256"], expected_manifest["system_sha256"],
        "request manifest must hash the rendered system prompt"
    );
}

#[tokio::test]
async fn model_retry_backoff_renews_harness_lease() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Error {
            message: "rate limited".to_owned(),
            retryable: true,
            retry_after: Some(Duration::from_secs(2)),
            error_type: "model_rate_limited_error".to_owned(),
        },
        MockReply::Text("recovered".to_owned()),
    ]);
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(MockResolver(route.clone())),
        "retry-lease-owner".to_owned(),
        3,
        3,
        10,
    );
    let run = tokio::spawn({
        let runtime = runtime.clone();
        let workspace_id = workspace_id.clone();
        async move { runtime.run_once(Some(&workspace_id)).await }
    });
    wait_for_event_type(
        &router,
        &admin_key,
        &session_id,
        "session.status_rescheduled",
    )
    .await;
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() + interval '900 milliseconds' \
         WHERE workspace_id = $1 AND lease_owner = 'retry-lease-owner'",
    )
    .bind(&workspace_id)
    .execute(store.pool())
    .await
    .expect("shorten lease");
    // A renewal extends the lease to the full 3s TTL; wait for expiry to move
    // past the shortened window instead of sleeping past it.
    let renewed = support::wait::wait_until(Duration::from_secs(5), || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT COALESCE(bool_or(lease_expires_at > now() + interval '2 seconds'), false) \
             FROM harness_runs WHERE workspace_id = $1",
        )
        .bind(&workspace_id)
        .fetch_one(store.pool())
        .await
        .expect("lease expiry")
    })
    .await;
    assert!(
        renewed,
        "lease must be renewed while backing off for a model retry"
    );
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("retry should finish")
        .expect("join")
        .expect("run");
}

#[tokio::test]
async fn long_running_worker_with_fresh_heartbeat_survives_old_claimed_at() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, builtin_toolset()).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            text: None,
            name: "bash".to_owned(),
            input: json!({"command": "echo long"}),
        },
        MockReply::Text("completed-after-long-run".to_owned()),
    ]);
    let runtime = make_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let (work_id, _token) = claim_work(&router, &env_key, &env_id, "worker-long").await;

    // Simulate a worker that has been running for 2 hours (claimed_at old)
    // while continuing to heartbeat within its 60s TTL.
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '2 hours', \
             acknowledged_at = now() - interval '2 hours', \
             latest_heartbeat_at = now(), \
             heartbeat_ttl_seconds = 60 \
         WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("backdate claimed_at");

    assert_eq!(
        runtime
            .reap_expired_worker_runs(Some(&workspace_id))
            .await
            .expect("reap"),
        0,
        "fresh latest_heartbeat_at must prevent wake_expired_worker_runs"
    );
    // Even if the harness run is woken manually, recovery must not stop or fail
    // the active work item whose heartbeat lease is live.
    sqlx::query(
        "UPDATE harness_runs SET runnable = true, wake_reason = 'manual_probe' \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("wake run");
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    let work = store
        .get_environment_work(&workspace_id, &env_id, &work_id)
        .await
        .expect("work row");
    assert_eq!(
        work.state, "active",
        "recovery must not force-stop active work with fresh latest_heartbeat_at"
    );
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "agent.tool_result"),
        "dispatched tool call must remain open while worker lease is live"
    );
}
