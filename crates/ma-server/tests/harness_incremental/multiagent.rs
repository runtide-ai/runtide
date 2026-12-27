// SPDX-License-Identifier: Apache-2.0

//! End-to-end Postgres integration tests for ADR 0045 multiagent coordinators and child threads.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, ToolCallEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use ma_store::Store;
use serde_json::{Value, json};

use super::common::Auth;
use super::{claim_work, create_env_key, create_environment, events, send, setup, text_events};

#[derive(Debug, Clone)]
pub(super) enum MultiReply {
    Text(String),
    Tools(Vec<(String, String, Value)>),
    RetryableError(String),
    TerminalError(String),
}

/// Routes scripted replies keyed by the agent's system prompt so coordinator and each
/// subagent thread receive deterministic, independent responses regardless of claim order.
#[derive(Debug)]
pub(super) struct SystemKeyedRoute {
    queues: Mutex<HashMap<String, std::collections::VecDeque<MultiReply>>>,
    requests: Mutex<Vec<(String, ModelRequest)>>,
}

impl SystemKeyedRoute {
    pub(super) fn new(scripts: Vec<(&str, Vec<MultiReply>)>) -> Arc<Self> {
        let mut map = HashMap::new();
        for (system, replies) in scripts {
            map.insert(system.to_owned(), replies.into());
        }
        Arc::new(Self {
            queues: Mutex::new(map),
            requests: Mutex::new(Vec::new()),
        })
    }

    pub(super) fn requests_for(&self, system: &str) -> Vec<ModelRequest> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(sys, _)| sys == system)
            .map(|(_, req)| req.clone())
            .collect()
    }
}

#[async_trait]
impl ModelProviderRoute for SystemKeyedRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://multiagent"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let reply = {
            self.requests
                .lock()
                .unwrap()
                .push((request.system.clone(), (*request).clone()));
            let mut queues = self.queues.lock().unwrap();
            queues
                .get_mut(&request.system)
                .and_then(|q| q.pop_front())
                .ok_or_else(|| ProviderFailure {
                    message: format!("no scripted reply left for system {:?}", request.system),
                    retryable: false,
                    retry_after: None,
                    error_type: "model_request_failed_error".to_owned(),
                    context_overflow: false,
                })?
        };
        match reply {
            MultiReply::RetryableError(message) => Err(ProviderFailure {
                message,
                retryable: true,
                retry_after: Some(std::time::Duration::ZERO),
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            }),
            MultiReply::TerminalError(message) => Err(ProviderFailure {
                message,
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            }),
            MultiReply::Text(text) => {
                let mut stream_evs = text_events(&text);
                stream_evs.push(Ok(StreamEvent::Finish(FinishEvent {
                    finish: FinishDetails::new(FinishReason::Stop),
                    usage: Some(Usage {
                        input_tokens: Some(12),
                        output_tokens: Some(8),
                        ..Default::default()
                    }),
                    message: None,
                    native: None,
                })));
                Ok(EventStream::new(tokio_stream::iter(stream_evs)))
            }
            MultiReply::Tools(calls) => {
                let mut stream_evs: Vec<Result<StreamEvent, ProviderFailure>> = calls
                    .into_iter()
                    .map(|(id, name, input)| {
                        Ok(StreamEvent::ToolCall(ToolCallEvent {
                            id,
                            name,
                            namespace: None,
                            input,
                            provider_executed: None,
                            native: None,
                        }))
                    })
                    .collect();
                stream_evs.push(Ok(StreamEvent::Finish(FinishEvent {
                    finish: FinishDetails::new(FinishReason::ToolCalls),
                    usage: Some(Usage {
                        input_tokens: Some(15),
                        output_tokens: Some(10),
                        ..Default::default()
                    }),
                    message: None,
                    native: None,
                })));
                Ok(EventStream::new(tokio_stream::iter(stream_evs)))
            }
        }
    }
}

struct SystemKeyedResolver(Arc<SystemKeyedRoute>);

impl ModelRouteResolver for SystemKeyedResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

pub(super) fn multiagent_runtime(store: &Store, route: &Arc<SystemKeyedRoute>) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(SystemKeyedResolver(route.clone())),
        "multiagent-owner".to_owned(),
        30,
        2,
        10,
    )
}

pub(super) async fn drain_runs(
    runtime: &HarnessRuntime,
    workspace_id: &str,
    max_steps: usize,
) -> usize {
    let mut ran = 0;
    for _ in 0..max_steps {
        if !runtime
            .run_once(Some(workspace_id))
            .await
            .expect("run_once")
        {
            break;
        }
        ran += 1;
    }
    ran
}

pub(super) async fn create_named_agent(
    router: &Router,
    key: &str,
    name: &str,
    system: &str,
    tools: Value,
    multiagent: Option<Value>,
) -> String {
    let mut body = json!({
        "name": name,
        "model": "claude-sonnet-4-6",
        "system": system,
        "tools": tools,
    });
    if let Some(ma) = multiagent {
        body["multiagent"] = ma;
    }
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

pub(super) async fn thread_events(
    router: &Router,
    key: &str,
    session_id: &str,
    thread_id: &str,
) -> Vec<Value> {
    let (status, listing) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{thread_id}/events?limit=100"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("data").clone()
}

pub(super) async fn list_threads(
    router: &Router,
    key: &str,
    session_id: &str,
    query: &str,
) -> Value {
    let (status, listing) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads{query}"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    listing
}

#[tokio::test]
async fn coordinator_delegates_concurrently_with_thread_order_projection_and_usage() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let researcher = create_named_agent(
        &router,
        &admin_key,
        "Researcher",
        "SYS_RES",
        json!([]),
        None,
    )
    .await;
    let reviewer =
        create_named_agent(&router, &admin_key, "Reviewer", "SYS_REV", json!([]), None).await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "Coordinator",
        "SYS_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [researcher, reviewer]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "analyze both"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    sqlx::query(
        "UPDATE session_threads SET created_at = now() - interval '5 seconds' \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("backdate primary thread");

    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_COORD",
            vec![
                MultiReply::Tools(vec![
                    (
                        "call_1".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": researcher, "message": "check facts"}),
                    ),
                    (
                        "call_2".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": reviewer, "message": "check style"}),
                    ),
                ]),
                MultiReply::Text("Combined: facts ok + style ok".to_owned()),
            ],
        ),
        ("SYS_RES", vec![MultiReply::Text("facts ok".to_owned())]),
        ("SYS_REV", vec![MultiReply::Text("style ok".to_owned())]),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    let steps = drain_runs(&runtime, &workspace_id, 10).await;
    assert!(
        steps >= 4,
        "expected coordinator + 2 children + synthesis, ran {steps}"
    );

    // Thread list: primary first, then children in ascending spawn_seq with cursor pagination.
    let page1 = list_threads(&router, &admin_key, &session_id, "?limit=2").await;
    let p1 = page1["data"].as_array().expect("page1");
    assert_eq!(p1.len(), 2);
    assert_eq!(p1[0]["agent"]["name"], "Coordinator");
    assert!(p1[0]["agent"].get("multiagent").is_none());
    assert_eq!(p1[1]["agent"]["name"], "Researcher");
    let next_page = page1["next_page"].as_str().expect("next_page");
    let page2 = list_threads(
        &router,
        &admin_key,
        &session_id,
        &format!("?limit=2&page={next_page}"),
    )
    .await;
    let p2 = page2["data"].as_array().expect("page2");
    assert_eq!(p2.len(), 1);
    assert_eq!(p2[0]["agent"]["name"], "Reviewer");
    assert!(page2["next_page"].is_null());

    let idle_threads = list_threads(&router, &admin_key, &session_id, "?statuses[]=idle").await;
    assert_eq!(idle_threads["data"].as_array().expect("idle").len(), 3);
    let running_threads =
        list_threads(&router, &admin_key, &session_id, "?statuses[]=running").await;
    assert!(
        running_threads["data"]
            .as_array()
            .expect("running")
            .is_empty()
    );
    for query in ["statuses[]=archived", "statuses=running", "order=desc"] {
        let (status, bad_filter) = send(
            &router,
            "GET",
            &format!("/v1/sessions/{session_id}/threads?{query}"),
            Auth::ApiKey(&admin_key),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {bad_filter}");
    }

    // Thread usage & stats populated on idle; primary startup reflects pre-run time; child
    // startup_seconds is 0.0 because child threads start immediately.
    for thread in [&p1[0], &p1[1], &p2[0]] {
        assert_eq!(thread["status"], "idle");
        assert!(thread["usage"]["input_tokens"].as_i64().unwrap_or(0) > 0);
        assert!(thread["stats"]["duration_seconds"].as_f64().is_some());
    }
    assert!(
        p1[0]["stats"]["startup_seconds"]
            .as_f64()
            .is_some_and(|seconds| seconds >= 5.0),
        "primary startup_seconds must measure thread-creation-to-running time: {}",
        p1[0]
    );
    assert_eq!(p1[1]["stats"]["startup_seconds"].as_f64(), Some(0.0));
    assert_eq!(p2[0]["stats"]["startup_seconds"].as_f64(), Some(0.0));
    assert_eq!(p1[0]["usage"]["input_tokens"], 27);
    assert_eq!(p1[0]["usage"]["output_tokens"], 18);
    assert_eq!(p1[1]["usage"]["input_tokens"], 12);
    assert_eq!(p1[1]["usage"]["output_tokens"], 8);
    assert_eq!(p2[0]["usage"]["input_tokens"], 12);
    assert_eq!(p2[0]["usage"]["output_tokens"], 8);
    let child1_id = p1[1]["id"].as_str().expect("child1 id");
    let primary_evs = events(&router, &admin_key, &session_id).await;
    let child1_evs = thread_events(&router, &admin_key, &session_id, child1_id).await;

    // Strict official wire shape on session.thread_created.
    let created = primary_evs
        .iter()
        .find(|ev| ev["type"] == "session.thread_created" && ev["session_thread_id"] == child1_id)
        .expect("thread_created");
    assert_eq!(created.as_object().unwrap().len(), 6);
    assert!(created["workflow_run_id"].is_null());
    assert!(created.get("parent_thread_id").is_none());

    // Child agent.message is hidden from primary stream; primary sees thread_message_received
    // with from_agent_name, while child sees thread_message_received without from_agent_name.
    assert!(
        !primary_evs
            .iter()
            .any(|ev| ev["type"] == "agent.message" && ev["content"][0]["text"] == "facts ok"),
        "child agent.message must not leak onto primary stream"
    );
    let child_recv = child1_evs
        .iter()
        .find(|ev| ev["type"] == "agent.thread_message_received")
        .expect("child recv");
    assert!(child_recv.get("from_agent_name").is_none());
    let child_sent = child1_evs
        .iter()
        .find(|ev| ev["type"] == "agent.thread_message_sent")
        .expect("child sent");
    assert!(child_sent.get("to_agent_name").is_none());

    // Coordinator's 2nd model request sees both delegation tool results and no duplicate user message.
    let coord_reqs = route.requests_for("SYS_COORD");
    assert_eq!(coord_reqs.len(), 2);
    let second_json = serde_json::to_string(&coord_reqs[1].messages).unwrap();
    assert!(second_json.contains("facts ok") && second_json.contains("style ok"));
    assert_eq!(
        coord_reqs[1]
            .messages
            .iter()
            .filter(|m| matches!(m, ma_harness::model::Message::User(_)))
            .count(),
        1,
        "primary agent.thread_message_received must not duplicate as user message"
    );

    // Aggregate session status is idle and usage sums coordinator (2 rounds) + 2 children.
    let (status, final_session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(final_session["status"], "idle");
    assert_eq!(final_session["usage"]["input_tokens"], 15 + 12 + 12 + 12);
    assert_eq!(final_session["usage"]["output_tokens"], 10 + 8 + 8 + 8);
}

#[tokio::test]
async fn mixed_call_turn_and_child_always_ask_bash_route_without_session_thread_id() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let worker_sub = create_named_agent(
        &router,
        &admin_key,
        "BashWorker",
        "SYS_BASH_CHILD",
        json!([{
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
        }]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "MixedCoord",
        "SYS_MIXED",
        json!([{
            "type": "custom",
            "name": "human_check",
            "description": "Ask user",
            "input_schema": {"type": "object"}
        }]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [worker_sub]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "mixed"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_MIXED",
            vec![
                MultiReply::Tools(vec![
                    (
                        "del_1".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": worker_sub, "message": "run bash"}),
                    ),
                    ("cust_1".to_owned(), "human_check".to_owned(), json!({})),
                ]),
                MultiReply::Text("All mixed calls settled".to_owned()),
            ],
        ),
        (
            "SYS_BASH_CHILD",
            vec![
                MultiReply::Tools(vec![(
                    "bash_1".to_owned(),
                    "bash".to_owned(),
                    json!({"command": "echo child-ok"}),
                )]),
                MultiReply::Text("child bash succeeded".to_owned()),
            ],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);

    // Step 1: coordinator spawns child + custom tool (parks waiting_custom_tool);
    // Step 2: child runs and emits always_ask bash (parks waiting_confirmation).
    drain_runs(&runtime, &workspace_id, 6).await;

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"]
        .as_str()
        .expect("primary id")
        .to_owned();
    let child_id = threads["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();
    let primary_evs = events(&router, &admin_key, &session_id).await;
    let child_evs = thread_events(&router, &admin_key, &session_id, &child_id).await;

    // Cross-posted child bash tool_use carries session_thread_id on primary, omitted on child.
    let primary_bash = primary_evs
        .iter()
        .find(|ev| ev["type"] == "agent.tool_use" && ev["name"] == "bash")
        .expect("cross-posted child bash");
    assert_eq!(primary_bash["session_thread_id"], child_id);
    let bash_id = primary_bash["id"].as_str().expect("bash id").to_owned();
    let child_bash = child_evs
        .iter()
        .find(|ev| ev["id"] == bash_id)
        .expect("child own bash");
    assert!(child_bash.get("session_thread_id").is_none());

    let custom_id = primary_evs
        .iter()
        .find(|ev| ev["type"] == "agent.custom_tool_use")
        .and_then(|ev| ev["id"].as_str())
        .expect("custom id")
        .to_owned();

    // Thread lifecycle events use strict official shapes and cross-post to primary.
    let child_idle = primary_evs
        .iter()
        .find(|ev| {
            ev["type"] == "session.thread_status_idle" && ev["session_thread_id"] == child_id
        })
        .expect("child idle cross-posted");
    assert_eq!(child_idle.as_object().expect("object").len(), 6);
    assert_eq!(child_idle["stop_reason"]["type"], "requires_action");
    assert!(
        child_idle["stop_reason"]["event_ids"]
            .as_array()
            .expect("event_ids")
            .iter()
            .any(|id| id == bash_id.as_str())
    );
    assert_eq!(child_idle["agent_name"], "BashWorker");
    assert!(child_idle.get("session_thread_id").is_some());
    let child_running = primary_evs
        .iter()
        .find(|ev| {
            ev["type"] == "session.thread_status_running" && ev["session_thread_id"] == child_id
        })
        .expect("child running cross-posted");
    assert_eq!(child_running.as_object().expect("object").len(), 5);

    // Aggregate session idle reports the union of blocking event ids from primary and child.
    let session_idle = primary_evs
        .iter()
        .rev()
        .find(|ev| ev["type"] == "session.status_idle")
        .expect("session idle requires_action");
    assert_eq!(session_idle["stop_reason"]["type"], "requires_action");
    let event_ids: Vec<&str> = session_idle["stop_reason"]["event_ids"]
        .as_array()
        .expect("event_ids")
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(event_ids.contains(&custom_id.as_str()), "{session_idle}");
    assert!(event_ids.contains(&bash_id.as_str()), "{session_idle}");

    // Wrong, missing, or malformed explicit thread targets fail closed without writing.
    for (event, expected_status) in [
        (
            json!({"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow", "session_thread_id": primary_id}),
            StatusCode::CONFLICT,
        ),
        (
            json!({"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow", "session_thread_id": "sthr_missing"}),
            StatusCode::NOT_FOUND,
        ),
        (
            json!({"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow", "session_thread_id": ""}),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, rejected) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}/events"),
            Auth::ApiKey(&admin_key),
            Some(json!({"events": [event]})),
            &[],
        )
        .await;
        assert_eq!(status, expected_status, "{rejected}");
    }

    // Approve child bash WITHOUT session_thread_id (official SDK write shape).
    let (status, confirmed) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{
            "type": "user.tool_confirmation",
            "tool_use_id": bash_id,
            "result": "allow"
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{confirmed}");
    assert_eq!(confirmed["data"][0]["session_thread_id"], child_id);
    let confirm_id = confirmed["data"][0]["id"]
        .as_str()
        .expect("confirmation id")
        .to_owned();
    let confirmed_primary = events(&router, &admin_key, &session_id).await;
    let confirmed_child = thread_events(&router, &admin_key, &session_id, &child_id).await;
    for listing in [&confirmed_primary, &confirmed_child] {
        let routed = listing
            .iter()
            .find(|ev| ev["id"] == confirm_id)
            .expect("routed confirmation readable");
        assert_eq!(routed["session_thread_id"], child_id);
    }

    // Child dispatches bash -> creates session environment_work even though primary never used bash!
    drain_runs(&runtime, &workspace_id, 4).await;
    let (_work_id, session_token) = claim_work(&router, &env_key, &env_id, "official-worker").await;

    // Unmodified worker posts user.tool_result WITHOUT session_thread_id!
    let (status, tool_res) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&session_token),
        Some(json!({"events": [{
            "type": "user.tool_result",
            "tool_use_id": bash_id,
            "content": [{"type": "text", "text": "child-ok"}],
            "is_error": false
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{tool_res}");
    assert_eq!(tool_res["data"][0]["session_thread_id"], child_id);
    let tool_result_id = tool_res["data"][0]["id"]
        .as_str()
        .expect("tool result id")
        .to_owned();
    for listing in [
        events(&router, &admin_key, &session_id).await,
        thread_events(&router, &admin_key, &session_id, &child_id).await,
    ] {
        let routed = listing
            .iter()
            .find(|ev| ev["id"] == tool_result_id)
            .expect("routed tool result readable");
        assert_eq!(routed["session_thread_id"], child_id);
        assert_eq!(routed["type"], "user.tool_result");
    }

    // Child completes and wakes parent; parent settles subagent call but MUST NOT call model yet
    // because human_check custom tool is still open!
    drain_runs(&runtime, &workspace_id, 6).await;
    assert_eq!(
        route.requests_for("SYS_MIXED").len(),
        1,
        "parent must not start next model round while custom tool is still open"
    );

    // Now settle custom tool -> parent resumes and finishes!
    let (status, cust_res) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{
            "type": "user.custom_tool_result",
            "custom_tool_use_id": custom_id,
            "content": [{"type": "text", "text": "approved"}],
            "is_error": false
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cust_res}");

    drain_runs(&runtime, &workspace_id, 4).await;
    assert_eq!(route.requests_for("SYS_MIXED").len(), 2);
    let final_evs = events(&router, &admin_key, &session_id).await;
    assert!(final_evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "All mixed calls settled"
    }));

    // Child completion text stays on the child stream; primary gets the message event,
    // the child's canonical tool result (without extra thread fields), and status events.
    assert!(!final_evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "child bash succeeded"
    }));
    let child_tool_result = final_evs
        .iter()
        .find(|ev| ev["type"] == "agent.tool_result" && ev["tool_use_id"] == bash_id)
        .expect("child tool result visible on primary");
    assert_eq!(child_tool_result["content"][0]["text"], "child-ok");
    assert!(child_tool_result.get("session_thread_id").is_none());
    let child_done = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert!(child_done.iter().any(|ev| {
        ev["type"] == "agent.thread_message_sent"
            && ev["content"][0]["text"] == "child bash succeeded"
    }));
    let primary_received = final_evs
        .iter()
        .rev()
        .find(|ev| {
            ev["type"] == "agent.thread_message_received"
                && ev["from_session_thread_id"] == child_id
        })
        .expect("primary received child result");
    assert_eq!(primary_received["from_agent_name"], "BashWorker");

    let (status, final_threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{final_threads}");
    for thread in final_threads["data"].as_array().expect("threads") {
        assert_eq!(thread["status"], "idle", "{thread}");
        assert!(thread["usage"]["input_tokens"].as_i64().unwrap_or(0) > 0);
    }
}
