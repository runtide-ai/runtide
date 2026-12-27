// SPDX-License-Identifier: Apache-2.0

//! End-to-end Postgres integration tests for ADR 0072: `multiagent_20261001`, `list_agents`,
//! `send_to_agent` (spawn + multi-turn resume), `spawn_inline_agent`, round-scoped settlement,
//! `subagents: disabled`, and fail-closed legacy child-run admission.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::model::{
    FinishDetails, FinishEvent, FinishReason, ModelEventStream as EventStream,
    ModelStreamEvent as StreamEvent, ModelUsage as Usage, ToolCallEvent,
};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use serde_json::{Value, json};

use super::common::Auth;
use super::multiagent::{
    MultiReply, SystemKeyedRoute, create_named_agent, drain_runs, list_threads, multiagent_runtime,
    thread_events,
};
use super::{create_environment, events, send, setup, text_events};

/// Dynamic provider route that inspects the previous tool result to follow up on a newly
/// spawned child thread id via `send_to_agent(session_thread_id=...)`.
struct FollowUpRoute {
    inline_requests: Mutex<Vec<ModelRequest>>,
    coord_step: Mutex<usize>,
    inline_replies: Mutex<VecDeque<MultiReply>>,
}

impl FollowUpRoute {
    fn new(inline_replies: Vec<MultiReply>) -> Arc<Self> {
        Arc::new(Self {
            inline_requests: Mutex::new(Vec::new()),
            coord_step: Mutex::new(0),
            inline_replies: Mutex::new(inline_replies.into()),
        })
    }

    pub(super) fn extract_last_tool_result_json(request: &ModelRequest) -> Option<Value> {
        for msg in request.messages.iter().rev() {
            if let ma_harness::model::Message::Tool(tm) = msg {
                for part in tm.content.iter().rev() {
                    if let ma_harness::model::ToolResultValue::Text { text } = &part.value
                        && let Ok(parsed) = serde_json::from_str::<Value>(text)
                    {
                        return Some(parsed);
                    }
                }
            }
        }
        None
    }
}

pub(super) fn reply_stream(reply: MultiReply) -> Result<EventStream, ProviderFailure> {
    match reply {
        MultiReply::Text(text) => {
            let mut items = text_events(&text);
            items.push(Ok(StreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::Stop),
                usage: Some(Usage {
                    input_tokens: Some(10),
                    output_tokens: Some(5),
                    ..Default::default()
                }),
                message: None,
                native: None,
            })));
            Ok(EventStream::new(tokio_stream::iter(items)))
        }
        MultiReply::Tools(calls) => {
            let mut items: Vec<Result<StreamEvent, ProviderFailure>> = calls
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
            items.push(Ok(StreamEvent::Finish(FinishEvent {
                finish: FinishDetails::new(FinishReason::ToolCalls),
                usage: Some(Usage {
                    input_tokens: Some(12),
                    output_tokens: Some(6),
                    ..Default::default()
                }),
                message: None,
                native: None,
            })));
            Ok(EventStream::new(tokio_stream::iter(items)))
        }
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
    }
}

#[async_trait]
impl ModelProviderRoute for FollowUpRoute {
    fn provider_id(&self) -> &str {
        "scripted"
    }

    fn route(&self) -> &str {
        "scripted://followup"
    }

    fn wire_model(&self) -> &str {
        "scripted-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        if request.system == "SYS_INLINE_REV" {
            self.inline_requests
                .lock()
                .unwrap()
                .push((*request).clone());
            let reply = self
                .inline_replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| MultiReply::Text("unexpected".to_owned()));
            return reply_stream(reply);
        }
        let step = {
            let mut guard = self.coord_step.lock().unwrap();
            let current = *guard;
            *guard += 1;
            current
        };
        let reply = match step {
            0 => MultiReply::Tools(vec![(
                "c_list_0".to_owned(),
                "list_agents".to_owned(),
                json!({}),
            )]),
            1 => MultiReply::Tools(vec![(
                "c_spawn_inline".to_owned(),
                "spawn_inline_agent".to_owned(),
                json!({
                    "name": "  Inline Reviewer  ",
                    "description": "Reviews code diffs",
                    "system": "SYS_INLINE_REV",
                    "message": "first pass"
                }),
            )]),
            2 => {
                let last = Self::extract_last_tool_result_json(&request)
                    .expect("spawn_inline_agent result json");
                assert_eq!(last["agent_name"], "Inline Reviewer");
                assert_eq!(last["result"], "inline pass 1");
                let child_id = last["session_thread_id"]
                    .as_str()
                    .expect("child thread id")
                    .to_owned();
                // Parallel double-send to the same child: first succeeds, second gets busy error.
                MultiReply::Tools(vec![
                    (
                        "c_resume_1".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"session_thread_id": child_id.clone(), "message": "second pass"}),
                    ),
                    (
                        "c_resume_dup".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"session_thread_id": child_id, "message": "duplicate"}),
                    ),
                ])
            }
            3 => MultiReply::Tools(vec![(
                "c_list_1".to_owned(),
                "list_agents".to_owned(),
                json!({}),
            )]),
            _ => MultiReply::Text("inline workflow complete".to_owned()),
        };
        reply_stream(reply)
    }
}

struct FollowUpResolver(Arc<FollowUpRoute>);

impl ModelRouteResolver for FollowUpResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn list_agents_inline_spawn_and_follow_up_resume_work_end_to_end() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let helper =
        create_named_agent(&router, &admin_key, "Helper", "SYS_HELPER", json!([]), None).await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "Lead",
        "SYS_LEAD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [helper]
            },
            "workflows": {"type": "disabled"}
        })),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "start"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = FollowUpRoute::new(vec![
        MultiReply::Text("inline pass 1".to_owned()),
        MultiReply::Text("inline pass 2".to_owned()),
    ]);
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(FollowUpResolver(route.clone())),
        "m20261001-owner".to_owned(),
        30,
        2,
        10,
    );
    drain_runs(&runtime, &workspace_id, 16).await;

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let data = threads["data"].as_array().expect("threads array");
    assert_eq!(data.len(), 2, "{threads}");
    assert_eq!(data[0]["workflow_run_id"], Value::Null);
    assert_eq!(data[1]["workflow_run_id"], Value::Null);
    assert_eq!(data[1]["agent"]["type"], "inline");
    assert_eq!(data[1]["agent"]["name"], "Inline Reviewer");
    assert_eq!(data[1]["agent"]["system"], "SYS_INLINE_REV");
    assert!(data[1]["agent"].get("id").is_none());
    assert!(data[1]["agent"].get("version").is_none());
    assert!(data[1]["agent"].get("multiagent").is_none());

    // Inline child received two turns and saw Turn 1 history on Turn 2.
    let inline_reqs = route.inline_requests.lock().unwrap().clone();
    assert_eq!(inline_reqs.len(), 2);
    assert!(
        inline_reqs[1].messages.len() > inline_reqs[0].messages.len(),
        "resumed child must preserve prior conversation history"
    );

    let evs = events(&router, &admin_key, &session_id).await;
    let created = evs
        .iter()
        .find(|ev| ev["type"] == "session.thread_created")
        .expect("thread_created event");
    assert_eq!(created["workflow_run_id"], Value::Null);
    assert_eq!(created["agent_name"], "Inline Reviewer");

    // Duplicate same-step resume returned clean tool error while first resume succeeded.
    assert!(evs.iter().any(|ev| {
        ev["type"] == "agent.tool_result"
            && ev["is_error"] == true
            && ev["content"][0]["text"]
                .as_str()
                .is_some_and(|t| t.contains("not idle and available"))
    }));
    // Second list_agents call included the inline child thread in its JSON response.
    let list_results: Vec<Value> = evs
        .iter()
        .filter(|ev| ev["type"] == "agent.tool_result" && ev["is_error"] == false)
        .filter_map(|ev| serde_json::from_str::<Value>(ev["content"][0]["text"].as_str()?).ok())
        .filter(|parsed| parsed.get("inline_agents_enabled").is_some())
        .collect();
    assert_eq!(list_results.len(), 2);
    assert_eq!(list_results[0]["total_threads"], 0);
    assert_eq!(list_results[1]["total_threads"], 1);
    assert_eq!(list_results[1]["threads"][0]["agent_type"], "inline");
    assert!(evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "inline workflow complete"
    }));
}

#[tokio::test]
async fn round_scoped_settlement_does_not_leak_previous_turn_and_resume_skips_total_quota() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let worker = create_named_agent(
        &router,
        &admin_key,
        "Worker",
        "SYS_ROUND_WORKER",
        json!([]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "Lead",
        "SYS_ROUND_LEAD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "disabled"},
                "predefined_agents": [worker.clone()]
            },
            "workflows": {"type": "disabled"}
        })),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    // Limit total child threads per session to 1; resuming the 1 existing child must still work.
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({"multiagent_max_threads_per_session": 1}),
            "test",
        )
        .await
        .expect("set multiagent quota override");

    struct RoundRoute {
        worker_id: String,
        lead_step: Mutex<usize>,
        worker_replies: Mutex<VecDeque<MultiReply>>,
    }
    #[async_trait]
    impl ModelProviderRoute for RoundRoute {
        fn provider_id(&self) -> &str {
            "scripted"
        }
        fn route(&self) -> &str {
            "scripted://round"
        }
        fn wire_model(&self) -> &str {
            "scripted-model"
        }
        async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
            if request.system == "SYS_ROUND_WORKER" {
                let reply = self
                    .worker_replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| MultiReply::RetryableError("boom".to_owned()));
                return reply_stream(reply);
            }
            let step = {
                let mut g = self.lead_step.lock().unwrap();
                let cur = *g;
                *g += 1;
                cur
            };
            let reply = match step {
                0 => MultiReply::Tools(vec![(
                    "c1".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": self.worker_id, "message": "turn 1"}),
                )]),
                1 => {
                    let prev = FollowUpRoute::extract_last_tool_result_json(&request)
                        .expect("turn 1 json");
                    let child_id = prev["session_thread_id"].as_str().expect("child id");
                    MultiReply::Tools(vec![(
                        "c2".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"session_thread_id": child_id, "message": "turn 2"}),
                    )])
                }
                _ => MultiReply::Text("handled turn 2 failure".to_owned()),
            };
            reply_stream(reply)
        }
    }
    struct RoundResolver(Arc<RoundRoute>);
    impl ModelRouteResolver for RoundResolver {
        fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
            Ok(self.0.clone())
        }
    }

    let route = Arc::new(RoundRoute {
        worker_id: worker,
        lead_step: Mutex::new(0),
        worker_replies: Mutex::new(
            vec![
                MultiReply::Text("turn 1 secret output".to_owned()),
                MultiReply::RetryableError("turn 2 fail 1".to_owned()),
                MultiReply::RetryableError("turn 2 fail 2".to_owned()),
            ]
            .into(),
        ),
    });
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(RoundResolver(route)),
        "round-owner".to_owned(),
        30,
        2,
        10,
    );
    drain_runs(&runtime, &workspace_id, 16).await;

    let evs = events(&router, &admin_key, &session_id).await;
    let tool_results: Vec<&Value> = evs
        .iter()
        .filter(|ev| ev["type"] == "agent.tool_result")
        .collect();
    assert_eq!(tool_results.len(), 2, "{tool_results:?}");
    assert_eq!(tool_results[0]["is_error"], false);
    assert!(
        tool_results[0]["content"][0]["text"]
            .as_str()
            .expect("t1")
            .contains("turn 1 secret output")
    );
    // Turn 2 exhausted retries -> must settle as error, NEVER reusing Turn 1's output.
    assert_eq!(tool_results[1]["is_error"], true);
    assert!(
        tool_results[1]["content"][0]["text"]
            .as_str()
            .expect("t2")
            .contains("exhausting retries")
    );
    assert!(evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "handled turn 2 failure"
    }));
}

#[tokio::test]
async fn legacy_coordinator_child_run_recovery_fails_closed_without_executing_model() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_agent = create_named_agent(
        &router,
        &admin_key,
        "Child",
        "SYS_LEGACY_CHILD",
        json!([]),
        None,
    )
    .await;
    let coord = create_named_agent(
        &router,
        &admin_key,
        "Coord",
        "SYS_LEGACY_COORD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "predefined_agents": [child_agent.clone()]},
            "workflows": {"type": "disabled"}
        })),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": coord, "environment_id": env_id})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"]
        .as_str()
        .expect("primary")
        .to_owned();

    // Mutate stored session snapshot back to legacy coordinator and seed a queued child run.
    let legacy_snapshot = json!({
        "type": "agent",
        "id": coord,
        "version": 1,
        "name": "Coord",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "SYS_LEGACY_COORD",
        "tools": [],
        "multiagent": {
            "type": "coordinator",
            "agents": [{"type": "agent", "id": child_agent, "version": 1, "name": "Child", "model": {"id": "claude-sonnet-4-6"}}]
        }
    });
    let child_thread_id = new_id(IdPrefix::Thread);
    let child_snapshot = json!({
        "type": "agent",
        "id": child_agent,
        "version": 1,
        "name": "Child",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "SYS_LEGACY_CHILD",
        "tools": []
    });
    sqlx::query(
        "UPDATE sessions SET agent_snapshot = $3, status = 'running' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&legacy_snapshot)
    .execute(store.pool())
    .await
    .expect("mutate legacy snapshot");
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_tool_use_id, spawn_seq, status, \
          agent_snapshot, harness_id, harness_version) \
         VALUES ($1, $2, $3, $4, 'sevt_seed', 1, 'running', $5, 'native', 1)",
    )
    .bind(&child_thread_id)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_id)
    .bind(&child_snapshot)
    .execute(store.pool())
    .await
    .expect("seed child thread");
    sqlx::query(
        "INSERT INTO harness_runs \
         (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, wake_reason, cursor_seq) \
         VALUES ($1, $2, $3, $4, 0, 'queued', true, 'agent.thread_message_received', 0)",
    )
    .bind(format!("hrun_{}", uuid::Uuid::now_v7().simple()))
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&child_thread_id)
    .execute(store.pool())
    .await
    .expect("seed child run");

    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_LEGACY_CHILD",
            vec![MultiReply::Text("MUST NOT RUN".to_owned())],
        ),
        (
            "SYS_LEGACY_COORD",
            vec![MultiReply::Text("MUST NOT RUN".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 6).await;

    assert!(
        route.requests_for("SYS_LEGACY_CHILD").is_empty(),
        "child run on legacy coordinator session must fail closed before calling model"
    );
    let updated_child = store
        .get_session_thread(&workspace_id, &session_id, &child_thread_id)
        .await
        .expect("child row");
    assert_eq!(updated_child.status, "idle");
    assert_eq!(
        updated_child
            .stop_reason
            .as_ref()
            .and_then(|v| v["type"].as_str()),
        Some("retries_exhausted")
    );
    let child_evs = thread_events(&router, &admin_key, &session_id, &child_thread_id).await;
    assert!(
        child_evs.iter().any(|ev| ev["type"] == "session.error"),
        "admission failure must emit session.error on child thread: {child_evs:?}"
    );
    assert!(
        child_evs
            .iter()
            .any(|ev| ev["type"] == "session.thread_status_idle"
                && ev["stop_reason"]["type"] == "retries_exhausted"),
        "admission failure must emit thread_status_idle(retries_exhausted): {child_evs:?}"
    );
}

#[tokio::test]
async fn subagents_disabled_runs_single_thread_and_http_legacy_update_requires_replacement() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let disabled_agent = create_named_agent(
        &router,
        &admin_key,
        "DisabledSub",
        "SYS_SUB_DISABLED",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "disabled"},
            "workflows": {"type": "disabled"}
        })),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": disabled_agent,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![(
        "SYS_SUB_DISABLED",
        vec![MultiReply::Text("solo reply".to_owned())],
    )]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 4).await;
    let reqs = route.requests_for("SYS_SUB_DISABLED");
    assert_eq!(reqs.len(), 1);
    assert!(
        reqs[0].tools.is_empty(),
        "subagents: disabled must expose zero orchestration tools"
    );
    let evs = events(&router, &admin_key, &session_id).await;
    assert!(evs.iter().any(|ev| ev["type"] == "session.status_idle"));
    assert!(
        !evs.iter()
            .any(|ev| ev["type"] == "session.thread_status_idle")
    );

    // Historical legacy coordinator row: GET succeeds, non-multiagent update returns 400,
    // explicit multiagent: null clear succeeds.
    let legacy_id = new_id(IdPrefix::Agent);
    let legacy_cfg = json!({
        "name": "LegacyHttp",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "multiagent": {"type": "coordinator", "agents": [{"type": "self"}]}
    });
    sqlx::query("INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, 'LegacyHttp', 1)")
        .bind(&legacy_id)
        .bind(&workspace_id)
        .execute(store.pool())
        .await
        .expect("insert legacy agent");
    sqlx::query(
        "INSERT INTO agent_versions (agent_id, version, workspace_id, config, harness_id, harness_version) \
         VALUES ($1, 1, $2, $3, 'native', 1)",
    )
    .bind(&legacy_id)
    .bind(&workspace_id)
    .bind(&legacy_cfg)
    .execute(store.pool())
    .await
    .expect("insert legacy version");

    let (status, got) = send(
        &router,
        "GET",
        &format!("/v1/agents/{legacy_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["multiagent"]["type"], "coordinator");

    let (status, bad_update) = send(
        &router,
        "POST",
        &format!("/v1/agents/{legacy_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "Still Legacy"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_update}");

    let (status, cleared) = send(
        &router,
        "POST",
        &format!("/v1/agents/{legacy_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "Cleared Legacy", "multiagent": null})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");
    assert!(cleared["multiagent"].is_null());
}
