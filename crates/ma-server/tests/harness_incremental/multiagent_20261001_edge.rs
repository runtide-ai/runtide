// SPDX-License-Identifier: Apache-2.0

//! Edge-case integration tests for ADR 0072 (`multiagent_20261001`):
//! - `inline_agents: disabled` end-to-end rejection of `spawn_inline_agent`
//! - Resume allowed after `idle(retries_exhausted)` and rejected for `terminated`,
//!   `budget_reached`, `archived`, and `idle(requires_action)` children
//! - `ChildThreadDispatch::Resume` crash / lease-loss recovery
//! - Corrupted (non-coordinator) `multiagent` admission recovery with event & parent-wake checks

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_harness::model::ModelEventStream as EventStream;
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::harness::HarnessRuntime;
use serde_json::{Value, json};

use super::common::Auth;
use super::multiagent::{
    MultiReply, SystemKeyedRoute, create_named_agent, drain_runs, list_threads, multiagent_runtime,
    thread_events,
};
use super::multiagent_20261001::reply_stream;
use super::{create_environment, events, send, setup};

struct SingleRouteResolver(Arc<dyn ModelProviderRoute>);

impl ModelRouteResolver for SingleRouteResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(Arc::clone(&self.0))
    }
}

fn runtime_with_route(
    store: &ma_store::Store,
    route: Arc<dyn ModelProviderRoute>,
) -> HarnessRuntime {
    HarnessRuntime::new(
        store.clone(),
        Arc::new(SingleRouteResolver(route)),
        "test-edge".to_owned(),
        30,
        1,
        10,
    )
}

fn tool_result_texts(request: &ModelRequest) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    for msg in &request.messages {
        if let ma_harness::model::Message::Tool(tm) = msg {
            for part in &tm.content {
                match &part.value {
                    ma_harness::model::ToolResultValue::Text { text } => {
                        out.push((text.clone(), false));
                    }
                    ma_harness::model::ToolResultValue::Error { text } => {
                        out.push((text.clone(), true));
                    }
                    _ => {}
                }
            }
        }
    }
    out
}

fn extract_last_tool_result_json(request: &ModelRequest) -> Option<Value> {
    tool_result_texts(request)
        .into_iter()
        .rev()
        .find_map(|(text, _)| serde_json::from_str::<Value>(&text).ok())
}

#[tokio::test]
async fn inline_agents_disabled_rejects_spawn_inline_agent_end_to_end() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let member = create_named_agent(&router, &admin_key, "Member", "SYS_M", json!([]), None).await;
    let lead = create_named_agent(
        &router,
        &admin_key,
        "NoInlineLead",
        "SYS_NO_INLINE",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "disabled"},
                "predefined_agents": [member]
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
            "agent": lead,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "try inline"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = SystemKeyedRoute::new(vec![(
        "SYS_NO_INLINE",
        vec![
            MultiReply::Tools(vec![(
                "c_inline".to_owned(),
                "spawn_inline_agent".to_owned(),
                json!({"name": "Helper", "message": "should fail"}),
            )]),
            MultiReply::Text("inline denied ok".to_owned()),
        ],
    )]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 6).await;

    let reqs = route.requests_for("SYS_NO_INLINE");
    assert_eq!(reqs.len(), 2);
    assert!(
        !reqs[0]
            .tools
            .iter()
            .any(|t| t.name() == "spawn_inline_agent"),
        "spawn_inline_agent must not be exposed when inline_agents is disabled"
    );
    let evs = events(&router, &admin_key, &session_id).await;
    assert!(
        evs.iter()
            .any(|ev| ev["type"] == "agent.tool_result" && ev["is_error"] == true),
        "disallowed spawn_inline_agent call must settle as tool error: {evs:?}"
    );
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(
        threads["data"].as_array().expect("data").len(),
        1,
        "no child thread may be created when inline_agents is disabled"
    );
}

#[tokio::test]
async fn resume_allowed_after_retries_exhausted_and_rejected_for_non_resumable_child_states() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let worker = create_named_agent(
        &router,
        &admin_key,
        "FlakyWorker",
        "SYS_FLAKY_WORKER",
        json!([]),
        None,
    )
    .await;
    let lead = create_named_agent(
        &router,
        &admin_key,
        "ResumeLead",
        "SYS_RESUME_LEAD",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "predefined_agents": [worker.clone()]},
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
            "agent": lead,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let initial_threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = initial_threads["data"][0]["id"]
        .as_str()
        .expect("primary id")
        .to_owned();

    // Seed four non-resumable child threads: terminated, budget_reached (idle), archived,
    // and idle(requires_action).
    let member_snap = json!({
        "type": "inline",
        "name": "Seeded",
        "description": null,
        "model": {"id": "claude-sonnet-4-6"},
        "system": "SYS_SEEDED",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"}
    });
    let tid_term = new_id(IdPrefix::Thread);
    let tid_budget = new_id(IdPrefix::Thread);
    let tid_arch = new_id(IdPrefix::Thread);
    let tid_reqact = new_id(IdPrefix::Thread);
    let blocked_ids = [
        (tid_term.clone(), "terminated", None, false),
        (
            tid_budget.clone(),
            "idle",
            Some(json!({"type": "budget_reached"})),
            false,
        ),
        (
            tid_arch.clone(),
            "idle",
            Some(json!({"type": "end_turn"})),
            true,
        ),
        (
            tid_reqact.clone(),
            "idle",
            Some(json!({"type": "requires_action"})),
            false,
        ),
    ];
    for (idx, (tid, status_str, stop_reason, archived)) in blocked_ids.iter().enumerate() {
        sqlx::query(
            "INSERT INTO session_threads \
             (id, workspace_id, session_id, parent_thread_id, workflow_run_id, spawn_tool_use_id, \
              spawn_seq, status, stop_reason, agent_snapshot, active_seconds, archived_at, \
              harness_id, harness_version) \
             VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, $8, $9, 0, \
                     CASE WHEN $10 THEN now() ELSE NULL END, 'native', 1)",
        )
        .bind(tid)
        .bind(&workspace_id)
        .bind(&session_id)
        .bind(&primary_id)
        .bind(format!("sevt_seed_{idx}_{}", uuid::Uuid::now_v7().simple()))
        .bind((idx + 1) as i64)
        .bind(status_str)
        .bind(stop_reason)
        .bind(&member_snap)
        .bind(archived)
        .execute(store.pool())
        .await
        .expect("seed non-resumable child");
    }

    struct ResumeMatrixRoute {
        worker_id: String,
        blocked_tids: [String; 4],
        lead_step: Mutex<usize>,
        worker_replies: Mutex<VecDeque<MultiReply>>,
        recovered_child_id: Mutex<Option<String>>,
    }
    #[async_trait]
    impl ModelProviderRoute for ResumeMatrixRoute {
        fn provider_id(&self) -> &str {
            "scripted"
        }
        fn route(&self) -> &str {
            "scripted://resume-matrix"
        }
        fn wire_model(&self) -> &str {
            "scripted-model"
        }
        async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
            if request.system == "SYS_FLAKY_WORKER" {
                let reply = self
                    .worker_replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| MultiReply::Text("unexpected".to_owned()));
                return reply_stream(reply);
            }
            let step = {
                let mut g = self.lead_step.lock().unwrap();
                let cur = *g;
                *g += 1;
                cur
            };
            let reply = match step {
                // Step 0: spawn worker; turn 1 fails with retries_exhausted.
                0 => MultiReply::Tools(vec![(
                    "c1".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": self.worker_id, "message": "try 1"}),
                )]),
                // Step 1: inspect list_agents to get the retries_exhausted child id, then try all
                // 4 non-resumable targets in parallel (all must error without parking parent).
                1 => {
                    let results = tool_result_texts(&request);
                    assert!(
                        results
                            .last()
                            .is_some_and(|(c, err)| *err && c.contains("failed")),
                        "turn 1 retries_exhausted must settle with error: {results:?}"
                    );
                    MultiReply::Tools(vec![
                        ("c_list".to_owned(), "list_agents".to_owned(), json!({})),
                        (
                            "c_bad_term".to_owned(),
                            "send_to_agent".to_owned(),
                            json!({"session_thread_id": self.blocked_tids[0], "message": "no"}),
                        ),
                        (
                            "c_bad_budget".to_owned(),
                            "send_to_agent".to_owned(),
                            json!({"session_thread_id": self.blocked_tids[1], "message": "no"}),
                        ),
                        (
                            "c_bad_arch".to_owned(),
                            "send_to_agent".to_owned(),
                            json!({"session_thread_id": self.blocked_tids[2], "message": "no"}),
                        ),
                        (
                            "c_bad_reqact".to_owned(),
                            "send_to_agent".to_owned(),
                            json!({"session_thread_id": self.blocked_tids[3], "message": "no"}),
                        ),
                    ])
                }
                // Step 2: resume the idle(retries_exhausted) child thread; it succeeds on turn 2.
                2 => {
                    let list_json = tool_result_texts(&request)
                        .into_iter()
                        .filter(|(_, is_error)| !*is_error)
                        .filter_map(|(text, _)| serde_json::from_str::<Value>(&text).ok())
                        .find(|v| v.get("threads").is_some())
                        .expect("list_agents json");
                    let flaky_tid = list_json["threads"]
                        .as_array()
                        .expect("threads")
                        .iter()
                        .find(|t| t["agent_name"] == "FlakyWorker")
                        .expect("flaky worker thread")["session_thread_id"]
                        .as_str()
                        .expect("tid")
                        .to_owned();
                    *self.recovered_child_id.lock().unwrap() = Some(flaky_tid.clone());
                    MultiReply::Tools(vec![(
                        "c_resume".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"session_thread_id": flaky_tid, "message": "try 2"}),
                    )])
                }
                _ => {
                    let res = extract_last_tool_result_json(&request).expect("resume result json");
                    assert_eq!(res["result"], "turn 2 recovered");
                    MultiReply::Text("resume matrix complete".to_owned())
                }
            };
            reply_stream(reply)
        }
    }

    let route = Arc::new(ResumeMatrixRoute {
        worker_id: worker,
        blocked_tids: [tid_term, tid_budget, tid_arch, tid_reqact],
        lead_step: Mutex::new(0),
        worker_replies: Mutex::new(VecDeque::from([
            MultiReply::RetryableError("transient fail".to_owned()),
            MultiReply::Text("turn 2 recovered".to_owned()),
        ])),
        recovered_child_id: Mutex::new(None),
    });
    let runtime = runtime_with_route(&store, route.clone());
    drain_runs(&runtime, &workspace_id, 16).await;

    let evs = events(&router, &admin_key, &session_id).await;
    assert!(evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "resume matrix complete"
    }));
    // All four blocked targets settled as is_error=true tool results.
    let error_results = evs
        .iter()
        .filter(|ev| ev["type"] == "agent.tool_result" && ev["is_error"] == true)
        .count();
    assert!(
        error_results >= 5,
        "expected turn-1 error + 4 blocked resume errors, got {error_results}"
    );
    let recovered_tid = route
        .recovered_child_id
        .lock()
        .unwrap()
        .clone()
        .expect("recovered child id");
    let child_row = store
        .get_session_thread(&workspace_id, &session_id, &recovered_tid)
        .await
        .expect("child row");
    assert_eq!(child_row.status, "idle");
    assert_eq!(
        child_row
            .stop_reason
            .as_ref()
            .and_then(|v| v["type"].as_str()),
        Some("end_turn")
    );
}

#[tokio::test]
async fn resume_dispatch_recovers_after_parent_lease_loss_and_child_completes() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let worker =
        create_named_agent(&router, &admin_key, "Worker", "SYS_REC_W", json!([]), None).await;
    let lead = create_named_agent(
        &router,
        &admin_key,
        "Lead",
        "SYS_REC_L",
        json!([]),
        Some(json!({
            "type": "multiagent_20261001",
            "subagents": {"type": "enabled", "predefined_agents": [worker.clone()]},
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
            "agent": lead,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    struct ResumeCrashRoute {
        worker_id: String,
        lead_step: Mutex<usize>,
        worker_step: Mutex<usize>,
    }
    #[async_trait]
    impl ModelProviderRoute for ResumeCrashRoute {
        fn provider_id(&self) -> &str {
            "scripted"
        }
        fn route(&self) -> &str {
            "scripted://resume-crash"
        }
        fn wire_model(&self) -> &str {
            "scripted-model"
        }
        async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
            if request.system == "SYS_REC_W" {
                let mut g = self.worker_step.lock().unwrap();
                let cur = *g;
                *g += 1;
                return reply_stream(MultiReply::Text(format!("worker-turn-{}", cur + 1)));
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
                    json!({"agent_id": self.worker_id, "message": "m1"}),
                )]),
                1 => {
                    let prev = extract_last_tool_result_json(&request).expect("turn 1 json");
                    let tid = prev["session_thread_id"].as_str().expect("tid");
                    MultiReply::Tools(vec![(
                        "c2".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"session_thread_id": tid, "message": "m2"}),
                    )])
                }
                _ => {
                    let prev = extract_last_tool_result_json(&request).expect("turn 2 json");
                    assert_eq!(prev["result"], "worker-turn-2");
                    MultiReply::Text("resume-crash-recovered".to_owned())
                }
            };
            reply_stream(reply)
        }
    }

    let route = Arc::new(ResumeCrashRoute {
        worker_id: worker,
        lead_step: Mutex::new(0),
        worker_step: Mutex::new(0),
    });
    let runtime = runtime_with_route(&store, route);
    // Step 1: primary spawns child -> step 2: child finishes turn 1 -> step 3: primary dispatches
    // Resume and parks waiting_thread.
    for _ in 0..3 {
        assert!(runtime.run_once(Some(&workspace_id)).await.expect("step"));
    }
    // Simulate parent crash/lease-loss while waiting_thread on the resumed child run.
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"].as_str().expect("primary");
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'running', runnable = false, lease_owner = 'crashed-owner', \
             lease_expires_at = now() - interval '10 seconds' \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(primary_id)
    .execute(store.pool())
    .await
    .expect("simulate parent crash");

    drain_runs(&runtime, &workspace_id, 12).await;
    let evs = events(&router, &admin_key, &session_id).await;
    assert!(evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "resume-crash-recovered"
    }));
}

#[tokio::test]
async fn corrupted_multiagent_session_admission_recovery_fails_closed_with_events_and_wakes_parent()
{
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_agent =
        create_named_agent(&router, &admin_key, "C", "SYS_CORR_C", json!([]), None).await;
    let lead = create_named_agent(
        &router,
        &admin_key,
        "Lead",
        "SYS_CORR_L",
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
        Some(json!({"agent": lead, "environment_id": env_id})),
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

    // Corrupt stored session multiagent (non-coordinator malformed subagents) and seed a
    // waiting_thread parent + queued child run linked by a subagent tool call.
    let mut corrupt_snapshot = store
        .get_session(&workspace_id, &session_id)
        .await
        .expect("session")
        .agent_snapshot;
    corrupt_snapshot["multiagent"] = json!({
        "type": "multiagent_20261001",
        "subagents": {"type": "broken"},
        "workflows": {"type": "disabled"},
        "advisor": {"type": "disabled"}
    });
    let child_tid = new_id(IdPrefix::Thread);
    let call_id = format!("sevt_{}", uuid::Uuid::now_v7().simple());
    let child_snap = json!({
        "type": "agent",
        "id": child_agent,
        "version": 1,
        "name": "C",
        "description": null,
        "model": {"id": "claude-sonnet-4-6"},
        "system": "SYS_CORR_C",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"}
    });
    sqlx::query(
        "UPDATE sessions SET agent_snapshot = $3, status = 'running' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&corrupt_snapshot)
    .execute(store.pool())
    .await
    .expect("corrupt snapshot");
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, workflow_run_id, spawn_tool_use_id, \
          spawn_seq, status, agent_snapshot, active_seconds, harness_id, harness_version) \
         VALUES ($1, $2, $3, $4, NULL, $5, 1, 'running', $6, 0, 'native', 1)",
    )
    .bind(&child_tid)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_id)
    .bind(&call_id)
    .bind(&child_snap)
    .execute(store.pool())
    .await
    .expect("seed child thread");
    let parent_run_id = format!("hrun_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO harness_runs \
         (id, workspace_id, session_id, thread_id, turn_start_seq, state, runnable, wake_reason, cursor_seq) \
         VALUES ($1, $2, $3, $4, 0, 'waiting_thread', false, NULL, 0), \
                ($5, $2, $3, $6, 0, 'queued', true, 'agent.thread_message_received', 0)",
    )
    .bind(&parent_run_id)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_id)
    .bind(format!("hrun_{}", uuid::Uuid::now_v7().simple()))
    .bind(&child_tid)
    .execute(store.pool())
    .await
    .expect("seed parent and child runs");
    sqlx::query(
        "INSERT INTO harness_tool_calls \
         (tool_use_id, workspace_id, session_id, thread_id, run_id, name, family, state, child_thread_id) \
         VALUES ($1, $2, $3, $4, $5, 'send_to_agent', 'subagent', 'waiting_thread', $6)",
    )
    .bind(&call_id)
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_id)
    .bind(&parent_run_id)
    .bind(&child_tid)
    .execute(store.pool())
    .await
    .expect("seed waiting_thread call");

    let route = SystemKeyedRoute::new(vec![
        ("SYS_CORR_C", vec![MultiReply::Text("NO".to_owned())]),
        ("SYS_CORR_L", vec![MultiReply::Text("NO".to_owned())]),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 8).await;

    assert!(route.requests_for("SYS_CORR_C").is_empty());
    assert!(route.requests_for("SYS_CORR_L").is_empty());
    let child_evs = thread_events(&router, &admin_key, &session_id, &child_tid).await;
    assert!(
        child_evs.iter().any(|ev| ev["type"] == "session.error"),
        "child admission failure must emit session.error: {child_evs:?}"
    );
    assert!(
        child_evs
            .iter()
            .any(|ev| ev["type"] == "session.thread_status_idle"
                && ev["stop_reason"]["type"] == "retries_exhausted"),
        "child admission failure must emit thread_status_idle: {child_evs:?}"
    );
    let primary_evs = events(&router, &admin_key, &session_id).await;
    assert!(
        primary_evs.iter().any(|ev| ev["type"] == "session.error"),
        "woken parent admission failure must also emit session.error: {primary_evs:?}"
    );
    assert!(
        primary_evs
            .iter()
            .any(|ev| ev["type"] == "session.thread_status_terminated"),
        "woken parent admission failure must emit thread_status_terminated: {primary_evs:?}"
    );
    let final_primary = store
        .get_session_thread(&workspace_id, &session_id, &primary_id)
        .await
        .expect("primary row");
    assert_eq!(final_primary.status, "terminated");
    let final_session = store
        .get_session(&workspace_id, &session_id)
        .await
        .expect("session row");
    assert_eq!(final_session.status, "terminated");
}
