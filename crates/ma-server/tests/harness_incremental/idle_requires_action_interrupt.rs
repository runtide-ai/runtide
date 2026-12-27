// SPDX-License-Identifier: Apache-2.0

//! Interrupt settlement coverage for sessions and threads parked in
//! `idle(requires_action)`.

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_store::harness::{HarnessCommit, HarnessRunUpdate};
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};

use super::common::Auth;
use super::multiagent::{
    MultiReply, SystemKeyedRoute, create_named_agent, drain_runs, list_threads, multiagent_runtime,
    thread_events,
};
use super::{
    ScriptedReply, ScriptedRoute, create_environment, create_session, events, scripted_runtime,
    send, setup,
};

const INTERRUPTED_RESULT: &str = "interrupted: the execution was lost before this tool finished; it was not re-run automatically";

async fn create_tools_agent(router: &axum::Router, key: &str, name: &str, tools: Value) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({
            "name": name,
            "model": "claude-sonnet-4-6",
            "tools": tools,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn post_event(router: &axum::Router, key: &str, session_id: &str, event: Value) -> Value {
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(key),
        Some(json!({"events": [event]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn session(router: &axum::Router, key: &str, session_id: &str) -> Value {
    let (status, body) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn latest_idle(events: &[Value]) -> &Value {
    events
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("session idle")
}

#[derive(Debug)]
struct RunRow {
    state: String,
    runnable: bool,
    wake_reason: Option<String>,
    lease_owner: Option<String>,
    turn_start_seq: i64,
}

async fn runs(store: &ma_store::Store, workspace_id: &str, session_id: &str) -> Vec<RunRow> {
    sqlx::query_as::<_, (String, bool, Option<String>, Option<String>, i64)>(
        "SELECT state, runnable, wake_reason, lease_owner, turn_start_seq FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 ORDER BY created_at ASC, id ASC",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_all(store.pool())
    .await
    .expect("harness runs")
    .into_iter()
    .map(
        |(state, runnable, wake_reason, lease_owner, turn_start_seq)| RunRow {
            state,
            runnable,
            wake_reason,
            lease_owner,
            turn_start_seq,
        },
    )
    .collect()
}

async fn tool_call_state(store: &ma_store::Store, tool_use_id: &str) -> (String, Option<String>) {
    sqlx::query_as("SELECT state, result_event_id FROM harness_tool_calls WHERE tool_use_id = $1")
        .bind(tool_use_id)
        .fetch_one(store.pool())
        .await
        .expect("tool call row")
}

#[tokio::test]
async fn idle_requires_action_interrupt_settles_confirmation_idempotently_and_keeps_next_turn() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
    }]);
    let agent_id = create_tools_agent(&router, &admin_key, "confirm-agent", tools).await;
    let env_id = create_environment(&router, &admin_key).await;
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
            ScriptedReply::Text("after-interrupt".to_owned()),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("ask pass")
    );

    let initial = events(&router, &admin_key, &session_id).await;
    let tool_use = initial
        .iter()
        .find(|event| event["type"] == "agent.tool_use")
        .expect("tool use");
    assert_eq!(tool_use["evaluated_permission"], "ask");
    let tool_use_id = tool_use["id"].as_str().expect("tool id").to_owned();
    assert_eq!(
        latest_idle(&initial).await["stop_reason"]["type"],
        "requires_action"
    );
    assert_eq!(
        session(&router, &admin_key, &session_id).await["status"],
        "idle"
    );
    let (state, result_id) = tool_call_state(&store, &tool_use_id).await;
    assert_eq!(state, "pending_confirmation");
    assert!(result_id.is_none());
    let parked = runs(&store, &workspace_id, &session_id).await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].state, "waiting_confirmation");
    assert!(!parked[0].runnable);
    assert!(parked[0].lease_owner.is_none());

    let interrupt = post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;
    let interrupt_id = interrupt["data"][0]["id"]
        .as_str()
        .expect("interrupt id")
        .to_owned();
    let woken = runs(&store, &workspace_id, &session_id).await;
    assert!(
        woken[0].runnable && woken[0].wake_reason.as_deref() == Some("user.interrupt"),
        "the parked run must be woken by the interrupt: {:?}",
        woken[0]
    );

    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("cancel pass")
    );
    let settled = events(&router, &admin_key, &session_id).await;
    let results: Vec<&Value> = settled
        .iter()
        .filter(|event| event["type"] == "agent.tool_result")
        .collect();
    assert_eq!(results.len(), 1, "{settled:?}");
    assert_eq!(results[0]["tool_use_id"], tool_use_id);
    assert_eq!(results[0]["is_error"], true);
    assert_eq!(results[0]["content"][0]["text"], INTERRUPTED_RESULT);
    assert_eq!(
        latest_idle(&settled).await["stop_reason"],
        json!({"type": "end_turn"})
    );
    assert_eq!(
        settled
            .iter()
            .filter(|event| {
                event["type"] == "session.status_idle"
                    && event["stop_reason"]["type"] == "requires_action"
            })
            .count(),
        1,
        "cancellation must not re-emit requires_action: {settled:?}"
    );
    assert_eq!(
        session(&router, &admin_key, &session_id).await["status"],
        "idle"
    );
    let (state, result_event_id) = tool_call_state(&store, &tool_use_id).await;
    assert_eq!(state, "completed");
    assert_eq!(result_event_id.as_deref(), results[0]["id"].as_str());
    let attached_work: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM harness_tool_calls \
         WHERE tool_use_id = $1 AND work_id IS NOT NULL",
    )
    .bind(&tool_use_id)
    .fetch_one(store.pool())
    .await
    .expect("attached work");
    assert_eq!(attached_work, 0, "an unconfirmed call must never bind work");
    let claimed_work: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2 \
           AND state NOT IN ('queued', 'stopped')",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("claimed work");
    assert_eq!(
        claimed_work, 0,
        "an unconfirmed call must never be dispatched to a worker"
    );
    let cancelled = runs(&store, &workspace_id, &session_id).await;
    assert_eq!(cancelled.len(), 1);
    assert_eq!(cancelled[0].state, "cancelled");
    assert!(!cancelled[0].runnable);
    assert!(cancelled[0].wake_reason.is_none());
    assert!(cancelled[0].lease_owner.is_none());
    assert!(!runtime.run_once(Some(&workspace_id)).await.expect("idle"));
    assert_eq!(
        route.requests().len(),
        1,
        "interrupt must not call the model"
    );

    // Replaying the same event id is idempotent and writes nothing new.
    let before_replay = events(&router, &admin_key, &session_id).await;
    let replay = post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt", "id": interrupt_id}),
    )
    .await;
    assert_eq!(replay["data"][0]["id"], interrupt_id);
    let after_replay = events(&router, &admin_key, &session_id).await;
    assert_eq!(before_replay.len(), after_replay.len());
    assert!(!runtime.run_once(Some(&workspace_id)).await.expect("idle"));

    // A fresh interrupt on a normal-idle session remains a no-op.
    post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;
    let after_noop = events(&router, &admin_key, &session_id).await;
    assert_eq!(after_noop.len(), after_replay.len() + 1);
    assert_eq!(
        latest_idle(&after_noop).await["stop_reason"]["type"],
        "end_turn"
    );
    assert!(
        !runtime.run_once(Some(&workspace_id)).await.expect("idle"),
        "normal-idle interrupt must not wake or requeue a run"
    );

    // The old interrupt must not swallow the next user message.
    post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "next"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("next turn")
    );
    let follow_up = events(&router, &admin_key, &session_id).await;
    assert!(follow_up.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "after-interrupt"
    }));
    assert_eq!(
        latest_idle(&follow_up).await["stop_reason"],
        json!({"type": "end_turn"})
    );
    assert_eq!(
        follow_up
            .iter()
            .filter(|event| event["type"] == "agent.tool_result")
            .count(),
        1,
        "the interrupted call must stay closed exactly once"
    );
    assert_eq!(route.requests().len(), 2);
    let final_runs = runs(&store, &workspace_id, &session_id).await;
    assert_eq!(final_runs.len(), 2, "{final_runs:?}");
    assert_eq!(final_runs[1].state, "completed");
    let last_interrupt_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2 AND type = 'user.interrupt'",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("last interrupt seq");
    assert!(
        final_runs[1].turn_start_seq > last_interrupt_seq,
        "the next turn must start after the processed interrupts: {:?}",
        final_runs[1]
    );
    assert!(!runtime.run_once(Some(&workspace_id)).await.expect("idle"));
}

#[tokio::test]
async fn reemitted_requires_action_status_does_not_clear_pending_interrupt() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
    }]);
    let agent_id = create_tools_agent(&router, &admin_key, "race-agent", tools).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![ScriptedReply::Tool {
            name: "bash".to_owned(),
            input: json!({"command": "echo race"}),
        }],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("park"));

    let primary_thread_id: String = sqlx::query_scalar(
        "SELECT id FROM session_threads \
         WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("primary thread");
    let tool_use_id = events(&router, &admin_key, &session_id)
        .await
        .into_iter()
        .find(|event| event["type"] == "agent.tool_use")
        .and_then(|event| event["id"].as_str().map(str::to_owned))
        .expect("tool use id");

    // Simulate a worker that claimed the parked run before the interrupt lands.
    sqlx::query(
        "UPDATE harness_runs SET runnable = true \
         WHERE workspace_id = $1 AND session_id = $2 AND state = 'waiting_confirmation'",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .execute(store.pool())
    .await
    .expect("mark parked run absorbable");
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "race-owner", 30)
        .await
        .expect("claim")
        .expect("claimed run");
    post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;

    // The racing worker commits a re-emitted requires_action status after the
    // interrupt; it must not clear the interrupt or consume the wake.
    let event_id = new_id(IdPrefix::Event);
    let reemit = NewSessionEvent {
        id: event_id.clone(),
        event_type: "session.status_idle".to_owned(),
        payload: json!({
            "type": "session.status_idle",
            "id": event_id,
            "processed_at": "2026-01-01T00:00:00Z",
            "stop_reason": {"type": "requires_action", "event_ids": [tool_use_id]}
        }),
        thread_id: None,
        outcome: None,
    };
    store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                events: vec![reemit],
                run: HarnessRunUpdate {
                    state: Some("waiting_confirmation".to_owned()),
                    release_lease: true,
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("re-emit requires_action");
    assert!(
        store
            .has_unhandled_interrupt_for_thread(
                &workspace_id,
                &session_id,
                &primary_thread_id,
                claimed.lease.turn_start_seq,
            )
            .await
            .expect("interrupt query"),
        "a re-emitted requires_action status must not clear the pending interrupt"
    );

    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("cancel pass")
    );
    let settled = events(&router, &admin_key, &session_id).await;
    let results: Vec<&Value> = settled
        .iter()
        .filter(|event| event["type"] == "agent.tool_result")
        .collect();
    assert_eq!(results.len(), 1, "{settled:?}");
    assert_eq!(results[0]["tool_use_id"], tool_use_id);
    assert_eq!(results[0]["is_error"], true);
    assert_eq!(results[0]["content"][0]["text"], INTERRUPTED_RESULT);
    assert_eq!(
        latest_idle(&settled).await["stop_reason"],
        json!({"type": "end_turn"})
    );
    let final_runs = runs(&store, &workspace_id, &session_id).await;
    assert_eq!(final_runs.len(), 1, "{final_runs:?}");
    assert_eq!(final_runs[0].state, "cancelled");
    assert!(!final_runs[0].runnable);
    assert!(final_runs[0].lease_owner.is_none());
}

#[tokio::test]
async fn targeted_primary_interrupt_settles_idle_requires_action_thread_and_custom_call() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child = create_named_agent(
        &router,
        &admin_key,
        "UnusedChild",
        "SYS_UNUSED_CHILD",
        json!([]),
        None,
    )
    .await;
    let custom_tools = json!([{
        "type": "custom",
        "name": "human_check",
        "description": "Ask the user",
        "input_schema": {"type": "object"}
    }]);
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "PrimaryAskCoord",
        "SYS_PRIMARY_ASK",
        custom_tools,
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, created) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "ask"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let session_id = created["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_PRIMARY_ASK",
            vec![MultiReply::Tools(vec![(
                "custom_1".to_owned(),
                "human_check".to_owned(),
                json!({}),
            )])],
        ),
        ("SYS_UNUSED_CHILD", vec![]),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("ask pass")
    );

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"]
        .as_str()
        .expect("primary id")
        .to_owned();
    assert_eq!(threads["data"][0]["status"], "idle");
    let initial = events(&router, &admin_key, &session_id).await;
    let custom_id = initial
        .iter()
        .find(|event| event["type"] == "agent.custom_tool_use")
        .and_then(|event| event["id"].as_str())
        .expect("custom tool id")
        .to_owned();
    assert_eq!(
        latest_idle(&initial).await["stop_reason"]["type"],
        "requires_action"
    );

    post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt", "session_thread_id": primary_id}),
    )
    .await;
    let woken = runs(&store, &workspace_id, &session_id).await;
    assert!(
        woken[0].runnable && woken[0].wake_reason.as_deref() == Some("user.interrupt"),
        "targeted primary interrupt must wake the parked run: {:?}",
        woken[0]
    );
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("cancel pass")
    );
    let settled = events(&router, &admin_key, &session_id).await;
    let result = settled
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("interrupted result");
    assert_eq!(result["tool_use_id"], custom_id);
    assert_eq!(result["is_error"], true);
    assert_eq!(result["content"][0]["text"], INTERRUPTED_RESULT);
    assert_eq!(
        latest_idle(&settled).await["stop_reason"],
        json!({"type": "end_turn"})
    );
    assert_eq!(
        session(&router, &admin_key, &session_id).await["status"],
        "idle"
    );
    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(final_threads["data"][0]["status"], "idle");
    let final_runs = runs(&store, &workspace_id, &session_id).await;
    assert_eq!(final_runs.len(), 1);
    assert_eq!(final_runs[0].state, "cancelled");
    assert!(!final_runs[0].runnable);
    assert!(final_runs[0].lease_owner.is_none());
    assert!(!runtime.run_once(Some(&workspace_id)).await.expect("idle"));
    assert_eq!(route.requests_for("SYS_PRIMARY_ASK").len(), 1);
}

#[tokio::test]
async fn targeted_child_interrupt_settles_idle_requires_action_child_and_resumes_parent() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
    }]);
    let child = create_named_agent(
        &router,
        &admin_key,
        "IdleAskChild",
        "SYS_IDLE_ASK_CHILD",
        child_tools,
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "IdleAskCoord",
        "SYS_IDLE_ASK_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, created) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let session_id = created["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_IDLE_ASK_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "del_ask".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child, "message": "ask"}),
                )]),
                MultiReply::Text("parent resumed".to_owned()),
            ],
        ),
        (
            "SYS_IDLE_ASK_CHILD",
            vec![MultiReply::Tools(vec![(
                "bash_ask".to_owned(),
                "bash".to_owned(),
                json!({"command": "echo ask"}),
            )])],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    let steps = drain_runs(&runtime, &workspace_id, 6).await;
    assert!(steps >= 2, "coordinator + child must run: {steps}");

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"]
        .as_str()
        .expect("primary id")
        .to_owned();
    let child_id = threads["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();
    assert_eq!(threads["data"][1]["status"], "idle");
    let child_events = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert!(child_events.iter().any(|event| {
        event["type"] == "session.thread_status_idle"
            && event["stop_reason"]["type"] == "requires_action"
    }));
    let bash_id = child_events
        .iter()
        .find(|event| event["type"] == "agent.tool_use" && event["name"] == "bash")
        .and_then(|event| event["id"].as_str())
        .expect("child bash id")
        .to_owned();
    let (state, result_id) = tool_call_state(&store, &bash_id).await;
    assert_eq!(state, "pending_confirmation");
    assert!(result_id.is_none());
    let primary_events = events(&router, &admin_key, &session_id).await;
    let delegation_id = primary_events
        .iter()
        .find(|event| event["type"] == "agent.tool_use" && event["name"] == "send_to_agent")
        .and_then(|event| event["id"].as_str())
        .expect("delegation tool id")
        .to_owned();

    let interrupt = post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt", "session_thread_id": child_id}),
    )
    .await;
    assert_eq!(interrupt["data"][0]["session_thread_id"], child_id);
    let child_runs = runs(&store, &workspace_id, &session_id).await;
    assert_eq!(child_runs.len(), 2, "{child_runs:?}");
    assert_eq!(child_runs[1].state, "waiting_confirmation");
    assert!(
        child_runs[1].runnable && child_runs[1].wake_reason.as_deref() == Some("user.interrupt"),
        "targeted child interrupt must wake the parked child run: {:?}",
        child_runs[1]
    );

    drain_runs(&runtime, &workspace_id, 8).await;
    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(final_threads["data"][0]["id"], primary_id);
    assert_eq!(final_threads["data"][0]["status"], "idle");
    assert_eq!(final_threads["data"][1]["status"], "terminated");
    let child_events = thread_events(&router, &admin_key, &session_id, &child_id).await;
    let child_results: Vec<&Value> = child_events
        .iter()
        .filter(|event| event["type"] == "agent.tool_result")
        .collect();
    assert_eq!(child_results.len(), 1, "{child_events:?}");
    assert_eq!(child_results[0]["tool_use_id"], bash_id);
    assert_eq!(child_results[0]["is_error"], true);
    assert_eq!(child_results[0]["content"][0]["text"], INTERRUPTED_RESULT);
    let child_terminations = child_events
        .iter()
        .filter(|event| event["type"] == "session.thread_status_terminated")
        .count();
    assert_eq!(child_terminations, 1);
    let (state, result_event_id) = tool_call_state(&store, &bash_id).await;
    assert_eq!(state, "completed");
    assert_eq!(result_event_id.as_deref(), child_results[0]["id"].as_str());

    let final_primary = events(&router, &admin_key, &session_id).await;
    let delegation_result = final_primary
        .iter()
        .find(|event| event["type"] == "agent.tool_result" && event["tool_use_id"] == delegation_id)
        .expect("failed delegation result");
    assert_eq!(delegation_result["is_error"], true);
    assert!(final_primary.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "parent resumed"
    }));
    assert_eq!(
        latest_idle(&final_primary).await["stop_reason"],
        json!({"type": "end_turn"})
    );
    assert_eq!(
        session(&router, &admin_key, &session_id).await["status"],
        "idle"
    );
    assert_eq!(route.requests_for("SYS_IDLE_ASK_CHILD").len(), 1);
    assert_eq!(route.requests_for("SYS_IDLE_ASK_COORD").len(), 2);
    let final_runs = runs(&store, &workspace_id, &session_id).await;
    let active_runs = final_runs
        .iter()
        .filter(|run| !matches!(run.state.as_str(), "completed" | "cancelled" | "failed"))
        .count();
    assert_eq!(active_runs, 0, "{final_runs:?}");
    assert!(
        final_runs
            .iter()
            .all(|run| !run.runnable && run.lease_owner.is_none()),
        "no dangling wake or lease may remain: {final_runs:?}"
    );
}
