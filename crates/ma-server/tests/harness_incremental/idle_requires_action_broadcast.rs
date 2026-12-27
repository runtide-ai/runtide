// SPDX-License-Identifier: Apache-2.0

//! Broadcast interrupt settlement for a multiagent child parked in
//! `idle(requires_action)`.

use axum::http::StatusCode;
use serde_json::{Value, json};

use super::common::Auth;
use super::multiagent::{
    MultiReply, SystemKeyedRoute, create_named_agent, drain_runs, list_threads, multiagent_runtime,
    thread_events,
};
use super::{create_environment, events, send, setup};

const INTERRUPTED_RESULT: &str = "interrupted: the execution was lost before this tool finished; it was not re-run automatically";

async fn latest_idle(events: &[Value]) -> &Value {
    events
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("session idle")
}

#[tokio::test]
async fn broadcast_interrupt_settles_idle_requires_action_child_thread() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
    }]);
    let child = create_named_agent(
        &router,
        &admin_key,
        "BroadcastAskChild",
        "SYS_BC_ASK_CHILD",
        child_tools,
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "BroadcastAskCoord",
        "SYS_BC_ASK_COORD",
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
            "SYS_BC_ASK_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "bc_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child, "message": "ask"}),
                )]),
                MultiReply::Text("coordinator must not continue".to_owned()),
            ],
        ),
        (
            "SYS_BC_ASK_CHILD",
            vec![MultiReply::Tools(vec![(
                "bc_bash".to_owned(),
                "bash".to_owned(),
                json!({"command": "echo broadcast"}),
            )])],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    let steps = drain_runs(&runtime, &workspace_id, 6).await;
    assert!(steps >= 2, "coordinator + child must run: {steps}");

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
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
    let primary_events = events(&router, &admin_key, &session_id).await;
    let delegation_id = primary_events
        .iter()
        .find(|event| event["type"] == "agent.tool_use" && event["name"] == "send_to_agent")
        .and_then(|event| event["id"].as_str())
        .expect("delegation tool id")
        .to_owned();

    let (status, interrupt) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{interrupt}");
    assert!(
        interrupt["data"][0].get("session_thread_id").is_none(),
        "broadcast interrupt stays stored once on the primary thread: {interrupt}"
    );
    let child_run: (String, bool, Option<String>) = sqlx::query_as(
        "SELECT state, runnable, wake_reason FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&child_id)
    .fetch_one(store.pool())
    .await
    .expect("child run");
    assert_eq!(child_run.0, "waiting_confirmation");
    assert!(
        child_run.1 && child_run.2.as_deref() == Some("user.interrupt"),
        "broadcast interrupt must wake the idle requires_action child run: {child_run:?}"
    );

    drain_runs(&runtime, &workspace_id, 8).await;
    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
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
    assert_eq!(
        child_events
            .iter()
            .filter(|event| event["type"] == "session.thread_status_terminated")
            .count(),
        1
    );
    let (call_state, result_event_id): (String, Option<String>) = sqlx::query_as(
        "SELECT state, result_event_id FROM harness_tool_calls WHERE tool_use_id = $1",
    )
    .bind(&bash_id)
    .fetch_one(store.pool())
    .await
    .expect("child call row");
    assert_eq!(call_state, "completed");
    assert_eq!(result_event_id.as_deref(), child_results[0]["id"].as_str());

    let final_primary = events(&router, &admin_key, &session_id).await;
    let delegation_result = final_primary
        .iter()
        .find(|event| event["type"] == "agent.tool_result" && event["tool_use_id"] == delegation_id)
        .expect("interrupted delegation result");
    assert_eq!(delegation_result["is_error"], true);
    assert_eq!(
        latest_idle(&final_primary).await["stop_reason"],
        json!({"type": "end_turn"})
    );
    assert!(
        !final_primary.iter().any(|event| {
            event["type"] == "agent.message"
                && event["content"][0]["text"] == "coordinator must not continue"
        }),
        "broadcast interrupt must cancel the coordinator turn too: {final_primary:?}"
    );
    assert_eq!(route.requests_for("SYS_BC_ASK_CHILD").len(), 1);
    assert_eq!(route.requests_for("SYS_BC_ASK_COORD").len(), 1);
    let active_runs: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM harness_runs \
         WHERE workspace_id = $1 AND session_id = $2 \
           AND (state NOT IN ('completed', 'cancelled', 'failed') \
                OR runnable = true OR lease_owner IS NOT NULL)",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("active runs");
    assert_eq!(
        active_runs, 0,
        "no dangling wake, lease, or active run may remain"
    );
}
