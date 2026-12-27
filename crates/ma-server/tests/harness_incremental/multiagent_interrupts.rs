// SPDX-License-Identifier: Apache-2.0

//! Multiagent interrupt, archive, lease-recovery, and stale-commit fencing tests (ADR 0045).

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_store::StoreError;
use ma_store::harness::HarnessCommit;
use ma_store::sessions::NewSessionEvent;
use serde_json::{Value, json};

use super::common::Auth;
use super::multiagent::{
    MultiReply, SystemKeyedRoute, create_named_agent, drain_runs, list_threads, multiagent_runtime,
    thread_events,
};
use super::{create_environment, events, send, setup};

async fn create_session(router: &axum::Router, key: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await
}

async fn post_event(
    router: &axum::Router,
    key: &str,
    session_id: &str,
    event: Value,
) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(key),
        Some(json!({"events": [event]})),
        &[],
    )
    .await
}

async fn single_child_session(
    router: &axum::Router,
    admin_key: &str,
    child_name: &str,
    child_system: &str,
    child_tools: Value,
    coord_name: &str,
    coord_system: &str,
) -> (String, String, String) {
    let child = create_named_agent(
        router,
        admin_key,
        child_name,
        child_system,
        child_tools,
        None,
    )
    .await;
    let coordinator = create_named_agent(
        router,
        admin_key,
        coord_name,
        coord_system,
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(router, admin_key).await;
    let (status, session) = create_session(
        router,
        admin_key,
        json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    (session_id, child, env_id)
}

#[tokio::test]
async fn targeted_child_interrupt_terminates_only_child_and_stays_off_primary_stream() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (session_id, _child, _env) = single_child_session(
        &router,
        &admin_key,
        "InterruptChild",
        "SYS_INT_CHILD",
        json!([]),
        "InterruptCoord",
        "SYS_INT_COORD",
    )
    .await;
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_INT_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "int_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": _child, "message": "work"}),
                )]),
                MultiReply::Text("recovered after interrupt".to_owned()),
            ],
        ),
        (
            "SYS_INT_CHILD",
            vec![MultiReply::Text("should not run".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("spawn"));
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let child_id = threads["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();
    let (status, interrupt) = post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt", "session_thread_id": child_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{interrupt}");
    assert_eq!(interrupt["data"][0]["session_thread_id"], child_id);
    let interrupt_id = interrupt["data"][0]["id"]
        .as_str()
        .expect("interrupt id")
        .to_owned();
    drain_runs(&runtime, &workspace_id, 6).await;

    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(final_threads["data"][1]["status"], "terminated");
    assert_eq!(final_threads["data"][0]["status"], "idle");
    let primary = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        primary
            .iter()
            .filter(|event| event["type"] == "user.interrupt")
            .count(),
        0,
        "targeted child interrupt must not appear on the primary stream"
    );
    assert!(primary.iter().any(|event| {
        event["type"] == "session.thread_status_terminated"
            && event["session_thread_id"] == child_id
    }));
    let tool_error = primary
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("parent settled delegation");
    assert_eq!(tool_error["is_error"], true, "{tool_error}");
    assert!(primary.iter().any(|event| {
        event["type"] == "agent.message"
            && event["content"][0]["text"] == "recovered after interrupt"
    }));
    let child_events = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert!(child_events.iter().any(|event| event["id"] == interrupt_id));
    assert!(
        child_events
            .iter()
            .any(|event| event["type"] == "session.thread_status_terminated")
    );
    assert!(route.requests_for("SYS_INT_CHILD").is_empty());
}

#[tokio::test]
async fn broadcast_interrupt_cancels_all_active_threads_stored_once_on_primary() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child_a = create_named_agent(
        &router,
        &admin_key,
        "BroadcastA",
        "SYS_BCAST_A",
        json!([]),
        None,
    )
    .await;
    let child_b = create_named_agent(
        &router,
        &admin_key,
        "BroadcastB",
        "SYS_BCAST_B",
        json!([]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "BroadcastCoord",
        "SYS_BCAST_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child_a, child_b]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "both"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_BCAST_COORD",
            vec![
                MultiReply::Tools(vec![
                    (
                        "bc_a".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": child_a, "message": "a"}),
                    ),
                    (
                        "bc_b".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": child_b, "message": "b"}),
                    ),
                ]),
                MultiReply::Text("parent must not continue".to_owned()),
            ],
        ),
        (
            "SYS_BCAST_A",
            vec![MultiReply::Text("a should not run".to_owned())],
        ),
        (
            "SYS_BCAST_B",
            vec![MultiReply::Text("b should not run".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("spawn"));
    let (status, interrupt) = post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{interrupt}");
    assert!(
        interrupt["data"][0].get("session_thread_id").is_none(),
        "broadcast interrupt is stored without a thread target: {interrupt}"
    );
    drain_runs(&runtime, &workspace_id, 8).await;

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let list = threads["data"].as_array().expect("threads");
    assert_eq!(list[0]["status"], "idle");
    assert_eq!(list[1]["status"], "terminated");
    assert_eq!(list[2]["status"], "terminated");
    let child_a_id = list[1]["id"].as_str().expect("child a id");
    let child_b_id = list[2]["id"].as_str().expect("child b id");
    let primary = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        primary
            .iter()
            .filter(|event| event["type"] == "user.interrupt")
            .count(),
        1,
        "broadcast interrupt must be stored once on the primary thread"
    );
    assert_eq!(
        primary
            .iter()
            .filter(|event| { event["type"] == "agent.tool_result" && event["is_error"] == true })
            .count(),
        2
    );
    assert!(!primary.iter().any(|event| {
        event["type"] == "agent.message"
            && event["content"][0]["text"] == "parent must not continue"
    }));
    assert!(route.requests_for("SYS_BCAST_COORD").len() == 1);
    assert!(route.requests_for("SYS_BCAST_A").is_empty());
    assert!(route.requests_for("SYS_BCAST_B").is_empty());
    for child_id in [child_a_id, child_b_id] {
        let listing = thread_events(&router, &admin_key, &session_id, child_id).await;
        assert!(
            !listing
                .iter()
                .any(|event| event["type"] == "user.interrupt")
        );
        assert!(
            listing
                .iter()
                .any(|event| event["type"] == "session.thread_status_terminated")
        );
    }
    let idle = primary
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"]["type"], "end_turn");
}

#[tokio::test]
async fn primary_targeted_interrupt_does_not_terminate_an_already_idle_child() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (session_id, child, _env) = single_child_session(
        &router,
        &admin_key,
        "IdleChild",
        "SYS_IDLE_CHILD",
        json!([]),
        "IdleCoord",
        "SYS_IDLE_COORD",
    )
    .await;
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_IDLE_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "idle_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child, "message": "finish"}),
                )]),
                MultiReply::Text("parent must stop".to_owned()),
            ],
        ),
        (
            "SYS_IDLE_CHILD",
            vec![MultiReply::Text("child result".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("spawn"));
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("child"));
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
    let (status, _) = post_event(
        &router,
        &admin_key,
        &session_id,
        json!({"type": "user.interrupt", "session_thread_id": primary_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    drain_runs(&runtime, &workspace_id, 4).await;

    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(final_threads["data"][0]["status"], "idle");
    assert_eq!(
        final_threads["data"][1]["status"], "idle",
        "an already-idle child is unaffected by a targeted primary interrupt"
    );
    let child_events = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert!(
        !child_events
            .iter()
            .any(|event| event["type"] == "session.thread_status_terminated")
    );
    let primary = events(&router, &admin_key, &session_id).await;
    let interrupted = primary
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("parent settlement");
    assert_eq!(interrupted["is_error"], true, "{interrupted}");
    assert!(
        interrupted["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("interrupted"))
    );
    assert!(!primary.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "parent must stop"
    }));
    assert_eq!(route.requests_for("SYS_IDLE_COORD").len(), 1);
}

#[tokio::test]
async fn archived_child_rejects_routed_settles_and_wakes_parent_with_error_result() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let ask_tools = json!([{
        "type": "agent_toolset_20260401",
        "default_config": {"enabled": true, "permission_policy": {"type": "always_ask"}}
    }]);
    let (session_id, child, _env) = single_child_session(
        &router,
        &admin_key,
        "ArchiveChild",
        "SYS_ARCH_CHILD",
        ask_tools,
        "ArchiveCoord",
        "SYS_ARCH_COORD",
    )
    .await;
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_ARCH_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "arch_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child, "message": "ask"}),
                )]),
                MultiReply::Text("parent recovered after archive".to_owned()),
            ],
        ),
        (
            "SYS_ARCH_CHILD",
            vec![
                MultiReply::Tools(vec![(
                    "arch_bash".to_owned(),
                    "bash".to_owned(),
                    json!({"command": "echo never"}),
                )]),
                MultiReply::Text("unused".to_owned()),
            ],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("spawn"));
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("child"));
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let child_id = threads["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();
    let primary = events(&router, &admin_key, &session_id).await;
    let bash_id = primary
        .iter()
        .find(|event| event["type"] == "agent.tool_use" && event["name"] == "bash")
        .and_then(|event| event["id"].as_str())
        .expect("child ask bash id")
        .to_owned();
    assert_eq!(threads["data"][1]["status"], "idle");
    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{child_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert_eq!(archived["status"], "terminated");
    let archived_at = archived["archived_at"].clone();
    assert!(archived_at.is_string());
    let (status, archived_again) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{child_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_again}");
    assert_eq!(archived_again["archived_at"], archived_at);
    assert_eq!(archived_again["stats"], archived["stats"]);
    assert!(archived["stats"]["duration_seconds"].as_f64().is_some());

    let before = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        before
            .iter()
            .filter(|event| {
                event["type"] == "session.thread_status_terminated"
                    && event["session_thread_id"] == child_id
            })
            .count(),
        1,
        "idempotent archive must emit one termination event"
    );
    for event in [
        json!({"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow"}),
        json!({"type": "user.tool_confirmation", "tool_use_id": bash_id, "result": "allow", "session_thread_id": child_id}),
        json!({"type": "user.tool_result", "tool_use_id": bash_id, "content": [{"type": "text", "text": "late"}]}),
    ] {
        let (status, rejected) = post_event(&router, &admin_key, &session_id, event).await;
        assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    }
    let after = events(&router, &admin_key, &session_id).await;
    assert_eq!(after.len(), before.len());

    drain_runs(&runtime, &workspace_id, 6).await;
    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(final_threads["data"][1]["status"], "terminated");
    assert_eq!(final_threads["data"][0]["status"], "idle");
    let final_events = events(&router, &admin_key, &session_id).await;
    assert!(final_events.iter().any(|event| {
        event["type"] == "session.thread_status_terminated"
            && event["session_thread_id"] == child_id
    }));
    let result = final_events
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("parent error settlement");
    assert_eq!(result["is_error"], true, "{result}");
    assert!(final_events.iter().any(|event| {
        event["type"] == "agent.message"
            && event["content"][0]["text"] == "parent recovered after archive"
    }));
    let (status, archived_thread) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{child_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_thread}");
    assert_eq!(archived_thread["archived_at"], archived_at);
    let (status, archived_events) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{child_id}/events"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_events}");
}

#[tokio::test]
async fn parent_lease_loss_recovery_keeps_child_running_and_stale_child_commit_is_fenced() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (session_id, child, _env) = single_child_session(
        &router,
        &admin_key,
        "LeaseChild",
        "SYS_LEASE_CHILD",
        json!([]),
        "LeaseCoord",
        "SYS_LEASE_COORD",
    )
    .await;
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_LEASE_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "lease_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child, "message": "run"}),
                )]),
                MultiReply::Text("coordinated done".to_owned()),
            ],
        ),
        (
            "SYS_LEASE_CHILD",
            vec![MultiReply::Text("child recovered result".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("spawn"));
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"]
        .as_str()
        .expect("primary id")
        .to_owned();
    let child_id = threads["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();

    // Simulate a crashed parent owner whose lease expired while parked on the child.
    sqlx::query(
        "UPDATE harness_runs \
         SET state = 'running', runnable = false, lease_owner = 'dead-parent', \
             lease_expires_at = now() - interval '1 second', wake_reason = NULL \
         WHERE workspace_id = $1 AND session_id = $2 AND thread_id = $3 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&primary_id)
    .execute(store.pool())
    .await
    .expect("expire parent lease");
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("recover parent")
    );
    let (parent_state, child_state, child_runnable): (String, String, bool) = sqlx::query_as(
        "SELECT (SELECT state FROM harness_runs WHERE session_id = $1 AND thread_id = $2 \
                 AND state NOT IN ('completed','cancelled','failed') LIMIT 1), \
                (SELECT state FROM harness_runs WHERE session_id = $1 AND thread_id = $3 \
                 AND state NOT IN ('completed','cancelled','failed') LIMIT 1), \
                (SELECT runnable FROM harness_runs WHERE session_id = $1 AND thread_id = $3 \
                 AND state NOT IN ('completed','cancelled','failed') LIMIT 1)",
    )
    .bind(&session_id)
    .bind(&primary_id)
    .bind(&child_id)
    .fetch_one(store.pool())
    .await
    .expect("run states");
    assert_eq!(parent_state, "waiting_thread");
    assert_eq!(child_state, "queued");
    assert!(
        child_runnable,
        "parent recovery must keep the child runnable"
    );
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(threads["data"][1]["status"], "running");

    // A stale child owner is fenced after lease expiry and reclaim.
    let stale = store
        .claim_harness_run(Some(&workspace_id), "stale-child-owner", 30)
        .await
        .expect("claim")
        .expect("child run");
    assert_eq!(stale.lease.thread_id, child_id);
    sqlx::query(
        "UPDATE harness_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
    )
    .bind(&stale.lease.run_id)
    .execute(store.pool())
    .await
    .expect("expire child lease");
    drain_runs(&runtime, &workspace_id, 8).await;

    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(final_threads["data"][0]["status"], "idle");
    assert_eq!(final_threads["data"][1]["status"], "idle");
    let primary = events(&router, &admin_key, &session_id).await;
    let result = primary
        .iter()
        .find(|event| event["type"] == "agent.tool_result")
        .expect("parent settled child result");
    assert_eq!(result["is_error"], false, "{result}");
    let parsed: Value = serde_json::from_str(result["content"][0]["text"].as_str().expect("json"))
        .expect("valid json");
    assert_eq!(parsed["result"], "child recovered result");
    assert!(primary.iter().any(|event| {
        event["type"] == "agent.message" && event["content"][0]["text"] == "coordinated done"
    }));

    // The stale owner cannot append events after lease loss.
    let stale_event_id = new_id(IdPrefix::Event);
    let stale_event = NewSessionEvent {
        id: stale_event_id.clone(),
        event_type: "user.message".to_owned(),
        payload: json!({
            "type": "user.message",
            "id": stale_event_id,
            "processed_at": "2026-01-01T00:00:00.000Z",
            "content": [{"type": "text", "text": "stale write"}]
        }),
        thread_id: Some(child_id.clone()),
        outcome: None,
    };
    let error = store
        .commit_harness(
            &stale.lease,
            HarnessCommit {
                events: vec![stale_event],
                ..Default::default()
            },
        )
        .await
        .expect_err("stale child owner must be fenced");
    assert!(matches!(error, StoreError::HarnessLeaseLost), "{error}");
    assert!(
        events(&router, &admin_key, &session_id)
            .await
            .iter()
            .all(|event| event["id"] != stale_event_id)
    );
}

#[tokio::test]
async fn session_archive_terminates_children_and_is_idempotent() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (session_id, child, _env_id) = single_child_session(
        &router,
        &admin_key,
        "SessionArchiveChild",
        "SYS_SESS_ARCH_CHILD",
        json!([]),
        "SessionArchiveCoord",
        "SYS_SESS_ARCH_COORD",
    )
    .await;
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_SESS_ARCH_COORD",
            vec![MultiReply::Tools(vec![(
                "sess_arch_del".to_owned(),
                "send_to_agent".to_owned(),
                json!({"agent_id": child, "message": "run"}),
            )])],
        ),
        (
            "SYS_SESS_ARCH_CHILD",
            vec![MultiReply::Text("unused".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("spawn"));
    let running_threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(running_threads["data"][0]["status"], "running");
    assert!(running_threads["data"][0]["usage"].is_null());
    assert_eq!(running_threads["data"][1]["status"], "running");
    assert!(running_threads["data"][1]["usage"].is_null());
    assert!(running_threads["data"][1]["stats"].is_null());
    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let archived_at = archived["archived_at"].clone();
    assert!(archived_at.is_string());
    let (status, archived_again) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_again}");
    assert_eq!(archived_again["archived_at"], archived_at);

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(threads["data"][1]["status"], "terminated");
    let child_id = threads["data"][1]["id"].as_str().expect("child id");
    let child_events = thread_events(&router, &admin_key, &session_id, child_id).await;
    assert_eq!(
        child_events
            .iter()
            .filter(|event| event["type"] == "session.thread_status_terminated")
            .count(),
        1
    );
    let active_runs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 \
           AND state NOT IN ('completed', 'cancelled', 'failed')",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("active run count");
    assert_eq!(active_runs, 0);
    let work_state: Option<String> = sqlx::query_scalar(
        "SELECT state FROM environment_work WHERE workspace_id = $1 AND data_type = 'session' \
           AND data_id = $2 ORDER BY created_at DESC LIMIT 1",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_optional(store.pool())
    .await
    .expect("work state");
    if let Some(state) = work_state {
        assert!(
            matches!(state.as_str(), "stopped" | "stopping"),
            "session archive must stop shared work: {state}"
        );
    }
    assert!(
        !runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("archived session runs nothing")
    );
}
