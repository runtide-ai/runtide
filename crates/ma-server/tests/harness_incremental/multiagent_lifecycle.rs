// SPDX-License-Identifier: Apache-2.0

//! End-to-end Postgres integration tests for multiagent child failures, archiving,
//! quotas, and targeted primary interrupt cascading (ADR 0045).

use axum::http::StatusCode;
use serde_json::{Value, json};

use super::common::Auth;
use super::multiagent::{
    MultiReply, SystemKeyedRoute, create_named_agent, drain_runs, list_threads, multiagent_runtime,
    thread_events,
};
use super::{create_environment, events, send, setup};

#[tokio::test]
async fn child_failure_and_midflight_archive_settle_parent_with_errors_not_termination() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let failing = create_named_agent(
        &router,
        &admin_key,
        "FailingSub",
        "SYS_FAIL",
        json!([]),
        None,
    )
    .await;
    let slow =
        create_named_agent(&router, &admin_key, "SlowSub", "SYS_SLOW", json!([]), None).await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "ResilientCoord",
        "SYS_RESILIENT",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [failing, slow]}, "workflows": {"type": "disabled"}})),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "go"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_RESILIENT",
            vec![
                MultiReply::Tools(vec![
                    (
                        "f1".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": failing, "message": "fail"}),
                    ),
                    (
                        "s1".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": slow, "message": "archive me"}),
                    ),
                ]),
                MultiReply::Text("Recovered from both child failures".to_owned()),
            ],
        ),
        (
            "SYS_FAIL",
            vec![MultiReply::TerminalError("upstream model error".to_owned())],
        ),
        (
            "SYS_SLOW",
            vec![MultiReply::Text("should not run".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);

    // Run ONLY coordinator first to spawn both children.
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("coord"));
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"].as_str().unwrap().to_owned();
    let fail_tid = threads["data"][1]["id"].as_str().unwrap().to_owned();
    let slow_tid = threads["data"][2]["id"].as_str().unwrap().to_owned();

    // Archiving primary is rejected with 409 CONFLICT.
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{primary_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Archive slow child mid-flight (and verify idempotency).
    let (status, archived1) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{slow_tid}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived1}");
    assert_eq!(archived1["status"], "terminated");
    assert!(archived1["archived_at"].is_string());
    let (status, archived2) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{slow_tid}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived2}");

    // Archived child rejects targeted interrupt with 409.
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt", "session_thread_id": slow_tid}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Drain remaining runs: FailingSub fails -> parent settles both as is_error:true -> parent finishes!
    drain_runs(&runtime, &workspace_id, 10).await;

    let primary_evs = events(&router, &admin_key, &session_id).await;
    let fail_evs = thread_events(&router, &admin_key, &session_id, &fail_tid).await;
    assert!(fail_evs.iter().any(|ev| ev["type"] == "session.error"));
    let failed_idle = fail_evs
        .iter()
        .find(|ev| ev["type"] == "session.thread_status_idle")
        .expect("failed child idle");
    assert_eq!(failed_idle["stop_reason"]["type"], "retries_exhausted");
    assert!(
        !primary_evs.iter().any(|ev| ev["type"] == "session.error"),
        "child session.error must remain on child stream only"
    );
    let err_results: Vec<&Value> = primary_evs
        .iter()
        .filter(|ev| ev["type"] == "agent.tool_result" && ev["is_error"] == true)
        .collect();
    assert_eq!(
        err_results.len(),
        2,
        "both child failures settle as error tool_results"
    );
    assert!(primary_evs.iter().any(|ev| {
        ev["type"] == "agent.message"
            && ev["content"][0]["text"] == "Recovered from both child failures"
    }));
    let (status, final_session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{final_session}");
    assert_eq!(final_session["status"], "idle");
    let final_idle = primary_evs
        .iter()
        .rev()
        .find(|ev| ev["type"] == "session.status_idle")
        .expect("final session idle");
    assert_ne!(final_idle["stop_reason"]["type"], "retries_exhausted");
}

#[tokio::test]
async fn quotas_and_targeted_primary_interrupt_cascade_only_unsettled_children() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let sub =
        create_named_agent(&router, &admin_key, "QuotaSub", "SYS_QSUB", json!([]), None).await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "QuotaCoord",
        "SYS_QCOORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [sub]}, "workflows": {"type": "disabled"}})),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "turn 1"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_QCOORD",
            vec![
                MultiReply::Tools(vec![
                    (
                        "q1".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": sub, "message": "first"}),
                    ),
                    (
                        "q2".to_owned(),
                        "send_to_agent".to_owned(),
                        json!({"agent_id": sub, "message": "second over concurrent"}),
                    ),
                ]),
                MultiReply::Text("turn 1 done".to_owned()),
                MultiReply::Tools(vec![(
                    "q3".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": sub, "message": "will be interrupted"}),
                )]),
                MultiReply::Tools(vec![(
                    "q4".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": sub, "message": "over total"}),
                )]),
                MultiReply::Text("turn 3 handled quota".to_owned()),
            ],
        ),
        ("SYS_QSUB", vec![MultiReply::Text("sub 1 ok".to_owned())]),
    ]);
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({
                "multiagent_max_concurrent_threads": 1,
                "multiagent_max_threads_per_session": 2,
            }),
            "test",
        )
        .await
        .expect("set multiagent quota override");
    let runtime = multiagent_runtime(&store, &route);

    drain_runs(&runtime, &workspace_id, 10).await;
    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let primary_id = threads["data"][0]["id"].as_str().unwrap().to_owned();
    let child1_id = threads["data"][1]["id"].as_str().unwrap().to_owned();
    assert_eq!(threads["data"].as_array().unwrap().len(), 2);
    assert_eq!(threads["data"][1]["status"], "idle");

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "turn 2"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        runtime
            .run_once(Some(&workspace_id))
            .await
            .expect("turn 2 coord")
    );

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt", "session_thread_id": primary_id}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    drain_runs(&runtime, &workspace_id, 6).await;

    let threads_after = list_threads(&router, &admin_key, &session_id, "").await;
    let list = threads_after["data"].as_array().unwrap();
    assert_eq!(list.len(), 3);
    assert_eq!(list[1]["id"], child1_id);
    assert_eq!(
        list[1]["status"], "idle",
        "already-idle child 1 must stay idle"
    );
    assert_eq!(
        list[2]["status"], "terminated",
        "unsettled child 2 must be terminated"
    );
    let (status, archived_idle) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/threads/{child1_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_idle}");
    assert!(archived_idle["archived_at"].is_string());

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "turn 3"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    drain_runs(&runtime, &workspace_id, 6).await;

    let final_evs = events(&router, &admin_key, &session_id).await;
    assert!(final_evs.iter().any(|ev| {
        ev["type"] == "agent.tool_result"
            && ev["is_error"] == true
            && ev["content"][0]["text"]
                .as_str()
                .is_some_and(|t| t.contains("Maximum subagent threads per session"))
    }));
    assert!(final_evs.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "turn 3 handled quota"
    }));
}

#[tokio::test]
async fn session_termination_terminates_idle_requires_action_child_with_one_event() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child = create_named_agent(
        &router,
        &admin_key,
        "IdleAskChild",
        "SYS_TERM_ASK_CHILD",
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
        "TermAskCoord",
        "SYS_TERM_ASK_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child]}, "workflows": {"type": "disabled"}})),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "ask"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_TERM_ASK_COORD",
            vec![MultiReply::Tools(vec![(
                "term_del".to_owned(),
                "send_to_agent".to_owned(),
                json!({"agent_id": child, "message": "run bash"}),
            )])],
        ),
        (
            "SYS_TERM_ASK_CHILD",
            vec![MultiReply::Tools(vec![(
                "term_bash".to_owned(),
                "bash".to_owned(),
                json!({"command": "echo terminated"}),
            )])],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 6).await;
    let before = list_threads(&router, &admin_key, &session_id, "").await;
    let child_id = before["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();
    assert_eq!(before["data"][1]["status"], "idle");
    let child_events_before = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert!(child_events_before.iter().any(|event| {
        event["type"] == "session.thread_status_idle"
            && event["stop_reason"]["type"] == "requires_action"
    }));

    store
        .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
        .await
        .expect("terminate session");

    let after = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(after["data"][1]["status"], "terminated");
    assert!(after["data"][1]["archived_at"].is_null());
    assert_eq!(
        after["data"][1]["stats"]["startup_seconds"].as_f64(),
        Some(0.0)
    );
    let child_events = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert_eq!(
        child_events
            .iter()
            .filter(|event| event["type"] == "session.thread_status_terminated")
            .count(),
        1
    );
    let primary_events = events(&router, &admin_key, &session_id).await;
    assert_eq!(
        primary_events
            .iter()
            .filter(|event| {
                event["type"] == "session.thread_status_terminated"
                    && event["session_thread_id"] == child_id
            })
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
}

#[tokio::test]
async fn retryable_model_errors_emit_thread_and_aggregate_rescheduled_events() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let sub = create_named_agent(
        &router,
        &admin_key,
        "RetrySub",
        "SYS_RETRY_SUB",
        json!([]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "RetryCoord",
        "SYS_RETRY_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [sub]}, "workflows": {"type": "disabled"}})),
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
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "retry"}]}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_RETRY_COORD",
            vec![
                MultiReply::RetryableError("temporary coordinator error".to_owned()),
                MultiReply::Tools(vec![(
                    "retry_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": sub, "message": "recover"}),
                )]),
                MultiReply::Text("coordinator retried".to_owned()),
            ],
        ),
        (
            "SYS_RETRY_SUB",
            vec![
                MultiReply::RetryableError("temporary child error".to_owned()),
                MultiReply::Text("child retried".to_owned()),
            ],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 12).await;

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    for thread in threads["data"].as_array().expect("threads") {
        assert_eq!(thread["status"], "idle", "{thread}");
    }
    let child_id = threads["data"][1]["id"].as_str().expect("child id");
    let child_events = thread_events(&router, &admin_key, &session_id, child_id).await;
    let rescheduled = child_events
        .iter()
        .find(|ev| ev["type"] == "session.thread_status_rescheduled")
        .expect("child rescheduled");
    assert_eq!(rescheduled.as_object().expect("object").len(), 5);
    assert_eq!(rescheduled["session_thread_id"], child_id);
    assert!(
        child_events
            .iter()
            .any(|ev| ev["type"] == "session.thread_status_running")
    );

    let primary_events = events(&router, &admin_key, &session_id).await;
    assert!(
        primary_events
            .iter()
            .any(|ev| ev["type"] == "session.status_rescheduled")
    );
    assert!(primary_events.iter().any(|ev| {
        ev["type"] == "agent.message" && ev["content"][0]["text"] == "coordinator retried"
    }));
}
