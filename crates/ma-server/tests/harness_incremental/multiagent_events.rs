// SPDX-License-Identifier: Apache-2.0

//! End-to-end multiagent admission, routing, rollback, and budget coverage (ADR 0045).

use axum::http::StatusCode;
use ma_api::ids::{IdPrefix, new_id};
use ma_store::StoreError;
use ma_store::harness::{ChildThreadDispatch, HarnessCommit};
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

#[tokio::test]
async fn agent_api_rejects_reserved_tools_and_session_admission_rejects_conflicting_roster() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let member = create_named_agent(
        &router,
        &admin_key,
        "Researcher",
        "SYS_MEMBER",
        json!([]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "Coordinator",
        "SYS_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [member, {"type": "self"}]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;

    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": {
                "type": "agent_with_overrides",
                "id": coordinator,
                "system": "COORD OVERRIDE"
            },
            "environment_id": env_id
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let roster = session["agent"]["multiagent"]["subagents"]["predefined_agents"]
        .as_array()
        .expect("full roster");
    assert_eq!(roster.len(), 2);
    assert_eq!(roster[0]["type"], "agent");
    assert_eq!(roster[0]["id"], member);
    assert_eq!(roster[0]["name"], "Researcher");
    assert_eq!(roster[0]["system"], "SYS_MEMBER");
    assert!(roster[0].get("multiagent").is_none());
    assert_eq!(roster[1]["id"], coordinator);
    assert_eq!(roster[1]["version"], 1);
    assert_eq!(roster[1]["name"], "Coordinator");
    assert_eq!(roster[1]["system"], "COORD OVERRIDE");
    assert!(roster[1].get("multiagent").is_none());

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert!(threads["data"][0]["agent"].get("multiagent").is_none());

    // Session updates cannot introduce a reserved custom or MCP tool collision.
    for tools in [
        json!([{"type": "custom", "name": "send_to_agent", "description": "bad", "input_schema": {"type": "object"}}]),
        json!([{
            "type": "mcp_toolset",
            "mcp_server_name": "send",
            "configs": [{"name": "to_agent"}]
        }]),
    ] {
        let body = if tools[0]["type"] == "mcp_toolset" {
            json!({
                "agent": {
                    "tools": tools,
                    "mcp_servers": [{"type": "url", "name": "send", "url": "https://example.com"}]
                }
            })
        } else {
            json!({"agent": {"tools": tools}})
        };
        let (status, rejected) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}"),
            Auth::ApiKey(&admin_key),
            Some(body),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        assert_eq!(rejected["error"]["type"], "invalid_request_error");
    }

    // Reserved custom and MCP tools are rejected fail-closed at agent create/update.
    let (status, rejected) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "ReservedCustom",
            "model": "claude-sonnet-4-6",
            "tools": [{
                "type": "custom",
                "name": "send_to_agent",
                "description": "collides with orchestration",
                "input_schema": {"type": "object"}
            }],
            "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [member]}, "workflows": {"type": "disabled"}}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["error"]["type"], "invalid_request_error");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("send_to_agent")),
        "{rejected}"
    );

    let (status, rejected) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "ReservedMcpServer",
            "model": "claude-sonnet-4-6",
            "mcp_servers": [{"type": "url", "name": "send", "url": "https://example.com"}],
            "tools": [{
                "type": "mcp_toolset",
                "mcp_server_name": "send",
                "configs": [{"name": "to_agent"}]
            }],
            "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [member]}, "workflows": {"type": "disabled"}}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["error"]["type"], "invalid_request_error");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("send_to_agent")),
        "{rejected}"
    );

    // Conflicting roster skill versions fail closed at session creation.
    let skill_member = create_named_agent(
        &router,
        &admin_key,
        "SkillMember",
        "SYS_SKILL_MEMBER",
        json!([]),
        None,
    )
    .await;
    let (status, skill_member_agent) = send(
        &router,
        "POST",
        &format!("/v1/agents/{skill_member}"),
        Auth::ApiKey(&admin_key),
        Some(json!({
            "skills": [{"type": "custom", "skill_id": "shared_skill", "version": "1"}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{skill_member_agent}");
    let skill_coordinator = create_named_agent(
        &router,
        &admin_key,
        "SkillCoord",
        "SYS_SKILL_COORD",
        json!([{"type": "custom", "name": "other_tool", "description": "x", "input_schema": {"type": "object"}}]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [skill_member]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let (status, updated_coordinator) = send(
        &router,
        "POST",
        &format!("/v1/agents/{skill_coordinator}"),
        Auth::ApiKey(&admin_key),
        Some(json!({
            "skills": [{"type": "custom", "skill_id": "shared_skill", "version": "2"}]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_coordinator}");
    let (status, rejected) = create_session(
        &router,
        &admin_key,
        json!({"agent": skill_coordinator, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert!(
        rejected["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("conflicting skill")),
        "{rejected}"
    );

    // Legacy unresolved rosters stay readable but session creation rejects them fail-closed.
    let legacy_id = new_id(IdPrefix::Agent);
    let legacy_config = json!({
        "name": "LegacyCoord",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "legacy",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "multiagent": {"type": "coordinator", "agents": [member]}
    });
    let mut tx = store.pool().begin().await.expect("begin");
    sqlx::query(
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ($1, $2, $3, 1)",
    )
    .bind(&legacy_id)
    .bind(&workspace_id)
    .bind("LegacyCoord")
    .execute(&mut *tx)
    .await
    .expect("insert legacy agent");
    sqlx::query(
        "INSERT INTO agent_versions \
         (agent_id, version, workspace_id, config, harness_id, harness_version) \
         VALUES ($1, 1, $2, $3, 'native', 1)",
    )
    .bind(&legacy_id)
    .bind(&workspace_id)
    .bind(&legacy_config)
    .execute(&mut *tx)
    .await
    .expect("insert legacy version");
    tx.commit().await.expect("commit legacy");
    let (status, readable) = send(
        &router,
        "GET",
        &format!("/v1/agents/{legacy_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{readable}");
    assert_eq!(readable["multiagent"]["agents"][0], member);
    let (status, rejected) = create_session(
        &router,
        &admin_key,
        json!({"agent": legacy_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["error"]["type"], "invalid_request_error");
}

#[tokio::test]
async fn failed_spawn_commit_rolls_back_child_threads_runs_and_events() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let member = create_named_agent(
        &router,
        &admin_key,
        "RollbackMember",
        "SYS_ROLLBACK_MEMBER",
        json!([]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "RollbackCoord",
        "SYS_ROLLBACK_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [member]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({"agent": coordinator, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "start"}]
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let claimed = store
        .claim_harness_run(Some(&workspace_id), "rollback-owner", 30)
        .await
        .expect("claim")
        .expect("primary run");

    let child_id = new_id(IdPrefix::Thread);
    let bad_event_id = new_id(IdPrefix::Event);
    let bad_event = NewSessionEvent {
        id: bad_event_id.clone(),
        event_type: "user.message".to_owned(),
        payload: json!({
            "type": "user.message",
            "id": bad_event_id,
            "processed_at": "2026-01-01T00:00:00.000Z",
            "content": [{"type": "text", "text": "orphan"}]
        }),
        thread_id: Some("sthr_missing_target".to_owned()),
        outcome: None,
    };
    let spawn = ChildThreadDispatch::Spawn {
        child_thread_id: child_id.clone(),
        spawn_tool_use_id: "sevt_rollback_spawn".to_owned(),
        agent_snapshot: json!({
            "type": "agent",
            "id": member,
            "version": 1,
            "name": "RollbackMember",
            "model": {"id": "claude-sonnet-4-6"},
            "system": "SYS_ROLLBACK_MEMBER",
            "tools": [],
            "mcp_servers": [],
            "skills": []
        }),
        input_event_id: bad_event_id,
    };
    let error = store
        .commit_harness(
            &claimed.lease,
            HarnessCommit {
                events: vec![bad_event],
                spawns: vec![spawn],
                ..Default::default()
            },
        )
        .await
        .expect_err("invalid target event must roll back the spawn");
    assert!(matches!(error, StoreError::Invalid(_)), "{error}");

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    assert_eq!(threads["data"].as_array().expect("threads").len(), 1);
    let child_threads: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_threads WHERE session_id = $1 AND parent_thread_id IS NOT NULL",
    )
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("child count");
    assert_eq!(child_threads, 0);
    let run_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM harness_runs WHERE session_id = $1")
            .bind(&session_id)
            .fetch_one(store.pool())
            .await
            .expect("run count");
    assert_eq!(run_count, 1, "only the primary run may remain");
    let event_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_events WHERE session_id = $1")
            .bind(&session_id)
            .fetch_one(store.pool())
            .await
            .expect("event count");
    assert_eq!(event_count, 1, "the failed commit must append no events");
    assert!(
        events(&router, &admin_key, &session_id)
            .await
            .iter()
            .all(|event| event["id"] != child_id)
    );
}

#[tokio::test]
async fn budget_exhaustion_terminates_child_and_pauses_parent_with_budget_error() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (status, limits) = send(
        &router,
        "PUT",
        "/v1/runtide/admin/limits",
        Auth::ApiKey(&admin_key),
        Some(json!({"monthly_token_budget": 20})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{limits}");
    let child = create_named_agent(
        &router,
        &admin_key,
        "BudgetChild",
        "SYS_BUDGET_CHILD",
        json!([]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "BudgetCoord",
        "SYS_BUDGET_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "delegate"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_BUDGET_COORD",
            vec![MultiReply::Tools(vec![(
                "budget_del".to_owned(),
                "send_to_agent".to_owned(),
                json!({"agent_id": child, "message": "do not run"}),
            )])],
        ),
        (
            "SYS_BUDGET_CHILD",
            vec![MultiReply::Text("must not be called".to_owned())],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    drain_runs(&runtime, &workspace_id, 8).await;

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let list = threads["data"].as_array().expect("threads");
    assert_eq!(list.len(), 2);
    assert_eq!(list[0]["status"], "idle");
    assert_eq!(list[1]["status"], "terminated");
    let primary_id = list[0]["id"].as_str().expect("primary id");
    let primary_events = thread_events(&router, &admin_key, &session_id, primary_id).await;
    assert!(
        primary_events.iter().any(|event| {
            event["type"] == "session.thread_status_idle"
                && event["stop_reason"]["type"] == "budget_reached"
        }),
        "budget exhaustion must settle the primary thread through the canonical thread event: {primary_events:?}"
    );
    let child_id = list[1]["id"].as_str().expect("child id");
    let child_events = thread_events(&router, &admin_key, &session_id, child_id).await;
    assert!(
        child_events
            .iter()
            .any(|event| event["type"] == "session.thread_status_terminated")
    );
    assert!(
        !child_events
            .iter()
            .any(|event| event["type"] == "session.thread_status_idle"),
        "thread idle schema has no budget_reached stop reason: {child_events:?}"
    );
    assert!(route.requests_for("SYS_BUDGET_CHILD").is_empty());

    let primary_events = events(&router, &admin_key, &session_id).await;
    let budget_error = primary_events
        .iter()
        .find(|event| event["type"] == "agent.tool_result" && event["is_error"] == true)
        .expect("child settlement error");
    assert!(
        budget_error["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("token budget")),
        "{budget_error}"
    );
    let usage_event = primary_events
        .iter()
        .find(|event| event["type"] == "session.usage")
        .expect("budget pause emits a session.usage snapshot");
    assert!(
        usage_event["usage"]["input_tokens"].as_i64().is_some(),
        "{usage_event}"
    );
    assert!(primary_events.iter().any(|event| {
        event["type"] == "session.status_idle" && event["stop_reason"]["type"] == "budget_reached"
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
    let stored_stop: Option<Value> =
        sqlx::query_scalar("SELECT stop_reason FROM sessions WHERE workspace_id = $1 AND id = $2")
            .bind(&workspace_id)
            .bind(&session_id)
            .fetch_one(store.pool())
            .await
            .expect("stored stop reason");
    assert_eq!(
        stored_stop.and_then(|value| value.get("type").cloned()),
        Some(json!("budget_reached"))
    );
}

#[tokio::test]
async fn child_custom_tool_uses_explicit_thread_routing_from_primary_stream() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let child = create_named_agent(
        &router,
        &admin_key,
        "CustomChild",
        "SYS_CUSTOM_CHILD",
        json!([{
            "type": "custom",
            "name": "child_review",
            "description": "Review work",
            "input_schema": {"type": "object"}
        }]),
        None,
    )
    .await;
    let coordinator = create_named_agent(
        &router,
        &admin_key,
        "CustomCoord",
        "SYS_CUSTOM_COORD",
        json!([]),
        Some(json!({"type": "multiagent_20261001", "subagents": {"type": "enabled", "predefined_agents": [child]}, "workflows": {"type": "disabled"}})),
    )
    .await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": coordinator,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "custom"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = SystemKeyedRoute::new(vec![
        (
            "SYS_CUSTOM_COORD",
            vec![
                MultiReply::Tools(vec![(
                    "custom_del".to_owned(),
                    "send_to_agent".to_owned(),
                    json!({"agent_id": child, "message": "run custom"}),
                )]),
                MultiReply::Text("parent final after custom".to_owned()),
            ],
        ),
        (
            "SYS_CUSTOM_CHILD",
            vec![
                MultiReply::Tools(vec![(
                    "custom_use".to_owned(),
                    "child_review".to_owned(),
                    json!({"target": "docs"}),
                )]),
                MultiReply::Text("child custom finished".to_owned()),
            ],
        ),
    ]);
    let runtime = multiagent_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("parent"));
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("child"));

    let threads = list_threads(&router, &admin_key, &session_id, "").await;
    let child_id = threads["data"][1]["id"]
        .as_str()
        .expect("child id")
        .to_owned();
    let primary = events(&router, &admin_key, &session_id).await;
    let custom_use = primary
        .iter()
        .find(|event| event["type"] == "agent.custom_tool_use")
        .expect("child custom tool use");
    assert_eq!(custom_use["session_thread_id"], child_id);
    let custom_id = custom_use["id"].as_str().expect("custom id").to_owned();
    let child_listing = thread_events(&router, &admin_key, &session_id, &child_id).await;
    assert!(
        child_listing
            .iter()
            .find(|event| event["id"] == custom_id)
            .expect("child own custom use")
            .get("session_thread_id")
            .is_none()
    );

    let (status, settled) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{
            "type": "user.custom_tool_result",
            "custom_tool_use_id": custom_id,
            "session_thread_id": child_id,
            "content": [{"type": "text", "text": "looks good"}],
            "is_error": false
        }]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{settled}");
    assert_eq!(settled["data"][0]["session_thread_id"], child_id);
    let settle_id = settled["data"][0]["id"]
        .as_str()
        .expect("settle id")
        .to_owned();
    for listing in [
        events(&router, &admin_key, &session_id).await,
        thread_events(&router, &admin_key, &session_id, &child_id).await,
    ] {
        assert_eq!(
            listing
                .iter()
                .find(|event| event["id"] == settle_id)
                .expect("routed custom result")["session_thread_id"],
            child_id
        );
    }
    drain_runs(&runtime, &workspace_id, 6).await;
    let final_events = events(&router, &admin_key, &session_id).await;
    assert!(final_events.iter().any(|event| {
        event["type"] == "agent.message"
            && event["content"][0]["text"] == "parent final after custom"
    }));
    let final_threads = list_threads(&router, &admin_key, &session_id, "").await;
    for thread in final_threads["data"].as_array().expect("threads") {
        assert_eq!(thread["status"], "idle", "{thread}");
    }
}
