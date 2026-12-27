// SPDX-License-Identifier: Apache-2.0

//! MCP discovery transient-failure degradation, recovery, per-server
//! isolation, and incomplete-catalog exposure safety (ADR 0054).

use super::*;

use ma_server::config::{McpExposureConfig, McpLoadMode};

fn make_exposure_runtime(
    store: &Store,
    resolver: Arc<dyn ModelRouteResolver>,
    owner_id: &str,
    mcp_timeout: Duration,
    load_mode: McpLoadMode,
) -> HarnessRuntime {
    HarnessRuntime::new(store.clone(), resolver, owner_id.to_owned(), 30, 3, 20).with_mcp(Arc::new(
        McpRuntime::new(
            store.clone(),
            Arc::new(LocalKms::new(KMS_KEY)),
            false,
            Vec::new(),
            mcp_timeout,
        )
        .with_discovery_timeout(mcp_timeout)
        .with_exposure_config(McpExposureConfig {
            load_mode,
            ..Default::default()
        }),
    ))
}

async fn recording_runtime(
    server: &TestServer,
    replies: Vec<MockReply>,
    owner_id: &str,
    mcp_timeout: Duration,
    load_mode: McpLoadMode,
) -> (HarnessRuntime, Arc<RecordingRoute>) {
    let recording = Arc::new(RecordingRoute {
        inner: MockRoute::new(replies),
        tools: Mutex::new(Vec::new()),
    });
    let runtime = make_exposure_runtime(
        &server.store,
        Arc::new(RecordingResolver(Arc::clone(&recording))),
        owner_id,
        mcp_timeout,
        load_mode,
    );
    (runtime, recording)
}

async fn create_two_server_agent(
    server: &TestServer,
    name: &str,
    healthy_url: &str,
    failing_url: &str,
) -> String {
    let (status, agent) = key_send(
        &server.router,
        "POST",
        "/v1/agents",
        &server.admin_key,
        Some(json!({
            "name": name,
            "model": "claude-sonnet-4-6",
            "mcp_servers": [
                {"type": "url", "name": "healthy", "url": healthy_url},
                {"type": "url", "name": "failing", "url": failing_url}
            ],
            "tools": [{
                "type": "mcp_toolset",
                "mcp_server_name": "healthy",
                "default_config": {
                    "enabled": true,
                    "permission_policy": {"type": "always_allow"}
                },
                "configs": []
            }, {
                "type": "mcp_toolset",
                "mcp_server_name": "failing",
                "default_config": {
                    "enabled": true,
                    "permission_policy": {"type": "always_allow"}
                },
                "configs": []
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn primary_thread_id(server: &TestServer, session_id: &str) -> String {
    server
        .store
        .list_session_threads(&server.workspace_id, session_id, &[], None, 1)
        .await
        .expect("session threads")
        .into_iter()
        .next()
        .expect("primary thread")
        .id
}

async fn offered_tools(route: &RecordingRoute) -> Vec<Vec<String>> {
    route
        .tools
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

fn assert_mcp_error(event: &Value, server_name: &str) {
    assert_eq!(event["type"], "session.error", "{event}");
    assert_eq!(
        event["error"]["type"], "mcp_connection_failed_error",
        "{event}"
    );
    assert_eq!(event["error"]["mcp_server_name"], server_name, "{event}");
    assert_eq!(
        event["error"]["retry_status"]["type"], "retrying",
        "{event}"
    );
}

async fn session_status(server: &TestServer, session_id: &str) -> String {
    let (status, session) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["status"].as_str().unwrap_or_default().to_owned()
}

#[tokio::test]
async fn mcp_discovery_timeout_is_reported_as_connection_failure() {
    let (addr, state, mcp_task) = MockMcp::start_with_holds(None, true, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-discovery-degrade-recover",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;

    let route = MockRoute::new(vec![MockReply::Text("degraded step completed".to_owned())]);
    let runtime = make_runtime_with_mcp_timeout(
        &server.store,
        &route,
        "p5-discovery-degrade-recover-1",
        30,
        Duration::from_millis(500),
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("degraded run")
    );
    let listing = events(&server, &session_id).await;
    let errors: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "session.error")
        .collect();
    assert_eq!(errors.len(), 1, "{listing:?}");
    assert_mcp_error(errors[0], "docs");
    assert!(
        errors[0]["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("timed out")),
        "{listing:?}"
    );
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message"
                && event["content"][0]["text"] == "degraded step completed"
        }),
        "{listing:?}"
    );
    assert_eq!(session_status(&server, &session_id).await, "idle");
    assert_eq!(state.list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 0);

    // Recovery: allow the held tools/list response, then start a new turn.
    state.release();
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "back"}),
        },
        MockReply::Text("recovered".to_owned()),
    ]);
    let runtime = make_runtime_with_mcp_timeout(
        &server.store,
        &route,
        "p5-discovery-degrade-recover-2",
        30,
        Duration::from_millis(500),
    );
    send_event(
        &server,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "retry"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("recovered run")
    );
    let listing = events(&server, &session_id).await;
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("recovered mcp result");
    assert_eq!(result["content"][0]["text"], "mcp:back", "{result}");
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "recovered"
        }),
        "{listing:?}"
    );
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "session.error")
            .count(),
        1,
        "recovered discovery must not emit another error: {listing:?}"
    );
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    assert_eq!(session_status(&server, &session_id).await, "idle");
    assert_eq!(state.list_calls.load(Ordering::SeqCst), 2);
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn healthy_server_tools_remain_available_when_another_server_degrades() {
    let (healthy_addr, healthy_state, healthy_task) = MockMcp::start(None, false).await;
    let (failing_addr, failing_state, failing_task) =
        MockMcp::start_with_holds(None, true, false).await;
    let server = setup().await;
    let agent_id = create_two_server_agent(
        &server,
        "p5-degrade-partial",
        &format!("http://{healthy_addr}/mcp"),
        &format!("http://{failing_addr}/mcp"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "healthy_echo".to_owned(),
            input: json!({"text": "still-works"}),
        },
        MockReply::Text("done with healthy server".to_owned()),
    ]);
    let runtime = make_runtime_with_mcp_timeout(
        &server.store,
        &route,
        "p5-degrade-partial",
        30,
        Duration::from_millis(500),
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("partial degraded run")
    );
    let listing = events(&server, &session_id).await;
    let errors: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "session.error")
        .collect();
    assert!(
        !errors.is_empty(),
        "failing server must emit a retrying error: {listing:?}"
    );
    for error in &errors {
        assert_mcp_error(error, "failing");
    }
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    let result = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_result")
        .expect("healthy server result");
    assert_eq!(result["content"][0]["text"], "mcp:still-works", "{result}");
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message"
                && event["content"][0]["text"] == "done with healthy server"
        }),
        "{listing:?}"
    );
    assert_eq!(session_status(&server, &session_id).await, "idle");
    assert_eq!(healthy_state.call_calls.load(Ordering::SeqCst), 1);
    assert!(failing_state.list_calls.load(Ordering::SeqCst) >= 1);
    assert_eq!(failing_state.call_calls.load(Ordering::SeqCst), 0);
    healthy_task.abort();
    failing_state.release();
    failing_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn degraded_discovery_does_not_freeze_new_exposure_baseline_until_recovery() {
    let (addr, state, mcp_task) = MockMcp::start_with_holds(None, true, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-degrade-no-baseline",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let thread_id = primary_thread_id(&server, &session_id).await;

    let (runtime, first_record) = recording_runtime(
        &server,
        vec![MockReply::Text("degraded without baseline".to_owned())],
        "p5-degrade-no-baseline-1",
        Duration::from_millis(500),
        McpLoadMode::Discoverable,
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("degraded run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("degraded error");
    assert_mcp_error(error, "docs");
    assert_eq!(session_status(&server, &session_id).await, "idle");
    assert!(
        offered_tools(&first_record).await[0].is_empty(),
        "degraded first step without a baseline must expose only available eager tools"
    );
    let row = server
        .store
        .get_harness_mcp_tool_state(&server.workspace_id, &session_id, &thread_id)
        .await
        .expect("state row query");
    assert!(
        row.is_none(),
        "incomplete discovery must not freeze an exposure baseline: {row:?}"
    );

    // Recovery: full discovery creates the deferred baseline and meta-tools.
    state.release();
    let (runtime, recovered_record) = recording_runtime(
        &server,
        vec![MockReply::Text("baseline created".to_owned())],
        "p5-degrade-no-baseline-2",
        Duration::from_millis(500),
        McpLoadMode::Discoverable,
    )
    .await;
    send_event(
        &server,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "retry"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("recovered run")
    );
    let row = server
        .store
        .get_harness_mcp_tool_state(&server.workspace_id, &session_id, &thread_id)
        .await
        .expect("state row query")
        .expect("baseline row created after full discovery");
    assert_eq!(row.mode, "deferred");
    assert_eq!(row.server_modes, json!({"docs": "deferred"}));
    assert!(row.deferred_summary.contains("docs"));
    let offered = offered_tools(&recovered_record).await;
    assert!(
        offered[0].contains(&"search_mcp_tools".to_owned())
            && offered[0].contains(&"select_mcp_tools".to_owned()),
        "{offered:?}"
    );
    let listing = events(&server, &session_id).await;
    assert_eq!(
        listing
            .iter()
            .filter(|event| event["type"] == "session.error")
            .count(),
        1,
        "{listing:?}"
    );
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn degraded_step_select_does_not_persist_pruned_active_tools() {
    let (addr, _state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-degrade-select-state",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let thread_id = primary_thread_id(&server, &session_id).await;

    let (runtime, _) = recording_runtime(
        &server,
        vec![
            MockReply::Tool {
                name: "select_mcp_tools".to_owned(),
                input: json!({"mode": "append", "names": ["docs_echo"]}),
            },
            MockReply::Text("activated".to_owned()),
        ],
        "p5-degrade-select-state-1",
        Duration::from_millis(500),
        McpLoadMode::Discoverable,
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("activation run")
    );
    let baseline = server
        .store
        .get_harness_mcp_tool_state(&server.workspace_id, &session_id, &thread_id)
        .await
        .expect("state row query")
        .expect("baseline row");
    assert_eq!(baseline.active_tools, json!(["docs_echo"]));

    mcp_task.abort();
    let _ = mcp_task.await;
    let (runtime, _) = recording_runtime(
        &server,
        vec![
            MockReply::Tool {
                name: "select_mcp_tools".to_owned(),
                input: json!({"mode": "replace", "names": []}),
            },
            MockReply::Text("degraded release".to_owned()),
        ],
        "p5-degrade-select-state-2",
        Duration::from_millis(500),
        McpLoadMode::Discoverable,
    )
    .await;
    send_event(
        &server,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "degrade"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("degraded select run")
    );
    let listing = events(&server, &session_id).await;
    let error = listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("degraded error");
    assert_mcp_error(error, "docs");
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    let select_use = listing
        .iter()
        .find(|event| event["type"] == "agent.tool_use" && event["name"] == "select_mcp_tools")
        .expect("degraded select tool_use");
    assert_eq!(select_use["evaluated_permission"], "allow", "{select_use}");
    let select_result = listing
        .iter()
        .find(|event| {
            event["type"] == "agent.tool_result" && event["tool_use_id"] == select_use["id"]
        })
        .expect("degraded select tool_result");
    assert_eq!(select_result["is_error"], false, "{select_result}");
    let after = server
        .store
        .get_harness_mcp_tool_state(&server.workspace_id, &session_id, &thread_id)
        .await
        .expect("state row query")
        .expect("baseline row retained");
    assert_eq!(
        after.active_tools,
        json!(["docs_echo"]),
        "degraded select must not persist pruned active tools"
    );
    assert_eq!(after.revision, baseline.revision);
    server.stop().await;
}

#[tokio::test]
async fn degraded_discovery_reuses_matching_exposure_baseline() {
    let (addr, _state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-degrade-existing-baseline",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let thread_id = primary_thread_id(&server, &session_id).await;

    let (runtime, first_record) = recording_runtime(
        &server,
        vec![MockReply::Text("baseline".to_owned())],
        "p5-degrade-existing-baseline-1",
        Duration::from_millis(500),
        McpLoadMode::Discoverable,
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("baseline run")
    );
    let baseline = server
        .store
        .get_harness_mcp_tool_state(&server.workspace_id, &session_id, &thread_id)
        .await
        .expect("state row query")
        .expect("baseline row");
    assert_eq!(baseline.mode, "deferred");
    let first_offered = offered_tools(&first_record).await;
    assert!(
        first_offered[0].contains(&"search_mcp_tools".to_owned()),
        "{first_offered:?}"
    );

    // Drop the MCP listener so the next discovery fails transiently.
    mcp_task.abort();
    let _ = mcp_task.await;
    let (runtime, degraded_record) = recording_runtime(
        &server,
        vec![MockReply::Text("existing plan reused".to_owned())],
        "p5-degrade-existing-baseline-2",
        Duration::from_millis(500),
        McpLoadMode::Discoverable,
    )
    .await;
    send_event(
        &server,
        &session_id,
        json!({"type": "user.message", "content": [{"type": "text", "text": "again"}]}),
    )
    .await;
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("degraded run")
    );
    let listing = events(&server, &session_id).await;
    let errors: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "session.error")
        .collect();
    assert_eq!(errors.len(), 1, "{listing:?}");
    assert_mcp_error(errors[0], "docs");
    assert!(
        !listing
            .iter()
            .any(|event| event["type"] == "session.status_terminated"),
        "{listing:?}"
    );
    assert_eq!(session_status(&server, &session_id).await, "idle");
    let degraded_offered = offered_tools(&degraded_record).await;
    assert!(
        degraded_offered[0].contains(&"search_mcp_tools".to_owned())
            && degraded_offered[0].contains(&"select_mcp_tools".to_owned()),
        "matching frozen baseline must remain applied while degraded: {degraded_offered:?}"
    );
    let after = server
        .store
        .get_harness_mcp_tool_state(&server.workspace_id, &session_id, &thread_id)
        .await
        .expect("state row query")
        .expect("baseline row retained");
    assert_eq!(after.baseline_fingerprint, baseline.baseline_fingerprint);
    assert_eq!(after.mode, baseline.mode);
    assert_eq!(after.server_modes, baseline.server_modes);
    assert_eq!(after.deferred_summary, baseline.deferred_summary);
    assert_eq!(after.active_tools, baseline.active_tools);
    assert_eq!(after.revision, baseline.revision);
    server.stop().await;
}
