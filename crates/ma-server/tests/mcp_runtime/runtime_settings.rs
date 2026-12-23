// SPDX-License-Identifier: Apache-2.0

//! Workspace runtime-settings overrides driving MCP discovery and exposure.

use super::*;

#[tokio::test]
async fn workspace_runtime_settings_overrides_drive_mcp_discovery_and_exposure() {
    let (addr, state, mcp_task) = MockMcp::start(None, false).await;
    let server = setup().await;
    let env_id = create_environment(&server).await;

    // Discoverable load mode defers the server's tools and fails closed for a
    // direct call without contacting the MCP server.
    server
        .store
        .set_workspace_runtime_settings(
            &server.workspace_id,
            &json!({"mcp_load_mode": "discoverable"}),
            "test",
        )
        .await
        .expect("set load mode override");
    let agent_id = create_agent(
        &server,
        "p5-runtime-load-mode",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: json!({"text": "hello"}),
        },
        MockReply::Text("deferred".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-runtime-load-mode", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let listing = events(&server, &session_id).await;
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.mcp_tool_result"
                && event["is_error"] == true
                && event["content"][0]["text"]
                    .as_str()
                    .is_some_and(|text| text.contains("deferred and not active"))
        }),
        "{listing:?}"
    );
    assert_eq!(
        state.call_calls.load(Ordering::SeqCst),
        0,
        "deferred tool must not execute on the MCP server"
    );

    // A tightened discovery byte limit applies to the next workspace step and
    // must not reuse a catalog cached under the previous limits.
    server
        .store
        .set_workspace_runtime_settings(
            &server.workspace_id,
            &json!({"mcp_max_tool_name_bytes": 2}),
            "test",
        )
        .await
        .expect("set limit override");
    let strict_session = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let strict_route = MockRoute::new(vec![MockReply::Text("unexpected".to_owned())]);
    let strict_runtime = make_runtime(&server.store, &strict_route, "p5-runtime-limit", 30);
    assert!(
        strict_runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("run")
    );
    let strict_listing = events(&server, &strict_session).await;
    let error = strict_listing
        .iter()
        .find(|event| event["type"] == "session.error")
        .expect("discovery limit error");
    let message = error["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("MA_MCP_MAX_TOOL_NAME_BYTES (2)"),
        "{strict_listing:?}"
    );
    mcp_task.abort();
    server.stop().await;
}
