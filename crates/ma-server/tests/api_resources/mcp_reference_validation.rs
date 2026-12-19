// SPDX-License-Identifier: Apache-2.0

//! MCP server/tool reference validation across agent updates and session overrides.

use super::*;

#[tokio::test]
async fn mcp_references_validate_merged_updates_and_session_overrides() {
    let (router, _workspace, key) = setup().await;
    let toolset = json!({"type": "mcp_toolset", "mcp_server_name": "mcp"});
    let server = json!({"type": "url", "name": "mcp", "url": "https://example.com"});
    let create_agent = |tools: Value, servers: Value| {
        let router = router.clone();
        let key = key.clone();
        async move {
            let (status, agent) = send(
                &router,
                "POST",
                "/v1/agents",
                &key,
                Some(json!({
                    "name": "mcp-refs",
                    "model": "claude-sonnet-4-6",
                    "tools": tools,
                    "mcp_servers": servers
                })),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{agent}");
            agent["id"].as_str().expect("agent id").to_owned()
        }
    };
    let agent_id = create_agent(json!([toolset.clone()]), json!([server.clone()])).await;

    for body in [
        json!({"tools": []}),
        json!({"mcp_servers": null}),
        json!({"mcp_servers": [server.clone(), {"type": "url", "name": "extra", "url": "https://extra.example.com"}]}),
    ] {
        let (status, rejected) = send(
            &router,
            "POST",
            &format!("/v1/agents/{agent_id}"),
            &key,
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    }
    let (status, cleared) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({"tools": [], "mcp_servers": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");

    let (status, environment) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "session-overrides"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"].as_str().expect("env id").to_owned();
    let refs_agent = create_agent(json!([toolset.clone()]), json!([server.clone()])).await;

    for body in [
        json!({
            "agent": {"type": "agent_with_overrides", "id": refs_agent, "tools": []},
            "environment_id": environment_id
        }),
        json!({
            "agent": {"type": "agent_with_overrides", "id": refs_agent, "mcp_servers": []},
            "environment_id": environment_id
        }),
        json!({
            "agent": {
                "type": "agent_with_overrides",
                "id": refs_agent,
                "tools": [toolset.clone()],
                "mcp_servers": [{"type": "url", "name": "other", "url": "https://other.example.com"}]
            },
            "environment_id": environment_id
        }),
    ] {
        let (status, rejected) = send(&router, "POST", "/v1/sessions", &key, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    }
    let (status, overridden) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": {
                "type": "agent_with_overrides",
                "id": refs_agent,
                "tools": [],
                "mcp_servers": []
            },
            "environment_id": environment_id
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{overridden}");

    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({"agent": refs_agent, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    for body in [
        json!({"agent": {"tools": []}}),
        json!({"agent": {"mcp_servers": []}}),
    ] {
        let (status, rejected) = send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}"),
            &key,
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    }
    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"agent": {"tools": [], "mcp_servers": []}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
}
