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

#[tokio::test]
async fn multiagent_roster_resolves_pins_and_fails_closed() {
    let (router, _workspace, key) = setup().await;
    let (other_router, _other_workspace, other_key) = setup().await;
    let (status, member) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "researcher",
            "model": "claude-sonnet-4-6",
            "system": "research"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{member}");
    let member_id = member["id"].as_str().expect("member id").to_owned();

    let (status, coordinator) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "coordinator",
            "model": "claude-sonnet-4-6",
            "multiagent": {
                "type": "coordinator",
                "agents": [member_id.clone(), {"type": "self"}]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{coordinator}");
    let coordinator_id = coordinator["id"]
        .as_str()
        .expect("coordinator id")
        .to_owned();
    assert_eq!(
        coordinator["multiagent"],
        json!({
            "type": "coordinator",
            "agents": [
                {"type": "agent", "id": member_id, "version": 1},
                {"type": "agent", "id": coordinator_id, "version": 1}
            ]
        })
    );

    let (status, frozen) = send(
        &router,
        "POST",
        &format!("/v1/agents/{coordinator_id}"),
        &key,
        Some(json!({"system": "coordinator v2"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{frozen}");
    assert_eq!(frozen["version"], 2);
    assert_eq!(frozen["multiagent"], coordinator["multiagent"]);

    let (status, rer_resolved) = send(
        &router,
        "POST",
        &format!("/v1/agents/{coordinator_id}"),
        &key,
        Some(json!({
            "multiagent": {
                "type": "coordinator",
                "agents": [member_id.clone(), {"type": "self"}]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rer_resolved}");
    assert_eq!(rer_resolved["version"], 3);
    assert_eq!(
        rer_resolved["multiagent"]["agents"][1],
        json!({"type": "agent", "id": coordinator_id, "version": 3})
    );

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/agents/{coordinator_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["multiagent"], rer_resolved["multiagent"]);

    let (status, other_member) = send(
        &other_router,
        "POST",
        "/v1/agents",
        &other_key,
        Some(json!({"name": "foreign", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_member}");
    let foreign_id = other_member["id"].as_str().expect("foreign id").to_owned();

    let (status, archived_member) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({"name": "archived", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_member}");
    let archived_id = archived_member["id"]
        .as_str()
        .expect("archived id")
        .to_owned();
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/agents/{archived_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    for (name, agents) in [
        ("duplicate", json!([member_id, member_id])),
        ("double-self", json!([{"type": "self"}, {"type": "self"}])),
        ("missing", json!(["agt_missing"])),
        ("archived", json!([archived_id])),
        ("cross-workspace", json!([foreign_id])),
        (
            "nested",
            json!([{"type": "agent", "id": coordinator_id, "version": 1}]),
        ),
    ] {
        let (status, rejected) = send(
            &router,
            "POST",
            "/v1/agents",
            &key,
            Some(json!({
                "name": format!("bad-{name}"),
                "model": "claude-sonnet-4-6",
                "multiagent": {"type": "coordinator", "agents": agents}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {rejected}");
        assert_eq!(
            rejected["error"]["type"], "invalid_request_error",
            "{name}: {rejected}"
        );
    }

    let (status, environment) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "multiagent-admission"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"].as_str().expect("environment id");
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": coordinator_id,
            "environment_id": environment_id
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let roster = session["agent"]["multiagent"]["agents"]
        .as_array()
        .expect("session roster definitions");
    assert_eq!(roster.len(), 2);
    assert_eq!(roster[0]["id"], member_id);
    assert_eq!(roster[0]["name"], "researcher");
    assert!(roster[0].get("multiagent").is_none());
    assert_eq!(roster[1]["id"], coordinator_id);
    assert_eq!(roster[1]["version"], rer_resolved["version"]);
    assert!(roster[1].get("multiagent").is_none());
}
