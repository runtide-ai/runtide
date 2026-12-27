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
            let (status, agent) = key_send(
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
        let (status, rejected) = key_send(
            &router,
            "POST",
            &format!("/v1/agents/{agent_id}"),
            &key,
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    }
    let (status, cleared) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({"tools": [], "mcp_servers": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");

    let (status, environment) = key_send(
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
        let (status, rejected) = key_send(&router, "POST", "/v1/sessions", &key, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    }
    let (status, overridden) = key_send(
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

    let (status, session) = key_send(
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
        let (status, rejected) = key_send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}"),
            &key,
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    }
    let (status, updated) = key_send(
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
    let (status, member) = key_send(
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

    let (status, coordinator) = key_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "coordinator",
            "model": "claude-sonnet-4-6",
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "inline_agents": {"type": "enabled"},
                    "predefined_agents": [member_id.clone(), {"type": "self"}]
                },
                "workflows": {"type": "disabled"}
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
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": [
                    {"type": "agent", "id": member_id, "version": 1},
                    {"type": "agent", "id": coordinator_id, "version": 1}
                ]
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        })
    );

    let (status, frozen) = key_send(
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

    let (status, rer_resolved) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{coordinator_id}"),
        &key,
        Some(json!({
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "predefined_agents": [member_id.clone(), {"type": "self"}]
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rer_resolved}");
    assert_eq!(rer_resolved["version"], 3);
    assert_eq!(
        rer_resolved["multiagent"]["subagents"]["predefined_agents"][1],
        json!({"type": "agent", "id": coordinator_id, "version": 3})
    );

    let (status, fetched) = key_send(
        &router,
        "GET",
        &format!("/v1/agents/{coordinator_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["multiagent"], rer_resolved["multiagent"]);

    let (status, other_member) = key_send(
        &other_router,
        "POST",
        "/v1/agents",
        &other_key,
        Some(json!({"name": "foreign", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_member}");
    let foreign_id = other_member["id"].as_str().expect("foreign id").to_owned();

    let (status, archived_member) = key_send(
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
    let (status, _) = key_send(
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
        let (status, rejected) = key_send(
            &router,
            "POST",
            "/v1/agents",
            &key,
            Some(json!({
                "name": format!("bad-{name}"),
                "model": "claude-sonnet-4-6",
                "multiagent": {
                    "type": "multiagent_20261001",
                    "subagents": {"type": "enabled", "predefined_agents": agents},
                    "workflows": {"type": "disabled"}
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {rejected}");
        assert_eq!(
            rejected["error"]["type"], "invalid_request_error",
            "{name}: {rejected}"
        );
    }

    let (status, environment) = key_send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "multiagent-admission"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"].as_str().expect("environment id");
    let (status, session) = key_send(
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
    let roster = session["agent"]["multiagent"]["subagents"]["predefined_agents"]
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

fn custom_tool(name: &str) -> Value {
    json!({
        "type": "custom",
        "name": name,
        "description": "custom tool",
        "input_schema": {"type": "object"}
    })
}

fn collision_cases() -> Vec<(Value, Value, Vec<&'static str>)> {
    vec![
        (
            json!([
                {"type": "agent_toolset_20260401"},
                {"type": "agent_toolset_20260401"}
            ]),
            json!([]),
            vec!["tools[1]", "tools[0]", "agent_toolset_20260401"],
        ),
        (
            json!([
                {"type": "mcp_toolset", "mcp_server_name": "docs"},
                {"type": "mcp_toolset", "mcp_server_name": "docs"}
            ]),
            json!([{"type": "url", "name": "docs", "url": "https://example.com"}]),
            vec!["tools[1]", "tools[0]", "docs"],
        ),
        (
            json!([custom_tool("lookup"), custom_tool("lookup")]),
            json!([]),
            vec!["tools[1].name \"lookup\"", "tools[0].name \"lookup\""],
        ),
        (
            json!([custom_tool("bash")]),
            json!([]),
            vec!["tools[0].name \"bash\"", "built-in tool"],
        ),
        (
            json!([custom_tool("send_to_agent")]),
            json!([]),
            vec!["send_to_agent", "reserved orchestration tool"],
        ),
        (
            json!([{
                "type": "agent_toolset_20260401",
                "configs": [{"name": "bash"}, {"name": "bash"}]
            }]),
            json!([]),
            vec![
                "tools[0].configs[1].name \"bash\"",
                "tools[0].configs[0].name \"bash\"",
            ],
        ),
        (
            json!([{
                "type": "mcp_toolset",
                "mcp_server_name": "send",
                "configs": [{"name": "to_agent"}]
            }]),
            json!([{"type": "url", "name": "send", "url": "https://example.com"}]),
            vec!["tools[0].configs[0].name \"to_agent\"", "send_to_agent"],
        ),
        (
            json!([custom_tool("bad name")]),
            json!([]),
            vec!["tools[0].name", "[A-Za-z0-9_-]{1,128}"],
        ),
    ]
}

fn valid_agent_tools() -> (Value, Value) {
    (
        json!([
            {
                "type": "agent_toolset_20260401",
                "configs": [
                    {"name": "bash", "permission_policy": {"type": "always_ask"}},
                    {"name": "read"}
                ]
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "docs",
                "configs": [{"name": "search"}]
            },
            custom_tool("lookup")
        ]),
        json!([{"type": "url", "name": "docs", "url": "https://example.com"}]),
    )
}

#[tokio::test]
async fn tool_collisions_reject_agent_create_and_update() {
    let (router, _workspace, key) = setup().await;
    for (tools, servers, expected) in collision_cases() {
        let (status, rejected) = key_send(
            &router,
            "POST",
            "/v1/agents",
            &key,
            Some(json!({
                "name": "collision-agent",
                "model": "claude-sonnet-4-6",
                "tools": tools,
                "mcp_servers": servers,
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        assert_eq!(
            rejected["error"]["type"], "invalid_request_error",
            "{rejected}"
        );
        let message = rejected["error"]["message"].as_str().unwrap_or_default();
        for needle in expected {
            assert!(
                message.contains(needle),
                "message {message:?} must contain {needle:?}"
            );
        }
    }

    let (tools, servers) = valid_agent_tools();
    let (status, created) = key_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "valid-agent",
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "mcp_servers": servers,
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["version"], 1);
    let agent_id = created["id"].as_str().expect("agent id").to_owned();

    for (tools, servers, expected) in collision_cases() {
        let (status, rejected) = key_send(
            &router,
            "POST",
            &format!("/v1/agents/{agent_id}"),
            &key,
            Some(json!({"tools": tools, "mcp_servers": servers})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        assert_eq!(
            rejected["error"]["type"], "invalid_request_error",
            "{rejected}"
        );
        let message = rejected["error"]["message"].as_str().unwrap_or_default();
        for needle in expected {
            assert!(
                message.contains(needle),
                "message {message:?} must contain {needle:?}"
            );
        }
    }
    let (status, unchanged) = key_send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unchanged}");
    assert_eq!(unchanged["version"], 1);

    let (status, updated) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({
            "version": 1,
            "tools": [custom_tool("lookup_updated")],
            "mcp_servers": [],
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["version"], 2);
}

#[tokio::test]
async fn tool_collisions_reject_session_overrides_and_updates() {
    let (router, _workspace, key) = setup().await;
    let (status, env) = key_send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "collision-env"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env}");
    let env_id = env["id"].as_str().expect("env id").to_owned();

    let (status, agent) = key_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "session-collision-agent",
            "model": "claude-sonnet-4-6",
            "tools": [custom_tool("lookup")]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();

    for (tools, servers, expected) in collision_cases() {
        let (status, rejected) = key_send(
            &router,
            "POST",
            "/v1/sessions",
            &key,
            Some(json!({
                "agent": {
                    "type": "agent_with_overrides",
                    "id": agent_id,
                    "tools": tools,
                    "mcp_servers": servers,
                },
                "environment_id": env_id,
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        assert_eq!(
            rejected["error"]["type"], "invalid_request_error",
            "{rejected}"
        );
        let message = rejected["error"]["message"].as_str().unwrap_or_default();
        for needle in expected {
            assert!(
                message.contains(needle),
                "message {message:?} must contain {needle:?}"
            );
        }
    }

    let (status, session) = key_send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({"agent": agent_id, "environment_id": env_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    for (tools, servers, expected) in collision_cases() {
        let (status, rejected) = key_send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}"),
            &key,
            Some(json!({"agent": {"tools": tools, "mcp_servers": servers}})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
        let message = rejected["error"]["message"].as_str().unwrap_or_default();
        for needle in expected {
            assert!(
                message.contains(needle),
                "message {message:?} must contain {needle:?}"
            );
        }
    }
}
