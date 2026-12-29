// SPDX-License-Identifier: Apache-2.0

//! Content-shape and naming contracts for upstream MCP tool results: non-text
//! and structured payloads, the empty-content placeholder, composed tool names
//! across two servers, and tolerance for optional/unknown tool fields.

use super::*;

#[tokio::test]
async fn non_text_structured_and_empty_content_keep_media_and_placeholders() {
    // One server whose three tools cover the three non-plain-text result shapes.
    let (addr, state, mcp_task) = ScriptedMcp::start(
        "docs",
        json!([tool("picture"), tool("structured"), tool("silent")]),
        CallBehavior::ByTool(vec![
            (
                "picture".to_owned(),
                json!({"content": [
                        {"type": "image", "data": "iVBORw0KGgo=", "mimeType": "image/png"},
                        {"type": "audio", "data": "YXVk", "mimeType": "audio/wav"},
                        {"type": "resource_link", "uri": "file:///a.txt", "name": "a.txt"},
                        {"type": "resource", "resource": {
                            "uri": "file:///c.png", "mimeType": "image/png", "blob": "iVBORw0KGgo="
                        }}
                    ],
                    "isError": false}),
            ),
            (
                "structured".to_owned(),
                json!({"content": [], "structuredContent": {"score": 7}, "isError": false}),
            ),
            (
                "silent".to_owned(),
                json!({"content": [], "isError": false}),
            ),
        ]),
    )
    .await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-content", &format!("http://{addr}/mcp")).await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_picture".to_owned(),
            input: json!({}),
        },
        MockReply::Tool {
            name: "docs_structured".to_owned(),
            input: json!({}),
        },
        MockReply::Tool {
            name: "docs_silent".to_owned(),
            input: json!({}),
        },
        MockReply::Text("content shapes handled".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-content", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("content turn must complete")
    );

    let listing = events(&server, &session_id).await;
    let results = mcp_results(&listing);
    assert_eq!(results.len(), 3, "{listing:?}");
    let picture = &results[0]["content"];
    assert_eq!(
        picture[0],
        json!({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}
        }),
        "{listing:?}"
    );
    assert_eq!(
        picture[1],
        json!({"type": "text", "text": "[audio audio/wav omitted]"})
    );
    assert_eq!(
        picture[2],
        json!({"type": "text", "text": "a.txt: file:///a.txt"})
    );
    assert_eq!(
        picture[3],
        json!({
            "type": "image",
            "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}
        })
    );
    assert!(
        results[1]["content"][0]["text"]
            .as_str()
            .is_some_and(|text| text.contains("\"score\":7")),
        "structuredContent must reach the audit record: {}",
        results[1]
    );
    assert_eq!(
        results[2]["content"][0]["text"], "MCP tool returned no content.",
        "an empty result needs an explicit placeholder"
    );
    assert!(
        results
            .iter()
            .all(|result| result["is_error"] == true || result["is_error"] == false),
        "every MCP result must carry an explicit error flag"
    );
    assert!(
        results.iter().all(|result| result["is_error"] == false),
        "content shape alone is never an error: {listing:?}"
    );
    assert_eq!(state.call_count(), 3);
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn two_servers_expose_disambiguated_tool_names_and_route_independently() {
    let alpha = ScriptedMcp::start(
        "alpha",
        json!([tool("echo")]),
        CallBehavior::Result(json!({
            "content": [{"type": "text", "text": "from-alpha"}], "isError": false
        })),
    )
    .await;
    let beta = ScriptedMcp::start(
        "beta",
        json!([tool("echo")]),
        CallBehavior::Result(json!({
            "content": [{"type": "text", "text": "from-beta"}], "isError": false
        })),
    )
    .await;
    let server = setup().await;
    let (status, agent) = key_send(
        &server.router,
        "POST",
        "/v1/agents",
        &server.admin_key,
        Some(json!({
            "name": "p5-two-servers",
            "model": "claude-sonnet-4-6",
            "mcp_servers": [
                {"type": "url", "name": "alpha", "url": format!("http://{}/mcp", alpha.0)},
                {"type": "url", "name": "beta", "url": format!("http://{}/mcp", beta.0)}
            ],
            "tools": [
                {"type": "mcp_toolset", "mcp_server_name": "alpha",
                 "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}}},
                {"type": "mcp_toolset", "mcp_server_name": "beta",
                 "default_config": {"enabled": true, "permission_policy": {"type": "always_allow"}}}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();

    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "beta_echo".to_owned(),
            input: json!({"text": "pick-beta"}),
        },
        MockReply::Text("named routing worked".to_owned()),
    ]);
    let recording = Arc::new(RecordingRoute {
        inner: route,
        tools: Mutex::new(Vec::new()),
    });
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let runtime = HarnessRuntime::new(
        server.store.clone(),
        Arc::new(RecordingResolver(Arc::clone(&recording))),
        "p5-two-servers".to_owned(),
        30,
        3,
        20,
    )
    .with_mcp(Arc::new(McpRuntime::new(
        server.store.clone(),
        Arc::new(LocalKms::new(KMS_KEY)),
        false,
        Vec::new(),
        Duration::from_secs(10),
    )));
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("two-server turn")
    );
    let offered = recording.offered_tools();

    // Both servers publish `echo`; the composed names must disambiguate them.
    assert!(
        offered.contains(&"alpha_echo".to_owned()) && offered.contains(&"beta_echo".to_owned()),
        "both composed names must be offered to the model: {offered:?}"
    );
    let listing = events(&server, &session_id).await;
    let use_event = listing
        .iter()
        .find(|event| event["type"] == "agent.mcp_tool_use")
        .expect("mcp tool use");
    assert_eq!(use_event["name"], "echo", "{use_event}");
    assert_eq!(
        use_event["mcp_server_name"], "beta",
        "the composed prefix must select the server: {use_event}"
    );
    let result = mcp_results(&listing)[0];
    assert_eq!(result["content"][0]["text"], "from-beta", "{result}");
    assert_eq!(beta.1.call_count(), 1);
    assert_eq!(
        alpha.1.call_count(),
        0,
        "the unused server must not execute"
    );
    assert!(alpha.1.list_count() >= 1, "both servers must be discovered");
    assert!(beta.1.list_count() >= 1);
    alpha.2.abort();
    beta.2.abort();
    server.stop().await;
}

/// Mock route that also records the tool names offered to the model.
struct RecordingRoute {
    inner: Arc<MockRoute>,
    tools: Mutex<Vec<Vec<String>>>,
}

impl RecordingRoute {
    fn offered_tools(&self) -> Vec<String> {
        self.tools
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .first()
            .cloned()
            .unwrap_or_default()
    }
}

/// Resolver that hands the recording route to the runtime.
struct RecordingResolver(Arc<RecordingRoute>);

impl ModelRouteResolver for RecordingResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[async_trait]
impl ModelProviderRoute for RecordingRoute {
    fn provider_id(&self) -> &str {
        "mock"
    }

    fn route(&self) -> &str {
        "mock://local"
    }

    fn wire_model(&self) -> &str {
        "mock-model"
    }

    async fn stream(&self, request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        let names = request
            .tools
            .iter()
            .map(|entry| entry.name().to_owned())
            .collect();
        self.tools
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(names);
        self.inner.stream(request).await
    }
}

/// Discovery must tolerate the optional and unknown fields conformant servers
/// publish, and still offer the composed name and execute the right tool.
#[tokio::test]
async fn optional_and_unknown_tool_fields_stay_discoverable_and_executable() {
    let (addr, state, mcp_task) = ScriptedMcp::start(
        "docs",
        json!([tool("echo")]),
        CallBehavior::Result(json!({
            "content": [{"type": "text", "text": "rich metadata echo"}],
            "structuredContent": {"echo": "rich metadata echo"},
            "isError": false,
            "_meta": {"trace": "upstream-1"}
        })),
    )
    .await;
    let server = setup().await;
    let agent_id =
        create_single_server_agent(&server, "p5-rich-tools", &format!("http://{addr}/mcp")).await;
    let session_id = run_mcp_turn(
        &server,
        &agent_id,
        vec![
            MockReply::Tool {
                name: "docs_echo".to_owned(),
                input: json!({"text": "rich"}),
            },
            MockReply::Text("extensions tolerated".to_owned()),
        ],
        "p5-rich-tools",
    )
    .await;

    let listing = events(&server, &session_id).await;
    assert!(
        listing
            .iter()
            .any(|event| event["type"] == "agent.mcp_tool_use" && event["name"] == "echo"),
        "extra tool fields must not hide the tool: {listing:?}"
    );
    let result = mcp_results(&listing)[0];
    assert_eq!(result["is_error"], false, "{result}");
    assert_eq!(
        result["content"][0]["text"], "rich metadata echo",
        "{result}"
    );
    assert!(state.list_count() >= 1);
    assert_eq!(state.call_count(), 1);
    mcp_task.abort();
    server.stop().await;
}

#[path = "degradation.rs"]
mod degradation;
