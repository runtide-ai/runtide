// SPDX-License-Identifier: Apache-2.0

//! Outcome-unknown MCP call results and same-input retry authorization (ADR 0056).

use super::*;

fn mcp_uses(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|event| event["type"] == "agent.mcp_tool_use")
        .collect()
}

#[tokio::test]
async fn timeout_unknown_mcp_call_requires_confirmation_for_same_input_retry() {
    let (addr, state, mcp_task) = MockMcp::start(None, true).await;
    let server = setup().await;
    let agent_id = create_agent(
        &server,
        "p5-unknown-retry",
        &format!("http://{addr}/mcp"),
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let session_id = create_session(&server, &agent_id, &env_id, Vec::new()).await;
    let input = json!({"text": "side-effect"});
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: input.clone(),
        },
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: input.clone(),
        },
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input,
        },
        MockReply::Text("retry confirmed".to_owned()),
    ]);
    let runtime = make_runtime_with_mcp_timeout(
        &server.store,
        &route,
        "p5-unknown-retry",
        30,
        Duration::from_millis(500),
    );
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("timeout step must park for confirmation")
    );

    let listing = events(&server, &session_id).await;
    let uses = mcp_uses(&listing);
    assert_eq!(uses.len(), 2, "{listing:?}");
    assert_eq!(uses[0]["evaluated_permission"], "allow", "{listing:?}");
    assert_eq!(uses[1]["evaluated_permission"], "ask", "{listing:?}");
    assert_eq!(uses[0]["input"], uses[1]["input"]);
    let results = mcp_results(&listing);
    assert_eq!(
        results.len(),
        1,
        "the repeated call must not execute before confirmation: {listing:?}"
    );
    assert_eq!(results[0]["is_error"], true, "{listing:?}");
    assert_eq!(
        results[0]["content"][0]["text"].as_str(),
        Some(UNKNOWN_TOOL_RESULT),
        "{listing:?}"
    );
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 1);
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("requires_action idle");
    assert_eq!(idle["stop_reason"]["type"], "requires_action", "{idle}");
    assert_eq!(idle["stop_reason"]["event_ids"][0], uses[1]["id"]);
    let retry_id = uses[1]["id"].as_str().expect("retry id").to_owned();

    send_event(
        &server,
        &session_id,
        json!({
            "type": "user.tool_confirmation",
            "tool_use_id": retry_id,
            "result": "allow"
        }),
    )
    .await;
    state.release();
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("confirmed retry must complete")
    );

    let listing = events(&server, &session_id).await;
    let uses = mcp_uses(&listing);
    assert_eq!(uses.len(), 3, "{listing:?}");
    assert_eq!(uses[2]["evaluated_permission"], "allow", "{listing:?}");
    let results = mcp_results(&listing);
    assert_eq!(results.len(), 3, "{listing:?}");
    assert_eq!(results[1]["mcp_tool_use_id"], retry_id.as_str());
    assert_eq!(results[1]["is_error"], false);
    assert_eq!(results[1]["content"][0]["text"], "mcp:side-effect");
    assert_eq!(results[2]["is_error"], false);
    assert_eq!(results[2]["content"][0]["text"], "mcp:side-effect");
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 3);
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "retry confirmed"
        }),
        "{listing:?}"
    );
    let idle = listing
        .iter()
        .rev()
        .find(|event| event["type"] == "session.status_idle")
        .expect("idle");
    assert_eq!(idle["stop_reason"]["type"], "end_turn", "{idle}");
    mcp_task.abort();
    server.stop().await;
}

#[tokio::test]
async fn authentication_failure_result_does_not_gate_same_input_retry() {
    let (addr, state, mcp_task) =
        MockMcp::start_with_call_status(Some("allowed-access"), 403).await;
    let server = setup().await;
    let mcp_url = format!("http://{addr}/mcp");
    let agent_id = create_agent(
        &server,
        "p5-auth-no-gate",
        &mcp_url,
        auto_ask_toolset("always_allow"),
    )
    .await;
    let env_id = create_environment(&server).await;
    let vault_id =
        create_vault_with_credential(&server, "p5-auth-no-gate-vault", "allowed-access", &mcp_url)
            .await;
    let session_id = create_session(&server, &agent_id, &env_id, vec![vault_id]).await;
    let input = json!({"text": "forbidden"});
    let route = MockRoute::new(vec![
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input: input.clone(),
        },
        MockReply::Tool {
            name: "docs_echo".to_owned(),
            input,
        },
        MockReply::Text("auth handled".to_owned()),
    ]);
    let runtime = make_runtime(&server.store, &route, "p5-auth-no-gate", 30);
    assert!(
        runtime
            .run_once(Some(&server.workspace_id))
            .await
            .expect("auth turn must complete")
    );

    let listing = events(&server, &session_id).await;
    let uses = mcp_uses(&listing);
    assert_eq!(uses.len(), 2, "{listing:?}");
    assert_eq!(uses[0]["evaluated_permission"], "allow", "{listing:?}");
    assert_eq!(
        uses[1]["evaluated_permission"], "allow",
        "an authentication failure is not outcome-unknown: {listing:?}"
    );
    let results = mcp_results(&listing);
    assert_eq!(results.len(), 2, "{listing:?}");
    for result in &results {
        assert_eq!(result["is_error"], true, "{result}");
        let text = result["content"][0]["text"].as_str().unwrap_or_default();
        assert!(
            text.contains("mcp_authentication_failed_error"),
            "an authentication failure keeps its typed error: {text}"
        );
        assert_ne!(text, UNKNOWN_TOOL_RESULT, "{text}");
    }
    assert_eq!(state.call_calls.load(Ordering::SeqCst), 2);
    assert!(
        listing.iter().any(|event| {
            event["type"] == "agent.message" && event["content"][0]["text"] == "auth handled"
        }),
        "{listing:?}"
    );
    mcp_task.abort();
    server.stop().await;
}
