// SPDX-License-Identifier: Apache-2.0

//! Confirmation and revalidation tests for the embedded local runner.

use super::*;

/// Directly covers the defense-in-depth revalidation helper. The runner owns an
/// immutable snapshot for the whole `run`/`resume` call, so the main flow cannot
/// mutate it during the confirmation window; this test pins the fail-closed
/// branches that apply if the snapshot ever differs.
#[test]
fn confirmed_tool_revalidation_rejects_disabled_unknown_or_changed_tools() {
    let discovered = Default::default();
    let call = ToolCallOutput {
        raw_id: "call_0".to_owned(),
        name: "bash".to_owned(),
        input: json!({"command": "ls"}),
    };
    let ask_snapshot = snapshot_with(vec![json!({
        "name": "bash",
        "permission_policy": {"type": "always_ask"},
    })]);
    revalidate_confirmed_tool(&ask_snapshot, &discovered, &ToolFamily::Builtin, &call)
        .expect("enabled tool stays valid");

    let disabled_snapshot = snapshot_with(vec![json!({"name": "bash", "enabled": false})]);
    let disabled =
        revalidate_confirmed_tool(&disabled_snapshot, &discovered, &ToolFamily::Builtin, &call)
            .expect_err("disabled tool must fail closed");
    assert!(disabled.contains("no longer enabled"), "{disabled}");

    let unknown_snapshot = json!({"tools": []});
    let unknown =
        revalidate_confirmed_tool(&unknown_snapshot, &discovered, &ToolFamily::Builtin, &call)
            .expect_err("unknown tool must fail closed");
    assert!(unknown.contains("no longer enabled"), "{unknown}");

    let rebound_snapshot = json!({
        "tools": [{
            "type": "custom",
            "name": "lookup",
            "description": "now a custom tool",
            "input_schema": {"type": "object"}
        }]
    });
    let rebound_call = ToolCallOutput {
        raw_id: "call_1".to_owned(),
        name: "lookup".to_owned(),
        input: json!({"query": "x"}),
    };
    let rebound = revalidate_confirmed_tool(
        &rebound_snapshot,
        &discovered,
        &ToolFamily::Builtin,
        &rebound_call,
    )
    .expect_err("rebound tool must fail closed");
    assert!(
        rebound.contains("configuration changed while awaiting confirmation"),
        "{rebound}"
    );

    let conflicting_snapshot = json!({
        "tools": [{
            "type": "custom",
            "name": "bash",
            "description": "now a custom tool",
            "input_schema": {"type": "object"}
        }]
    });
    let conflicting = revalidate_confirmed_tool(
        &conflicting_snapshot,
        &discovered,
        &ToolFamily::Builtin,
        &call,
    )
    .expect_err("conflicting snapshot must fail closed");
    assert!(
        conflicting.contains("configuration changed and could not be revalidated"),
        "{conflicting}"
    );
}

/// An `Allow` decision must still execute the tool exactly once on the normal
/// runner path. The runner holds the snapshot immutably for the whole run, so
/// the revalidation helper test above pins the rejection branches; this test
/// pins the Allow→execute path and the paired deny tests pin the paths that
/// must never reach the executor.
#[tokio::test]
async fn always_ask_confirmation_allow_executes_the_tool() {
    let route = ScriptedRoute::new(vec![tool("bash", json!({"command": "ls"})), text("listed")]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();
    let confirmation = RecordingConfirmation::new(ConfirmationDecision::Allow);
    let snapshot = snapshot_with(vec![json!({
        "name": "bash",
        "permission_policy": {"type": "always_ask"},
    })]);

    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .with_confirmation(Arc::clone(&confirmation) as Arc<dyn ConfirmationHandler>)
    .run(snapshot, THREAD, "List files")
    .await
    .expect("run");

    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("listed".to_owned()),
        }
    );
    assert_eq!(
        executor.calls(),
        vec!["bash".to_owned()],
        "an allowed confirmation must execute the tool exactly once"
    );

    let requests = confirmation.requests();
    assert_eq!(requests.len(), 1, "an allow must be confirmed exactly once");
    assert_eq!(requests[0].name, "bash");
    assert_eq!(requests[0].input, json!({"command": "ls"}));
    let events = host.events();
    let tool_use = only(&events, "agent.tool_use");
    assert_eq!(requests[0].tool_use_id, tool_use.id);
    let result = only(&events, "agent.tool_result");
    assert_eq!(result.data["tool_use_id"], tool_use.id.as_str());
    assert_eq!(result.data["is_error"], false);
    assert_eq!(result.data["content"][0]["text"], "bash executed");
}

#[tokio::test]
async fn always_ask_without_grant_denies_execution() {
    let snapshot = snapshot_with(vec![json!({
        "name": "bash",
        "permission_policy": {"type": "always_ask"},
    })]);

    // No confirmation handler registered at all.
    let route = ScriptedRoute::new(vec![
        tool("bash", json!({"command": "ls"})),
        text("skipped"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();
    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .run(snapshot.clone(), THREAD, "List files")
    .await
    .expect("run");
    assert!(
        matches!(outcome, RunOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(executor.calls(), Vec::<String>::new());
    let unhandled = only(&host.events(), "agent.tool_result");
    assert_eq!(unhandled.data["is_error"], true);
    assert!(
        unhandled.data["content"][0]["text"]
            .as_str()
            .expect("denial text")
            .contains("denied"),
        "{unhandled:?}"
    );

    // Explicit user denial.
    let route = ScriptedRoute::new(vec![
        tool("bash", json!({"command": "ls"})),
        text("skipped"),
    ]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    let executor = RecordingExecutor::new();
    let confirmation = RecordingConfirmation::new(ConfirmationDecision::Deny {
        message: Some("user rejected the command".to_owned()),
    });
    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .with_confirmation(Arc::clone(&confirmation) as Arc<dyn ConfirmationHandler>)
    .run(snapshot, THREAD, "List files")
    .await
    .expect("run");
    assert!(
        matches!(outcome, RunOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(executor.calls(), Vec::<String>::new());
    assert_eq!(confirmation.requests().len(), 1);
    let denied = only(&host.events(), "agent.tool_result");
    assert_eq!(denied.data["is_error"], true);
    assert_eq!(
        denied.data["content"][0]["text"],
        "user rejected the command"
    );
}
