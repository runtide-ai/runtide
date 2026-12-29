// SPDX-License-Identifier: Apache-2.0

//! Orphan tool-call settlement tests for the embedded local runner.

use super::*;

use crate::events;
use crate::local_runner::recovery::{ORPHANED_TOOL_RESULT, settle_orphan_tool_uses};
use crate::model::{Message, ToolResultValue};

const TS: &str = "2026-01-01T00:00:00Z";

#[test]
fn settle_orphan_tool_uses_appends_family_error_results_once() {
    let route = scripted_route(Vec::new());
    let host = InMemoryHost::new(route as Arc<dyn ModelProviderRoute>);
    let builtin = host.append_draft(events::agent_tool_use(
        "read",
        &json!({"file_path": "notes.txt"}),
        Some("allow"),
        TS,
    ));
    let custom = host.append_draft(events::agent_custom_tool_use(
        "lookup",
        &json!({"query": "x"}),
        TS,
    ));
    let mcp = host.append_draft(events::agent_mcp_tool_use(
        "search",
        "docs",
        &json!({"q": "y"}),
        Some("allow"),
        TS,
    ));
    let settled_use = host.append_draft(events::agent_tool_use(
        "bash",
        &json!({"command": "ls"}),
        Some("allow"),
        TS,
    ));
    let existing = host.append_draft(events::agent_tool_result(
        &settled_use.id,
        "existing ok",
        false,
        TS,
    ));
    let mut foreign = events::agent_tool_use(
        "read",
        &json!({"file_path": "other.txt"}),
        Some("allow"),
        TS,
    );
    foreign.thread_id = Some("other_thread".to_owned());
    let foreign = host.append_draft(foreign);

    assert_eq!(
        settle_orphan_tool_uses(&host, THREAD),
        3,
        "only the three matching-thread orphaned calls settle"
    );
    let events = host.events();
    assert_eq!(events.len(), 9);

    let existing_after = events
        .iter()
        .find(|event| event.id == existing.id)
        .expect("existing result");
    assert_eq!(existing_after.data["tool_use_id"], settled_use.id);
    assert_eq!(existing_after.data["is_error"], false);
    assert_eq!(existing_after.data["content"][0]["text"], "existing ok");

    let builtin_result = &events[6];
    assert_eq!(builtin_result.event_type, "agent.tool_result");
    assert_eq!(builtin_result.data["tool_use_id"], builtin.id);
    assert_eq!(builtin_result.data["is_error"], true);
    assert_eq!(
        builtin_result.data["content"][0]["text"],
        ORPHANED_TOOL_RESULT
    );

    let custom_result = &events[7];
    assert_eq!(custom_result.event_type, "user.custom_tool_result");
    assert_eq!(custom_result.data["custom_tool_use_id"], custom.id);
    assert_eq!(custom_result.data["is_error"], true);
    assert_eq!(
        custom_result.data["content"][0]["text"],
        ORPHANED_TOOL_RESULT
    );

    let mcp_result = &events[8];
    assert_eq!(mcp_result.event_type, "agent.mcp_tool_result");
    assert_eq!(mcp_result.data["mcp_tool_use_id"], mcp.id);
    assert_eq!(mcp_result.data["is_error"], true);
    assert_eq!(mcp_result.data["content"][0]["text"], ORPHANED_TOOL_RESULT);
    assert_eq!(count_type(&events, "agent.tool_result"), 2);
    assert_eq!(count_type(&events, "user.custom_tool_result"), 1);
    assert_eq!(count_type(&events, "agent.mcp_tool_result"), 1);
    let result_ids: Vec<&str> = events
        .iter()
        .filter_map(|event| match event.event_type.as_str() {
            "agent.tool_result" => event.data["tool_use_id"].as_str(),
            "agent.mcp_tool_result" => event.data["mcp_tool_use_id"].as_str(),
            "user.custom_tool_result" => event.data["custom_tool_use_id"].as_str(),
            _ => None,
        })
        .collect();
    assert!(
        !result_ids.contains(&foreign.id.as_str()),
        "foreign-thread tool use must stay untouched"
    );

    assert_eq!(settle_orphan_tool_uses(&host, THREAD), 0);
    assert_eq!(host.events().len(), 9, "settlement is idempotent");
}

#[test]
fn partial_results_settle_only_missing_calls() {
    let route = scripted_route(Vec::new());
    let host = InMemoryHost::new(route as Arc<dyn ModelProviderRoute>);
    let first = host.append_draft(events::agent_tool_use(
        "read",
        &json!({"file_path": "a"}),
        Some("allow"),
        TS,
    ));
    let second = host.append_draft(events::agent_tool_use(
        "read",
        &json!({"file_path": "b"}),
        Some("allow"),
        TS,
    ));
    let existing = host.append_draft(events::agent_tool_result(
        &first.id,
        "first result",
        false,
        TS,
    ));

    assert_eq!(settle_orphan_tool_uses(&host, THREAD), 1);
    let events = host.events();
    assert_eq!(events.len(), 4);
    let existing_after = events
        .iter()
        .find(|event| event.id == existing.id)
        .expect("existing result");
    assert_eq!(existing_after.data["tool_use_id"], first.id);
    assert_eq!(existing_after.data["is_error"], false);
    assert_eq!(existing_after.data["content"][0]["text"], "first result");

    let appended = &events[3];
    assert_eq!(appended.event_type, "agent.tool_result");
    assert_eq!(appended.data["tool_use_id"], second.id);
    assert_eq!(appended.data["is_error"], true);
    assert_eq!(appended.data["content"][0]["text"], ORPHANED_TOOL_RESULT);
    assert_eq!(count_type(&events, "agent.tool_result"), 2);
}

#[tokio::test]
async fn resume_settles_crashed_tool_call_without_rerunning_it() {
    let route = scripted_route(vec![text("recovered after orphan tool")]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    host.append_draft(events::user_message(&["Read notes.txt".to_owned()], TS));
    host.append_draft(events::status_running(TS));
    let start = host.append_draft(events::model_request_start(TS));
    let tool_use = host.append_draft(events::agent_tool_use(
        "read",
        &json!({"file_path": "notes.txt"}),
        Some("allow"),
        TS,
    ));
    host.append_draft(events::model_request_end(
        &start.id,
        false,
        &json!({
            "input_tokens": 20,
            "output_tokens": 5,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        }),
        TS,
    ));
    let crashed = host.events();
    assert_eq!(count_type(&crashed, "agent.tool_use"), 1);
    assert_eq!(count_type(&crashed, "agent.tool_result"), 0);

    let executor = RecordingExecutor::new();
    let runner = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    );
    let outcome = runner
        .resume(snapshot_with(Vec::new()), THREAD)
        .await
        .expect("resume");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("recovered after orphan tool".to_owned()),
        }
    );
    assert_eq!(
        executor.calls(),
        Vec::<String>::new(),
        "an orphaned tool call must never be re-run"
    );
    assert_eq!(route.calls(), 1);

    let events = host.events();
    assert_eq!(count_type(&events, "agent.tool_result"), 1);
    let recovered = events
        .iter()
        .find(|event| event.event_type == "agent.tool_result")
        .expect("recovered tool result");
    assert_eq!(recovered.id, events[crashed.len()].id);
    assert_eq!(recovered.data["tool_use_id"], tool_use.id);
    assert_eq!(recovered.data["is_error"], true);
    let text = recovered.data["content"][0]["text"]
        .as_str()
        .expect("error text");
    assert!(text.contains("outcome unknown"), "{text}");
    assert!(text.contains("explicit authorization"), "{text}");

    let requests = route.requests();
    assert_eq!(requests.len(), 1);
    let tool_message = requests[0]
        .messages
        .iter()
        .find_map(|message| match message {
            Message::Tool(tool) => Some(tool),
            _ => None,
        })
        .expect("recovered tool result in model request");
    assert_eq!(tool_message.content.len(), 1);
    assert_eq!(tool_message.content[0].id, tool_use.id);
    assert_eq!(tool_message.content[0].name, "read");
    assert_eq!(
        tool_message.content[0].value,
        ToolResultValue::error(ORPHANED_TOOL_RESULT)
    );
    let debug = format!("{:?}", requests[0].messages);
    assert!(debug.contains("outcome unknown"), "{debug}");
    assert!(!debug.contains("MissingToolResult"), "{debug}");

    assert_eq!(settle_orphan_tool_uses(&host, THREAD), 0);
    assert_eq!(count_type(&host.events(), "agent.tool_result"), 1);
}

#[tokio::test]
async fn resume_closes_a_dangling_model_request_span_before_projection() {
    let route = scripted_route(vec![text("after crash"), text("second answer")]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    host.append_draft(events::user_message(&["first question".to_owned()], TS));
    host.append_draft(events::status_running(TS));
    let dangling = host.append_draft(events::model_request_start(TS));
    let persisted = host.events();

    let restored = Arc::new(InMemoryHost::with_events(
        persisted.as_ref().clone(),
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>,
    ));
    let executor = RecordingExecutor::new();
    let runner = AgentRunner::new(
        Arc::clone(&restored),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    );
    let snapshot = snapshot_with(Vec::new());
    let outcome = runner
        .resume(snapshot.clone(), THREAD)
        .await
        .expect("resume");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("after crash".to_owned()),
        }
    );
    let events = restored.events();
    assert_eq!(events[persisted.len()].event_type, "span.model_request_end");
    let closed = &events[persisted.len()];
    assert_eq!(closed.data["model_request_start_id"], dangling.id.as_str());
    assert_eq!(closed.data["is_error"], true);
    assert_eq!(closed.data["model_usage"]["input_tokens"], 0);

    let first_request = &route.requests()[0];
    assert_eq!(
        first_request.messages.len(),
        1,
        "pre-crash user message projects separately, not merged into a dangling span: {:?}",
        first_request.messages
    );
    assert!(matches!(&first_request.messages[0], Message::User(_)));

    let outcome = runner
        .run(snapshot, THREAD, "second question")
        .await
        .expect("second run");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("second answer".to_owned()),
        }
    );
    let requests = route.requests();
    assert_eq!(requests.len(), 2);
    let messages = &requests[1].messages;
    assert_eq!(messages.len(), 3, "{messages:?}");
    assert!(matches!(&messages[0], Message::User(_)));
    assert!(matches!(&messages[1], Message::Assistant(_)));
    assert!(matches!(&messages[2], Message::User(_)));
    let debug = format!("{messages:?}");
    for expected in ["first question", "after crash", "second question"] {
        assert!(debug.contains(expected), "missing {expected}: {debug}");
    }
    let restored_events = restored.events();
    assert_eq!(
        restored_events
            .iter()
            .filter(|event| {
                event.event_type == "span.model_request_end"
                    && event.data["model_request_start_id"] == dangling.id.as_str()
            })
            .count(),
        1,
        "dangling span settlement is idempotent across runs"
    );
}

#[tokio::test]
async fn resume_settles_crashed_custom_tool_call_without_rerunning_it() {
    let route = scripted_route(vec![text("recovered after orphan custom tool")]);
    let host = Arc::new(InMemoryHost::new(
        Arc::clone(&route) as Arc<dyn ModelProviderRoute>
    ));
    host.append_draft(events::user_message(&["Lookup the record".to_owned()], TS));
    host.append_draft(events::status_running(TS));
    let start = host.append_draft(events::model_request_start(TS));
    let tool_use = host.append_draft(events::agent_custom_tool_use(
        "lookup",
        &json!({"query": "record"}),
        TS,
    ));
    host.append_draft(events::model_request_end(
        &start.id,
        false,
        &json!({
            "input_tokens": 20,
            "output_tokens": 5,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 0,
        }),
        TS,
    ));

    let executor = RecordingExecutor::new();
    let snapshot = json!({
        "name": "local-agent",
        "model": "scripted-model",
        "system": "You are a local agent.",
        "tools": [{
            "type": "custom",
            "name": "lookup",
            "description": "Lookup a record",
            "input_schema": {"type": "object"},
        }],
    });
    let outcome = AgentRunner::new(
        Arc::clone(&host),
        Arc::clone(&executor) as Arc<dyn ToolExecutor>,
    )
    .resume(snapshot, THREAD)
    .await
    .expect("resume custom");
    assert_eq!(
        outcome,
        RunOutcome::Completed {
            final_message: Some("recovered after orphan custom tool".to_owned()),
        }
    );
    assert!(
        executor.calls().is_empty(),
        "an orphaned custom tool call must never be re-run"
    );

    let events = host.events();
    let recovered = events
        .iter()
        .find(|event| event.event_type == "user.custom_tool_result")
        .expect("recovered custom result");
    assert_eq!(recovered.data["custom_tool_use_id"], tool_use.id);
    assert_eq!(recovered.data["is_error"], true);
    assert_eq!(recovered.data["content"][0]["text"], ORPHANED_TOOL_RESULT);

    let requests = route.requests();
    assert_eq!(requests.len(), 1);
    let tool_message = requests[0]
        .messages
        .iter()
        .find_map(|message| match message {
            Message::Tool(tool) => Some(tool),
            _ => None,
        })
        .expect("recovered custom result in model request");
    assert_eq!(tool_message.content.len(), 1);
    assert_eq!(tool_message.content[0].id, tool_use.id);
    assert_eq!(tool_message.content[0].name, "lookup");
    assert_eq!(
        tool_message.content[0].value,
        ToolResultValue::error(ORPHANED_TOOL_RESULT)
    );
}
