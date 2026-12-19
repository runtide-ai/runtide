// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::print_stdout, clippy::unwrap_used)]

//! Simulates crashing after one local tool step, restoring the persisted event log, and resuming
//! without losing the tool result.
//!
//! Run with: `cargo run -p ma-harness --example durable_replay --features local-runner`

#[path = "local_runner_support/mod.rs"]
mod support;

use std::sync::Arc;

use async_trait::async_trait;
use ma_harness::local_runner::{
    AgentRunner, InMemoryHost, RunOutcome, ToolExecutionResult, ToolExecutor,
};
use ma_harness::provider::ToolCallOutput;
use ma_harness::{StoredEvent, stored_event};
use serde_json::{Value, json};

use support::{ScriptedReply, ScriptedRoute};

struct LocalReadTool;

#[async_trait]
impl ToolExecutor for LocalReadTool {
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult {
        match call.name.as_str() {
            "read" => ToolExecutionResult::success("persisted tool output"),
            other => ToolExecutionResult::error(format!("unsupported local tool: {other}")),
        }
    }
}

fn serialize_events(events: &[StoredEvent]) -> Value {
    Value::Array(
        events
            .iter()
            .map(|event| {
                json!({
                    "seq": event.seq,
                    "id": event.id,
                    "thread_id": event.thread_id,
                    "event_type": event.event_type,
                    "data": event.data,
                })
            })
            .collect(),
    )
}

fn restore_events(value: &Value) -> Vec<StoredEvent> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|event| {
            stored_event(
                event["seq"].as_i64().unwrap(),
                event["id"].as_str().unwrap().to_owned(),
                event["thread_id"].as_str().map(str::to_owned),
                event["event_type"].as_str().unwrap().to_owned(),
                event["data"].clone(),
            )
        })
        .collect()
}

#[tokio::main]
async fn main() {
    let snapshot = json!({
        "name": "durable-local",
        "model": "scripted-model",
        "system": "You are a helpful local agent.",
        "tools": [{"type": "agent_toolset_20260401"}]
    });

    // First process: one step produces a tool call and result, then stops as if it crashed.
    let first_route = Arc::new(ScriptedRoute::new(vec![ScriptedReply::tool(
        "read",
        json!({"file_path": "notes.txt"}),
    )]));
    let first_host = Arc::new(InMemoryHost::new(first_route));
    let first_runner =
        AgentRunner::new(Arc::clone(&first_host), Arc::new(LocalReadTool)).with_max_turns(1);
    let first = first_runner
        .run(snapshot.clone(), "thread_durable", "Read notes.txt")
        .await
        .unwrap();
    assert_eq!(first, RunOutcome::MaxTurnsExceeded);

    // Persist the canonical event log and restore it into a fresh host.
    let persisted = serialize_events(&first_host.events());
    let restored = restore_events(&persisted);

    // Second process: the scripted model sees the restored tool result and finishes.
    let second_route = Arc::new(ScriptedRoute::new(vec![ScriptedReply::text(
        "notes.txt contains persisted tool output",
    )]));
    let second_host = Arc::new(InMemoryHost::with_events(restored, second_route));
    let second_runner = AgentRunner::new(Arc::clone(&second_host), Arc::new(LocalReadTool));
    let outcome = second_runner
        .resume(snapshot, "thread_durable")
        .await
        .unwrap();
    println!("restored events: {}", second_host.events().len());
    println!("outcome: {outcome:?}");
    assert!(matches!(outcome, RunOutcome::Completed { .. }));
}
