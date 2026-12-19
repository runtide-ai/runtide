// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::print_stdout, clippy::unwrap_used)]

//! Minimal pi-like local tool loop driven entirely in-process.
//!
//! Run with: `cargo run -p ma-harness --example pi_like_local --features local-runner`

#[path = "local_runner_support/mod.rs"]
mod support;

use std::sync::Arc;

use async_trait::async_trait;
use ma_harness::local_runner::{
    AgentRunner, InMemoryHost, RunOutcome, ToolExecutionResult, ToolExecutor,
};
use ma_harness::provider::ToolCallOutput;
use serde_json::json;

use support::{ScriptedReply, ScriptedRoute};

struct LocalReadTool;

#[async_trait]
impl ToolExecutor for LocalReadTool {
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult {
        match call.name.as_str() {
            "read" => ToolExecutionResult::success("hello from README.md"),
            other => ToolExecutionResult::error(format!("unsupported local tool: {other}")),
        }
    }
}

#[tokio::main]
async fn main() {
    let route = Arc::new(ScriptedRoute::new(vec![
        ScriptedReply::tool("read", json!({"file_path": "README.md"})),
        ScriptedReply::text("README.md says: hello from README.md"),
    ]));
    let host = Arc::new(InMemoryHost::new(route));
    let runner = AgentRunner::new(Arc::clone(&host), Arc::new(LocalReadTool));
    let snapshot = json!({
        "name": "local-pi",
        "model": "scripted-model",
        "system": "You are a helpful local agent.",
        "tools": [{"type": "agent_toolset_20260401"}]
    });
    let outcome = runner
        .run(snapshot, "thread_local", "Read README.md")
        .await
        .unwrap();
    println!("outcome: {outcome:?}");
    println!("events: {}", host.events().len());
    assert!(matches!(outcome, RunOutcome::Completed { .. }));
}
