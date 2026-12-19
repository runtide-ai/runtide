// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::print_stdout, clippy::unwrap_used)]

//! Demonstrates an `always_ask` tool call pausing for human approval before execution.
//!
//! Run with: `cargo run -p ma-harness --example hitl_confirmation --features local-runner`

#[path = "local_runner_support/mod.rs"]
mod support;

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ma_harness::local_runner::{
    AgentRunner, ConfirmationDecision, ConfirmationHandler, InMemoryHost, RunOutcome,
    ToolConfirmationRequest, ToolExecutionResult, ToolExecutor,
};
use ma_harness::provider::ToolCallOutput;
use serde_json::json;
use tokio::sync::mpsc;

use support::{ScriptedReply, ScriptedRoute};

struct LocalBashTool;

#[async_trait]
impl ToolExecutor for LocalBashTool {
    async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult {
        match call.name.as_str() {
            "bash" => ToolExecutionResult::success("approved command executed"),
            other => ToolExecutionResult::error(format!("unsupported local tool: {other}")),
        }
    }
}

struct OperatorChannel {
    requests: mpsc::UnboundedSender<ToolConfirmationRequest>,
    decisions: Mutex<Option<mpsc::UnboundedReceiver<ConfirmationDecision>>>,
}

#[async_trait]
impl ConfirmationHandler for OperatorChannel {
    async fn confirm(&self, request: &ToolConfirmationRequest) -> ConfirmationDecision {
        let _ = self.requests.send(request.clone());
        let receiver = self.decisions.lock().unwrap().take();
        match receiver {
            Some(mut receiver) => receiver.recv().await.unwrap_or(ConfirmationDecision::Deny {
                message: Some("operator disconnected".to_owned()),
            }),
            None => ConfirmationDecision::Deny {
                message: Some("operator channel already consumed".to_owned()),
            },
        }
    }
}

#[tokio::main]
async fn main() {
    let route = Arc::new(ScriptedRoute::new(vec![
        ScriptedReply::tool("bash", json!({"command": "echo approved"})),
        ScriptedReply::text("Approved command finished."),
    ]));
    let host = Arc::new(InMemoryHost::new(route));
    let (requests_tx, mut requests_rx) = mpsc::unbounded_channel();
    let (decision_tx, decision_rx) = mpsc::unbounded_channel();
    let operator = Arc::new(OperatorChannel {
        requests: requests_tx,
        decisions: Mutex::new(Some(decision_rx)),
    });
    let approval_task = tokio::spawn(async move {
        if let Some(request) = requests_rx.recv().await {
            println!(
                "operator received approval request for {} {}",
                request.name, request.input
            );
            let _ = decision_tx.send(ConfirmationDecision::Allow);
        }
    });
    let snapshot = json!({
        "name": "hitl-local",
        "model": "scripted-model",
        "system": "You are a helpful local agent.",
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "bash", "permission_policy": {"type": "always_ask"}}]
        }]
    });
    let runner =
        AgentRunner::new(Arc::clone(&host), Arc::new(LocalBashTool)).with_confirmation(operator);
    let outcome = runner
        .run(snapshot, "thread_hitl", "Run echo approved")
        .await
        .unwrap();
    approval_task.await.unwrap();
    println!("outcome: {outcome:?}");
    assert!(matches!(outcome, RunOutcome::Completed { .. }));
}
