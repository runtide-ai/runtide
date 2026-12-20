// SPDX-License-Identifier: Apache-2.0

//! Tool call state, execution, cancellation, and result post-processing.

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::resources::HydratedResources;
use crate::sandbox::{Sandbox, ToolExecution};

use super::sse::ToolDrive;
use super::{Worker, wait_for_true};

#[derive(Debug, Clone)]
pub(super) struct ToolUseCall {
    pub(super) id: String,
    pub(super) name: String,
    pub(super) input: Value,
    pub(super) evaluated_permission: Option<String>,
    pub(super) session_thread_id: Option<String>,
}

pub(super) fn is_worker_tool(name: &str) -> bool {
    matches!(name, "bash" | "read" | "write" | "edit" | "glob" | "grep")
}

#[derive(Debug, Default)]
pub(super) struct SessionToolState {
    pub(super) order: Vec<String>,
    pub(super) calls: HashMap<String, ToolUseCall>,
    pub(super) settled: HashSet<String>,
    pub(super) started: HashSet<String>,
    pub(super) confirmations: HashMap<String, bool>,
}

impl SessionToolState {
    pub(super) fn apply(&mut self, event: &Value) -> bool {
        let Some(event_type) = event.get("type").and_then(Value::as_str) else {
            return false;
        };
        match event_type {
            "agent.tool_use" => {
                let Some(id) = event.get("id").and_then(Value::as_str) else {
                    return false;
                };
                let Some(name) = event.get("name").and_then(Value::as_str) else {
                    return false;
                };
                if self.calls.contains_key(id) || !is_worker_tool(name) {
                    return false;
                }
                let input = event
                    .get("input")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!({}));
                let evaluated_permission = event
                    .get("evaluated_permission")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let session_thread_id = event
                    .get("session_thread_id")
                    .and_then(Value::as_str)
                    .filter(|tid| !tid.is_empty())
                    .map(str::to_owned);
                self.order.push(id.to_owned());
                self.calls.insert(
                    id.to_owned(),
                    ToolUseCall {
                        id: id.to_owned(),
                        name: name.to_owned(),
                        input,
                        evaluated_permission,
                        session_thread_id,
                    },
                );
                false
            }
            "user.tool_result" | "agent.tool_result" => {
                if let Some(id) = event.get("tool_use_id").and_then(Value::as_str) {
                    self.settled.insert(id.to_owned());
                }
                false
            }
            "user.tool_confirmation" => {
                if let (Some(id), Some(result)) = (
                    event.get("tool_use_id").and_then(Value::as_str),
                    event.get("result").and_then(Value::as_str),
                ) {
                    self.confirmations.insert(id.to_owned(), result == "allow");
                }
                false
            }
            "session.status_terminated" => true,
            _ => false,
        }
    }

    pub(super) fn next_eligible(&self) -> Option<ToolUseCall> {
        // An unconfirmed `ask` blocks only subsequent calls belonging to the same thread so
        // concurrent subagent threads (and the primary thread) never suffer head-of-line blocking.
        let mut blocked_threads: HashSet<Option<&str>> = HashSet::new();
        for id in &self.order {
            if self.settled.contains(id) || self.started.contains(id) {
                continue;
            }
            let call = self.calls.get(id)?;
            let thread_key = call.session_thread_id.as_deref();
            if blocked_threads.contains(&thread_key) {
                continue;
            }
            match call.evaluated_permission.as_deref() {
                Some("allow") => return Some(call.clone()),
                Some("ask") => match self.confirmations.get(id) {
                    Some(true) => return Some(call.clone()),
                    Some(false) => continue,
                    None => {
                        blocked_threads.insert(thread_key);
                    }
                },
                None | Some(_) => {
                    blocked_threads.insert(thread_key);
                }
            }
        }
        None
    }
}

impl Worker {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn drive_tools(
        &self,
        client: &WorkerClient,
        work: &WorkItem,
        sandbox: &dyn Sandbox,
        state: &mut SessionToolState,
        hydrated: &mut HydratedResources,
        stop_rx: &mut watch::Receiver<bool>,
        stop_tx: &watch::Sender<bool>,
    ) -> Result<ToolDrive, WorkerError> {
        loop {
            if *stop_rx.borrow() {
                return Ok(ToolDrive::Continue);
            }
            let Some(call) = state.next_eligible() else {
                return Ok(ToolDrive::Continue);
            };
            state.started.insert(call.id.clone());
            let execution = match hydrated.check_tool(&call.name, &call.input) {
                Err(message) => ToolExecution::error(message),
                Ok(()) => {
                    let Some(execution) =
                        execute_tool_cancellable(sandbox, &call.name, &call.input, stop_rx).await
                    else {
                        return Ok(ToolDrive::Continue);
                    };
                    match hydrated
                        .sync_memory(client, work, sandbox, Some(&*stop_rx), false)
                        .await
                    {
                        Ok(()) => execution,
                        Err(message) => ToolExecution {
                            content: if execution.content.is_empty() {
                                format!("Memory sync failed: {message}")
                            } else {
                                format!("{}\nMemory sync failed: {message}", execution.content)
                            },
                            is_error: true,
                        },
                    }
                }
            };
            if *stop_rx.borrow() {
                return Ok(ToolDrive::Continue);
            }
            if matches!(
                self.post_result_with_retry(client, work, &call, &execution, stop_rx, stop_tx)
                    .await?,
                ToolDrive::Fatal
            ) {
                return Ok(ToolDrive::Fatal);
            }
            state.settled.insert(call.id);
        }
    }
}

pub(super) async fn execute_tool_cancellable(
    sandbox: &dyn Sandbox,
    tool: &str,
    input: &Value,
    stop_rx: &mut watch::Receiver<bool>,
) -> Option<ToolExecution> {
    let mut stop_wait = stop_rx.clone();
    tokio::select! {
        () = wait_for_true(&mut stop_wait) => None,
        execution = sandbox.execute(tool, input, stop_rx) => Some(execution),
    }
}

pub(super) fn normalize_tool_output(content: &str, limit: usize) -> String {
    if content.is_empty() {
        return "(no output)".to_owned();
    }
    if content.len() <= limit {
        return content.to_owned();
    }
    let mut end = limit.max(1);
    while !content.is_char_boundary(end) && end > 0 {
        end -= 1;
    }
    format!("{}\n[output truncated]", &content[..end])
}

pub(super) fn tool_result_event_id(tool_use_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"ma-worker:user.tool_result:");
    hasher.update(tool_use_id.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("sevt_{}", &digest[..32])
}
