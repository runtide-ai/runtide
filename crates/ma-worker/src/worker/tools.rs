// SPDX-License-Identifier: Apache-2.0

//! Tool call state, execution, cancellation, and result post-processing.

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::sandbox::{Sandbox, ToolExecution};

use super::wait_for_true;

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

    /// Marks every currently known unsettled call as started without executing it.
    ///
    /// A worker that reclaims a work item replays the canonical log from the previous claim
    /// generation; calls left open there are settled as outcome-unknown by server recovery and
    /// must never be re-executed by the new claim.
    pub(super) fn suppress_unsettled(&mut self) {
        for id in &self.order {
            if !self.settled.contains(id) {
                self.started.insert(id.clone());
            }
        }
    }

    /// Returns whether any tool call is currently executable.
    pub(super) fn has_eligible(&self) -> bool {
        self.next_eligible().is_some()
    }

    /// Snapshots all currently executable tool calls and marks them started.
    ///
    /// Calls arriving while the execution unit is running remain unstarted and are scheduled in
    /// a later tail-requeued unit.
    pub(super) fn snapshot_eligible(&mut self) -> Vec<ToolUseCall> {
        let mut calls = Vec::new();
        while let Some(call) = self.next_eligible() {
            self.started.insert(call.id.clone());
            calls.push(call);
        }
        calls
    }
}

pub(super) async fn execute_tool_cancellable(
    sandbox: &dyn Sandbox,
    tool: &str,
    input: &Value,
    stop_rx: &mut watch::Receiver<bool>,
) -> Option<ToolExecution> {
    if *stop_rx.borrow() {
        return None;
    }
    let mut stop_wait = stop_rx.clone();
    tokio::select! {
        biased;
        execution = sandbox.execute(tool, input, stop_rx) => Some(execution),
        () = wait_for_true(&mut stop_wait) => None,
    }
}

/// Keeps a real tool execution result when stop cancels memory write-back.
///
/// While the work item is active, a memory sync failure is reported to the model alongside the
/// tool output. Once stop has been requested the worker must not rewrite the genuine result into
/// a memory error: the result is flushed best-effort and memory is reconciled by lifecycle
/// cleanup instead.
pub(super) fn preserve_execution_after_stop(
    execution: ToolExecution,
    sync: Result<(), String>,
    stopped: bool,
) -> ToolExecution {
    match sync {
        Ok(()) => execution,
        Err(_) if stopped => execution,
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

pub(super) fn normalize_tool_output(content: &str, limit: usize) -> String {
    const MARKER: &str = "\n[output truncated]";
    if content.is_empty() {
        return "(no output)".to_owned();
    }
    if content.len() <= limit {
        return content.to_owned();
    }
    if limit <= MARKER.len() {
        let mut end = limit;
        while end > 0 && !content.is_char_boundary(end) {
            end -= 1;
        }
        return content[..end].to_owned();
    }
    let mut end = limit - MARKER.len();
    while !content.is_char_boundary(end) && end > 0 {
        end -= 1;
    }
    format!("{}{MARKER}", &content[..end])
}

pub(super) fn tool_result_event_id(tool_use_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"ma-worker:user.tool_result:");
    hasher.update(tool_use_id.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("sevt_{}", &digest[..32])
}
