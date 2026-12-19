// SPDX-License-Identifier: Apache-2.0

//! Bash timeout normalization and result formatting for the container sandbox.

use serde_json::Value;

use super::super::contract::{MAX_TOOL_TIMEOUT_MS, ToolExecution};
use super::ContainerSandboxOptions;
use super::backend;

pub(super) fn bash_timeout_ms(
    options: &ContainerSandboxOptions,
    input: &Value,
) -> Result<u64, String> {
    let default_timeout_ms = options.local.bash_timeout_ms.clamp(1, MAX_TOOL_TIMEOUT_MS);
    match input.get("timeout_ms") {
        None | Some(Value::Null) => Ok(default_timeout_ms),
        Some(value) => match value.as_u64() {
            Some(0) => Ok(default_timeout_ms),
            Some(ms) => Ok(ms.clamp(1, MAX_TOOL_TIMEOUT_MS)),
            None => Err("timeout_ms must be an integer".to_owned()),
        },
    }
}

pub(super) fn bash_result(
    completion: backend::ExecCompletion,
    text: String,
    timeout_ms: u64,
) -> ToolExecution {
    match completion {
        backend::ExecCompletion::Cancelled => ToolExecution::error(if text.is_empty() {
            "command cancelled".to_owned()
        } else {
            format!("command cancelled\n{text}")
        }),
        backend::ExecCompletion::TimedOut => ToolExecution::error(if text.is_empty() {
            format!("command timed out after {timeout_ms} ms")
        } else {
            format!("command timed out after {timeout_ms} ms\n{text}")
        }),
        backend::ExecCompletion::Exited(0) => ToolExecution::ok(text),
        backend::ExecCompletion::Exited(code) => ToolExecution::error(if text.is_empty() {
            format!("command failed with exit code {code}")
        } else {
            format!("{text}\nexit code {code}")
        }),
        backend::ExecCompletion::Failed(message) => ToolExecution::error(message),
    }
}
