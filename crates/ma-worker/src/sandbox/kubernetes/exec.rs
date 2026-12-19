// SPDX-License-Identifier: Apache-2.0

//! Pod exec timeout/cancellation orchestration and bash result formatting.

use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::watch;

use super::super::contract::{MAX_TOOL_TIMEOUT_MS, ToolExecution};
use super::super::tools::wait_for_stop;
use super::runtime::{PodExecChunk, PodExecProcess, PodExecSpec, PodRuntime, PodRuntimeError};

/// Result of one Pod exec after timeout/cancel handling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PodExecCompletion {
    /// Command exited with the given code.
    Exited(i32),
    /// Command exceeded its timeout; its process tree was killed.
    TimedOut,
    /// Execution was cancelled; its process tree was killed.
    Cancelled,
    /// The runtime failed while the command was running.
    Failed(String),
}

/// Bounded captured output plus completion outcome.
#[derive(Debug)]
pub(super) struct CapturedPodExec {
    /// Captured stdout prefix.
    pub stdout: Vec<u8>,
    /// Captured stderr prefix.
    pub stderr: Vec<u8>,
    /// Total stdout bytes produced.
    pub stdout_total: u64,
    /// Total stderr bytes produced.
    pub stderr_total: u64,
    /// Exit/timeout/cancel/failure outcome.
    pub completion: PodExecCompletion,
}

impl CapturedPodExec {
    /// Whether either stream exceeded the capture limit.
    pub(super) fn capture_truncated(&self, limit: usize) -> bool {
        self.stdout_total > limit as u64 || self.stderr_total > limit as u64
    }
}

#[derive(Default)]
struct Capture {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    stdout_total: u64,
    stderr_total: u64,
}

impl Capture {
    fn push(&mut self, chunk: PodExecChunk, limit: usize) {
        match chunk {
            PodExecChunk::Stdout(bytes) => {
                self.stdout_total = self.stdout_total.saturating_add(bytes.len() as u64);
                append_bounded(&mut self.stdout, &bytes, limit);
            }
            PodExecChunk::Stderr(bytes) => {
                self.stderr_total = self.stderr_total.saturating_add(bytes.len() as u64);
                append_bounded(&mut self.stderr, &bytes, limit);
            }
        }
    }
}

fn append_bounded(buffer: &mut Vec<u8>, chunk: &[u8], limit: usize) {
    if buffer.len() >= limit {
        return;
    }
    let remaining = limit - buffer.len();
    buffer.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
}

/// Runs one tool exec, killing only the in-Pod process tree on timeout/cancel.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_pod_exec(
    runtime: &dyn PodRuntime,
    spec: PodExecSpec,
    timeout_ms: u64,
    stop: &mut watch::Receiver<bool>,
    capture_limit: usize,
    cleanup_timeout: Duration,
) -> Result<CapturedPodExec, PodRuntimeError> {
    if *stop.borrow() {
        return Ok(CapturedPodExec {
            stdout: Vec::new(),
            stderr: Vec::new(),
            stdout_total: 0,
            stderr_total: 0,
            completion: PodExecCompletion::Cancelled,
        });
    }
    let PodExecProcess {
        mut output,
        mut exit,
    } = runtime.start_exec(&spec).await?;
    let deadline_at = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let deadline = tokio::time::sleep_until(deadline_at);
    tokio::pin!(deadline);
    let mut stop_wait = stop.clone();
    let mut capture = Capture::default();
    let mut output_open = true;
    let mut exit_code: Option<Result<i64, PodRuntimeError>> = None;
    let mut outcome: Option<PodExecCompletion> = None;
    loop {
        if exit_code.is_some() && !output_open {
            break;
        }
        tokio::select! {
            biased;
            chunk = output.next(), if output_open => {
                match chunk {
                    Some(Ok(chunk)) => capture.push(chunk, capture_limit),
                    Some(Err(error)) => {
                        outcome = Some(PodExecCompletion::Failed(error.to_string()));
                        break;
                    }
                    None => output_open = false,
                }
            }
            result = exit.as_mut(), if exit_code.is_none() => {
                exit_code = Some(result);
            }
            () = &mut deadline => {
                outcome = Some(PodExecCompletion::TimedOut);
                break;
            }
            () = wait_for_stop(&mut stop_wait) => {
                outcome = Some(PodExecCompletion::Cancelled);
                break;
            }
        }
    }
    let completion = outcome.unwrap_or_else(|| match exit_code {
        Some(Ok(code)) => PodExecCompletion::Exited(i32::try_from(code).unwrap_or(-1)),
        Some(Err(error)) => PodExecCompletion::Failed(error.to_string()),
        None => PodExecCompletion::Failed("exec ended without an exit status".to_owned()),
    });
    if matches!(
        completion,
        PodExecCompletion::TimedOut | PodExecCompletion::Cancelled
    ) {
        let kill = runtime.kill_exec(&spec.pod, &spec.pid_file, cleanup_timeout);
        let _ = tokio::time::timeout(cleanup_timeout, kill).await;
    }
    Ok(CapturedPodExec {
        stdout: capture.stdout,
        stderr: capture.stderr,
        stdout_total: capture.stdout_total,
        stderr_total: capture.stderr_total,
        completion,
    })
}

/// Normalizes a bash tool timeout against the configured default and maximum.
pub(super) fn bash_timeout_ms(
    default_timeout_ms: u64,
    input: &serde_json::Value,
) -> Result<u64, String> {
    let default_timeout_ms = default_timeout_ms.clamp(1, MAX_TOOL_TIMEOUT_MS);
    match input.get("timeout_ms") {
        None | Some(serde_json::Value::Null) => Ok(default_timeout_ms),
        Some(value) => match value.as_u64() {
            Some(0) => Ok(default_timeout_ms),
            Some(ms) => Ok(ms.clamp(1, MAX_TOOL_TIMEOUT_MS)),
            None => Err("timeout_ms must be an integer".to_owned()),
        },
    }
}

/// Formats one captured exec as a tool result.
pub(super) fn bash_result(
    completion: PodExecCompletion,
    text: String,
    timeout_ms: u64,
) -> ToolExecution {
    match completion {
        PodExecCompletion::Cancelled => ToolExecution::error(if text.is_empty() {
            "command cancelled".to_owned()
        } else {
            format!("command cancelled\n{text}")
        }),
        PodExecCompletion::TimedOut => ToolExecution::error(if text.is_empty() {
            format!("command timed out after {timeout_ms} ms")
        } else {
            format!("command timed out after {timeout_ms} ms\n{text}")
        }),
        PodExecCompletion::Exited(0) => ToolExecution::ok(text),
        PodExecCompletion::Exited(code) => ToolExecution::error(if text.is_empty() {
            format!("command failed with exit code {code}")
        } else {
            format!("{text}\nexit code {code}")
        }),
        PodExecCompletion::Failed(message) => ToolExecution::error(message),
    }
}

/// Joins captured stdout and stderr into the single text body the CLI path produces.
pub(super) fn combine_stream_text(stdout: &[u8], stderr: &[u8]) -> String {
    let mut text = String::new();
    if !stdout.is_empty() {
        text.push_str(&String::from_utf8_lossy(stdout));
    }
    if !stderr.is_empty() {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        text.push_str(&String::from_utf8_lossy(stderr));
    }
    text
}
