// SPDX-License-Identifier: Apache-2.0

//! Shared bounded stdio helpers, child spawn, and open wrapper for ACP transports.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use super::{
    AbortOnDrop, AcpOpenRequest, AcpStepStream, AcpTransport, AcpTransportError, StdioAcpConfig,
    trim_line,
};
use crate::acp::protocol::{
    JsonRpcFrame, MAX_STEP_FRAME_BYTES, RequestId, decode_frame, encode_line,
};

pub(super) const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const MAX_STDIO_STDERR_BYTES: usize = 8 * 1024;
pub(crate) const MAX_STDIO_FRAME_BYTES: usize = MAX_STEP_FRAME_BYTES;

/// Collects non-empty configured environment values so stderr diagnostics can redact them.
pub(super) fn env_values(env: &BTreeMap<String, String>) -> Vec<String> {
    env.values()
        .filter(|value| !value.is_empty())
        .cloned()
        .collect()
}

/// Spawned ACP child process with its pipes, bounded stderr capture, and stderr task.
pub(super) struct SpawnedAcpChild {
    pub(super) child: Child,
    pub(super) stdin: ChildStdin,
    pub(super) stdout: ChildStdout,
    pub(super) stderr: Arc<Mutex<String>>,
    pub(super) stderr_task: AbortOnDrop,
    pub(super) env_values: Vec<String>,
}

/// Spawns one ACP child process with an explicit environment and piped stdio.
pub(super) fn spawn_acp_child(
    config: &StdioAcpConfig,
) -> Result<SpawnedAcpChild, AcpTransportError> {
    let mut command = Command::new(&config.command);
    command
        .args(&config.args)
        .current_dir(&config.cwd)
        .env_clear()
        .envs(&config.env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|error| {
        AcpTransportError::retryable(format!("failed to spawn ACP subprocess: {error}"))
    })?;
    let Some(stdin) = child.stdin.take() else {
        return Err(AcpTransportError::terminal(
            "ACP subprocess did not expose stdin",
        ));
    };
    let Some(stdout) = child.stdout.take() else {
        return Err(AcpTransportError::terminal(
            "ACP subprocess did not expose stdout",
        ));
    };
    let Some(stderr) = child.stderr.take() else {
        return Err(AcpTransportError::terminal(
            "ACP subprocess did not expose stderr",
        ));
    };
    let stderr_text = Arc::new(Mutex::new(String::new()));
    let stderr_capture = Arc::clone(&stderr_text);
    let stderr_task = AbortOnDrop(tokio::spawn(async move {
        collect_stderr(stderr, stderr_capture).await;
    }));
    Ok(SpawnedAcpChild {
        child,
        stdin,
        stdout,
        stderr: stderr_text,
        stderr_task,
        env_values: env_values(&config.env),
    })
}

/// Opens a session and starts its prompt turn under one shared timeout.
pub(super) async fn open_via_session<T: AcpTransport + ?Sized>(
    transport: &T,
    request: AcpOpenRequest,
    timeout: Duration,
) -> Result<Box<dyn AcpStepStream>, AcpTransportError> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut stream = transport.open_session(request, timeout).await?;
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if let Err(error) = stream.start_prompt(remaining).await {
        let _ = stream.close().await;
        return Err(error);
    }
    Ok(stream)
}

/// Renders a bounded, secret-redacted stderr suffix for transport diagnostics.
pub(super) fn stderr_suffix(stderr: &Mutex<String>, env_values: &[String]) -> String {
    let text = match stderr.lock() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };
    let mut text = text;
    for value in env_values {
        if !value.is_empty() {
            text = text.replace(value, "[redacted]");
        }
    }
    let trimmed = text.trim();
    if trimmed.is_empty() {
        String::new()
    } else {
        format!(": {trimmed}")
    }
}

/// Writes one newline-terminated JSON-RPC frame to a child stdin pipe.
pub(super) async fn write_line(
    stdin: &mut ChildStdin,
    frame: &JsonRpcFrame,
) -> Result<(), AcpTransportError> {
    let encoded =
        encode_line(frame, MAX_STEP_FRAME_BYTES).map_err(AcpTransportError::from_protocol)?;
    stdin.write_all(&encoded).await.map_err(|error| {
        AcpTransportError::retryable(format!("failed to write ACP subprocess stdin: {error}"))
    })?;
    stdin.flush().await.map_err(|error| {
        AcpTransportError::retryable(format!("failed to flush ACP subprocess stdin: {error}"))
    })
}

/// Decodes one line frame with the bounded 4 MiB stdio limit.
pub(crate) fn decode_line(line: &[u8]) -> Result<JsonRpcFrame, AcpTransportError> {
    decode_frame(trim_line(line), MAX_STEP_FRAME_BYTES).map_err(AcpTransportError::from_protocol)
}

/// Kills and reaps a child subprocess and aborts its stderr task.
pub(super) async fn shutdown_child(
    child: &mut Child,
    stdin: Option<ChildStdin>,
    task: AbortOnDrop,
) {
    drop(stdin);
    let _ = child.kill().await;
    let _ = child.wait().await;
    task.abort();
}

/// Continuously drains child stderr into a bounded buffer.
pub(super) async fn collect_stderr(
    stderr: tokio::process::ChildStderr,
    output: Arc<Mutex<String>>,
) {
    let mut reader = BufReader::new(stderr);
    loop {
        let chunk = match reader.fill_buf().await {
            Ok([]) => break,
            Ok(chunk) => chunk,
            Err(_) => break,
        };
        let consumed = chunk.len();
        let mut guard = match output.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let remaining = MAX_STDIO_STDERR_BYTES.saturating_sub(guard.len());
        if remaining > 0 {
            let take = chunk.len().min(remaining);
            guard.push_str(&String::from_utf8_lossy(&chunk[..take]));
        }
        drop(guard);
        reader.consume(consumed);
    }
}

/// Reads one bounded newline-terminated frame from an async buffered reader, preserving
/// partially-read bytes in `line` across cancellation. Callers clear `line` after consuming the
/// returned frame.
pub(crate) async fn read_bounded_line_into<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    line: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<Option<()>, AcpTransportError> {
    loop {
        let available = reader.fill_buf().await.map_err(|error| {
            AcpTransportError::retryable(format!("failed to read ACP output: {error}"))
        })?;
        if available.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Ok(Some(()))
            };
        }
        if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
            let take = newline + 1;
            if line.len().saturating_add(take) > max_bytes {
                return Err(AcpTransportError::terminal(
                    "ACP output line exceeds frame limit",
                ));
            }
            line.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(Some(()));
        }
        if line.len().saturating_add(available.len()) > max_bytes {
            return Err(AcpTransportError::terminal(
                "ACP output line exceeds frame limit",
            ));
        }
        line.extend_from_slice(available);
        let consumed = available.len();
        reader.consume(consumed);
    }
}

/// Reads one bounded newline-terminated frame from an async buffered reader.
pub(super) async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, AcpTransportError> {
    let mut line = Vec::new();
    match read_bounded_line_into(reader, &mut line, max_bytes).await? {
        Some(()) => Ok(Some(line)),
        None => Ok(None),
    }
}

/// Returns whether a setup-phase JSON-RPC error code represents a transient upstream condition.
///
/// JSON-RPC `-32603` (internal error) and the implementation-defined server error range
/// `-32000..=-32099` cover busy/overloaded/unavailable upstreams; protocol-shape codes remain
/// terminal because retrying cannot fix a mis-implemented agent.
fn is_transient_setup_code(code: i64) -> bool {
    code == -32603 || (-32099..=-32000).contains(&code)
}

/// Extracts the result payload for the expected JSON-RPC request id.
pub(super) fn response_result(
    frame: &JsonRpcFrame,
    expected_id: &RequestId,
    subject: &str,
) -> Result<serde_json::Value, AcpTransportError> {
    match frame {
        JsonRpcFrame::Response { id, result } if id == expected_id => Ok(result.clone()),
        JsonRpcFrame::Error { id, error } if id == expected_id => {
            let message = format!("ACP {subject} failed ({}): {}", error.code, error.message);
            if is_transient_setup_code(error.code) {
                Err(AcpTransportError::retryable(message))
            } else {
                Err(AcpTransportError::terminal(message))
            }
        }
        JsonRpcFrame::Response { id, .. } | JsonRpcFrame::Error { id, .. } => {
            Err(AcpTransportError::terminal(format!(
                "ACP {subject} response id {id} does not match request id {expected_id}"
            )))
        }
        _ => Err(AcpTransportError::terminal(format!(
            "ACP {subject} response id mismatch"
        ))),
    }
}
