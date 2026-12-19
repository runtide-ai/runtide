// SPDX-License-Identifier: Apache-2.0

//! Shared bounded stdio helpers for one-shot and pooled ACP subprocess transports.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin};

use super::{AbortOnDrop, AcpTransportError, trim_line};
use crate::acp::protocol::{
    JsonRpcFrame, MAX_STEP_FRAME_BYTES, RequestId, decode_frame, encode_line,
};

pub(super) const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const MAX_STDIO_STDERR_BYTES: usize = 8 * 1024;
pub(super) const MAX_STDIO_FRAME_BYTES: usize = MAX_STEP_FRAME_BYTES;

/// Collects non-empty configured environment values so stderr diagnostics can redact them.
pub(super) fn env_values(env: &BTreeMap<String, String>) -> Vec<String> {
    env.values()
        .filter(|value| !value.is_empty())
        .cloned()
        .collect()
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
pub(super) fn decode_line(line: &[u8]) -> Result<JsonRpcFrame, AcpTransportError> {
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
            Ok(chunk) => chunk.to_vec(),
            Err(_) => break,
        };
        let consumed = chunk.len();
        reader.consume(consumed);
        let mut guard = match output.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let remaining = MAX_STDIO_STDERR_BYTES.saturating_sub(guard.len());
        if remaining > 0 {
            let take = chunk.len().min(remaining);
            guard.push_str(&String::from_utf8_lossy(&chunk[..take]));
        }
    }
}

/// Reads one bounded newline-terminated frame from an async buffered reader.
pub(super) async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, AcpTransportError> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await.map_err(|error| {
            AcpTransportError::retryable(format!("failed to read ACP output: {error}"))
        })?;
        if available.is_empty() {
            return if line.is_empty() {
                Ok(None)
            } else {
                Ok(Some(line))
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
            return Ok(Some(line));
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

/// Extracts the result payload for the expected JSON-RPC request id.
pub(super) fn response_result(
    frame: &JsonRpcFrame,
    expected_id: &RequestId,
    subject: &str,
) -> Result<serde_json::Value, AcpTransportError> {
    match frame {
        JsonRpcFrame::Response { id, result } if id == expected_id => Ok(result.clone()),
        JsonRpcFrame::Error { id, error } if id == expected_id => Err(AcpTransportError::terminal(
            format!("ACP {subject} failed ({}): {}", error.code, error.message),
        )),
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
