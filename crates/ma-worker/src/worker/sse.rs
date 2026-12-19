// SPDX-License-Identifier: Apache-2.0

//! SSE frame decoding and session event stream consumption.

use std::time::Duration;

use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::watch;
use tracing::{debug, warn};

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::resources::HydratedResources;
use crate::sandbox::Sandbox;

use super::tools::SessionToolState;
use super::{Worker, wait_for_true};

pub(super) const MAX_SSE_BUFFER_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct SseFrame {
    pub(super) event: Option<String>,
    pub(super) id: Option<String>,
    pub(super) data: Option<String>,
}

impl Worker {
    #[allow(clippy::too_many_arguments, clippy::cognitive_complexity)]
    pub(super) async fn consume_stream(
        &self,
        client: &WorkerClient,
        work: &WorkItem,
        sandbox: &dyn Sandbox,
        response: reqwest::Response,
        state: &mut SessionToolState,
        cursor: &mut i64,
        tip_seq: i64,
        replay_done: &mut bool,
        hydrated: &mut HydratedResources,
        stop_rx: &mut watch::Receiver<bool>,
        stop_tx: &watch::Sender<bool>,
    ) -> Result<StreamDisposition, WorkerError> {
        let mut stream = response.bytes_stream();
        let mut decoder = SseDecoder::new();
        let idle_timeout = Duration::from_secs(self.config.stream_idle_timeout_seconds);
        loop {
            let next = tokio::select! {
                () = wait_for_true(stop_rx) => return Ok(StreamDisposition::Stopped),
                next = tokio::time::timeout(idle_timeout, stream.next()) => match next {
                    Ok(next) => next,
                    Err(_) => {
                        warn!(work_id = %work.id, "session event stream idle timeout; reconnecting");
                        return Ok(StreamDisposition::Disconnected);
                    }
                },
            };
            let Some(chunk) = next else {
                return Ok(StreamDisposition::Disconnected);
            };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    debug!(work_id = %work.id, error = %error, "session event stream disconnected");
                    return Ok(StreamDisposition::Disconnected);
                }
            };
            let frames = match decoder.feed(&chunk) {
                Ok(frames) => frames,
                Err(error) => {
                    warn!(work_id = %work.id, error = %error, "invalid SSE frame; reconnecting");
                    return Ok(StreamDisposition::Disconnected);
                }
            };
            for frame in frames {
                let Some(event_name) = frame.event.as_deref() else {
                    continue;
                };
                if event_name == "event_start" || event_name == "event_delta" {
                    continue;
                }
                if event_name == "error" {
                    debug!(work_id = %work.id, "session event stream emitted an error frame");
                    return Ok(StreamDisposition::Disconnected);
                }
                let Some(data) = frame.data.as_deref() else {
                    continue;
                };
                let Some(frame_seq) = frame.id.as_deref().and_then(|id| id.parse::<i64>().ok())
                else {
                    warn!(work_id = %work.id, "canonical SSE frame missing numeric id; reconnecting");
                    return Ok(StreamDisposition::Disconnected);
                };
                let Ok(event) = serde_json::from_str::<Value>(data) else {
                    warn!(work_id = %work.id, seq = frame_seq, "invalid canonical event JSON; reconnecting");
                    return Ok(StreamDisposition::Disconnected);
                };
                let terminated = state.apply(&event);
                if frame_seq > *cursor {
                    *cursor = frame_seq;
                }
                if terminated {
                    return Ok(StreamDisposition::Terminated);
                }
                if *stop_rx.borrow() {
                    return Ok(StreamDisposition::Stopped);
                }
                if !*replay_done && frame_seq >= tip_seq {
                    *replay_done = true;
                }
                if *replay_done {
                    if matches!(
                        self.drive_tools(client, work, sandbox, state, hydrated, stop_rx, stop_tx,)
                            .await?,
                        ToolDrive::Fatal
                    ) {
                        return Ok(StreamDisposition::Fatal);
                    }
                    if *stop_rx.borrow() {
                        return Ok(StreamDisposition::Stopped);
                    }
                }
            }
        }
    }
}

pub(super) enum StreamDisposition {
    Stopped,
    Terminated,
    Fatal,
    Disconnected,
}

pub(super) enum SessionEnd {
    Stopped,
    Terminated,
    Fatal,
}

pub(super) enum ToolDrive {
    Continue,
    Fatal,
}

pub(super) struct SseDecoder {
    pub(super) buffer: Vec<u8>,
}

impl SseDecoder {
    pub(super) fn new() -> Self {
        Self { buffer: Vec::new() }
    }

    pub(super) fn feed(&mut self, mut chunk: &[u8]) -> Result<Vec<SseFrame>, String> {
        let mut frames = Vec::new();
        while !chunk.is_empty() {
            let space = MAX_SSE_BUFFER_BYTES.saturating_sub(self.buffer.len());
            if space == 0 {
                self.buffer.clear();
                return Err("SSE frame exceeds buffer limit".to_owned());
            }
            let take = space.min(chunk.len());
            self.buffer.extend_from_slice(&chunk[..take]);
            chunk = &chunk[take..];
            frames.extend(drain_sse_frames(&mut self.buffer)?);
            if self.buffer.len() == MAX_SSE_BUFFER_BYTES {
                self.buffer.clear();
                return Err("SSE frame exceeds buffer limit".to_owned());
            }
        }
        Ok(frames)
    }
}

pub(super) fn find_sse_delimiter(buffer: &[u8]) -> Option<(usize, usize)> {
    let lf = find_subslice(buffer, b"\n\n").map(|index| (index, 2usize));
    let crlf = find_subslice(buffer, b"\r\n\r\n").map(|index| (index, 4usize));
    match (lf, crlf) {
        (None, None) => None,
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (Some(left), Some(right)) => Some(if left.0 <= right.0 { left } else { right }),
    }
}

pub(super) fn drain_sse_frames(buffer: &mut Vec<u8>) -> Result<Vec<SseFrame>, String> {
    let mut frames = Vec::new();
    while let Some((index, delimiter_len)) = find_sse_delimiter(buffer) {
        let raw = buffer[..index].to_vec();
        buffer.drain(..index + delimiter_len);
        let raw = std::str::from_utf8(&raw)
            .map_err(|error| format!("SSE frame is not valid UTF-8: {error}"))?;
        let mut event = None;
        let mut id = None;
        let mut data_lines: Vec<String> = Vec::new();
        for line in raw.split('\n') {
            let line = line.trim_end_matches('\r');
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            if let Some(value) = line.strip_prefix("event:") {
                event = Some(value.trim().to_owned());
            } else if let Some(value) = line.strip_prefix("id:") {
                id = Some(value.trim().to_owned());
            } else if let Some(value) = line.strip_prefix("data:") {
                data_lines.push(value.strip_prefix(' ').unwrap_or(value).to_owned());
            }
        }
        if event.is_some() || !data_lines.is_empty() {
            frames.push(SseFrame {
                event,
                id,
                data: (!data_lines.is_empty()).then(|| data_lines.join("\n")),
            });
        }
    }
    Ok(frames)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}
