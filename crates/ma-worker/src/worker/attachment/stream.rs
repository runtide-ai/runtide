// SPDX-License-Identifier: Apache-2.0

//! Session SSE pump: decodes canonical frames, applies bounded backpressure, and forwards
//! canonical events to the attachment actor while resume cursors advance only after enqueue.

use std::time::Duration;

use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tracing::{debug, warn};

use crate::client::{WorkItem, WorkerClient, WorkerError};
use crate::config::WorkerConfig;

use secrecy::ExposeSecret;

use super::super::metrics::WorkerRuntimeMetrics;
use super::super::sse::{SseDecoder, SseFrame};
use super::super::{sleep_or_cancel, wait_for_true};
use super::{CanonicalEvent, ControlMessage, StopReason};

const WORKER_STREAM_POLL_MS: u64 = 250;
const CONNECT_BACKOFF_MIN_MS: u64 = 250;
const CONNECT_BACKOFF_MAX_SECS: u64 = 2;
const MAX_NO_PROGRESS_DISCONNECTS: u32 = 3;

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_stream_pump(
    client: WorkerClient,
    config: WorkerConfig,
    work: WorkItem,
    event_tx: mpsc::Sender<CanonicalEvent>,
    control_tx: mpsc::Sender<ControlMessage>,
    cancel_rx: watch::Receiver<bool>,
    metrics: std::sync::Arc<WorkerRuntimeMetrics>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        run_stream_pump(
            client, config, work, event_tx, control_tx, cancel_rx, metrics,
        )
        .await;
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_stream_pump(
    client: WorkerClient,
    config: WorkerConfig,
    work: WorkItem,
    event_tx: mpsc::Sender<CanonicalEvent>,
    control_tx: mpsc::Sender<ControlMessage>,
    mut cancel_rx: watch::Receiver<bool>,
    metrics: std::sync::Arc<WorkerRuntimeMetrics>,
) {
    if *cancel_rx.borrow() {
        return;
    }
    let tip_seq = match await_or_cancel(
        &mut cancel_rx,
        client.latest_event_seq(&work.session_id, work.session_token.expose_secret()),
    )
    .await
    {
        None => return,
        Some(Err(error)) => {
            let _ = control_tx.send(ControlMessage::StreamFailed(error)).await;
            return;
        }
        Some(Ok(tip)) => tip,
    };
    if control_tx
        .send(ControlMessage::StreamStarted { tip_seq })
        .await
        .is_err()
    {
        return;
    }
    let mut cursor = 0i64;
    let mut backoff = Duration::from_millis(CONNECT_BACKOFF_MIN_MS);
    let mut no_progress_disconnects = 0u32;
    loop {
        if *cancel_rx.borrow() {
            return;
        }
        match connect_stream(&client, &config, &work, cursor, &mut cancel_rx).await {
            StreamConnectOutcome::Connected(response) => {
                backoff = Duration::from_millis(CONNECT_BACKOFF_MIN_MS);
                let cursor_before = cursor;
                let disposition = consume_stream(
                    &config,
                    &work,
                    response,
                    &event_tx,
                    &mut cursor,
                    &mut cancel_rx,
                    &metrics,
                )
                .await;
                match disposition {
                    StreamDisposition::Stopped => return,
                    StreamDisposition::Disconnected => {
                        if cursor > cursor_before {
                            no_progress_disconnects = 0;
                        } else {
                            no_progress_disconnects += 1;
                            if no_progress_disconnects >= MAX_NO_PROGRESS_DISCONNECTS {
                                warn!(
                                    work_id = %work.id,
                                    "session event stream made no progress after repeated reconnects; stopping work"
                                );
                                let _ = control_tx
                                    .send(ControlMessage::StreamFailed(WorkerError::InvalidResponse(
                                        "session event stream made no progress after repeated reconnect attempts".to_owned(),
                                    )))
                                    .await;
                                return;
                            }
                        }
                        if sleep_or_cancel(&cancel_rx, Duration::from_millis(WORKER_STREAM_POLL_MS))
                            .await
                        {
                            return;
                        }
                    }
                }
            }
            StreamConnectOutcome::Fatal(error) => {
                warn!(work_id = %work.id, error = %error, "session event stream rejected; stopping work");
                let _ = control_tx
                    .send(ControlMessage::Stop(StopReason::Fatal))
                    .await;
                return;
            }
            StreamConnectOutcome::Retry => {
                if sleep_or_cancel(&cancel_rx, backoff).await {
                    return;
                }
                backoff = next_connect_backoff(backoff);
            }
            StreamConnectOutcome::Cancelled => return,
        }
    }
}

enum StreamConnectOutcome {
    Connected(reqwest::Response),
    Fatal(WorkerError),
    Retry,
    Cancelled,
}

async fn connect_stream(
    client: &WorkerClient,
    config: &WorkerConfig,
    work: &WorkItem,
    cursor: i64,
    cancel_rx: &mut watch::Receiver<bool>,
) -> StreamConnectOutcome {
    let connect_timeout = Duration::from_secs(config.stream_connect_timeout_seconds);
    let open_result = {
        let mut wait = cancel_rx.clone();
        tokio::select! {
            biased;
            () = wait_for_true(&mut wait) => return StreamConnectOutcome::Cancelled,
            result = tokio::time::timeout(
                connect_timeout,
                client.open_event_stream(
                    &work.session_id,
                    work.session_token.expose_secret(),
                    cursor,
                ),
            ) => result,
        }
    };
    match open_result {
        Ok(Ok(response)) => StreamConnectOutcome::Connected(response),
        Ok(Err(error)) if error.is_session_fatal() => StreamConnectOutcome::Fatal(error),
        Ok(Err(error)) => {
            debug!(work_id = %work.id, error = %error, "session event stream connect failed; retrying");
            StreamConnectOutcome::Retry
        }
        Err(_) => {
            debug!(work_id = %work.id, "session event stream connect timed out; retrying");
            StreamConnectOutcome::Retry
        }
    }
}

fn next_connect_backoff(backoff: Duration) -> Duration {
    (backoff * 2).min(Duration::from_secs(CONNECT_BACKOFF_MAX_SECS))
}

enum StreamDisposition {
    Stopped,
    Disconnected,
}

#[allow(clippy::too_many_arguments)]
async fn consume_stream(
    config: &WorkerConfig,
    work: &WorkItem,
    response: reqwest::Response,
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cursor: &mut i64,
    cancel_rx: &mut watch::Receiver<bool>,
    metrics: &WorkerRuntimeMetrics,
) -> StreamDisposition {
    let mut stream = response.bytes_stream();
    let mut decoder = SseDecoder::new();
    let idle_timeout = Duration::from_secs(config.stream_idle_timeout_seconds);
    loop {
        let next = {
            let mut wait = cancel_rx.clone();
            tokio::select! {
                biased;
                () = wait_for_true(&mut wait) => return StreamDisposition::Stopped,
                next = tokio::time::timeout(idle_timeout, stream.next()) => match next {
                    Ok(next) => next,
                    Err(_) => {
                        warn!(work_id = %work.id, "session event stream idle timeout; reconnecting");
                        return StreamDisposition::Disconnected;
                    }
                },
            }
        };
        let Some(chunk) = next else {
            return StreamDisposition::Disconnected;
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => {
                debug!(work_id = %work.id, error = %error, "session event stream disconnected");
                return StreamDisposition::Disconnected;
            }
        };
        if let Some(disposition) = process_chunk(
            &chunk,
            &mut decoder,
            work,
            event_tx,
            cursor,
            cancel_rx,
            metrics,
        )
        .await
        {
            return disposition;
        }
        if *cancel_rx.borrow() {
            return StreamDisposition::Stopped;
        }
    }
}

async fn process_chunk(
    chunk: &[u8],
    decoder: &mut SseDecoder,
    work: &WorkItem,
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cursor: &mut i64,
    cancel_rx: &mut watch::Receiver<bool>,
    metrics: &WorkerRuntimeMetrics,
) -> Option<StreamDisposition> {
    let frames = match decoder.feed(chunk) {
        Ok(frames) => frames,
        Err(error) => {
            return handle_frame_error(error, work, event_tx, cursor, cancel_rx, metrics).await;
        }
    };
    for frame in frames {
        if let Some(disposition) =
            dispatch_frame(&frame, event_tx, cursor, cancel_rx, metrics).await
        {
            return Some(disposition);
        }
    }
    None
}

async fn handle_frame_error(
    error: super::super::sse::SseDecodeError,
    work: &WorkItem,
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cursor: &mut i64,
    cancel_rx: &mut watch::Receiver<bool>,
    metrics: &WorkerRuntimeMetrics,
) -> Option<StreamDisposition> {
    for frame in &error.frames {
        if let Some(disposition) = dispatch_frame(frame, event_tx, cursor, cancel_rx, metrics).await
        {
            return Some(disposition);
        }
    }
    warn!(work_id = %work.id, error = %error, "invalid SSE frame; reconnecting");
    if let Some(seq) = error.frame_id
        && seq > *cursor
    {
        return skip_frame(seq, event_tx, cursor, cancel_rx, metrics).await;
    }
    Some(StreamDisposition::Disconnected)
}

async fn dispatch_frame(
    frame: &SseFrame,
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cursor: &mut i64,
    cancel_rx: &mut watch::Receiver<bool>,
    metrics: &WorkerRuntimeMetrics,
) -> Option<StreamDisposition> {
    match decode_canonical(frame) {
        CanonicalFrame::Skip => None,
        CanonicalFrame::Reconnect { skip_seq } => {
            if let Some(seq) = skip_seq
                && seq > *cursor
                && let Some(disposition) =
                    skip_frame(seq, event_tx, cursor, cancel_rx, metrics).await
            {
                return Some(disposition);
            }
            Some(StreamDisposition::Disconnected)
        }
        CanonicalFrame::Event { seq, event } => {
            let item = CanonicalEvent { seq, event };
            if !enqueue_event(event_tx, cancel_rx, item, metrics).await {
                return Some(StreamDisposition::Stopped);
            }
            if seq > *cursor {
                *cursor = seq;
            }
            None
        }
    }
}

async fn skip_frame(
    seq: i64,
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cursor: &mut i64,
    cancel_rx: &mut watch::Receiver<bool>,
    metrics: &WorkerRuntimeMetrics,
) -> Option<StreamDisposition> {
    // A skipped durable frame still occupies its sequence: a synthetic ignored event preserves
    // replay ordering and marks replay complete when the skipped frame was the tip.
    let item = CanonicalEvent {
        seq,
        event: Value::Object(serde_json::Map::new()),
    };
    if !enqueue_event(event_tx, cancel_rx, item, metrics).await {
        return Some(StreamDisposition::Stopped);
    }
    if seq > *cursor {
        *cursor = seq;
    }
    None
}

async fn enqueue_event(
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cancel_rx: &mut watch::Receiver<bool>,
    item: CanonicalEvent,
    metrics: &WorkerRuntimeMetrics,
) -> bool {
    match event_tx.try_send(item) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(item)) => {
            metrics.canonical_backpressure();
            send_event(event_tx, cancel_rx, item).await
        }
        Err(mpsc::error::TrySendError::Closed(_)) => false,
    }
}

enum CanonicalFrame {
    Skip,
    Reconnect { skip_seq: Option<i64> },
    Event { seq: i64, event: Value },
}

fn decode_canonical(frame: &SseFrame) -> CanonicalFrame {
    let Some(event_name) = frame.event.as_deref() else {
        return CanonicalFrame::Skip;
    };
    if event_name == "event_start" || event_name == "event_delta" {
        return CanonicalFrame::Skip;
    }
    if event_name == "error" {
        return CanonicalFrame::Reconnect { skip_seq: None };
    }
    let Some(data) = frame.data.as_deref() else {
        return CanonicalFrame::Skip;
    };
    let Some(seq) = frame.id.as_deref().and_then(|id| id.parse::<i64>().ok()) else {
        warn!("canonical SSE frame missing numeric id; reconnecting");
        return CanonicalFrame::Reconnect { skip_seq: None };
    };
    let Ok(event) = serde_json::from_str::<Value>(data) else {
        warn!(seq, "invalid canonical event JSON; skipping durable frame");
        return CanonicalFrame::Reconnect {
            skip_seq: Some(seq),
        };
    };
    CanonicalFrame::Event { seq, event }
}

async fn send_event(
    event_tx: &mpsc::Sender<CanonicalEvent>,
    cancel_rx: &mut watch::Receiver<bool>,
    item: CanonicalEvent,
) -> bool {
    if *cancel_rx.borrow() {
        return false;
    }
    let mut wait = cancel_rx.clone();
    tokio::select! {
        biased;
        () = wait_for_true(&mut wait) => false,
        result = event_tx.send(item) => result.is_ok(),
    }
}

async fn await_or_cancel<T, F>(cancel_rx: &mut watch::Receiver<bool>, future: F) -> Option<T>
where
    F: Future<Output = T>,
{
    if *cancel_rx.borrow() {
        return None;
    }
    let mut wait = cancel_rx.clone();
    tokio::select! {
        biased;
        () = wait_for_true(&mut wait) => None,
        output = future => Some(output),
    }
}
