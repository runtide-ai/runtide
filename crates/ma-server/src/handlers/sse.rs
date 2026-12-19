// SPDX-License-Identifier: Apache-2.0

//! Server-sent events streaming for session and thread event logs.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use axum::body::Body;
use axum::http::StatusCode;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::Response;
use bytes::Bytes;
use ma_store::work::SessionFence;
use ma_store::{SessionPreview, SessionPreviewFrame, SessionPreviewSubscription};
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{broadcast, mpsc};
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;

use crate::error::ApiResult;
use crate::session_fanout::SessionEventFrame;
use crate::state::{AppState, ShutdownSignal};

mod fence;
use fence::FenceWatch;

const FALLBACK_POLL_INTERVAL: Duration = Duration::from_millis(500);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const MAX_COMPLETED_PREVIEW_EVENTS: usize = 1024;
const MAX_PENDING_PREVIEW_EVENTS: usize = 1024;

type EventSender = mpsc::Sender<Result<Bytes, std::io::Error>>;

/// Per-connection polling is only a last-resort fallback when the shared
/// session fan-out subscription is unavailable. While notifications are
/// healthy the shared session pump owns catch-up and subscribers rely on
/// broadcast frames (plus authoritative replay on connect, lag, and gaps).
fn fallback_poll_interval(notifications_active: bool) -> Option<Duration> {
    if notifications_active {
        None
    } else {
        Some(FALLBACK_POLL_INTERVAL)
    }
}

/// Collects the requested `event_deltas[]` preview event types from a stream query.
pub(crate) fn requested_event_deltas(query: &[(String, String)]) -> BTreeSet<String> {
    query
        .iter()
        .filter(|(key, _)| key == "event_deltas[]")
        .map(|(_, value)| value.clone())
        .collect()
}

fn send_preview(tx: &EventSender, preview: &SessionPreviewFrame) -> bool {
    if tx.is_closed() {
        return false;
    }
    if tx.capacity() == 0 {
        tracing::debug!("dropped SSE preview frame for slow subscriber");
        return true;
    }
    match tx.try_send(Ok(preview.frame.clone())) {
        Ok(()) => true,
        Err(TrySendError::Full(_)) => {
            tracing::debug!("dropped SSE preview frame for slow subscriber");
            true
        }
        Err(TrySendError::Closed(_)) => false,
    }
}

/// Filters ephemeral preview frames by requested event types and canonical ordering.
struct PreviewFilter {
    requested: BTreeSet<String>,
    event_types: HashMap<String, String>,
    pending: VecDeque<String>,
    completed: VecDeque<String>,
    completed_set: HashSet<String>,
}

impl PreviewFilter {
    fn new(requested: BTreeSet<String>) -> Self {
        Self {
            requested,
            event_types: HashMap::new(),
            pending: VecDeque::new(),
            completed: VecDeque::new(),
            completed_set: HashSet::new(),
        }
    }

    fn accept(&mut self, preview: &SessionPreview) -> bool {
        match preview.event.as_str() {
            "event_start" => {
                let Some(event) = preview.data.get("event") else {
                    return false;
                };
                let Some(id) = event.get("id").and_then(|value| value.as_str()) else {
                    return false;
                };
                let Some(event_type) = event.get("type").and_then(|value| value.as_str()) else {
                    return false;
                };
                if self.completed_set.contains(id) || self.event_types.contains_key(id) {
                    return false;
                }
                if !self.requested.contains(event_type) {
                    return false;
                }
                self.event_types
                    .insert(id.to_owned(), event_type.to_owned());
                self.pending.push_back(id.to_owned());
                while self.pending.len() > MAX_PENDING_PREVIEW_EVENTS {
                    if let Some(oldest) = self.pending.pop_front() {
                        self.event_types.remove(&oldest);
                    }
                }
                true
            }
            "event_delta" => {
                let Some(id) = preview
                    .data
                    .get("event_id")
                    .and_then(|value| value.as_str())
                else {
                    return false;
                };
                if self.completed_set.contains(id) {
                    self.event_types.remove(id);
                    return false;
                }
                match self.event_types.get(id) {
                    Some(event_type) => self.requested.contains(event_type),
                    None => false,
                }
            }
            _ => false,
        }
    }

    fn clear_pending(&mut self) {
        self.event_types.clear();
        self.pending.clear();
    }

    fn mark_canonical(&mut self, id: &str) {
        self.event_types.remove(id);
        if self.completed_set.insert(id.to_owned()) {
            self.completed.push_back(id.to_owned());
            while self.completed.len() > MAX_COMPLETED_PREVIEW_EVENTS {
                if let Some(oldest) = self.completed.pop_front() {
                    self.completed_set.remove(&oldest);
                }
            }
        }
    }
}

async fn next_preview(
    receiver: &mut Option<SessionPreviewSubscription>,
    thread_id: Option<&str>,
) -> Option<SessionPreviewFrame> {
    loop {
        let Some(active) = receiver.as_mut() else {
            std::future::pending::<()>().await;
            return None;
        };
        match active.recv().await {
            Ok(preview)
                if thread_id.is_none() || preview.preview.thread_id.as_deref() == thread_id =>
            {
                return Some(preview);
            }
            Ok(_) => continue,
            Err(broadcast::error::RecvError::Lagged(_)) => return None,
            Err(broadcast::error::RecvError::Closed) => {
                *receiver = None;
                return None;
            }
        }
    }
}

/// Drains already-queued preview frames before a canonical row is sent.
fn drain_previews(
    receiver: &mut Option<SessionPreviewSubscription>,
    thread_id: Option<&str>,
    filter: &mut PreviewFilter,
    tx: &EventSender,
) -> bool {
    loop {
        let result = {
            let Some(active) = receiver.as_mut() else {
                return true;
            };
            active.try_recv()
        };
        match result {
            Ok(preview) => {
                if thread_id.is_some() && preview.preview.thread_id.as_deref() != thread_id {
                    continue;
                }
                if filter.accept(&preview.preview) && !send_preview(tx, &preview) {
                    return false;
                }
            }
            Err(TryRecvError::Empty) => return true,
            Err(TryRecvError::Lagged(_)) => continue,
            Err(TryRecvError::Closed) => {
                *receiver = None;
                return true;
            }
        }
    }
}

enum SessionFrameWake {
    Frame(SessionEventFrame),
    Lagged,
    Closed,
}

async fn next_session_frame(
    receiver: &mut Option<broadcast::Receiver<SessionEventFrame>>,
) -> SessionFrameWake {
    let Some(active) = receiver.as_mut() else {
        std::future::pending::<()>().await;
        return SessionFrameWake::Closed;
    };
    match active.recv().await {
        Ok(frame) => SessionFrameWake::Frame(frame),
        Err(broadcast::error::RecvError::Lagged(_)) => SessionFrameWake::Lagged,
        Err(broadcast::error::RecvError::Closed) => {
            *receiver = None;
            SessionFrameWake::Closed
        }
    }
}

async fn send_frame(
    tx: &EventSender,
    previews: &mut Option<SessionPreviewSubscription>,
    fence_watch: &mut FenceWatch,
    thread_id: Option<&str>,
    filter: &mut PreviewFilter,
    frame: SessionEventFrame,
    cursor: &mut i64,
) -> bool {
    if thread_id.is_some() && frame.thread_id.as_deref() != thread_id {
        return true;
    }
    if frame.seq <= *cursor {
        return true;
    }
    if fence_watch.is_dead() {
        return false;
    }
    if !drain_previews(previews, thread_id, filter, tx) {
        return false;
    }
    *cursor = frame.seq;
    if let Some(id) = frame.event_id.as_deref() {
        filter.mark_canonical(id);
    }
    if frame.event_type == "span.model_request_end" {
        filter.clear_pending();
    }
    fence_watch.send_canonical(tx, frame.frame).await
}

/// Builds an SSE response after synchronously subscribing to both event and
/// preview channels so immediately published previews are never missed.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn stream_response_ready(
    state: AppState,
    workspace_id: String,
    session_id: String,
    thread_id: Option<String>,
    after_seq: i64,
    fence: Option<SessionFence>,
    requested_event_deltas: BTreeSet<String>,
    shutdown: ShutdownSignal,
) -> ApiResult<Response> {
    let session_events = state
        .session_fanout
        .subscribe(&workspace_id, &session_id)
        .await
        .ok();
    let previews = if requested_event_deltas.is_empty() {
        None
    } else {
        state
            .store
            .subscribe_session_previews_for(&workspace_id, &session_id)
            .await
            .ok()
    };
    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(16);
    let rls_workspace = workspace_id.clone();
    tokio::spawn(ma_store::rls::with_workspace_context(
        rls_workspace,
        run_stream(
            state,
            workspace_id,
            session_id,
            thread_id,
            after_seq,
            fence,
            requested_event_deltas,
            session_events,
            previews,
            tx,
            shutdown,
        ),
    ));
    build_stream_response(rx)
}

fn build_stream_response(rx: mpsc::Receiver<Result<Bytes, std::io::Error>>) -> ApiResult<Response> {
    let stream = ReceiverStream::new(rx);
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(stream))
        .map_err(|_| {
            crate::error::ApiFailure(ma_api::ApiError::Api(
                "failed to build event stream response".to_owned(),
            ))
        })
}

#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    clippy::cognitive_complexity
)]
async fn run_stream(
    state: AppState,
    workspace_id: String,
    session_id: String,
    thread_id: Option<String>,
    after_seq: i64,
    fence: Option<SessionFence>,
    requested_event_deltas: BTreeSet<String>,
    mut session_events: Option<broadcast::Receiver<SessionEventFrame>>,
    mut previews: Option<SessionPreviewSubscription>,
    tx: EventSender,
    mut shutdown: ShutdownSignal,
) {
    let mut filter = PreviewFilter::new(requested_event_deltas);
    let mut cursor = after_seq;
    let initially_terminated = state
        .store
        .get_session(&workspace_id, &session_id)
        .await
        .map(|session| session.status == "terminated")
        .unwrap_or(false);

    let mut fence_watch = match fence.as_ref() {
        Some(fence) => match FenceWatch::acquire(&state, fence).await {
            Some(watch) => watch,
            None => return,
        },
        None => FenceWatch::inactive(),
    };

    let now = Instant::now();
    let mut next_keepalive_at = now + KEEPALIVE_INTERVAL;
    let mut next_poll_at =
        fallback_poll_interval(session_events.is_some()).map(|interval| now + interval);
    let mut catch_up = true;

    loop {
        if shutdown.is_triggered() || tx.is_closed() {
            return;
        }

        if catch_up {
            catch_up = false;
            if fence_watch.is_dead() {
                return;
            }
            match state
                .store
                .list_session_events_after(
                    &workspace_id,
                    &session_id,
                    thread_id.as_deref(),
                    cursor,
                    200,
                )
                .await
            {
                Ok(rows) if rows.is_empty() => {}
                Ok(rows) => {
                    let full_page = rows.len() >= 200;
                    let sent_any = !rows.is_empty();
                    for row in rows {
                        if fence_watch.is_dead() {
                            return;
                        }
                        let frame = SessionEventFrame::from_row(&row);
                        let matched = thread_id.is_none()
                            || frame.thread_id.as_deref() == thread_id.as_deref();
                        let terminal = matched && frame.event_type == "session.status_terminated";
                        if !send_frame(
                            &tx,
                            &mut previews,
                            &mut fence_watch,
                            thread_id.as_deref(),
                            &mut filter,
                            frame,
                            &mut cursor,
                        )
                        .await
                        {
                            return;
                        }
                        if terminal {
                            return;
                        }
                    }
                    if sent_any {
                        next_keepalive_at = Instant::now() + KEEPALIVE_INTERVAL;
                    }
                    // A full page means more rows may be waiting; keep draining
                    // immediately without waiting for another notification.
                    catch_up = full_page;
                }
                Err(error) => {
                    tracing::warn!(%error, "session event stream failed");
                    let payload = serde_json::json!({
                        "type": "error",
                        "error": {"type": "api_error", "message": "event stream failed"},
                    });
                    let frame = format!("event: error\ndata: {payload}\n\n");
                    let _ = tx.try_send(Ok(Bytes::from(frame)));
                    return;
                }
            }
            next_poll_at = fallback_poll_interval(session_events.is_some())
                .map(|interval| Instant::now() + interval);
            if catch_up {
                continue;
            }
            if initially_terminated {
                return;
            }
        }

        tokio::select! {
            biased;
            () = shutdown.wait() => return,
            () = tx.closed() => return,
            wake = next_session_frame(&mut session_events) => {
                match wake {
                    SessionFrameWake::Frame(frame) => {
                        let matches_thread = thread_id.is_none()
                            || frame.thread_id.as_deref() == thread_id.as_deref();
                        if matches_thread && frame.seq > cursor {
                            if thread_id.is_none() && frame.seq > cursor + 1 {
                                catch_up = true;
                            } else if !send_frame(
                                &tx,
                                &mut previews,
                                &mut fence_watch,
                                thread_id.as_deref(),
                                &mut filter,
                                frame,
                                &mut cursor,
                            )
                            .await
                            {
                                return;
                            } else {
                                next_keepalive_at = Instant::now() + KEEPALIVE_INTERVAL;
                            }
                        }
                    }
                    SessionFrameWake::Lagged => {
                        catch_up = true;
                    }
                    SessionFrameWake::Closed => {
                        session_events = None;
                        catch_up = true;
                        match state
                            .session_fanout
                            .subscribe(&workspace_id, &session_id)
                            .await
                        {
                            Ok(receiver) => {
                                session_events = Some(receiver);
                                next_poll_at = None;
                            }
                            Err(error) => {
                                tracing::warn!(%error, "session event stream reconnect failed");
                                next_poll_at = fallback_poll_interval(false)
                                    .map(|interval| Instant::now() + interval);
                            }
                        }
                    }
                }
            }
            () = fence_watch.revoked(), if fence_watch.is_active() => {
                return;
            }
            () = tokio::time::sleep_until(next_poll_at.unwrap_or_else(Instant::now)), if next_poll_at.is_some() => {
                catch_up = true;
            }
            () = tokio::time::sleep_until(next_keepalive_at) => {
                next_keepalive_at = Instant::now() + KEEPALIVE_INTERVAL;
                if !fence_watch.send_canonical(&tx, Bytes::from_static(b": keepalive\n\n")).await {
                    return;
                }
            }
            preview = next_preview(&mut previews, thread_id.as_deref()) => {
                if let Some(preview) = preview
                    && filter.accept(&preview.preview)
                {
                    if !send_preview(&tx, &preview) {
                        return;
                    }
                    next_keepalive_at = Instant::now() + KEEPALIVE_INTERVAL;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::session_fanout::canonical_frame;

    fn preview(event: &str, data: serde_json::Value) -> SessionPreview {
        SessionPreview {
            session_id: "sess_1".to_owned(),
            thread_id: Some("thr_1".to_owned()),
            event: event.to_owned(),
            data,
        }
    }

    fn message_start(id: &str) -> SessionPreview {
        preview(
            "event_start",
            json!({"type": "event_start", "event": {"id": id, "type": "agent.message"}}),
        )
    }

    fn message_delta(id: &str) -> SessionPreview {
        preview(
            "event_delta",
            json!({"type": "event_delta", "event_id": id, "delta": {"type": "content_delta"}}),
        )
    }

    #[tokio::test]
    async fn send_canonical_stops_when_fence_watch_is_dead() {
        let (tx, mut rx) = mpsc::channel(1);
        let (_alive_tx, alive_rx) = tokio::sync::watch::channel(false);
        let mut fence_watch = FenceWatch {
            receiver: Some(alive_rx),
        };
        assert!(
            !fence_watch
                .send_canonical(&tx, Bytes::from_static(b"x"))
                .await
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn send_canonical_aborts_when_fence_revokes_during_backpressure() {
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(Ok(Bytes::from_static(b"queued")))
            .expect("queued frame");
        let (alive_tx, alive_rx) = tokio::sync::watch::channel(true);
        let mut fence_watch = FenceWatch {
            receiver: Some(alive_rx),
        };
        let revoke = async {
            tokio::task::yield_now().await;
            alive_tx.send_replace(false);
        };
        let (delivered, ()) = tokio::join!(
            fence_watch.send_canonical(&tx, Bytes::from_static(b"blocked")),
            revoke,
        );
        assert!(!delivered);
        assert_eq!(
            rx.try_recv()
                .expect("queued frame")
                .expect("frame")
                .as_ref(),
            b"queued"
        );
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn fallback_polling_only_runs_without_notifications() {
        assert_eq!(fallback_poll_interval(true), None);
        assert_eq!(fallback_poll_interval(false), Some(FALLBACK_POLL_INTERVAL));
    }

    #[test]
    fn frames_include_expected_event_and_payload_fields() {
        let preview = preview(
            "event_start",
            json!({"type": "event_start", "event": {"id": "evt_1", "type": "agent.message"}}),
        );
        let frame = preview.sse_frame();
        assert_eq!(
            std::str::from_utf8(&frame).expect("utf8"),
            "event: event_start\ndata: {\"type\":\"event_start\",\"event\":{\"id\":\"evt_1\",\"type\":\"agent.message\"}}\n\n"
        );

        let canonical = canonical_frame("agent.message", 7, &json!({"id": "evt_1"}));
        assert_eq!(
            std::str::from_utf8(&canonical).expect("utf8"),
            "event: agent.message\nid: 7\ndata: {\"id\":\"evt_1\"}\n\n"
        );
    }

    #[test]
    fn requested_event_deltas_collects_only_requested_values() {
        let query = vec![
            ("event_deltas[]".to_owned(), "agent.message".to_owned()),
            ("event_deltas[]".to_owned(), "agent.thinking".to_owned()),
            ("replay".to_owned(), "1".to_owned()),
        ];
        let requested = requested_event_deltas(&query);
        assert_eq!(
            requested,
            BTreeSet::from(["agent.message".to_owned(), "agent.thinking".to_owned()])
        );
    }

    #[test]
    fn preview_filter_emits_only_requested_event_types() {
        let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
        let thinking_start = preview(
            "event_start",
            json!({"type": "event_start", "event": {"id": "evt_t", "type": "agent.thinking"}}),
        );
        assert!(!filter.accept(&thinking_start));
        assert!(!filter.accept(&message_delta("evt_t")));

        assert!(filter.accept(&message_start("evt_m")));
        assert!(filter.accept(&message_delta("evt_m")));
        assert!(!filter.accept(&message_delta("evt_unknown")));
        assert!(!filter.accept(&preview("other_frame", json!({"type": "other_frame"}))));
    }

    #[test]
    fn preview_filter_suppresses_frames_after_canonical_event() {
        let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
        assert!(filter.accept(&message_start("evt_m")));
        filter.mark_canonical("evt_m");
        assert!(!filter.accept(&message_delta("evt_m")));
        assert!(!filter.accept(&message_start("evt_m")));
    }

    #[test]
    fn preview_filter_emits_one_start_per_event_id() {
        let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
        assert!(filter.accept(&message_start("evt_m")));
        assert!(!filter.accept(&message_start("evt_m")));
        assert!(filter.accept(&message_delta("evt_m")));
        filter.mark_canonical("evt_m");
        assert!(!filter.accept(&message_delta("evt_m")));
    }

    #[test]
    fn preview_filter_caps_and_clears_pending_ids() {
        let mut filter = PreviewFilter::new(BTreeSet::from(["agent.message".to_owned()]));
        for index in 0..MAX_PENDING_PREVIEW_EVENTS {
            assert!(filter.accept(&message_start(&format!("evt_{index}"))));
        }
        assert!(filter.accept(&message_start("evt_overflow")));
        assert!(!filter.accept(&message_delta("evt_0")));
        assert!(filter.accept(&message_delta("evt_overflow")));
        filter.clear_pending();
        assert!(!filter.accept(&message_delta("evt_overflow")));
        assert!(filter.accept(&message_start("evt_after_clear")));
    }

    #[test]
    fn preview_filter_tracks_multiple_requested_types() {
        let mut filter = PreviewFilter::new(BTreeSet::from([
            "agent.message".to_owned(),
            "agent.thinking".to_owned(),
        ]));
        let thinking_start = preview(
            "event_start",
            json!({"type": "event_start", "event": {"id": "evt_t", "type": "agent.thinking"}}),
        );
        assert!(filter.accept(&thinking_start));
        assert!(filter.accept(&message_delta("evt_t")));
        assert!(filter.accept(&message_start("evt_m")));
        assert!(filter.accept(&message_delta("evt_m")));
    }
}
