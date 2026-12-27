// SPDX-License-Identifier: Apache-2.0

//! Server-sent events streaming for session and thread event logs.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::time::Duration;

use axum::body::Body;
use axum::http::StatusCode;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::response::Response;
use bytes::Bytes;
use ma_store::sessions::SESSION_DELETED_EVENT_TYPE;
use ma_store::work::SessionFence;
use ma_store::{SessionPreview, SessionPreviewFrame, SessionPreviewSubscription};
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{broadcast, mpsc};
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;

use crate::error::ApiResult;
use crate::session_fanout::{SessionEventFrame, SessionSubscription};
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
    (!notifications_active).then_some(FALLBACK_POLL_INTERVAL)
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
                    // Official `agent.thinking` previews are start-only; content
                    // deltas belong only to the opt-in `runtide.thinking` extension.
                    Some(event_type) if event_type == "agent.thinking" => false,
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

fn preview_matches_stream(
    preview_thread_id: Option<&str>,
    primary_view: bool,
    target_thread: Option<&str>,
) -> bool {
    target_thread.is_none_or(|target| {
        preview_thread_id == Some(target) || (primary_view && preview_thread_id.is_none())
    })
}

async fn next_preview(
    receiver: &mut Option<SessionPreviewSubscription>,
    primary_view: bool,
    thread_id: Option<&str>,
) -> Option<SessionPreviewFrame> {
    loop {
        let Some(active) = receiver.as_mut() else {
            std::future::pending::<()>().await;
            return None;
        };
        match active.recv().await {
            Ok(preview)
                if preview_matches_stream(
                    preview.preview.thread_id.as_deref(),
                    primary_view,
                    thread_id,
                ) =>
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
    primary_view: bool,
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
                if !preview_matches_stream(
                    preview.preview.thread_id.as_deref(),
                    primary_view,
                    thread_id,
                ) {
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

fn frame_matches_stream(
    frame: &SessionEventFrame,
    primary_view: bool,
    thread_id: Option<&str>,
) -> bool {
    frame.event_type == SESSION_DELETED_EVENT_TYPE
        || if primary_view {
            frame.primary_visible
        } else {
            frame.thread_id.as_deref() == thread_id
        }
}

fn frame_is_terminal(frame: &SessionEventFrame, primary_view: bool) -> bool {
    matches!(
        frame.event_type.as_str(),
        "session.status_terminated" | SESSION_DELETED_EVENT_TYPE
    ) || (!primary_view && frame.event_type == "session.thread_status_terminated")
}

#[allow(clippy::too_many_arguments)]
async fn send_frame(
    tx: &EventSender,
    previews: &mut Option<SessionPreviewSubscription>,
    fence_watch: &mut FenceWatch,
    primary_view: bool,
    preview_thread: Option<&str>,
    thread_id: Option<&str>,
    filter: &mut PreviewFilter,
    frame: SessionEventFrame,
    cursor: &mut i64,
) -> bool {
    let matched = frame_matches_stream(&frame, primary_view, thread_id);
    if !matched {
        return true;
    }
    if frame.seq <= *cursor {
        return true;
    }
    if fence_watch.is_dead() {
        return false;
    }
    if !drain_previews(previews, primary_view, preview_thread, filter, tx) {
        return false;
    }
    *cursor = frame.seq;
    if let Some(id) = frame.event_id.as_deref() {
        filter.mark_canonical(id);
    }
    if frame.event_type == "span.model_request_end" {
        filter.clear_pending();
    }
    fence_watch
        .send_canonical(tx, frame.frame_for(primary_view))
        .await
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
    let session_subscription = state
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
            session_subscription,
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
    session_subscription: Option<SessionSubscription>,
    mut previews: Option<SessionPreviewSubscription>,
    tx: EventSender,
    mut shutdown: ShutdownSignal,
) {
    let mut filter = PreviewFilter::new(requested_event_deltas);
    let (mut cursor, mut seen_seq) = (after_seq, after_seq);
    let (primary_thread_id, initially_terminated, mut session_events) = match session_subscription {
        Some(subscription) => (
            Some(subscription.primary_thread_id),
            subscription.terminated,
            Some(subscription.receiver),
        ),
        None => (
            state
                .store
                .session_primary_thread_id(&workspace_id, &session_id)
                .await
                .ok(),
            state
                .store
                .get_session(&workspace_id, &session_id)
                .await
                .map(|session| session.status == "terminated")
                .unwrap_or(false),
            None,
        ),
    };
    let primary_view = match (thread_id.as_deref(), primary_thread_id.as_deref()) {
        (None, _) => true,
        (Some(tid), Some(primary)) => tid == primary,
        (Some(_), None) => false,
    };
    let preview_thread = if primary_view {
        primary_thread_id.as_deref()
    } else {
        thread_id.as_deref()
    };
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
                        if row.seq > seen_seq {
                            seen_seq = row.seq;
                        }
                        let frame = SessionEventFrame::from_row(&row, primary_thread_id.as_deref());
                        let matched =
                            frame_matches_stream(&frame, primary_view, thread_id.as_deref());
                        let terminal = matched && frame_is_terminal(&frame, primary_view);
                        if !send_frame(
                            &tx,
                            &mut previews,
                            &mut fence_watch,
                            primary_view,
                            preview_thread,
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
                        let gap = frame.seq > seen_seq + 1;
                        if frame.seq > seen_seq {
                            seen_seq = frame.seq;
                        }
                        let matches_stream = frame_matches_stream(
                            &frame,
                            primary_view,
                            thread_id.as_deref(),
                        );
                        if gap {
                            catch_up = true;
                        } else if matches_stream && frame.seq > cursor {
                            let terminal = frame_is_terminal(&frame, primary_view);
                            if !send_frame(
                                &tx,
                                &mut previews,
                                &mut fence_watch,
                                primary_view,
                                preview_thread,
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
                            next_keepalive_at = Instant::now() + KEEPALIVE_INTERVAL;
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
                            Ok(subscription) => {
                                session_events = Some(subscription.receiver);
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
            preview = next_preview(&mut previews, primary_view, preview_thread) => {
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
mod tests;
