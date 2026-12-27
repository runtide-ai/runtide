// SPDX-License-Identifier: Apache-2.0

//! Shared per-session canonical event fan-out for SSE subscribers.
//! Post-commit local writes push contiguous frames directly to active session
//! channels without a round-trip database read; `LISTEN/NOTIFY` wakes the
//! per-session pump for cross-replica commits, sequence gaps, lag, or reconnect.
//! The channel registry is sharded; claim fences share one batch per workspace.

mod channel;

use std::io::Write as _;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use ma_store::sessions::SessionEventRow;
use ma_store::sessions::projection::{needs_primary_projection, project_event_payload};
use ma_store::work::SessionFence;
use ma_store::{SessionEventNotice, Store, StoreError};
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;
use tokio::time::MissedTickBehavior;

use self::channel::{ChannelRegistry, SessionChannel};
use crate::fence_monitor::{FenceMonitor, ShutdownSlot, wait_for_shutdown};

const FANOUT_CHANNEL_CAPACITY: usize = 1024;
const FANOUT_PAGE_LIMIT: i64 = 200;
const FANOUT_IDLE_CHECK_INTERVAL: Duration = Duration::from_secs(30);

/// Canonical event frame shared by all subscribers on one server.
#[derive(Debug, Clone)]
pub struct SessionEventFrame {
    /// Per-session sequence number.
    pub seq: i64,
    /// Thread association for filtering.
    pub thread_id: Option<String>,
    /// Whether this event is visible on the session/primary stream.
    pub primary_visible: bool,
    /// Canonical event type.
    pub event_type: String,
    /// Canonical event id, when present in the payload.
    pub event_id: Option<String>,
    /// Serialized SSE frame for the owning thread view.
    pub frame: Bytes,
    /// Optional primary-projected SSE frame when cross-posted with `session_thread_id`.
    pub primary_frame: Option<Bytes>,
}

impl SessionEventFrame {
    /// Serializes one stored event row into a canonical SSE frame.
    #[must_use]
    pub fn from_row(row: &SessionEventRow, primary_thread_id: Option<&str>) -> Self {
        let event_id = row.data.get("id").and_then(|v| v.as_str());
        let event_id = event_id.map(str::to_owned);
        let own_payload = project_event_payload(row, false, primary_thread_id);
        let frame = if row.event_type == ma_harness::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE {
            let public = ma_harness::events::public_event_payload(&row.event_type, &own_payload);
            canonical_frame(&row.event_type, row.seq, &public)
        } else {
            canonical_frame(&row.event_type, row.seq, &own_payload)
        };
        let primary_frame = needs_primary_projection(row, primary_thread_id).then(|| {
            let primary_payload = project_event_payload(row, true, primary_thread_id);
            canonical_frame(&row.event_type, row.seq, &primary_payload)
        });
        Self {
            seq: row.seq,
            thread_id: row.thread_id.clone(),
            primary_visible: row.primary_visible,
            event_type: row.event_type.clone(),
            event_id,
            frame,
            primary_frame,
        }
    }

    /// Returns the serialized frame bytes appropriate for the subscriber's view.
    #[must_use]
    pub fn frame_for(&self, primary_view: bool) -> Bytes {
        if primary_view && let Some(primary) = &self.primary_frame {
            return primary.clone();
        }
        self.frame.clone()
    }
}

/// Subscription handle for one SSE stream on a shared session channel.
#[derive(Debug)]
pub struct SessionSubscription {
    /// Broadcast receiver for canonical session frames.
    pub receiver: broadcast::Receiver<SessionEventFrame>,
    /// Primary thread id of the subscribed session.
    pub primary_thread_id: String,
    /// Raw maximum session event sequence observed at subscribe time.
    pub max_seq: i64,
    /// Whether the session status was `terminated` at subscribe time.
    pub terminated: bool,
}

fn push_json_payload(frame: &mut Vec<u8>, data: &serde_json::Value) {
    let payload_start = frame.len();
    if serde_json::to_writer(&mut *frame, data).is_err() {
        frame.truncate(payload_start);
        frame.extend_from_slice(b"{}");
    }
}

/// Serializes one canonical SSE event frame.
#[must_use]
pub(crate) fn canonical_frame(event_type: &str, seq: i64, data: &serde_json::Value) -> Bytes {
    let mut frame = Vec::with_capacity(event_type.len() + 64);
    let _ = write!(frame, "event: {event_type}\nid: {seq}\ndata: ");
    push_json_payload(&mut frame, data);
    frame.extend_from_slice(b"\n\n");
    Bytes::from(frame)
}

/// Lazily started fan-out registry shared by the router's `AppState`.
pub struct SessionEventFanout {
    store: Store,
    started: tokio::sync::OnceCell<()>,
    channels: Arc<ChannelRegistry>,
    fences: FenceMonitor,
    shutdown: ShutdownSlot,
    listener_abort: Mutex<Option<AbortHandle>>,
}

impl std::fmt::Debug for SessionEventFanout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionEventFanout").finish_non_exhaustive()
    }
}

impl SessionEventFanout {
    /// Creates a lazy fan-out registry backed by `store`.
    #[must_use]
    pub fn new(store: Store) -> Self {
        let shutdown = ShutdownSlot::new();
        Self {
            fences: FenceMonitor::new(store.clone(), shutdown.clone()),
            store,
            started: tokio::sync::OnceCell::new(),
            channels: Arc::new(ChannelRegistry::default()),
            shutdown,
            listener_abort: Mutex::new(None),
        }
    }

    /// Wires the server shutdown watch into lazily started listener, pump, and
    /// fence-monitor tasks.
    pub(crate) fn install_shutdown(&self, shutdown: watch::Receiver<bool>) {
        self.shutdown.install(shutdown);
    }

    fn wake_all_channels(channels: &ChannelRegistry) {
        for channel in channels.active() {
            channel.wake.notify_one();
        }
    }

    async fn ensure_listener(&self) -> Result<(), StoreError> {
        self.started
            .get_or_try_init(|| async {
                let receiver = self.store.subscribe_session_events().await?;
                let channels = Arc::clone(&self.channels);
                let store = self.store.clone();
                let shutdown = self.shutdown.receiver();
                let handle = tokio::spawn(async move {
                    run_fanout_listener(store, channels, receiver, shutdown).await;
                });
                if let Ok(mut slot) = self.listener_abort.lock() {
                    *slot = Some(handle.abort_handle());
                }
                Ok::<(), StoreError>(())
            })
            .await
            .map(|_| ())
    }

    /// Subscribes to shared canonical frames for one session.
    ///
    /// The returned subscription carries the resolved primary thread id,
    /// termination flag, and raw max sequence. Its receiver may lag under a
    /// slow subscriber; the SSE loop resolves lag and gaps from `session_events`.
    pub async fn subscribe(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionSubscription, StoreError> {
        self.ensure_listener().await?;
        let state = self
            .store
            .with_workspace_context(
                workspace_id,
                self.store.session_stream_state(workspace_id, session_id),
            )
            .await
            .inspect_err(|error| {
                tracing::debug!(%error, "session fan-out subscription state unavailable");
            })?;
        if let Some(subscription) = self.channels.subscribe_existing(session_id, &state) {
            return Ok(subscription);
        }
        let (tx, _) = broadcast::channel(FANOUT_CHANNEL_CAPACITY);
        let channel = Arc::new(SessionChannel::new(
            workspace_id.to_owned(),
            session_id.to_owned(),
            state.primary_thread_id,
            tx,
            state.max_seq,
        ));
        let shard = self.channels.shard(session_id);
        let mut map = shard
            .lock()
            .map_err(|_| StoreError::Invalid("session fan-out registry unavailable".to_owned()))?;
        map.retain(|_, channel| channel.strong_count() > 0);
        if let Some(existing) = map.get(session_id).and_then(Weak::upgrade) {
            return Ok(existing.subscribe(state.terminated, state.max_seq));
        }
        let subscription = channel.subscribe(state.terminated, state.max_seq);
        map.insert(session_id.to_owned(), Arc::downgrade(&channel));
        drop(map);
        let pump_channel = Arc::clone(&channel);
        let pump_store = self.store.clone();
        let pump_registry = Arc::clone(&self.channels);
        let pump_shutdown = self.shutdown.receiver();
        let pump_handle = tokio::spawn(async move {
            run_session_pump(pump_store, pump_registry, pump_channel, pump_shutdown).await;
        });
        if let Ok(mut slot) = channel.pump_abort.lock() {
            *slot = Some(pump_handle.abort_handle());
        }
        Ok(subscription)
    }

    /// Pushes already-committed local rows into an active session channel so
    /// single-replica subscribers receive frames without a redundant DB query.
    ///
    /// Callers MUST invoke this only after the database transaction commits.
    pub fn publish_committed(&self, session_id: &str, rows: &[SessionEventRow]) {
        if rows.is_empty() {
            return;
        }
        if let Some(channel) = self.channels.get(session_id) {
            channel.publish_committed(rows);
        }
    }

    /// Subscribes to shared liveness for one session-token claim fence.
    ///
    /// All local SSE connections using the same fence share one batched lease
    /// and revocation check per interval. The receiver starts with `true`; it
    /// switches to `false` (or closes) when the fence is no longer live.
    pub async fn watch_fence(
        &self,
        fence: &SessionFence,
    ) -> Result<watch::Receiver<bool>, StoreError> {
        self.fences.watch(fence).await
    }
}

impl Drop for SessionEventFanout {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.listener_abort.lock()
            && let Some(handle) = slot.take()
        {
            handle.abort();
        }
        for channel in self.channels.active() {
            if let Ok(slot) = channel.pump_abort.lock()
                && let Some(handle) = slot.as_ref()
            {
                handle.abort();
            }
        }
    }
}

async fn run_fanout_listener(
    store: Store,
    channels: Arc<ChannelRegistry>,
    mut receiver: broadcast::Receiver<SessionEventNotice>,
    mut shutdown: Option<watch::Receiver<bool>>,
) {
    loop {
        tokio::select! {
            () = wait_for_shutdown(&mut shutdown) => return,
            event = receiver.recv() => match event {
                Ok(notice) => {
                    if let Some(channel) = channels.get(&notice.session_id) {
                        let already_published = notice
                            .max_seq
                            .is_some_and(|max_seq| channel.published_seq() >= max_seq);
                        if !already_published {
                            channel.wake.notify_one();
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    SessionEventFanout::wake_all_channels(&channels);
                }
                Err(broadcast::error::RecvError::Closed) => {
                    tokio::select! {
                        () = wait_for_shutdown(&mut shutdown) => return,
                        () = tokio::time::sleep(Duration::from_millis(500)) => {}
                    }
                    let reconnect = tokio::select! {
                        () = wait_for_shutdown(&mut shutdown) => return,
                        result = store.subscribe_session_events() => result,
                    };
                    match reconnect {
                        Ok(next) => {
                            receiver = next;
                            // Catch up any events committed while the shared
                            // listener was disconnected.
                            SessionEventFanout::wake_all_channels(&channels);
                        }
                        Err(error) => {
                            tracing::warn!(
                                %error,
                                "session event fan-out listener reconnect failed"
                            );
                        }
                    }
                }
            }
        }
    }
}

enum PumpStep {
    Next,
    Exit,
    Done,
}

async fn run_session_pump(
    store: Store,
    registry: Arc<ChannelRegistry>,
    channel: Arc<SessionChannel>,
    mut shutdown: Option<watch::Receiver<bool>>,
) {
    let mut idle = tokio::time::interval_at(
        tokio::time::Instant::now() + FANOUT_IDLE_CHECK_INTERVAL,
        FANOUT_IDLE_CHECK_INTERVAL,
    );
    idle.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = wait_for_shutdown(&mut shutdown) => return,
            _ = channel.wake.notified() => {}
            _ = idle.tick() => {}
        }
        if channel.tx.receiver_count() == 0 {
            if retire_channel(&registry, &channel) {
                return;
            }
            continue;
        }
        let mut error_backoff = Duration::from_millis(250);
        loop {
            match pump_session_batch(&store, &channel, &mut shutdown, &mut error_backoff).await {
                PumpStep::Next => {}
                PumpStep::Exit => {
                    retire_channel(&registry, &channel);
                    return;
                }
                PumpStep::Done => break,
            }
        }
    }
}

fn retire_channel(registry: &ChannelRegistry, channel: &Arc<SessionChannel>) -> bool {
    let Ok(mut map) = registry.shard(&channel.session_id).lock() else {
        return channel.tx.receiver_count() == 0;
    };
    if channel.tx.receiver_count() != 0 {
        return false;
    }
    let current = map
        .get(&channel.session_id)
        .and_then(Weak::upgrade)
        .is_some_and(|entry| Arc::ptr_eq(&entry, channel));
    if current {
        map.remove(&channel.session_id);
    }
    true
}

async fn pump_session_batch(
    store: &Store,
    channel: &SessionChannel,
    shutdown: &mut Option<watch::Receiver<bool>>,
    error_backoff: &mut Duration,
) -> PumpStep {
    if channel.tx.receiver_count() == 0 {
        return PumpStep::Done;
    }
    let after = channel.published_seq();
    let rows = tokio::select! {
        () = wait_for_shutdown(shutdown) => return PumpStep::Exit,
        rows = store.with_workspace_context(
            &channel.workspace_id,
            store.list_session_events_after_raw(
                &channel.workspace_id,
                &channel.session_id,
                after,
                FANOUT_PAGE_LIMIT,
            ),
        ) => rows,
    };
    crate::metrics::global().sse_fanout_query();
    match rows {
        Ok(rows) if rows.is_empty() => PumpStep::Done,
        Ok(rows) => {
            *error_backoff = Duration::from_millis(250);
            let full_page = rows.len() >= usize::try_from(FANOUT_PAGE_LIMIT).unwrap_or(200);
            if !channel.publish_pumped(&rows) {
                return PumpStep::Exit;
            }
            if full_page {
                PumpStep::Next
            } else {
                PumpStep::Done
            }
        }
        Err(error) => {
            tracing::warn!(
                session_id = %channel.session_id,
                %error,
                "session event fan-out query failed"
            );
            tokio::select! {
                () = wait_for_shutdown(shutdown) => return PumpStep::Exit,
                () = tokio::time::sleep(*error_backoff) => {}
            }
            *error_backoff = (*error_backoff * 2).min(Duration::from_secs(2));
            PumpStep::Next
        }
    }
}

#[cfg(test)]
mod tests;
