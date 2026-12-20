// SPDX-License-Identifier: Apache-2.0

//! Shared per-session canonical event fan-out for SSE subscribers.
//!
//! One pump per active session per server queries `session_events` after the
//! last published sequence, serializes each canonical frame once, and shares
//! the immutable bytes with all local subscribers. Subscribers replay from
//! `list_session_events_after` on connect, lag, or a sequence gap; the shared
//! session pump also catches up after notification loss or listener reconnect,
//! so idle connections never poll the database on their own.
//!
//! Session-token claim fences are polled through one shared batch per
//! workspace instead of one query per SSE connection.

use std::collections::HashMap;
use std::io::Write as _;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use bytes::Bytes;
use ma_store::sessions::SessionEventRow;
use ma_store::sessions::projection::{needs_primary_projection, project_event_payload};
use ma_store::work::SessionFence;
use ma_store::{Store, StoreError};
use tokio::sync::{Notify, broadcast, watch};
use tokio::time::MissedTickBehavior;

use crate::fence_monitor::FenceMonitor;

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
        let event_id = row
            .data
            .get("id")
            .and_then(|value| value.as_str())
            .map(str::to_owned);
        let own_payload = project_event_payload(row, false, primary_thread_id);
        let frame = if row.event_type == ma_harness::events::THREAD_CONTEXT_COMPACTED_EVENT_TYPE {
            let public = ma_harness::events::public_event_payload(&row.event_type, &own_payload);
            canonical_frame(&row.event_type, row.seq, &public)
        } else {
            canonical_frame(&row.event_type, row.seq, &own_payload)
        };
        let primary_frame = if needs_primary_projection(row, primary_thread_id) {
            let primary_payload = project_event_payload(row, true, primary_thread_id);
            Some(canonical_frame(&row.event_type, row.seq, &primary_payload))
        } else {
            None
        };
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

struct SessionChannel {
    workspace_id: String,
    session_id: String,
    primary_thread_id: String,
    tx: broadcast::Sender<SessionEventFrame>,
    wake: Notify,
    published_seq: AtomicI64,
}

/// Lazily started fan-out registry shared by the router's `AppState`.
pub struct SessionEventFanout {
    store: Store,
    started: tokio::sync::OnceCell<()>,
    channels: Arc<Mutex<HashMap<String, Weak<SessionChannel>>>>,
    fences: FenceMonitor,
}

impl std::fmt::Debug for SessionEventFanout {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SessionEventFanout")
            .finish_non_exhaustive()
    }
}

impl SessionEventFanout {
    /// Creates a lazy fan-out registry backed by `store`.
    #[must_use]
    pub fn new(store: Store) -> Self {
        Self {
            fences: FenceMonitor::new(store.clone()),
            store,
            started: tokio::sync::OnceCell::new(),
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn wake_all_channels(channels: &Mutex<HashMap<String, Weak<SessionChannel>>>) {
        let active: Vec<Arc<SessionChannel>> = channels
            .lock()
            .map(|map| map.values().filter_map(Weak::upgrade).collect())
            .unwrap_or_default();
        for channel in active {
            channel.wake.notify_one();
        }
    }

    async fn ensure_listener(&self) -> Result<(), StoreError> {
        self.started
            .get_or_try_init(|| async {
                let mut receiver = self.store.subscribe_session_events().await?;
                let channels = Arc::clone(&self.channels);
                let store = self.store.clone();
                tokio::spawn(async move {
                    loop {
                        match receiver.recv().await {
                            Ok(notice) => {
                                let channel = channels.lock().ok().and_then(|map| {
                                    map.get(&notice.session_id).and_then(Weak::upgrade)
                                });
                                if let Some(channel) = channel {
                                    channel.wake.notify_one();
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                Self::wake_all_channels(&channels);
                            }
                            Err(broadcast::error::RecvError::Closed) => {
                                tokio::time::sleep(Duration::from_millis(500)).await;
                                match store.subscribe_session_events().await {
                                    Ok(next) => {
                                        receiver = next;
                                        // Catch up any events committed while the
                                        // shared listener was disconnected.
                                        Self::wake_all_channels(&channels);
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
                });
                Ok::<(), StoreError>(())
            })
            .await
            .map(|_| ())
    }

    fn prune_dead_locked(map: &mut HashMap<String, Weak<SessionChannel>>) {
        map.retain(|_, channel| channel.strong_count() > 0);
    }

    /// Subscribes to shared canonical frames for one session.
    ///
    /// The returned receiver may lag under a slow subscriber; the SSE loop
    /// resolves lag and sequence gaps from `session_events` replay.
    pub async fn subscribe(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<broadcast::Receiver<SessionEventFrame>, StoreError> {
        self.ensure_listener().await?;
        if let Ok(mut map) = self.channels.lock() {
            Self::prune_dead_locked(&mut map);
            if let Some(channel) = map.get(session_id).and_then(Weak::upgrade) {
                return Ok(channel.tx.subscribe());
            }
        }
        let primary_thread_id = self
            .store
            .with_workspace_context(
                workspace_id,
                self.store
                    .session_primary_thread_id(workspace_id, session_id),
            )
            .await
            .map_err(|error| {
                tracing::debug!(%error, "session fan-out primary thread lookup unavailable");
                error
            })?;
        let published_seq = self
            .store
            .with_workspace_context(
                workspace_id,
                self.store
                    .max_session_event_seq_raw(workspace_id, session_id),
            )
            .await
            .map_err(|error| {
                tracing::debug!(%error, "session fan-out subscription unavailable");
                error
            })?;
        let (tx, _) = broadcast::channel(FANOUT_CHANNEL_CAPACITY);
        let channel = Arc::new(SessionChannel {
            workspace_id: workspace_id.to_owned(),
            session_id: session_id.to_owned(),
            primary_thread_id,
            tx,
            wake: Notify::new(),
            published_seq: AtomicI64::new(published_seq),
        });
        let mut map = self
            .channels
            .lock()
            .map_err(|_| StoreError::Invalid("session fan-out registry unavailable".to_owned()))?;
        Self::prune_dead_locked(&mut map);
        if let Some(existing) = map.get(session_id).and_then(Weak::upgrade) {
            return Ok(existing.tx.subscribe());
        }
        let receiver = channel.tx.subscribe();
        map.insert(session_id.to_owned(), Arc::downgrade(&channel));
        drop(map);
        let pump_channel = Arc::clone(&channel);
        let pump_store = self.store.clone();
        let pump_registry = Arc::clone(&self.channels);
        tokio::spawn(async move {
            run_session_pump(pump_store, pump_registry, pump_channel).await;
        });
        Ok(receiver)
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

async fn run_session_pump(
    store: Store,
    registry: Arc<Mutex<HashMap<String, Weak<SessionChannel>>>>,
    channel: Arc<SessionChannel>,
) {
    let mut idle = tokio::time::interval_at(
        tokio::time::Instant::now() + FANOUT_IDLE_CHECK_INTERVAL,
        FANOUT_IDLE_CHECK_INTERVAL,
    );
    idle.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = channel.wake.notified() => {}
            _ = idle.tick() => {}
        }
        if channel.tx.receiver_count() == 0 {
            let mut exit = false;
            if let Ok(mut map) = registry.lock() {
                if channel.tx.receiver_count() == 0 {
                    map.remove(&channel.session_id);
                    exit = true;
                }
            } else {
                exit = true;
            }
            if exit {
                return;
            }
            continue;
        }
        let mut error_backoff = Duration::from_millis(250);
        loop {
            if channel.tx.receiver_count() == 0 {
                break;
            }
            let after = channel.published_seq.load(Ordering::Acquire);
            let rows = store
                .with_workspace_context(
                    &channel.workspace_id,
                    store.list_session_events_after_raw(
                        &channel.workspace_id,
                        &channel.session_id,
                        after,
                        FANOUT_PAGE_LIMIT,
                    ),
                )
                .await;
            crate::metrics::global().sse_fanout_query();
            match rows {
                Ok(rows) if rows.is_empty() => break,
                Ok(rows) => {
                    error_backoff = Duration::from_millis(250);
                    let full_page = rows.len() >= usize::try_from(FANOUT_PAGE_LIMIT).unwrap_or(200);
                    let mut last_seq = after;
                    for row in rows {
                        last_seq = row.seq;
                        let frame =
                            SessionEventFrame::from_row(&row, Some(&channel.primary_thread_id));
                        crate::metrics::global().sse_fanout_frame();
                        if channel.tx.send(frame).is_err() {
                            return;
                        }
                    }
                    channel.published_seq.store(last_seq, Ordering::Release);
                    if !full_page {
                        break;
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        session_id = %channel.session_id,
                        %error,
                        "session event fan-out query failed"
                    );
                    tokio::time::sleep(error_backoff).await;
                    error_backoff = (error_backoff * 2).min(Duration::from_secs(2));
                    continue;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
