// SPDX-License-Identifier: Apache-2.0

//! Per-session channel state, sharded registry, and sequence-safe local/pumped publishing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use ma_store::sessions::{SessionEventRow, SessionStreamState};
use tokio::sync::{Notify, broadcast};
use tokio::task::AbortHandle;

use super::{SessionEventFrame, SessionSubscription};

const CHANNEL_SHARDS: usize = 16;
type ChannelMap = HashMap<String, Weak<SessionChannel>>;

pub(super) struct SessionChannel {
    pub(super) workspace_id: String,
    pub(super) session_id: String,
    pub(super) primary_thread_id: String,
    pub(super) tx: broadcast::Sender<SessionEventFrame>,
    pub(super) wake: Notify,
    pub(super) published_seq: AtomicI64,
    publish_lock: Mutex<i64>,
    pub(super) pump_abort: Mutex<Option<AbortHandle>>,
}

impl SessionChannel {
    pub(super) fn new(
        workspace_id: String,
        session_id: String,
        primary_thread_id: String,
        tx: broadcast::Sender<SessionEventFrame>,
        initial_seq: i64,
    ) -> Self {
        Self {
            workspace_id,
            session_id,
            primary_thread_id,
            tx,
            wake: Notify::new(),
            published_seq: AtomicI64::new(initial_seq),
            publish_lock: Mutex::new(initial_seq),
            pump_abort: Mutex::new(None),
        }
    }

    pub(super) fn subscribe(&self, terminated: bool, max_seq: i64) -> SessionSubscription {
        SessionSubscription {
            receiver: self.tx.subscribe(),
            primary_thread_id: self.primary_thread_id.clone(),
            max_seq,
            terminated,
        }
    }

    pub(super) fn published_seq(&self) -> i64 {
        self.published_seq.load(Ordering::Acquire)
    }

    /// Publishes already-committed local rows directly to local subscribers when they
    /// immediately follow `published_seq`.
    ///
    /// Already-published rows (`seq <= published`) are skipped idempotently. If a
    /// sequence gap is detected (`seq > published + 1`, for example from another
    /// replica or an in-flight concurrent writer), local push stops before the gap
    /// and wakes the DB pump so subscribers never observe skipped frames.
    pub(super) fn publish_committed(&self, rows: &[SessionEventRow]) {
        if rows.is_empty() || self.tx.receiver_count() == 0 {
            return;
        }
        let mut sorted: Vec<&SessionEventRow> = rows.iter().collect();
        sorted.sort_by_key(|row| row.seq);
        let mut need_pump = false;
        {
            let mut published = match self.publish_lock.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            for row in sorted {
                if row.seq <= *published {
                    continue;
                }
                if row.seq > *published + 1 {
                    need_pump = true;
                    break;
                }
                let frame = SessionEventFrame::from_row(row, Some(&self.primary_thread_id));
                crate::metrics::global().sse_fanout_frame();
                if self.tx.send(frame).is_err() {
                    return;
                }
                *published = row.seq;
                self.published_seq.store(row.seq, Ordering::Release);
            }
        }
        if need_pump {
            self.wake.notify_one();
        }
    }

    /// Publishes rows fetched in ascending sequence order from PostgreSQL by the
    /// session pump, skipping any rows already pushed locally.
    ///
    /// Returns `false` when all subscribers have disconnected.
    pub(super) fn publish_pumped(&self, rows: &[SessionEventRow]) -> bool {
        let mut published = match self.publish_lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        for row in rows {
            if row.seq <= *published {
                continue;
            }
            let frame = SessionEventFrame::from_row(row, Some(&self.primary_thread_id));
            crate::metrics::global().sse_fanout_frame();
            if self.tx.send(frame).is_err() {
                return false;
            }
            *published = row.seq;
            self.published_seq.store(row.seq, Ordering::Release);
        }
        true
    }
}

#[derive(Default)]
pub(super) struct ChannelRegistry {
    shards: [Mutex<ChannelMap>; CHANNEL_SHARDS],
}

impl ChannelRegistry {
    pub(super) fn shard(&self, session_id: &str) -> &Mutex<ChannelMap> {
        let hash = session_id.bytes().fold(0usize, |h, b| {
            h.wrapping_mul(31).wrapping_add(usize::from(b))
        });
        self.shards
            .get(hash % CHANNEL_SHARDS)
            .unwrap_or(&self.shards[0])
    }

    pub(super) fn get(&self, session_id: &str) -> Option<Arc<SessionChannel>> {
        let map = self.shard(session_id).lock().ok()?;
        map.get(session_id).and_then(Weak::upgrade)
    }

    pub(super) fn subscribe_existing(
        &self,
        session_id: &str,
        state: &SessionStreamState,
    ) -> Option<SessionSubscription> {
        let map = self.shard(session_id).lock().ok()?;
        map.get(session_id)
            .and_then(Weak::upgrade)
            .map(|channel| channel.subscribe(state.terminated, state.max_seq))
    }

    pub(super) fn active(&self) -> Vec<Arc<SessionChannel>> {
        self.shards
            .iter()
            .filter_map(|shard| shard.lock().ok())
            .flat_map(|map| map.values().filter_map(Weak::upgrade).collect::<Vec<_>>())
            .collect()
    }
}
