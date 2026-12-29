// SPDX-License-Identifier: Apache-2.0

//! Preview-frame classification, pairing state, and lossy delivery.
//!
//! Backpressure may drop preview frames, but only in whole pairs: when an
//! `event_start` cannot be queued, its registration is rolled back so later
//! `event_delta` frames for that event are suppressed until the canonical
//! event arrives.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use ma_store::{SessionPreview, SessionPreviewFrame};
use tokio::sync::mpsc::error::TrySendError;

use super::EventSender;

const MAX_COMPLETED_PREVIEW_EVENTS: usize = 1024;
pub(super) const MAX_PENDING_PREVIEW_EVENTS: usize = 1024;

enum PreviewSend {
    Sent,
    Dropped,
    Closed,
}

fn send_preview(tx: &EventSender, preview: &SessionPreviewFrame) -> PreviewSend {
    match tx.try_send(Ok(preview.frame.clone())) {
        Ok(()) => PreviewSend::Sent,
        Err(TrySendError::Full(_)) => {
            tracing::debug!("dropped SSE preview frame for slow subscriber");
            PreviewSend::Dropped
        }
        Err(TrySendError::Closed(_)) => PreviewSend::Closed,
    }
}

/// Outcome of offering one matching preview frame to a subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreviewDelivery {
    /// Frame was filtered out or was not a valid pairing frame.
    Ignored,
    /// Frame was accepted; it was queued or dropped under backpressure.
    Accepted,
    /// Subscriber channel is closed.
    Closed,
}

/// Filters ephemeral preview frames by requested event types and canonical ordering.
pub(super) struct PreviewFilter {
    requested: BTreeSet<String>,
    event_types: HashMap<String, String>,
    pending: VecDeque<String>,
    completed: VecDeque<String>,
    completed_set: HashSet<String>,
}

fn start_identity(preview: &SessionPreview) -> Option<(&str, &str)> {
    let event = preview.data.get("event")?;
    let id = event.get("id")?.as_str()?;
    let event_type = event.get("type")?.as_str()?;
    Some((id, event_type))
}

impl PreviewFilter {
    pub(super) fn new(requested: BTreeSet<String>) -> Self {
        Self {
            requested,
            event_types: HashMap::new(),
            pending: VecDeque::new(),
            completed: VecDeque::new(),
            completed_set: HashSet::new(),
        }
    }

    pub(super) fn accept(&mut self, preview: &SessionPreview) -> bool {
        match preview.event.as_str() {
            "event_start" => {
                let Some((id, event_type)) = start_identity(preview) else {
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

    fn rollback_start(&mut self, preview: &SessionPreview) {
        if preview.event != "event_start" {
            return;
        }
        let Some((id, _)) = start_identity(preview) else {
            return;
        };
        self.event_types.remove(id);
        if let Some(index) = self.pending.iter().position(|pending| pending == id) {
            self.pending.remove(index);
        }
    }

    pub(super) fn clear_pending(&mut self) {
        self.event_types.clear();
        self.pending.clear();
    }

    pub(super) fn mark_canonical(&mut self, id: &str) {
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

/// Offers a preview frame to one subscriber, committing pairing state only
/// when the frame is queued. A dropped `event_start` is rolled back so later
/// deltas cannot arrive without their start.
pub(super) fn deliver_preview(
    filter: &mut PreviewFilter,
    tx: &EventSender,
    preview: &SessionPreviewFrame,
) -> PreviewDelivery {
    if !filter.accept(&preview.preview) {
        return PreviewDelivery::Ignored;
    }
    match send_preview(tx, preview) {
        PreviewSend::Sent => PreviewDelivery::Accepted,
        PreviewSend::Dropped => {
            filter.rollback_start(&preview.preview);
            PreviewDelivery::Accepted
        }
        PreviewSend::Closed => PreviewDelivery::Closed,
    }
}
