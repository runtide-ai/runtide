// SPDX-License-Identifier: Apache-2.0

//! Local ephemeral session preview fan-out.
//!
//! Preview frames are intentionally local and lossy: they never touch the
//! durable event log or Postgres `NOTIFY`, and subscribers connected to a
//! different replica rely on canonical events for the final content.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use bytes::Bytes;
use tokio::sync::broadcast;

use crate::{Store, StoreError};

/// Ephemeral live preview frame for an SSE subscriber (never stored).
#[derive(Debug, Clone)]
pub struct SessionPreview {
    /// Owning session id.
    pub session_id: String,
    /// Optional thread id.
    pub thread_id: Option<String>,
    /// SSE event name (`event_start` or `event_delta`).
    pub event: String,
    /// JSON payload.
    pub data: serde_json::Value,
}

fn push_json_payload(frame: &mut Vec<u8>, data: &serde_json::Value) {
    let payload_start = frame.len();
    if serde_json::to_writer(&mut *frame, data).is_err() {
        frame.truncate(payload_start);
        frame.extend_from_slice(b"{}");
    }
}

impl SessionPreview {
    /// Serializes this preview into its exact SSE wire frame.
    #[must_use]
    pub fn sse_frame(&self) -> Bytes {
        let mut frame = Vec::with_capacity(self.event.len() + 64);
        frame.extend_from_slice(b"event: ");
        frame.extend_from_slice(self.event.as_bytes());
        frame.extend_from_slice(b"\ndata: ");
        push_json_payload(&mut frame, &self.data);
        frame.extend_from_slice(b"\n\n");
        Bytes::from(frame)
    }
}

/// Pre-serialized preview frame shared by every local subscriber.
#[derive(Debug, Clone)]
pub struct SessionPreviewFrame {
    /// Preview metadata and payload.
    pub preview: Arc<SessionPreview>,
    /// Serialized SSE wire bytes.
    pub frame: Bytes,
}

impl SessionPreviewFrame {
    /// Serializes `preview` once for sharing across local subscribers.
    #[must_use]
    pub fn new(preview: SessionPreview) -> Self {
        let frame = preview.sse_frame();
        Self {
            preview: Arc::new(preview),
            frame,
        }
    }
}

const PREVIEW_CHANNEL_CAPACITY: usize = 512;

struct PreviewChannel {
    tx: broadcast::Sender<SessionPreviewFrame>,
}

type PreviewChannelMap = HashMap<String, HashMap<String, Weak<PreviewChannel>>>;

impl PreviewChannel {
    fn subscribe(self: &Arc<Self>) -> SessionPreviewSubscription {
        SessionPreviewSubscription {
            receiver: self.tx.subscribe(),
            _channel: Arc::clone(self),
        }
    }
}

/// Session-scoped subscription to local ephemeral preview frames.
pub struct SessionPreviewSubscription {
    receiver: broadcast::Receiver<SessionPreviewFrame>,
    _channel: Arc<PreviewChannel>,
}

impl fmt::Debug for SessionPreviewSubscription {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionPreviewSubscription")
            .finish_non_exhaustive()
    }
}

impl SessionPreviewSubscription {
    /// Receives the next preview frame for this session.
    pub async fn recv(&mut self) -> Result<SessionPreviewFrame, broadcast::error::RecvError> {
        self.receiver.recv().await
    }

    /// Receives an already-queued preview frame without waiting.
    pub fn try_recv(&mut self) -> Result<SessionPreviewFrame, broadcast::error::TryRecvError> {
        self.receiver.try_recv()
    }
}

/// Broadcast registry of local preview subscribers keyed by session and workspace.
#[derive(Clone)]
pub(crate) struct PreviewFanout {
    session_previews: broadcast::Sender<SessionPreview>,
    preview_channels: Arc<Mutex<PreviewChannelMap>>,
}

impl PreviewFanout {
    pub(crate) fn new() -> Self {
        let (session_previews, _) = broadcast::channel(PREVIEW_CHANNEL_CAPACITY);
        Self {
            session_previews,
            preview_channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(crate) fn subscribe_all(&self) -> broadcast::Receiver<SessionPreview> {
        self.session_previews.subscribe()
    }

    fn prune_preview_channels(channels: &mut PreviewChannelMap) {
        channels.retain(|_, per_session| {
            per_session.retain(|_, channel| channel.strong_count() > 0);
            !per_session.is_empty()
        });
    }

    pub(crate) fn subscribe_session_preview_frames(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionPreviewSubscription, StoreError> {
        let mut channels = self
            .preview_channels
            .lock()
            .map_err(|_| StoreError::Invalid("preview channel registry unavailable".to_owned()))?;
        Self::prune_preview_channels(&mut channels);
        if let Some(channel) = channels
            .get(session_id)
            .and_then(|per_session| per_session.get(workspace_id))
            .and_then(Weak::upgrade)
        {
            return Ok(channel.subscribe());
        }
        let (tx, _) = broadcast::channel(PREVIEW_CHANNEL_CAPACITY);
        let channel = Arc::new(PreviewChannel { tx });
        let subscription = channel.subscribe();
        channels
            .entry(session_id.to_owned())
            .or_default()
            .insert(workspace_id.to_owned(), Arc::downgrade(&channel));
        Ok(subscription)
    }

    fn scoped_preview_target(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Option<Arc<PreviewChannel>> {
        let Ok(mut channels) = self.preview_channels.lock() else {
            return None;
        };
        let mut remove_session = false;
        let channel = if let Some(per_session) = channels.get_mut(session_id) {
            match per_session.get(workspace_id).map(Weak::upgrade) {
                Some(Some(channel)) => Some(channel),
                Some(None) => {
                    per_session.remove(workspace_id);
                    remove_session = per_session.is_empty();
                    None
                }
                None => None,
            }
        } else {
            None
        };
        if remove_session {
            channels.remove(session_id);
        }
        channel
    }

    fn legacy_preview_targets(&self, session_id: &str) -> Vec<Arc<PreviewChannel>> {
        let Ok(mut channels) = self.preview_channels.lock() else {
            return Vec::new();
        };
        let mut targets = Vec::new();
        let mut remove_session = false;
        if let Some(per_session) = channels.get_mut(session_id) {
            per_session.retain(|_, weak| match weak.upgrade() {
                Some(channel) => {
                    targets.push(channel);
                    true
                }
                None => false,
            });
            remove_session = per_session.is_empty();
        }
        if remove_session {
            channels.remove(session_id);
        }
        targets
    }

    fn deliver_preview<I>(&self, targets: I, has_session_receivers: bool, preview: SessionPreview)
    where
        I: IntoIterator<Item = Arc<PreviewChannel>>,
    {
        let global_receivers = self.session_previews.receiver_count() > 0;
        if !global_receivers && !has_session_receivers {
            return;
        }
        let frame = SessionPreviewFrame::new(preview);
        if global_receivers {
            let _ = self.session_previews.send((*frame.preview).clone());
        }
        for channel in targets {
            if channel.tx.receiver_count() > 0 {
                let _ = channel.tx.send(frame.clone());
            }
        }
    }

    pub(crate) fn publish_session_preview(
        &self,
        workspace_id: Option<&str>,
        preview: SessionPreview,
    ) {
        match workspace_id {
            Some(workspace_id) => {
                let target = self.scoped_preview_target(workspace_id, &preview.session_id);
                let has_session_receivers = target
                    .as_ref()
                    .is_some_and(|channel| channel.tx.receiver_count() > 0);
                self.deliver_preview(target, has_session_receivers, preview);
            }
            None => {
                let targets = self.legacy_preview_targets(&preview.session_id);
                let has_session_receivers = targets
                    .iter()
                    .any(|channel| channel.tx.receiver_count() > 0);
                self.deliver_preview(targets, has_session_receivers, preview);
            }
        }
    }
}

impl Store {
    /// Subscribes to all ephemeral session preview frames on this server instance.
    ///
    /// Preview frames are intentionally local and lossy: they never touch the
    /// durable event log or Postgres `NOTIFY`, and subscribers connected to a
    /// different replica rely on canonical events for the final content.
    pub async fn subscribe_session_previews(
        &self,
    ) -> Result<broadcast::Receiver<SessionPreview>, StoreError> {
        Ok(self.notification_hub().await?.previews().subscribe_all())
    }

    /// Subscribes to ephemeral preview frames for one workspace session.
    ///
    /// The subscription only receives frames published for that session on this
    /// server instance; other sessions never wake it.
    pub async fn subscribe_session_previews_for(
        &self,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<SessionPreviewSubscription, StoreError> {
        let hub = self.notification_hub().await?;
        hub.previews()
            .subscribe_session_preview_frames(workspace_id, session_id)
    }

    /// Publishes an ephemeral session preview frame to local subscribers.
    pub async fn publish_session_preview(&self, preview: SessionPreview) {
        let Ok(hub) = self.notification_hub().await else {
            return;
        };
        hub.previews().publish_session_preview(None, preview);
    }

    /// Publishes an ephemeral session preview frame scoped to its workspace.
    pub async fn publish_session_preview_in_workspace(
        &self,
        workspace_id: &str,
        preview: SessionPreview,
    ) {
        let Ok(hub) = self.notification_hub().await else {
            return;
        };
        hub.previews()
            .publish_session_preview(Some(workspace_id), preview);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_preview(session_id: &str) -> SessionPreview {
        SessionPreview {
            session_id: session_id.to_owned(),
            thread_id: Some("thr_1".to_owned()),
            event: "event_delta".to_owned(),
            data: serde_json::json!({"type": "event_delta"}),
        }
    }

    #[tokio::test]
    async fn session_preview_subscriptions_isolate_sessions_and_workspaces() {
        let hub = PreviewFanout::new();
        let mut first = hub
            .subscribe_session_preview_frames("ws_1", "sesn_1")
            .expect("first");
        let mut second = hub
            .subscribe_session_preview_frames("ws_1", "sesn_1")
            .expect("second");
        let mut other_session = hub
            .subscribe_session_preview_frames("ws_1", "sesn_2")
            .expect("other session");
        let mut other_workspace = hub
            .subscribe_session_preview_frames("ws_2", "sesn_1")
            .expect("other workspace");

        hub.publish_session_preview(Some("ws_1"), test_preview("sesn_1"));
        let first_frame = first.try_recv().expect("first frame");
        let second_frame = second.try_recv().expect("second frame");
        assert_eq!(first_frame.frame, second_frame.frame);
        assert!(std::ptr::eq(
            first_frame.frame.as_ptr(),
            second_frame.frame.as_ptr()
        ));
        assert_eq!(
            std::str::from_utf8(&first_frame.frame).expect("utf8"),
            "event: event_delta\ndata: {\"type\":\"event_delta\"}\n\n"
        );
        assert!(matches!(
            other_session.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            other_workspace.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        hub.publish_session_preview(Some("wrong_ws"), test_preview("sesn_1"));
        assert!(matches!(
            first.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn session_preview_channels_are_pruned_after_subscribers_drop() {
        let hub = PreviewFanout::new();
        let first = hub
            .subscribe_session_preview_frames("ws_1", "sesn_1")
            .expect("first");
        let second = hub
            .subscribe_session_preview_frames("ws_1", "sesn_2")
            .expect("second");
        assert_eq!(hub.preview_channels.lock().expect("channels").len(), 2);
        drop(first);
        drop(second);
        let _replacement = hub
            .subscribe_session_preview_frames("ws_1", "sesn_3")
            .expect("replacement");
        assert_eq!(hub.preview_channels.lock().expect("channels").len(), 1);
    }
}
