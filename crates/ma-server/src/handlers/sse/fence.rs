// SPDX-License-Identifier: Apache-2.0

//! Claim-fence watch shared by SSE streaming connections.

use bytes::Bytes;
use ma_store::work::SessionFence;
use tokio::sync::watch;

use super::EventSender;
use crate::state::AppState;

/// Optional claim-fence watch for one SSE connection.
pub(super) struct FenceWatch {
    pub(super) receiver: Option<watch::Receiver<bool>>,
}

impl FenceWatch {
    pub(super) fn inactive() -> Self {
        Self { receiver: None }
    }

    pub(super) async fn acquire(state: &AppState, fence: &SessionFence) -> Option<Self> {
        if !matches!(state.store.is_session_fence_alive(fence).await, Ok(true)) {
            return None;
        }
        match state.session_fanout.watch_fence(fence).await {
            Ok(watch) if *watch.borrow() => Some(Self {
                receiver: Some(watch),
            }),
            Ok(_) => None,
            Err(error) => {
                tracing::warn!(%error, "session fence monitor unavailable");
                None
            }
        }
    }

    pub(super) fn is_active(&self) -> bool {
        self.receiver.is_some()
    }

    pub(super) fn is_dead(&self) -> bool {
        self.receiver.as_ref().is_some_and(|watch| !*watch.borrow())
    }

    pub(super) async fn revoked(&mut self) {
        let Some(watch) = self.receiver.as_mut() else {
            std::future::pending::<()>().await;
            return;
        };
        let _ = watch.wait_for(|alive| !*alive).await;
    }

    pub(super) async fn send_canonical(&mut self, tx: &EventSender, bytes: Bytes) -> bool {
        if self.is_dead() {
            return false;
        }
        if let Some(watch) = self.receiver.as_mut() {
            tokio::select! {
                result = tx.send(Ok(bytes)) => result.is_ok(),
                () = wait_revoked(watch) => false,
            }
        } else {
            tx.send(Ok(bytes)).await.is_ok()
        }
    }
}

async fn wait_revoked(watch: &mut watch::Receiver<bool>) {
    let _ = watch.wait_for(|alive| !*alive).await;
}
