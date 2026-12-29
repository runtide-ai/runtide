// SPDX-License-Identifier: Apache-2.0

//! Postgres `LISTEN` bridge and local broadcast fan-out for store notifications.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::postgres::PgListener;
use sqlx::{Postgres, Transaction};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::previews::PreviewFanout;
use crate::{Store, StoreError};

const NOTIFICATION_CHANNEL_CAPACITY: usize = 512;
const NOTIFICATION_READY_TIMEOUT: Duration = Duration::from_secs(5);
const NOTIFICATION_RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Wakeup payload for a committed session event notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEventNotice {
    /// Owning workspace when the publisher included it.
    pub workspace_id: Option<String>,
    /// Owning session id.
    pub session_id: String,
    /// Highest committed sequence covered by this notification, when known.
    pub max_seq: Option<i64>,
}

/// Broadcast channels fed by the Postgres notification listener.
#[derive(Clone)]
pub(crate) struct NotificationHub {
    session_events: broadcast::Sender<SessionEventNotice>,
    environment_work: broadcast::Sender<String>,
    previews: PreviewFanout,
    listener_ready: watch::Receiver<bool>,
    _listener: Arc<NotificationListenerGuard>,
}

/// Aborts the listener task when the last hub clone is dropped.
struct NotificationListenerGuard {
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for NotificationListenerGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = self.handle.lock()
            && let Some(handle) = slot.take()
        {
            handle.abort();
        }
    }
}

impl NotificationHub {
    pub(crate) fn previews(&self) -> &PreviewFanout {
        &self.previews
    }
}

impl Store {
    /// Starts the Postgres notification listener with `shutdown` cancelling its
    /// connect, listen, and reconnect loop when signaled.
    ///
    /// Must be called before the first notification subscription; later calls
    /// return the already-started listener unchanged.
    pub async fn start_notification_listener(&self, shutdown: watch::Receiver<bool>) {
        drop(self.notification_hub_instance(Some(shutdown)).await);
    }

    pub(crate) async fn notification_hub(&self) -> Result<NotificationHub, StoreError> {
        Ok(self.notification_hub_instance(None).await)
    }

    async fn notification_hub_instance(
        &self,
        shutdown: Option<watch::Receiver<bool>>,
    ) -> NotificationHub {
        self.notifications
            .get_or_init(|| async {
                init_notification_hub(self.listen_database_url.clone(), shutdown)
            })
            .await
            .clone()
    }

    async fn notification_hub_ready(&self) -> Result<NotificationHub, StoreError> {
        let hub = self.notification_hub().await?;
        if !*hub.listener_ready.borrow() {
            let mut ready = hub.listener_ready.clone();
            let _ = tokio::time::timeout(
                NOTIFICATION_READY_TIMEOUT,
                ready.wait_for(|is_ready| *is_ready),
            )
            .await;
        }
        Ok(hub)
    }

    /// Subscribes to committed session event wakeups.
    pub async fn subscribe_session_events(
        &self,
    ) -> Result<broadcast::Receiver<SessionEventNotice>, StoreError> {
        Ok(self
            .notification_hub_ready()
            .await?
            .session_events
            .subscribe())
    }

    /// Subscribes to environment work notifications (payload = environment id).
    pub async fn subscribe_environment_work(
        &self,
    ) -> Result<broadcast::Receiver<String>, StoreError> {
        Ok(self
            .notification_hub_ready()
            .await?
            .environment_work
            .subscribe())
    }

    /// Subscribes to listener readiness transitions.
    ///
    /// The returned receiver yields `false` while the Postgres `LISTEN` connection is
    /// unavailable or reconnecting, and `true` once it is listening again. Callers can use
    /// the false-to-true transition to invalidate any cached notification-derived state.
    pub async fn subscribe_listener_readiness(&self) -> Result<watch::Receiver<bool>, StoreError> {
        Ok(self.notification_hub().await?.listener_ready.clone())
    }

    pub(crate) async fn notify_session(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
    ) -> Result<(), StoreError> {
        Self::notify_session_max_seq(tx, workspace_id, session_id, None).await
    }

    pub(crate) async fn notify_session_max_seq(
        tx: &mut Transaction<'_, Postgres>,
        workspace_id: &str,
        session_id: &str,
        max_seq: Option<i64>,
    ) -> Result<(), StoreError> {
        let payload = session_notification_payload(workspace_id, session_id, max_seq);
        sqlx::query("SELECT pg_notify('session_events', $1)")
            .bind(payload)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
}

fn init_notification_hub(
    database_url: String,
    shutdown: Option<watch::Receiver<bool>>,
) -> NotificationHub {
    let (session_events, _) = broadcast::channel(NOTIFICATION_CHANNEL_CAPACITY);
    let (environment_work, _) = broadcast::channel(NOTIFICATION_CHANNEL_CAPACITY);
    let (ready_sender, listener_ready) = watch::channel(false);
    let handle = tokio::spawn(run_notification_listener(
        database_url,
        session_events.clone(),
        environment_work.clone(),
        ready_sender,
        shutdown,
    ));
    NotificationHub {
        session_events,
        environment_work,
        previews: PreviewFanout::new(),
        listener_ready,
        _listener: Arc::new(NotificationListenerGuard {
            handle: Mutex::new(Some(handle)),
        }),
    }
}

async fn run_notification_listener(
    database_url: String,
    session_events: broadcast::Sender<SessionEventNotice>,
    environment_work: broadcast::Sender<String>,
    ready: watch::Sender<bool>,
    mut shutdown: Option<watch::Receiver<bool>>,
) {
    loop {
        let connected = tokio::select! {
            () = wait_for_shutdown(&mut shutdown) => return,
            result = PgListener::connect(&database_url) => result,
        };
        match connected {
            Ok(mut listener) => {
                let listened = tokio::select! {
                    () = wait_for_shutdown(&mut shutdown) => return,
                    listened = listen_channels(&mut listener) => listened,
                };
                if !listened {
                    let _ = ready.send_replace(false);
                    tracing::warn!("failed to listen on notification channels");
                } else {
                    let _ = ready.send_replace(true);
                    if !forward_notifications(
                        &mut listener,
                        &session_events,
                        &environment_work,
                        &ready,
                        &mut shutdown,
                    )
                    .await
                    {
                        return;
                    }
                }
            }
            Err(error) => {
                let _ = ready.send_replace(false);
                tracing::warn!(%error, "failed to connect notification listener");
            }
        }
        if wait_for_retry(&mut shutdown).await {
            return;
        }
    }
}

async fn listen_channels(listener: &mut PgListener) -> bool {
    listener.listen("session_events").await.is_ok()
        && listener.listen("environment_work").await.is_ok()
}

async fn forward_notifications(
    listener: &mut PgListener,
    session_events: &broadcast::Sender<SessionEventNotice>,
    environment_work: &broadcast::Sender<String>,
    ready: &watch::Sender<bool>,
    shutdown: &mut Option<watch::Receiver<bool>>,
) -> bool {
    loop {
        let received = tokio::select! {
            () = wait_for_shutdown(shutdown) => return false,
            result = listener.recv() => result,
        };
        match received {
            Ok(notification) => {
                let payload = notification.payload().to_owned();
                match notification.channel() {
                    "session_events" => {
                        let _ = session_events.send(decode_session_event_notice(&payload));
                    }
                    "environment_work" => {
                        let _ = environment_work.send(payload);
                    }
                    _ => {}
                }
            }
            Err(error) => {
                tracing::warn!(%error, "notification listener stopped");
                let _ = ready.send_replace(false);
                return true;
            }
        }
    }
}

async fn wait_for_retry(shutdown: &mut Option<watch::Receiver<bool>>) -> bool {
    tokio::select! {
        () = wait_for_shutdown(shutdown) => true,
        () = tokio::time::sleep(NOTIFICATION_RETRY_INTERVAL) => false,
    }
}

async fn wait_for_shutdown(shutdown: &mut Option<watch::Receiver<bool>>) {
    let Some(receiver) = shutdown.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        if *receiver.borrow() {
            return;
        }
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

pub(crate) fn session_notification_payload_if(
    enabled: bool,
    workspace_id: &str,
    session_id: &str,
) -> Option<String> {
    enabled.then(|| session_notification_payload(workspace_id, session_id, None))
}

pub(crate) fn session_notification_payload(
    workspace_id: &str,
    session_id: &str,
    max_seq: Option<i64>,
) -> String {
    match max_seq {
        Some(seq) => serde_json::json!({
            "workspace_id": workspace_id,
            "session_id": session_id,
            "max_seq": seq,
        }),
        None => serde_json::json!({
            "workspace_id": workspace_id,
            "session_id": session_id,
        }),
    }
    .to_string()
}

fn decode_session_event_notice(payload: &str) -> SessionEventNotice {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(payload)
        && let Some(session_id) = value.get("session_id").and_then(serde_json::Value::as_str)
    {
        return SessionEventNotice {
            workspace_id: value
                .get("workspace_id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            session_id: session_id.to_owned(),
            max_seq: value.get("max_seq").and_then(serde_json::Value::as_i64),
        };
    }
    SessionEventNotice {
        workspace_id: None,
        session_id: payload.to_owned(),
        max_seq: None,
    }
}

#[cfg(test)]
mod tests;
