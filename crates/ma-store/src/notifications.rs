// SPDX-License-Identifier: Apache-2.0

//! Postgres `LISTEN` bridge and local broadcast fan-out for store notifications.

use std::time::Duration;

use sqlx::postgres::PgListener;
use tokio::sync::{broadcast, watch};

use crate::previews::PreviewFanout;
use crate::{Store, StoreError};

const NOTIFICATION_CHANNEL_CAPACITY: usize = 512;
const NOTIFICATION_READY_TIMEOUT: Duration = Duration::from_secs(5);

/// Wakeup payload for a committed session event notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEventNotice {
    /// Owning workspace when the publisher included it.
    pub workspace_id: Option<String>,
    /// Owning session id.
    pub session_id: String,
}

/// Broadcast channels fed by the Postgres notification listener.
#[derive(Clone)]
pub(crate) struct NotificationHub {
    session_events: broadcast::Sender<SessionEventNotice>,
    environment_work: broadcast::Sender<String>,
    previews: PreviewFanout,
    listener_ready: watch::Receiver<bool>,
}

impl NotificationHub {
    pub(crate) fn previews(&self) -> &PreviewFanout {
        &self.previews
    }
}

impl Store {
    pub(crate) async fn notification_hub(&self) -> Result<NotificationHub, StoreError> {
        let hub = self
            .notifications
            .get_or_try_init(|| async {
                let (session_events, _) = broadcast::channel(NOTIFICATION_CHANNEL_CAPACITY);
                let (environment_work, _) = broadcast::channel(NOTIFICATION_CHANNEL_CAPACITY);
                let (ready_sender, listener_ready) = watch::channel(false);
                let hub = NotificationHub {
                    session_events,
                    environment_work,
                    previews: PreviewFanout::new(),
                    listener_ready,
                };
                let database_url = self.listen_database_url.clone();
                let task_hub = hub.clone();
                tokio::spawn(async move {
                    loop {
                        match PgListener::connect(&database_url).await {
                            Ok(mut listener) => {
                                let listened = listener.listen("session_events").await.is_ok()
                                    && listener.listen("environment_work").await.is_ok();
                                if !listened {
                                    let _ = ready_sender.send(false);
                                    tracing::warn!("failed to listen on notification channels");
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                    continue;
                                }
                                let _ = ready_sender.send(true);
                                loop {
                                    match listener.recv().await {
                                        Ok(notification) => {
                                            let payload = notification.payload().to_owned();
                                            match notification.channel() {
                                                "session_events" => {
                                                    let _ = task_hub.session_events.send(
                                                        decode_session_event_notice(&payload),
                                                    );
                                                }
                                                "environment_work" => {
                                                    let _ = task_hub.environment_work.send(payload);
                                                }
                                                _ => {}
                                            }
                                        }
                                        Err(error) => {
                                            tracing::warn!(%error, "notification listener stopped");
                                            let _ = ready_sender.send(false);
                                            break;
                                        }
                                    }
                                }
                            }
                            Err(error) => {
                                let _ = ready_sender.send(false);
                                tracing::warn!(%error, "failed to connect notification listener");
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                });
                Ok::<_, StoreError>(hub)
            })
            .await?;
        Ok(hub.clone())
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
        };
    }
    SessionEventNotice {
        workspace_id: None,
        session_id: payload.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_event_notice_decodes_structured_and_legacy_payloads() {
        let notice =
            decode_session_event_notice(r#"{"workspace_id":"ws_1","session_id":"sesn_1"}"#);
        assert_eq!(
            notice,
            SessionEventNotice {
                workspace_id: Some("ws_1".to_owned()),
                session_id: "sesn_1".to_owned(),
            }
        );
        let legacy = decode_session_event_notice("sesn_2");
        assert_eq!(
            legacy,
            SessionEventNotice {
                workspace_id: None,
                session_id: "sesn_2".to_owned(),
            }
        );
    }
}
