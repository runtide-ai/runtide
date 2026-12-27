// SPDX-License-Identifier: Apache-2.0

//! Unit tests for Postgres notification decoding and listener cancellation.

use super::*;

#[test]
fn session_event_notice_decodes_structured_and_legacy_payloads() {
    let notice = decode_session_event_notice(
        r#"{"workspace_id":"ws_1","session_id":"sesn_1","max_seq":42}"#,
    );
    assert_eq!(
        notice,
        SessionEventNotice {
            workspace_id: Some("ws_1".to_owned()),
            session_id: "sesn_1".to_owned(),
            max_seq: Some(42),
        }
    );
    let legacy = decode_session_event_notice("sesn_2");
    assert_eq!(
        legacy,
        SessionEventNotice {
            workspace_id: None,
            session_id: "sesn_2".to_owned(),
            max_seq: None,
        }
    );
}

#[tokio::test]
async fn listener_shutdown_watch_resolves_on_signal_or_sender_drop() {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut shutdown = Some(shutdown_rx);
    shutdown_tx.send_replace(true);
    tokio::time::timeout(NOTIFICATION_READY_TIMEOUT, wait_for_shutdown(&mut shutdown))
        .await
        .expect("shutdown signal cancels the listener");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut shutdown = Some(shutdown_rx);
    drop(shutdown_tx);
    tokio::time::timeout(NOTIFICATION_READY_TIMEOUT, wait_for_shutdown(&mut shutdown))
        .await
        .expect("dropped shutdown sender cancels the listener");
}
