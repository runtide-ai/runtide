// SPDX-License-Identifier: Apache-2.0

//! Outbox helper unit tests.

use super::*;

#[test]
fn retry_delay_is_bounded_exponential() {
    assert_eq!(retry_delay_seconds(1), 10);
    assert_eq!(retry_delay_seconds(2), 20);
    assert_eq!(retry_delay_seconds(6), 300);
    assert_eq!(retry_delay_seconds(100), 300);
}

#[test]
fn error_truncation_is_bounded() {
    let long = "x".repeat(5000);
    assert_eq!(truncate_error(&long).chars().count(), MAX_ERROR_BYTES);
}

#[test]
fn notification_payload_preserves_contract_and_limit() {
    let row = EventOutboxRow {
        id: 7,
        workspace_id: "ws".to_owned(),
        session_id: "sess".to_owned(),
        event_id: "evt".to_owned(),
        event_seq: 3,
        event_type: "user.message".to_owned(),
        created_at: OffsetDateTime::UNIX_EPOCH,
        available_at: OffsetDateTime::UNIX_EPOCH,
        attempts: 1,
        claimed_by: None,
        claimed_at: None,
        processed_at: None,
        last_error: None,
    };
    let payload: serde_json::Value =
        serde_json::from_str(&outbox_notification_payload(&row).expect("payload")).expect("json");
    assert_eq!(payload["outbox_id"], 7);
    assert_eq!(payload["workspace_id"], "ws");
    assert_eq!(payload["session_id"], "sess");
    assert_eq!(payload["event_id"], "evt");
    assert_eq!(payload["event_seq"], 3);
    assert_eq!(payload["event_type"], "user.message");

    let oversized = EventOutboxRow {
        event_type: "x".repeat(8000),
        ..row
    };
    assert!(matches!(
        outbox_notification_payload(&oversized),
        Err(StoreError::Invalid(_))
    ));
}
