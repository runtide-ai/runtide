// SPDX-License-Identifier: Apache-2.0

//! Session deletion sentinel behavior: canonical `session.deleted` records, sequence
//! ordering, post-delete write rejection, repeated/missing deletes, and append races.

use super::session_lifecycle::claimable_session;
use super::*;
use ma_store::StoreError;
use ma_store::sessions::NewSessionEvent;
use serde_json::json;
use time::OffsetDateTime;

#[tokio::test]
async fn session_stream_state_combines_primary_status_and_max_seq() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let primary = store
        .session_primary_thread_id(&workspace_id, &session_id)
        .await
        .expect("primary thread");
    let state = store
        .session_stream_state(&workspace_id, &session_id)
        .await
        .expect("initial stream state");
    assert_eq!(state.primary_thread_id, primary);
    assert!(!state.terminated);

    let event_id = unique("sevt");
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[NewSessionEvent {
                id: event_id.clone(),
                event_type: "user.message".to_owned(),
                payload: json!({
                    "type": "user.message",
                    "id": event_id,
                    "content": [{"type": "text", "text": "hi"}]
                }),
                thread_id: None,
                outcome: None,
            }],
            None,
            None,
            "test",
        )
        .await
        .expect("append event");
    let max_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) FROM session_events \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("max seq");
    let state = store
        .session_stream_state(&workspace_id, &session_id)
        .await
        .expect("updated stream state");
    assert_eq!(state.max_seq, max_seq);
    assert!(!state.terminated);

    store
        .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
        .await
        .expect("terminate");
    let state = store
        .session_stream_state(&workspace_id, &session_id)
        .await
        .expect("terminated stream state");
    assert!(state.terminated);
    assert_eq!(state.primary_thread_id, primary);
    assert!(state.max_seq > max_seq);
    assert!(matches!(
        store
            .session_stream_state(&workspace_id, &unique("sesn_missing"))
            .await,
        Err(StoreError::NotFound)
    ));
}

#[tokio::test]
async fn delete_session_emits_canonical_sentinel_and_rejects_later_writes() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let primary = store
        .session_primary_thread_id(&workspace_id, &session_id)
        .await
        .expect("primary thread");
    let interrupt_id = unique("sevt");
    store
        .append_events(
            &workspace_id,
            &session_id,
            &[NewSessionEvent {
                id: interrupt_id.clone(),
                event_type: "user.interrupt".to_owned(),
                payload: json!({"type": "user.interrupt", "id": interrupt_id}),
                thread_id: None,
                outcome: None,
            }],
            None,
            None,
            "test",
        )
        .await
        .expect("append interrupt");
    let max_before: i64 = sqlx::query_scalar(
        "SELECT MAX(seq) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("max seq");

    let invalid_event = NewSessionEvent {
        id: "sevt_delete_extra".to_owned(),
        event_type: "session.deleted".to_owned(),
        payload: json!({
            "type": "session.deleted",
            "id": "sevt_delete_extra",
            "processed_at": "2026-12-20T00:00:00.000Z",
            "extra": true
        }),
        thread_id: None,
        outcome: None,
    };
    let access = shared_access(&workspace_id);
    assert!(matches!(
        store
            .authorized_delete_session_with_event(&access.as_access(), &session_id, &invalid_event)
            .await,
        Err(StoreError::Invalid(_))
    ));
    assert!(store.get_session(&workspace_id, &session_id).await.is_ok());

    let deleted = store
        .authorized_delete_session(&access.as_access(), &session_id)
        .await
        .expect("delete session");
    assert_eq!(deleted, session_id);
    let sentinel: (i64, String, OffsetDateTime) = sqlx::query_as(
        "SELECT seq, id, processed_at FROM session_deleted_events \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("sentinel row");
    assert_eq!(sentinel.0, max_before + 1);
    assert!(sentinel.1.starts_with("sevt_"));
    let leftovers: (bool, i64, i64, i64) = sqlx::query_as(
        "SELECT \
           EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2), \
           (SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2), \
           (SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2), \
           (SELECT count(*) FROM session_deleted_events WHERE workspace_id = $1 AND session_id = $2)",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("delete leftovers");
    assert_eq!(leftovers, (false, 0, 0, 1));

    let rows = store
        .list_session_events_after(&workspace_id, &session_id, None, 0, 50)
        .await
        .expect("session sentinel read");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.event_type, "session.deleted");
    assert_eq!(row.seq, max_before + 1);
    assert_eq!(row.id, sentinel.1);
    assert!(row.thread_id.is_none());
    assert!(row.primary_visible);
    let payload = row.data.as_object().expect("payload object");
    assert_eq!(payload.len(), 3);
    assert_eq!(
        payload.get("type").and_then(Value::as_str),
        Some("session.deleted")
    );
    assert_eq!(
        payload.get("id").and_then(Value::as_str),
        Some(sentinel.1.as_str())
    );
    let processed_at = payload
        .get("processed_at")
        .and_then(Value::as_str)
        .expect("processed_at payload timestamp");
    let parsed =
        OffsetDateTime::parse(processed_at, &time::format_description::well_known::Rfc3339)
            .expect("processed_at RFC 3339");
    assert_eq!(parsed, sentinel.2);
    let thread_rows = store
        .list_session_events_after(&workspace_id, &session_id, Some(&primary), 0, 50)
        .await
        .expect("thread sentinel read");
    assert_eq!(thread_rows.len(), 1);
    assert_eq!(thread_rows[0].id, sentinel.1);
    let raw = store
        .list_session_events_after_raw(&workspace_id, &session_id, max_before, 50)
        .await
        .expect("raw sentinel read");
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].seq, max_before + 1);

    assert!(matches!(
        store
            .authorized_delete_session(&access.as_access(), &session_id)
            .await,
        Err(StoreError::NotFound)
    ));
    let repeated = store
        .list_session_events_after(&workspace_id, &session_id, None, 0, 50)
        .await
        .expect("sentinel after repeated delete");
    assert_eq!(repeated.len(), 1);
    assert!(matches!(
        store.get_session(&workspace_id, &session_id).await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .max_session_event_seq(&workspace_id, &session_id, None)
            .await,
        Err(StoreError::NotFound)
    ));
    let late_id = unique("sevt_late");
    assert!(matches!(
        store
            .append_events(
                &workspace_id,
                &session_id,
                &[NewSessionEvent {
                    id: late_id.clone(),
                    event_type: "user.interrupt".to_owned(),
                    payload: json!({"type": "user.interrupt", "id": late_id}),
                    thread_id: None,
                    outcome: None,
                }],
                None,
                None,
                "test",
            )
            .await,
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        store
            .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
            .await,
        Err(StoreError::NotFound)
    ));
}

#[tokio::test]
async fn delete_terminated_session_emits_high_seq_sentinel() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    store
        .set_session_status(&workspace_id, &session_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(&workspace_id, &session_id, "terminated", None, "test")
        .await
        .expect("terminated");
    let max_before: i64 = sqlx::query_scalar(
        "SELECT MAX(seq) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("max seq");
    let access = shared_access(&workspace_id);
    store
        .authorized_delete_session(&access.as_access(), &session_id)
        .await
        .expect("delete terminated session");
    let seq: i64 = sqlx::query_scalar(
        "SELECT seq FROM session_deleted_events WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("sentinel seq");
    assert_eq!(seq, max_before + 1);
    let gone: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sessions WHERE workspace_id = $1 AND id = $2)",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("session existence");
    assert!(!gone);
}

#[tokio::test]
async fn delete_session_serializes_with_concurrent_append() {
    let store = setup().await;
    let (workspace_id, session_id, _env_id) = claimable_session(&store).await;
    let event_id = unique("sevt_race");
    let event = NewSessionEvent {
        id: event_id.clone(),
        event_type: "user.interrupt".to_owned(),
        payload: json!({"type": "user.interrupt", "id": event_id}),
        thread_id: None,
        outcome: None,
    };
    let fixture = shared_access(&workspace_id);
    let access = fixture.as_access();
    let (deleted, appended) = tokio::join!(
        store.authorized_delete_session(&access, &session_id),
        store.append_events(
            &workspace_id,
            &session_id,
            std::slice::from_ref(&event),
            None,
            None,
            "test",
        ),
    );
    assert_eq!(deleted.expect("delete"), session_id);
    let sentinel_seq: i64 = sqlx::query_scalar(
        "SELECT seq FROM session_deleted_events WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("sentinel seq");
    match appended {
        Ok(rows) => {
            let last = rows.last().expect("appended row").seq;
            assert_eq!(sentinel_seq, last + 1, "append committed before delete");
        }
        Err(StoreError::NotFound) => {
            assert_eq!(sentinel_seq, 2, "delete committed before append");
        }
        Err(error) => panic!("unexpected append outcome: {error:?}"),
    }
    let leftovers: (i64, i64) = sqlx::query_as(
        "SELECT \
           (SELECT count(*) FROM session_events WHERE workspace_id = $1 AND session_id = $2), \
           (SELECT count(*) FROM event_outbox WHERE workspace_id = $1 AND session_id = $2)",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("leftovers");
    assert_eq!(leftovers, (0, 0));
}
