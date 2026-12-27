// SPDX-License-Identifier: Apache-2.0

//! Preview (event_deltas) framing and terminal-session event semantics.

use super::*;
use ma_server::build_router;
use ma_server::session_fanout::SessionEventFanout;
use std::sync::Arc;
use tokio_stream::StreamExt;

#[tokio::test]
async fn session_sse_immediate_preview_is_received_without_delay() {
    let (router, store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let response = key_raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?event_deltas[]=agent.message"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    let message_id = "sevt_immediate_preview_1";
    store
        .publish_session_preview(SessionPreview {
            session_id: session_id.clone(),
            thread_id: None,
            event: "event_start".to_owned(),
            data: json!({
                "type": "event_start",
                "event": {"id": message_id, "type": "agent.message"}
            }),
        })
        .await;
    let frame = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(frame.event.as_deref(), Some("event_start"));
    assert_eq!(frame.data["event"]["id"], message_id);
}

#[tokio::test]
async fn terminated_session_rejects_appended_events_and_duplicate_ids_conflict() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let explicit_id = "sevt_dup_conflict_1";
    let original = json!({"events": [{
        "id": explicit_id,
        "type": "user.message",
        "content": [{"type": "text", "text": "original"}]
    }]});
    let (status, first) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(original.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, replay) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(original.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["data"][0]["id"], explicit_id);
    let (status, changed_type) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{
            "id": explicit_id,
            "type": "user.interrupt"
        }]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{changed_type}");
    let (status, changed_payload) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{
            "id": explicit_id,
            "type": "user.message",
            "content": [{"type": "text", "text": "different"}]
        }]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{changed_payload}");

    store
        .set_session_status(&workspace, &session_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(&workspace, &session_id, "terminated", None, "test")
        .await
        .expect("terminated");
    let (status, rejected) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "late"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
}

#[tokio::test]
async fn session_sse_preview_frames_use_schema_order_and_filter() {
    let (router, store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let response = key_raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?event_deltas[]=agent.message"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    let message_id = "sevt_preview_message_1";
    for preview in [
        SessionPreview {
            session_id: session_id.clone(),
            thread_id: None,
            event: "event_start".to_owned(),
            data: json!({
                "type": "event_start",
                "event": {"id": "sevt_preview_thinking_1", "type": "agent.thinking"}
            }),
        },
        SessionPreview {
            session_id: session_id.clone(),
            thread_id: None,
            event: "event_start".to_owned(),
            data: json!({
                "type": "event_start",
                "event": {"id": message_id, "type": "agent.message"}
            }),
        },
        SessionPreview {
            session_id: session_id.clone(),
            thread_id: None,
            event: "event_start".to_owned(),
            data: json!({
                "type": "event_start",
                "event": {"id": message_id, "type": "agent.message"}
            }),
        },
        SessionPreview {
            session_id: session_id.clone(),
            thread_id: None,
            event: "event_delta".to_owned(),
            data: json!({
                "type": "event_delta",
                "event_id": message_id,
                "delta": {
                    "type": "content_delta",
                    "index": 0,
                    "content": {"type": "text", "text": "first"}
                }
            }),
        },
        SessionPreview {
            session_id: session_id.clone(),
            thread_id: None,
            event: "event_delta".to_owned(),
            data: json!({
                "type": "event_delta",
                "event_id": message_id,
                "delta": {
                    "type": "content_delta",
                    "index": 1,
                    "content": {"type": "text", "text": "second"}
                }
            }),
        },
    ] {
        store.publish_session_preview(preview).await;
    }
    let start = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(start.event.as_deref(), Some("event_start"));
    assert_eq!(start.data["event"]["id"], message_id);
    assert_eq!(start.data["event"]["type"], "agent.message");
    assert!(start.data["event"].get("content_index").is_none());
    let first = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(first.event.as_deref(), Some("event_delta"));
    assert_eq!(first.data["event_id"], message_id);
    assert_eq!(first.data["delta"]["index"], 0);
    assert_eq!(first.data["delta"]["content"]["text"], "first");
    let second = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(second.event.as_deref(), Some("event_delta"));
    assert_eq!(second.data["delta"]["index"], 1);
    assert_eq!(second.data["delta"]["content"]["text"], "second");
    // The duplicate event_start for the same event id is suppressed.
    let (status, _) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.interrupt"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let canonical = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(canonical.event.as_deref(), Some("user.interrupt"));
}

#[tokio::test]
async fn session_updated_event_streams_live_replays_and_resumes() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    // Open a tailing stream, then update the session.
    let response = key_raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();

    let (status, updated) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"title": "live-title"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    let live = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(live.event.as_deref(), Some("session.updated"));
    assert_eq!(live.data["type"], "session.updated");
    assert_eq!(live.data["title"], "live-title");
    assert!(live.data.get("metadata").is_none());
    assert!(live.data.get("agent").is_none());
    let live_id = live.data["id"].as_str().expect("event id").to_owned();
    let live_seq: i64 = live.id.as_deref().expect("id line").parse().expect("seq");

    let (status, updated) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"metadata": {"k": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    let live_second = read_sse_frame(&mut stream, &mut buffer).await;
    assert_eq!(live_second.event.as_deref(), Some("session.updated"));
    assert_eq!(live_second.data["metadata"], json!({"k": "v"}));
    assert!(live_second.data.get("title").is_none());
    let second_seq: i64 = live_second
        .id
        .as_deref()
        .expect("id line")
        .parse()
        .expect("seq");
    assert!(second_seq > live_seq, "event sequence must advance");
    drop(stream);

    // Replay from the start returns both events in sequence order with ids.
    let response = key_raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut replay_stream = response.into_body().into_data_stream();
    let mut replay_buffer = String::new();
    let first = read_sse_frame(&mut replay_stream, &mut replay_buffer).await;
    assert_eq!(first.event.as_deref(), Some("session.updated"));
    assert_eq!(first.data["id"], live_id);
    assert_eq!(
        first
            .id
            .as_deref()
            .expect("id line")
            .parse::<i64>()
            .expect("seq"),
        live_seq
    );
    let second = read_sse_frame(&mut replay_stream, &mut replay_buffer).await;
    assert_eq!(second.event.as_deref(), Some("session.updated"));
    assert_eq!(
        second
            .id
            .as_deref()
            .expect("id line")
            .parse::<i64>()
            .expect("seq"),
        second_seq
    );

    // Last-Event-ID resumes strictly after the acknowledged sequence.
    let last_event_id = live_seq.to_string();
    let response = key_raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        &key,
        None,
        &[("last-event-id", last_event_id.as_str())],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut resume_stream = response.into_body().into_data_stream();
    let mut resume_buffer = String::new();
    let resumed = read_sse_frame(&mut resume_stream, &mut resume_buffer).await;
    assert_eq!(resumed.event.as_deref(), Some("session.updated"));
    assert_eq!(resumed.data["metadata"], json!({"k": "v"}));
    assert_ne!(resumed.data["id"], live_id);
    assert_eq!(
        resumed
            .id
            .as_deref()
            .expect("id line")
            .parse::<i64>()
            .expect("seq"),
        second_seq
    );
}

async fn add_child_thread(store: &Store, workspace_id: &str, session_id: &str) -> String {
    let id = new_id(IdPrefix::Thread);
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, spawn_seq, status, agent_snapshot) \
         SELECT $1, $2, $3, id, \
                COALESCE((SELECT MAX(spawn_seq) FROM session_threads WHERE session_id = $3), 0) + 1, \
                'idle', agent_snapshot \
         FROM session_threads \
         WHERE session_id = $3 AND parent_thread_id IS NULL",
    )
    .bind(&id)
    .bind(workspace_id)
    .bind(session_id)
    .execute(store.pool())
    .await
    .expect("insert child thread");
    id
}

async fn assert_stream_eof(
    stream: &mut (impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    buffer: &mut String,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(chunk))) => {
                buffer.push_str(std::str::from_utf8(&chunk).expect("utf8"));
            }
            Ok(Some(Err(error))) => panic!("sse stream failed before EOF: {error}"),
            Ok(None) => break,
            Err(_) => panic!("sse stream did not close after session.deleted"),
        }
    }
    assert!(
        !buffer.contains("event:") && !buffer.contains("data:"),
        "unexpected frames after session.deleted: {buffer:?}"
    );
}

fn assert_session_deleted_frame(frame: &SseFrame, expected_seq: i64) {
    assert_eq!(frame.event.as_deref(), Some("session.deleted"), "{frame:?}");
    assert_eq!(frame.id.as_deref(), Some(expected_seq.to_string().as_str()));
    let object = frame.data.as_object().expect("payload object");
    assert_eq!(object.len(), 3, "strict deletion envelope: {frame:?}");
    assert_eq!(frame.data["type"], "session.deleted");
    assert!(
        frame.data["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("sevt_"))
    );
    assert!(frame.data["processed_at"].is_string());
    assert!(frame.data.get("session_thread_id").is_none());
}

async fn open_stream(
    router: &Router,
    key: &str,
    uri: &str,
) -> (
    impl tokio_stream::Stream<Item = Result<Bytes, axum::Error>> + Unpin + use<>,
    String,
) {
    let response = key_raw_send(router, "GET", uri, key, None, &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    (response.into_body().into_data_stream(), String::new())
}

#[tokio::test]
async fn live_session_and_thread_streams_receive_session_deleted_then_eof() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let primary = store
        .session_primary_thread_id(&workspace, &session_id)
        .await
        .expect("primary thread");
    let child = add_child_thread(&store, &workspace, &session_id).await;

    let (mut session_stream, mut session_buffer) = open_stream(
        &router,
        &key,
        &format!("/v1/sessions/{session_id}/events/stream"),
    )
    .await;
    let (mut primary_stream, mut primary_buffer) = open_stream(
        &router,
        &key,
        &format!("/v1/sessions/{session_id}/threads/{primary}/stream"),
    )
    .await;
    let (mut child_stream, mut child_buffer) = open_stream(
        &router,
        &key,
        &format!("/v1/sessions/{session_id}/threads/{child}/stream"),
    )
    .await;

    // A pre-delete event is delivered to matching live subscribers first.
    let (status, sent) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "before delete"}]}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let event_id = sent["data"][0]["id"].as_str().expect("event id").to_owned();
    let live_session = read_sse_frame(&mut session_stream, &mut session_buffer).await;
    assert_eq!(live_session.event.as_deref(), Some("user.message"));
    assert_eq!(live_session.data["id"], event_id);
    assert_eq!(live_session.id.as_deref(), Some("1"));
    let live_primary = read_sse_frame(&mut primary_stream, &mut primary_buffer).await;
    assert_eq!(live_primary.event.as_deref(), Some("user.message"));
    assert_eq!(live_primary.data["id"], event_id);
    assert_eq!(live_primary.id.as_deref(), Some("1"));

    let (status, deleted) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "session_deleted");

    for (view, stream, buffer) in [
        ("session", &mut session_stream, &mut session_buffer),
        ("primary thread", &mut primary_stream, &mut primary_buffer),
        ("child thread", &mut child_stream, &mut child_buffer),
    ] {
        let frame = read_sse_frame(stream, buffer).await;
        assert_session_deleted_frame(&frame, 2);
        assert!(
            frame.data.get("id").is_some(),
            "{view} deletion frame must carry an event id"
        );
        assert_stream_eof(stream, buffer).await;
    }

    // Post-delete event listing and stream reconnects remain 404.
    for (uri, headers) in [
        (format!("/v1/sessions/{session_id}/events"), &[][..]),
        (format!("/v1/sessions/{session_id}/events/stream"), &[][..]),
        (
            format!("/v1/sessions/{session_id}/events/stream?replay=1"),
            &[][..],
        ),
        (
            format!("/v1/sessions/{session_id}/events/stream"),
            &[("last-event-id", "2")][..],
        ),
        (
            format!("/v1/sessions/{session_id}/threads/{child}/stream?replay=1"),
            &[][..],
        ),
    ] {
        let response = key_raw_send(&router, "GET", &uri, &key, None, headers).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("json envelope");
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &body,
            "not_found_error",
            "resource not found",
        );
    }
}

#[tokio::test]
async fn delete_terminated_session_records_sentinel_and_is_not_repeatable() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    store
        .set_session_status(&workspace, &session_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(&workspace, &session_id, "terminated", None, "test")
        .await
        .expect("terminated");
    let max_before: i64 = sqlx::query_scalar(
        "SELECT MAX(seq) FROM session_events WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("max seq");

    let (status, deleted) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    let (status, repeated) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &repeated,
        "not_found_error",
        "resource not found",
    );
    let sentinel_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_deleted_events \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(&workspace)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("sentinel count");
    assert_eq!(sentinel_count, 1);
    let rows = store
        .list_session_events_after(&workspace, &session_id, None, 0, 10)
        .await
        .expect("sentinel read");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].seq, max_before + 1);
    assert_eq!(rows[0].event_type, "session.deleted");
    assert_eq!(rows[0].data.as_object().expect("payload").len(), 3);
}

#[tokio::test]
async fn session_deleted_is_not_client_sendable_and_delete_is_workspace_scoped() {
    let (router, store, workspace, key) = setup().await;
    let (other_router, _other_store, _other_workspace, other_key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    for body in [
        json!({"events": [{"type": "session.deleted", "id": "sevt_forged"}]}),
        json!({"events": [{
            "type": "user.message",
            "content": [{"type": "text", "text": "ok"}],
            "id": "sevt_other"
        }, {"type": "session.deleted"}]}),
    ] {
        let (status, rejected) = key_send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}/events"),
            &key,
            Some(body),
        )
        .await;
        common::assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &rejected,
            "invalid_request_error",
            "not sendable",
        );
    }
    let (status, forged_rows): (StatusCode, Value) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{forged_rows}");
    assert_eq!(
        forged_rows["data"].as_array().expect("events").len(),
        0,
        "rejected event batch must not partially write"
    );

    let (status, foreign_delete) = key_send(
        &other_router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &other_key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &foreign_delete,
        "not_found_error",
        "resource not found",
    );
    let (status, still_there) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{still_there}");
    let (status, missing_delete): (StatusCode, Value) = key_send(
        &router,
        "DELETE",
        "/v1/sessions/sesn_missing_delete",
        &key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &missing_delete,
        "not_found_error",
        "resource not found",
    );
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_deleted_events WHERE workspace_id = $1")
            .bind(&workspace)
            .fetch_one(store.pool())
            .await
            .expect("sentinel count");
    assert_eq!(count, 0);

    let (status, deleted) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_deleted_events WHERE workspace_id = $1")
            .bind(&workspace)
            .fetch_one(store.pool())
            .await
            .expect("sentinel count after delete");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn deletion_terminates_stream_through_fallback_poll() {
    let context = common::TestContext::connect(SetupOptions::new(false, 4 * 1024 * 1024)).await;
    let broken = Store::connect(
        &std::env::var("MA_DATABASE_URL").expect("MA_DATABASE_URL for fallback poll test"),
    )
    .await
    .expect("connect broken fan-out store");
    broken.pool().close().await;
    let mut state = context.state();
    state.session_fanout = Arc::new(SessionEventFanout::new(broken));
    let router = build_router(state);
    let key = context.admin_key.clone();
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;

    let response = key_raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        &key,
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();

    let (status, deleted) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    let frame = read_sse_frame(&mut stream, &mut buffer).await;
    assert_session_deleted_frame(&frame, 1);
    assert_stream_eof(&mut stream, &mut buffer).await;
}
