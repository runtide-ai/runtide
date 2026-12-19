// SPDX-License-Identifier: Apache-2.0

//! Preview (event_deltas) framing and terminal-session event semantics.

use super::*;

#[tokio::test]
async fn session_sse_immediate_preview_is_received_without_delay() {
    let (router, store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let response = raw_send(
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
    let (status, first) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(original.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, replay) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &key,
        Some(original.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["data"][0]["id"], explicit_id);
    let (status, changed_type) = send(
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
    let (status, changed_payload) = send(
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
    let (status, rejected) = send(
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
    let response = raw_send(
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
    let (status, _) = send(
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
