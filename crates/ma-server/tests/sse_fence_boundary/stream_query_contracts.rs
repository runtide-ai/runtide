// SPDX-License-Identifier: Apache-2.0

//! SSE transport contracts for the session and thread stream routes: replay
//! cursor validation, response headers, deleted sessions, and terminal sessions.

use super::*;

/// Reads the primary thread id for a session through the public route.
async fn primary_thread(harness: &Harness, session_id: &str) -> String {
    let (status, page) = send(
        &harness.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads?beta=true"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    page["data"][0]["id"]
        .as_str()
        .expect("primary thread")
        .to_owned()
}

async fn open(harness: &Harness, uri: &str, headers: &[(&str, &str)]) -> axum::response::Response {
    common::raw_send(
        &harness.router,
        "GET",
        uri,
        Auth::ApiKey(&harness.admin_key),
        None,
        headers,
    )
    .await
}

async fn append_note(harness: &Harness, session_id: &str, marker: &str) {
    harness
        .store
        .append_events(
            &harness.workspace_id,
            session_id,
            &[NewSessionEvent {
                id: format!("sevt_{marker}"),
                event_type: "user.message".to_owned(),
                payload: json!({
                    "id": format!("sevt_{marker}"),
                    "type": "user.message",
                    "content": [{"type": "text", "text": marker}]
                }),
                thread_id: None,
                outcome: None,
            }],
            None,
            None,
            "stream-contract-test",
        )
        .await
        .expect("append note");
}

#[tokio::test]
async fn stream_routes_reject_invalid_cursors_and_parameters_with_typed_envelopes() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    let thread_id = primary_thread(&harness, &session_id).await;

    let invalid_headers: &[(&str, &str)] = &[("last-event-id", "not-a-sequence")];
    let invalid_negative: &[(&str, &str)] = &[("last-event-id", "-5")];
    for (query, headers, message) in [
        ("", invalid_headers, "Last-Event-ID must be a"),
        ("", invalid_negative, "Last-Event-ID must be"),
        ("?replay=maybe", &[][..], "replay must be 1 or 0"),
        ("?replay=%20", &[][..], "replay must be 1 or 0"),
        (
            "?event_deltas%5B%5D=agent.tool_use",
            &[][..],
            "unsupported event_deltas value",
        ),
        ("?follow=1", &[][..], "unknown query parameter"),
        ("?beta=true&page=1", &[][..], "unknown query parameter"),
    ] {
        for base in [
            format!("/v1/sessions/{session_id}/events/stream"),
            format!("/v1/sessions/{session_id}/threads/{thread_id}/stream"),
        ] {
            let response = open(&harness, &format!("{base}{query}"), headers).await;
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            let body: Value = serde_json::from_slice(&bytes).expect("json envelope");
            common::assert_error(
                status,
                StatusCode::BAD_REQUEST,
                &body,
                "invalid_request_error",
                message,
            );
        }
    }

    // Accepted spellings still open a stream.
    for (query, headers) in [
        ("?replay=1", &[][..]),
        ("?replay=false", &[][..]),
        (
            "?event_deltas%5B%5D=agent.message&event_deltas%5B%5D=agent.thinking",
            &[][..],
        ),
        (
            "?event_deltas%5B%5D=runtide.thinking&event_deltas%5B%5D=agent.thinking",
            &[][..],
        ),
        ("?beta=true", &[("last-event-id", " 2 ")][..]),
        ("", &[("last-event-id", "0")][..]),
    ] {
        let response = open(
            &harness,
            &format!("/v1/sessions/{session_id}/events/stream{query}"),
            headers,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK, "{query}");
    }
}

#[tokio::test]
async fn stream_response_headers_prevent_caching_and_frame_events_canonically() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    append_note(&harness, &session_id, "header_probe").await;

    let response = open(
        &harness,
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers();
    assert_eq!(
        headers
            .get("content-type")
            .and_then(|value| value.to_str().ok()),
        Some("text/event-stream"),
        "{headers:?}"
    );
    // The API pipeline wins over the handler default so proxies never cache a stream.
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store"),
        "{headers:?}"
    );
    assert_eq!(
        headers.get("pragma").and_then(|value| value.to_str().ok()),
        Some("no-cache"),
        "{headers:?}"
    );
    assert!(
        headers.get("x-request-id").is_some(),
        "stream responses carry the request id: {headers:?}"
    );

    let mut reader = common::SseReader::new(response, FRAME_TIMEOUT);
    let frame = reader.next_frame().await;
    assert_eq!(frame.event.as_deref(), Some("user.message"), "{frame:?}");
    assert_eq!(frame.id.as_deref(), Some("1"), "{frame:?}");
    assert_eq!(frame.data["id"], "sevt_header_probe", "{frame:?}");
    assert!(
        frame.raw.starts_with("event: user.message\nid: 1\ndata: "),
        "canonical frame framing changed: {:?}",
        frame.raw
    );
}

#[tokio::test]
async fn deleted_session_streams_and_lists_report_not_found_envelopes() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    let thread_id = primary_thread(&harness, &session_id).await;
    append_note(&harness, &session_id, "before_delete").await;

    let (status, deleted) = send(
        &harness.router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&harness.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");

    for (uri, headers) in [
        (format!("/v1/sessions/{session_id}/events/stream"), &[][..]),
        (
            format!("/v1/sessions/{session_id}/events/stream?replay=1"),
            &[][..],
        ),
        (
            format!("/v1/sessions/{session_id}/events/stream"),
            &[("last-event-id", "1")][..],
        ),
        (
            format!("/v1/sessions/{session_id}/threads/{thread_id}/stream?replay=1"),
            &[][..],
        ),
    ] {
        let response = open(&harness, &uri, headers).await;
        let status = response.status();
        // A missing session is a JSON error, never an empty event stream.
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
            Some("application/json"),
            "{uri}"
        );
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
async fn terminated_session_stream_replays_through_the_terminal_event_then_closes() {
    let harness = setup().await;
    let agent_id = create_agent(&harness.router, &harness.admin_key).await;
    let env_id = create_environment(&harness.router, &harness.admin_key).await;
    let session_id = create_session(
        &harness.router,
        &harness.admin_key,
        &agent_id,
        &env_id,
        None,
    )
    .await;
    append_note(&harness, &session_id, "before_terminate").await;
    harness
        .store
        .set_session_status(&harness.workspace_id, &session_id, "running", None, "test")
        .await
        .expect("running");
    harness
        .store
        .set_session_status(
            &harness.workspace_id,
            &session_id,
            "terminated",
            None,
            "test",
        )
        .await
        .expect("terminated");

    let response = open(
        &harness,
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut reader = common::SseReader::new(response, FRAME_TIMEOUT);
    let frames = reader
        .read_until(FRAME_TIMEOUT, |frame| {
            frame.event.as_deref() == Some("session.status_terminated")
        })
        .await;
    let types: Vec<&str> = frames
        .iter()
        .map(|frame| frame.event.as_deref().unwrap_or_default())
        .collect();
    assert_eq!(
        types.last().copied(),
        Some("session.status_terminated"),
        "terminal event must end the replayed sequence: {types:?}"
    );
    assert_eq!(types.first().copied(), Some("user.message"), "{types:?}");
    let sequences: Vec<i64> = frames
        .iter()
        .map(|frame| {
            frame
                .id
                .as_deref()
                .unwrap_or_default()
                .parse::<i64>()
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(
        sequences,
        (1..=i64::try_from(frames.len()).expect("frame count")).collect::<Vec<_>>(),
        "replay must deliver a gap-free ascending sequence watermark: {frames:?}"
    );

    // The terminal event ends the long-lived stream: no further frames are
    // emitted and the HTTP response closes promptly.
    reader
        .assert_closed(common::SSE_ABSENCE_WINDOW, "terminated session stream")
        .await;
}
