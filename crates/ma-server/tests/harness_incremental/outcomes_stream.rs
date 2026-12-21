// SPDX-License-Identifier: Apache-2.0

//! SSE/list/replay/resume strict-schema coverage for outcome evaluation spans.

use std::time::Duration;

use axum::http::StatusCode;
use serde_json::{Value, json};
use tokio_stream::StreamExt;

use super::common::{Auth, raw_send};
use super::outcomes::{assert_keys, create_outcome_session, define_outcome_event, judge_reply};
use super::{
    ScriptedReply, ScriptedRoute, create_agent, create_environment, scripted_runtime, send, setup,
};

struct SseFrame {
    event: Option<String>,
    id: Option<String>,
    data: Value,
}

async fn read_sse_frame(
    stream: &mut (impl tokio_stream::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin),
    buffer: &mut String,
) -> SseFrame {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(position) = buffer.find("\n\n") {
            let raw = buffer[..position].to_owned();
            buffer.drain(..position + 2);
            let mut event = None;
            let mut id = None;
            let mut data = String::new();
            for line in raw.lines() {
                if let Some(value) = line.strip_prefix("event: ") {
                    event = Some(value.to_owned());
                } else if let Some(value) = line.strip_prefix("id: ") {
                    id = Some(value.to_owned());
                } else if let Some(value) = line.strip_prefix("data: ") {
                    data.push_str(value);
                }
            }
            if data.is_empty() {
                continue;
            }
            return SseFrame {
                event,
                id,
                data: serde_json::from_str(&data).expect("sse json"),
            };
        }
        let remaining = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .unwrap_or_default();
        let chunk = tokio::time::timeout(remaining, stream.next())
            .await
            .expect("sse chunk timeout")
            .expect("sse stream ended")
            .expect("sse chunk");
        buffer.push_str(std::str::from_utf8(&chunk).expect("utf8"));
    }
}

#[tokio::test]
async fn outcome_spans_stream_over_sse_replay_and_resume() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        &agent_id,
        &env_id,
        json!([define_outcome_event(
            "Stream outcome",
            json!({"type": "text", "content": "Done"}),
            Some(1),
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Text("done".to_owned()),
            judge_reply("satisfied", "ok"),
        ],
        None,
    );
    let runtime = scripted_runtime(&store, &route);
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    let mut frames = Vec::new();
    for _ in 0..40 {
        let frame = read_sse_frame(&mut stream, &mut buffer).await;
        let done = frame.data["type"] == "session.status_idle";
        frames.push(frame);
        if done {
            break;
        }
    }
    let start_frame = frames
        .iter()
        .find(|frame| frame.data["type"] == "span.outcome_evaluation_start")
        .expect("start frame");
    assert_eq!(
        start_frame.event.as_deref(),
        Some("span.outcome_evaluation_start")
    );
    assert_keys(
        &start_frame.data,
        &["type", "id", "processed_at", "iteration", "outcome_id"],
    );
    assert!(frames.iter().any(|frame| {
        frame.data["type"] == "span.outcome_evaluation_ongoing"
            && frame.event.as_deref() == Some("span.outcome_evaluation_ongoing")
    }));
    assert!(frames.iter().any(|frame| {
        frame.data["type"] == "span.outcome_evaluation_end"
            && frame.data["outcome_evaluation_start_id"] == start_frame.data["id"]
    }));

    let start_seq = start_frame.id.as_deref().expect("start seq");
    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        Auth::ApiKey(&admin_key),
        None,
        &[("last-event-id", start_seq)],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut resumed_stream = response.into_body().into_data_stream();
    let mut resumed_buffer = String::new();
    let resumed = read_sse_frame(&mut resumed_stream, &mut resumed_buffer).await;
    assert_eq!(resumed.data["type"], "span.outcome_evaluation_ongoing");

    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types[]=span.outcome_evaluation_end&limit=10"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
    assert_keys(
        &listed["data"][0],
        &[
            "type",
            "id",
            "processed_at",
            "outcome_evaluation_start_id",
            "iteration",
            "result",
            "explanation",
            "usage",
            "outcome_id",
        ],
    );
}
