// SPDX-License-Identifier: Apache-2.0

//! End-to-end propagation of agent `model.effort` / `model.speed` through the provider route.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use ma_provider::{ProviderConfig, ProviderRouter};
use ma_server::harness::HarnessRuntime;
use serde_json::{Value, json};

use super::outcomes::{create_outcome_session, define_outcome_event};
use super::*;

#[derive(Debug, Clone)]
struct MockRequest {
    headers: HeaderMap,
    body: Value,
}

fn text_sse(text: &str) -> String {
    let start = json!({
        "type": "message_start",
        "message": {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "content": [],
            "model": "claude-sonnet-4-6",
            "stop_reason": null,
            "stop_sequence": null,
            "usage": {"input_tokens": 10, "output_tokens": 0},
        },
    })
    .to_string();
    let content_start = json!({
        "type": "content_block_start",
        "index": 0,
        "content_block": {"type": "text", "text": ""},
    })
    .to_string();
    let delta = json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": {"type": "text_delta", "text": text},
    })
    .to_string();
    let stop = json!({"type": "content_block_stop", "index": 0}).to_string();
    let message_delta = json!({
        "type": "message_delta",
        "delta": {"stop_reason": "end_turn", "stop_sequence": null},
        "usage": {"output_tokens": 5},
    })
    .to_string();
    let message_stop = json!({"type": "message_stop"}).to_string();
    format!(
        "event: message_start\ndata: {start}\n\nevent: content_block_start\ndata: {content_start}\n\nevent: content_block_delta\ndata: {delta}\n\nevent: content_block_stop\ndata: {stop}\n\nevent: message_delta\ndata: {message_delta}\n\nevent: message_stop\ndata: {message_stop}\n\n"
    )
}

async fn mock_provider() -> (String, Arc<Mutex<Vec<MockRequest>>>) {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let state = captured.clone();
    let app = Router::new()
        .route(
            "/v1/messages",
            post(
                move |State(store): State<Arc<Mutex<Vec<MockRequest>>>>,
                      headers: HeaderMap,
                      body: String| {
                    async move {
                        let parsed: Value =
                            serde_json::from_str(&body).expect("provider request json");
                        let is_judge =
                            parsed
                                .get("system")
                                .and_then(Value::as_array)
                                .is_some_and(|system| {
                                    system.iter().any(|part| {
                                        part["text"]
                                            .as_str()
                                            .is_some_and(|text| text.contains("outcome evaluator"))
                                    })
                                });
                        store.lock().expect("capture").push(MockRequest {
                            headers,
                            body: parsed,
                        });
                        let text = if is_judge {
                            r#"{"result":"satisfied","explanation":"rubric met"}"#
                        } else {
                            "done"
                        };
                        let sse = text_sse(text);
                        (
                            [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                            sse,
                        )
                    }
                },
            ),
        )
        .with_state(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), captured)
}

#[tokio::test]
async fn harness_and_judge_requests_forward_agent_model_effort_and_speed() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let (status, agent) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "name": "model-options-agent",
            "model": {
                "id": "claude-sonnet-4-6",
                "effort": {"type": "high"},
                "speed": "fast",
            },
            "tools": [{"type": "agent_toolset_20260401"}],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    assert_eq!(
        agent["model"],
        json!({
            "id": "claude-sonnet-4-6",
            "effort": {"type": "high"},
            "speed": "fast",
        })
    );
    let agent_id = agent["id"].as_str().expect("agent id");
    let env_id = create_environment(&router, &admin_key).await;
    let session = create_outcome_session(
        &router,
        &admin_key,
        agent_id,
        &env_id,
        json!([define_outcome_event(
            "Produce summary.md",
            json!({"type": "text", "content": "Includes a summary section"}),
            None,
        )]),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let (base_url, captured) = mock_provider().await;
    let provider = ProviderRouter::new(ProviderConfig::new(
        None,
        Some("test-key".to_owned()),
        Some(base_url),
    ));
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(provider),
        "model-options-owner".to_owned(),
        30,
        3,
        10,
    );
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let end = listing
        .iter()
        .find(|event| event["type"] == "span.outcome_evaluation_end")
        .expect("outcome evaluation end");
    assert_eq!(end["result"], "satisfied", "{end}");
    let requests = captured.lock().expect("capture").clone();
    assert_eq!(
        requests.len(),
        2,
        "one harness model request and one judge request"
    );
    let judge_requests = requests
        .iter()
        .filter(|request| request.body.get("system").is_some())
        .count();
    assert_eq!(
        judge_requests, 1,
        "judge request must carry its system prompt"
    );
    for request in &requests {
        assert_eq!(
            request.body["output_config"],
            json!({"effort": "high"}),
            "{}",
            request.body
        );
        assert_eq!(request.body["speed"], "fast", "{}", request.body);
        let beta = request
            .headers
            .get("anthropic-beta")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        assert!(
            beta.split(',').any(|part| part == "fast-mode-2026-02-01"),
            "{beta}"
        );
    }
}
