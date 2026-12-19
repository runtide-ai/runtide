// SPDX-License-Identifier: Apache-2.0

//! Legacy `/v1/complete` proxy against a recorded upstream fixture.

use super::*;

#[derive(Debug, Clone)]
struct RecordedComplete {
    path: String,
    x_api_key: Option<String>,
    anthropic_version: Option<String>,
    body: Value,
}

#[derive(Clone)]
struct MockCompleteState {
    recorded: Arc<Mutex<Vec<RecordedComplete>>>,
}

async fn mock_complete_handler(
    AxumState(state): AxumState<MockCompleteState>,
    uri: Uri,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    state.recorded.lock().expect("lock").push(RecordedComplete {
        path: uri.path().to_owned(),
        x_api_key: headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        anthropic_version: headers
            .get("anthropic-version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        body: body.clone(),
    });
    if body.get("prompt").and_then(Value::as_str) == Some("invalid-shape") {
        return (
            StatusCode::OK,
            axum::Json(json!({
                "completion": "x",
                "id": "compl_bad",
                "model": "claude-2.1",
                "type": "completion"
            })),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        axum::Json(json!({
            "completion": " Hello!",
            "id": "compl_1",
            "model": "claude-2.1",
            "stop_reason": "stop_sequence",
            "type": "completion"
        })),
    )
        .into_response()
}

async fn start_complete_mock() -> (
    SocketAddr,
    Arc<Mutex<Vec<RecordedComplete>>>,
    JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = MockCompleteState {
        recorded: recorded.clone(),
    };
    let app = Router::new()
        .route("/v1/complete", post(mock_complete_handler))
        .with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

#[tokio::test]
async fn complete_proxies_configured_provider_and_validates_requests() {
    let (addr, recorded, mock_server) = start_complete_mock().await;
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    state.models = Arc::new(ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some(format!("http://{addr}")),
    )));
    let router = ma_server::build_router(state);
    let key = context.admin_key.clone();

    let (status, response) = common::send(
        &router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(&key),
        Some(json!({
            "model": "claude-2.1",
            "prompt": "\n\nHuman: hi\n\nAssistant:",
            "max_tokens_to_sample": 32,
            "stop_sequences": ["\n\nHuman:"],
            "temperature": 0.5,
            "top_p": 0.9,
            "top_k": 5,
            "metadata": {"user_id": "user_1"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["type"], "completion");
    assert_eq!(response["completion"], " Hello!");
    assert_eq!(response["stop_reason"], "stop_sequence");
    {
        let requests = recorded.lock().expect("lock");
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.path, "/v1/complete");
        assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
        assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
        assert_eq!(request.body["model"], "claude-2.1");
        assert_eq!(request.body["max_tokens_to_sample"], 32);
        assert_eq!(request.body["metadata"]["user_id"], "user_1");
        assert!(!response.to_string().contains("provider-secret-key"));
    }

    for body in [
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "extra": true}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 0}),
        json!({"model": "m", "prompt": "", "max_tokens_to_sample": 1}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "stream": true}),
        json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1, "metadata": {"user_id": "x".repeat(513)}}),
    ] {
        let (status, invalid) = common::send(
            &router,
            "POST",
            "/v1/complete",
            Auth::ApiKey(&key),
            Some(body),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    }
    assert_eq!(recorded.lock().expect("lock").len(), 1);

    let (status, invalid_response) = common::send(
        &router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(&key),
        Some(json!({"model": "m", "prompt": "invalid-shape", "max_tokens_to_sample": 1})),
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{invalid_response}"
    );
    assert_eq!(invalid_response["error"]["type"], "api_error");

    // Unconfigured provider returns a typed server error without secrets.
    let unconfigured = setup().await;
    let (status, unconfigured_response) = send(
        &unconfigured,
        "POST",
        "/v1/complete",
        Some(json!({"model": "m", "prompt": "p", "max_tokens_to_sample": 1})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{unconfigured_response}"
    );
    assert_eq!(unconfigured_response["error"]["type"], "api_error");

    mock_server.abort();
}
