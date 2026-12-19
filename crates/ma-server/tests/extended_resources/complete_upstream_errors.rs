// SPDX-License-Identifier: Apache-2.0

//! Upstream model-provider status semantics for `POST /v1/complete`: the same
//! upstream code must map to the documented endpoint status and error type, and
//! neither the provider key nor the upstream body may reach the caller.

use super::*;

#[derive(Clone, Default)]
struct UpstreamState {
    statuses: Arc<Mutex<Vec<u16>>>,
    keys: Arc<Mutex<Vec<Option<String>>>>,
}

/// Upstream body the provider returns on failure. Its detail must never be
/// forwarded: it stands in for an upstream payload carrying a live credential.
fn upstream_error_body() -> Value {
    json!({
        "type": "error",
        "error": {
            "type": "authentication_error",
            "message": "invalid x-api-key sk-ant-upstream-secret-detail"
        }
    })
}

async fn upstream_handler(
    AxumState(state): AxumState<UpstreamState>,
    uri: Uri,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    state.keys.lock().expect("lock").push(
        headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    );
    let status = {
        let mut pending = state.statuses.lock().expect("lock");
        if pending.is_empty() {
            200
        } else {
            pending.remove(0)
        }
    };
    let status = StatusCode::from_u16(status).expect("upstream status");
    if status.is_success() {
        assert_eq!(uri.path(), "/v1/complete", "unexpected upstream path");
        assert_eq!(body["prompt"], "upstream probe", "{body}");
        return (
            StatusCode::OK,
            axum::Json(json!({
                "completion": " ok",
                "id": "compl_upstream",
                "model": "claude-2.1",
                "stop_reason": "stop_sequence",
                "type": "completion"
            })),
        )
            .into_response();
    }
    (status, axum::Json(upstream_error_body())).into_response()
}

async fn start_upstream(statuses: Vec<u16>) -> (UpstreamState, SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let state = UpstreamState {
        statuses: Arc::new(Mutex::new(statuses)),
        keys: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/v1/complete", post(upstream_handler))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (state, addr, server)
}

async fn complete(router: &Router, key: &str) -> (StatusCode, Value) {
    common::send(
        router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(key),
        Some(json!({
            "model": "claude-2.1",
            "prompt": "upstream probe",
            "max_tokens_to_sample": 16
        })),
        &[],
    )
    .await
}

#[tokio::test]
async fn complete_maps_each_upstream_status_to_the_documented_endpoint_error() {
    let cases = [
        (
            400u16,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "model provider rejected the request",
        ),
        (
            401,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "model provider authentication failed",
        ),
        (
            403,
            StatusCode::FORBIDDEN,
            "permission_error",
            "model provider denied access",
        ),
        (
            404,
            StatusCode::NOT_FOUND,
            "not_found_error",
            "model not found",
        ),
        (
            422,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "model provider rejected the request",
        ),
        (
            429,
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limit_error",
            "model provider rate limit exceeded",
        ),
        (
            500,
            StatusCode::INTERNAL_SERVER_ERROR,
            "api_error",
            "model provider returned an error",
        ),
        (
            529,
            StatusCode::from_u16(529).expect("529"),
            "overloaded_error",
            "model provider is overloaded",
        ),
    ];
    let (upstream_state, addr, upstream) =
        start_upstream(cases.iter().map(|case| case.0).collect()).await;
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    state.models = Arc::new(ModelsClient::new(ProviderConfig::new(
        None,
        Some("configured-provider-key".to_owned()),
        Some(format!("http://{addr}")),
    )));
    let router = ma_server::build_router(state);
    let key = context.admin_key.clone();

    for (upstream_status, expected_status, kind, message) in cases {
        let (status, body) = complete(&router, &key).await;
        common::assert_error(status, expected_status, &body, kind, message);
        // Neither the configured credential nor the upstream payload detail is
        // echoed to the caller.
        common::assert_no_secret_leak(
            &body,
            &["configured-provider-key", "sk-ant-upstream-secret-detail"],
        );
        assert!(
            !body.to_string().contains(&upstream_status.to_string()),
            "upstream status {upstream_status} leaked into {body}"
        );
    }

    let forwarded_keys = upstream_state.keys.lock().expect("lock").clone();
    assert_eq!(
        forwarded_keys.len(),
        cases.len(),
        "every mapped status must reach the provider"
    );
    assert!(
        forwarded_keys
            .iter()
            .all(|presented| presented.as_deref() == Some("configured-provider-key")),
        "the configured provider credential must be forwarded: {forwarded_keys:?}"
    );
    upstream.abort();
}

#[tokio::test]
async fn complete_reports_an_unreachable_provider_as_unavailable_without_detail() {
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    // Nothing listens on this port, so the transport itself fails.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    state.models = Arc::new(ModelsClient::new(ProviderConfig::new(
        None,
        Some("configured-provider-key".to_owned()),
        Some(format!("http://{addr}")),
    )));
    let router = ma_server::build_router(state);
    let key = context.admin_key.clone();

    let (status, body) = complete(&router, &key).await;
    common::assert_error(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        &body,
        "api_error",
        "model provider is unavailable",
    );
    common::assert_no_secret_leak(&body, &["configured-provider-key"]);
    assert!(
        !body.to_string().contains(&addr.to_string()),
        "the internal provider endpoint leaked into {body}"
    );
}

#[tokio::test]
async fn complete_writes_no_idempotency_record_for_upstream_failures() {
    let (upstream_state, addr, upstream) = start_upstream(vec![500, 200]).await;
    let context = TestContext::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let mut state = context.state();
    state.models = Arc::new(ModelsClient::new(ProviderConfig::new(
        None,
        Some("configured-provider-key".to_owned()),
        Some(format!("http://{addr}")),
    )));
    let router = ma_server::build_router(state);
    let key = context.admin_key.clone();
    let idempotency = [("idempotency-key", "complete-upstream-failure")];

    let (status, body) = common::send(
        &router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(&key),
        Some(
            json!({"model": "claude-2.1", "prompt": "upstream probe", "max_tokens_to_sample": 16}),
        ),
        &idempotency,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        &body,
        "api_error",
        "model provider returned an error",
    );
    let rows = sqlx::query_scalar::<_, i64>(
        "SELECT count(*)::bigint FROM idempotency_keys WHERE workspace_id = $1",
    )
    .bind(&context.workspace_id)
    .fetch_one(context.store.pool())
    .await
    .expect("count idempotency rows");
    assert_eq!(rows, 0, "an upstream 5xx must not be replayable");

    let (status, success) = common::send(
        &router,
        "POST",
        "/v1/complete",
        Auth::ApiKey(&key),
        Some(
            json!({"model": "claude-2.1", "prompt": "upstream probe", "max_tokens_to_sample": 16}),
        ),
        &idempotency,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{success}");
    assert_eq!(success["completion"], " ok", "{success}");
    let rows = sqlx::query_scalar::<_, i64>(
        "SELECT count(*)::bigint FROM idempotency_keys WHERE workspace_id = $1",
    )
    .bind(&context.workspace_id)
    .fetch_one(context.store.pool())
    .await
    .expect("count idempotency rows");
    assert_eq!(rows, 1, "the executed success is recorded");
    let recorded_keys = upstream_state.keys.lock().expect("lock").len();
    assert_eq!(recorded_keys, 2, "both attempts reached the provider");
    upstream.abort();
}
