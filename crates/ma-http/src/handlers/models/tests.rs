// SPDX-License-Identifier: Apache-2.0

//! Models handler tests: query parsing, provider selection, envelopes, and secret safety.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::extract::State as AxumState;
use axum::http::{HeaderMap, Request, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::get as axum_get;
use ma_domain::identity::Role;
use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
use ma_provider::{
    CatalogConfig, ModelProviderProfile, ModelsClient, ProviderConfig, ProviderProtocol,
};
use ma_store::Store;
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower::ServiceExt;

use super::*;

#[derive(Debug, Clone)]
struct Recorded {
    path: String,
    query: Option<String>,
    x_api_key: Option<String>,
    anthropic_version: Option<String>,
}

async fn start_mock(
    status: StatusCode,
    body: Value,
) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
    start_mock_sequence(vec![(status, body)]).await
}

async fn start_mock_sequence(
    responses: Vec<(StatusCode, Value)>,
) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let responses = Arc::new(Mutex::new(std::collections::VecDeque::from(responses)));
    let state = SequenceMockState {
        responses,
        recorded: recorded.clone(),
    };
    let app = Router::new()
        .fallback(sequence_mock_handler)
        .with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

#[derive(Clone)]
struct SequenceMockState {
    responses: Arc<Mutex<std::collections::VecDeque<(StatusCode, Value)>>>,
    recorded: Arc<Mutex<Vec<Recorded>>>,
}

async fn sequence_mock_handler(
    AxumState(state): AxumState<SequenceMockState>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    state.recorded.lock().expect("lock").push(Recorded {
        path: uri.path().to_owned(),
        query: uri.query().map(str::to_owned),
        x_api_key: headers
            .get("x-api-key")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        anthropic_version: headers
            .get("anthropic-version")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    });
    let (status, body) = state
        .responses
        .lock()
        .expect("lock")
        .pop_front()
        .unwrap_or((StatusCode::INTERNAL_SERVER_ERROR, json!({})));
    (status, Json(body)).into_response()
}

fn models_client(addr: SocketAddr) -> ModelsClient {
    ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some(format!("http://{addr}")),
    ))
}

fn multi_provider_client(default: SocketAddr, gateway: SocketAddr) -> ModelsClient {
    let profiles = vec![
        ModelProviderProfile {
            id: "anthropic".to_owned(),
            protocol: ProviderProtocol::Anthropic,
            base_url: format!("http://{default}"),
            api_key: Some(SecretString::from("provider-secret-key")),
            list_models: true,
            models: Vec::new(),
            catalog: None,
        },
        ModelProviderProfile {
            id: "gateway".to_owned(),
            protocol: ProviderProtocol::Anthropic,
            base_url: format!("http://{gateway}"),
            api_key: Some(SecretString::from("gateway-secret-key")),
            list_models: true,
            models: Vec::new(),
            catalog: None,
        },
    ];
    ModelsClient::new(ProviderConfig::from_profiles(
        "anthropic".to_owned(),
        profiles,
    ))
}

fn auth_context() -> AuthContext {
    AuthContext {
        workspace_id: WorkspaceId::new("ws_models_test"),
        principal: Principal::ApiKey {
            id: "key_test".to_owned(),
            principal_id: Some("prin_test".to_owned()),
            role: Role::Viewer,
        },
        scopes: vec![Scope::WorkspaceRead],
        binding: Binding::Workspace,
    }
}

fn app(client: ModelsClient) -> Router {
    let mut state = crate::test_state(
        Store::connect_lazy("postgres://runtide:runtide@localhost:5432/runtide")
            .expect("lazy store"),
    );
    state.models = Arc::new(client);
    Router::new()
        .route("/v1/models", axum_get(list))
        .route("/v1/models/{model_id}", axum_get(get))
        .layer(Extension(auth_context()))
        .with_state(state)
}

async fn call(app: &Router, uri: &str) -> (StatusCode, Value) {
    let (status, _headers, body) = call_with_headers(app, uri).await;
    (status, body)
}

async fn call_with_headers(app: &Router, uri: &str) -> (StatusCode, HeaderMap, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let body = serde_json::from_slice(&bytes).expect("json");
    (status, headers, body)
}

fn list_fixture() -> Value {
    json!({
        "data": [{
            "id": "claude-opus-4-6",
            "type": "model",
            "display_name": "Claude Opus 4.6",
            "created_at": "2026-02-04T00:00:00Z",
            "max_input_tokens": 200000,
            "max_tokens": 64000,
            "capabilities": null,
            "allowed_fallback_models": null
        }],
        "first_id": "claude-opus-4-6",
        "last_id": "claude-opus-4-6",
        "has_more": false
    })
}

fn model_fixture() -> Value {
    json!({
        "id": "claude-sonnet-4-6",
        "type": "model",
        "display_name": "Claude Sonnet 4.6",
        "created_at": "2026-02-04T00:00:00Z",
        "max_input_tokens": 200000,
        "max_tokens": 64000,
        "capabilities": null,
        "allowed_fallback_models": null
    })
}

#[tokio::test]
async fn list_forwards_pagination_beta_and_auth() {
    let body = list_fixture();
    let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
    let app = app(models_client(addr));
    let (status, response) = call(
        &app,
        "/v1/models?after_id=claude-sonnet-4-6&limit=5&beta=true",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response, body);
    assert!(response.get("next_page").is_none());
    let requests = recorded.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.path, "/v1/models");
    let query = request.query.as_deref().unwrap_or("");
    assert!(query.contains("after_id=claude-sonnet-4-6"), "{query}");
    assert!(query.contains("limit=5"), "{query}");
    assert!(query.contains("beta=true"), "{query}");
    assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
    assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
    server.abort();
}

#[tokio::test]
async fn list_applies_default_limit() {
    let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
    let app = app(models_client(addr));
    let (status, _body) = call(&app, "/v1/models").await;
    assert_eq!(status, StatusCode::OK);
    let requests = recorded.lock().expect("lock");
    let query = requests[0].query.as_deref().unwrap_or("");
    assert!(query.contains("limit=20"), "{query}");
    assert!(!query.contains("beta="), "{query}");
    server.abort();
}

#[tokio::test]
async fn get_forwards_path_and_beta() {
    let body = model_fixture();
    let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
    let app = app(models_client(addr));
    let (status, response) = call(&app, "/v1/models/claude-sonnet-4-6?beta=true").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response, body);
    let requests = recorded.lock().expect("lock");
    assert_eq!(requests[0].path, "/v1/models/claude-sonnet-4-6");
    assert_eq!(requests[0].query.as_deref(), Some("beta=true"));
    assert_eq!(
        requests[0].x_api_key.as_deref(),
        Some("provider-secret-key")
    );
    server.abort();
}

#[tokio::test]
async fn maps_upstream_errors_to_envelopes_without_leaking_details() {
    let leaky = json!({
        "error": {
            "type": "authentication_error",
            "message": "http://127.0.0.1 provider-secret-key"
        }
    });
    for (upstream_status, expected_status, expected_kind) in [
        (StatusCode::NOT_FOUND, 404, "not_found_error"),
        (StatusCode::UNAUTHORIZED, 401, "authentication_error"),
        (StatusCode::INTERNAL_SERVER_ERROR, 503, "api_error"),
    ] {
        let (addr, _recorded, server) = start_mock(upstream_status, leaky.clone()).await;
        let app = app(models_client(addr));
        let (status, body) = call(&app, "/v1/models/claude-missing").await;
        assert_eq!(status.as_u16(), expected_status);
        assert_eq!(body["type"], "error");
        assert_eq!(body["error"]["type"], expected_kind);
        let text = body.to_string();
        assert!(!text.contains("provider-secret-key"), "{text}");
        assert!(!text.contains("127.0.0.1"), "{text}");
        server.abort();
    }
}

#[tokio::test]
async fn rejects_invalid_queries_before_upstream() {
    let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
    let app = app(models_client(addr));
    for uri in [
        "/v1/models?limit=0",
        "/v1/models?limit=1001",
        "/v1/models?limit=abc",
        "/v1/models?before_id=a&after_id=b",
        "/v1/models?unknown=1",
        "/v1/models?beta=false",
        "/v1/models?beta=true&beta=true",
        "/v1/models?provider=",
        "/v1/models?provider=gateway&provider=gateway",
        "/v1/models/claude-sonnet-4-6?limit=1",
        "/v1/models/claude-sonnet-4-6?unknown=1",
        "/v1/models/claude-sonnet-4-6?provider=",
        "/v1/models/claude-sonnet-4-6?provider=a&provider=b",
    ] {
        let (status, body) = call(&app, uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["type"], "error", "{uri}");
        assert_eq!(body["error"]["type"], "invalid_request_error", "{uri}");
    }
    assert!(recorded.lock().expect("lock").is_empty());
    server.abort();
}

#[tokio::test]
async fn provider_query_selects_configured_profile_and_unknown_is_not_found() {
    let default_body = list_fixture();
    let gateway_body = json!({
        "data": [{
            "id": "gateway-model",
            "type": "model",
            "display_name": "Gateway Model",
            "created_at": "2026-02-04T00:00:00Z",
            "max_input_tokens": null,
            "max_tokens": null,
            "capabilities": null
        }],
        "first_id": "gateway-model",
        "last_id": "gateway-model",
        "has_more": false
    });
    let (default_addr, default_recorded, default_server) =
        start_mock(StatusCode::OK, default_body.clone()).await;
    let (gateway_addr, gateway_recorded, gateway_server) = start_mock_sequence(vec![
        (StatusCode::OK, gateway_body.clone()),
        (StatusCode::OK, gateway_body.clone()),
    ])
    .await;
    let app = app(multi_provider_client(default_addr, gateway_addr));

    let (status, body) = call(&app, "/v1/models?provider=gateway&limit=5").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, gateway_body);
    {
        let gateway_requests = gateway_recorded.lock().expect("lock");
        assert_eq!(gateway_requests.len(), 1);
        assert_eq!(
            gateway_requests[0].x_api_key.as_deref(),
            Some("gateway-secret-key")
        );
    }
    assert!(default_recorded.lock().expect("lock").is_empty());

    let (status, body) = call(&app, "/v1/models?provider=missing").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "not_found_error");
    assert_eq!(body["error"]["message"], "model provider not found");

    let (status, body) = call(&app, "/v1/models?provider=gateway").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    {
        let gateway_requests = gateway_recorded.lock().expect("lock");
        assert_eq!(
            gateway_requests.len(),
            2,
            "provider extension does not cache native passthrough"
        );
    }
    default_server.abort();
    gateway_server.abort();
}

#[tokio::test]
async fn get_provider_query_selects_profile() {
    let default_body = model_fixture();
    let gateway_body = json!({
        "id": "claude-sonnet-4-6",
        "type": "model",
        "display_name": "Gateway Sonnet",
        "created_at": "2026-02-04T00:00:00Z",
        "max_input_tokens": null,
        "max_tokens": null,
        "capabilities": null
    });
    let (default_addr, default_recorded, default_server) =
        start_mock(StatusCode::OK, default_body).await;
    let (gateway_addr, gateway_recorded, gateway_server) = start_mock_sequence(vec![
        (StatusCode::OK, gateway_body.clone()),
        (StatusCode::OK, gateway_body.clone()),
    ])
    .await;
    let app = app(multi_provider_client(default_addr, gateway_addr));

    let (status, body) = call(&app, "/v1/models/claude-sonnet-4-6?provider=gateway").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, gateway_body);
    assert!(default_recorded.lock().expect("lock").is_empty());
    assert_eq!(gateway_recorded.lock().expect("lock").len(), 1);

    let (status, body) = call(&app, "/v1/models/claude-sonnet-4-6?provider=unknown").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["message"], "model provider not found");
    default_server.abort();
    gateway_server.abort();
}

#[tokio::test]
async fn maps_network_failure_to_service_unavailable_envelope() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });
    let app = app(models_client(addr));
    let (status, body) = call(&app, "/v1/models").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "api_error");
    let text = body.to_string();
    assert!(!text.contains("provider-secret-key"), "{text}");
    assert!(!text.contains("127.0.0.1"), "{text}");
    server.abort();
}

#[tokio::test]
async fn upstream_retryable_statuses_and_retry_after_surface() {
    async fn unavailable() -> Response {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [("retry-after", "120")],
            Json(json!({"error": "secret detail"})),
        )
            .into_response()
    }

    async fn rate_limited() -> Response {
        (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", "7")],
            Json(json!({"error": "secret detail"})),
        )
            .into_response()
    }

    let unavailable_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let unavailable_addr = unavailable_listener.local_addr().expect("addr");
    let unavailable_server = tokio::spawn(async move {
        let app = Router::new().fallback(unavailable);
        let _ = axum::serve(unavailable_listener, app).await;
    });
    let limited_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let limited_addr = limited_listener.local_addr().expect("addr");
    let limited_server = tokio::spawn(async move {
        let app = Router::new().fallback(rate_limited);
        let _ = axum::serve(limited_listener, app).await;
    });

    let unavailable_app = app(models_client(unavailable_addr));
    let (status, headers, body) = call_with_headers(&unavailable_app, "/v1/models").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["type"], "api_error");
    assert_eq!(
        headers
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
        Some("30")
    );
    let text = body.to_string();
    assert!(!text.contains("provider-secret-key"), "{text}");
    assert!(!text.contains("secret detail"), "{text}");

    let limited_app = app(models_client(limited_addr));
    let (status, headers, body) = call_with_headers(&limited_app, "/v1/models").await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["type"], "rate_limit_error");
    assert_eq!(
        headers
            .get("retry-after")
            .and_then(|value| value.to_str().ok()),
        Some("7")
    );
    assert!(!body.to_string().contains("secret detail"));
    unavailable_server.abort();
    limited_server.abort();
}

#[tokio::test]
async fn catalog_override_serves_normalized_envelope_and_provider_query() {
    let (addr, recorded, server) = start_mock(
        StatusCode::OK,
        json!({"data": [
            {"id": "model-b", "name": "Model B"},
            {"id": "model-a"}
        ]}),
    )
    .await;
    let profile = ModelProviderProfile {
        id: "gateway".to_owned(),
        protocol: ProviderProtocol::Anthropic,
        base_url: "https://inference.example.test".to_owned(),
        api_key: Some(SecretString::from("profile-secret-key")),
        list_models: true,
        models: Vec::new(),
        catalog: Some(CatalogConfig {
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: format!("http://{addr}/v1"),
            api_key: None,
            list_models: true,
            path: None,
        }),
    };
    let client = ModelsClient::new(ProviderConfig::from_profiles(
        "gateway".to_owned(),
        vec![profile],
    ));
    let app = app(client);

    let (status, body) = call(&app, "/v1/models?provider=gateway&beta=true").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"][0]["id"], "model-a");
    assert_eq!(body["data"][1]["id"], "model-b");
    assert_eq!(body["data"][1]["display_name"], "Model B");
    assert_eq!(body["data"][0]["type"], "model");
    assert!(body["data"][0]["max_input_tokens"].is_null());
    assert!(body["data"][0]["max_tokens"].is_null());
    assert!(body["data"][0]["capabilities"].is_null());
    assert!(body["data"][0]["allowed_fallback_models"].is_null());
    assert_eq!(body["first_id"], "model-a");
    assert_eq!(body["last_id"], "model-b");
    assert_eq!(body["has_more"], false);
    assert!(body.get("next_page").is_none());
    assert!(body["data"][0].get("provider").is_none());

    let requests = recorded.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[0].x_api_key, None);
    server.abort();
}

#[test]
fn reclaim_threshold_is_clamped_to_minimum_window() {
    let clamp = crate::handlers::work::effective_reclaim_older_than_ms;
    assert_eq!(clamp(1), 1_000);
    assert_eq!(clamp(999), 1_000);
    assert_eq!(clamp(1_000), 1_000);
    assert_eq!(clamp(5_000), 5_000);
}
