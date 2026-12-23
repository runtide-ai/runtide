// SPDX-License-Identifier: Apache-2.0

//! Shared local mock provider helpers for the provider adapter suite.
//!
//! The mock is a hermetic stand-in for an Anthropic-compatible upstream: it records every
//! inbound request (method, path, query, auth headers, JSON body) and replays scripted
//! responses in order. It is not evidence of upstream protocol compatibility; recorded
//! upstream fixtures under `tests/fixtures/` provide that.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use ma_harness::model::{
    CollectedModelResponse, Message, TextPart, ToolDefinition, ToolEntry, UserContentPart,
    UserMessage,
};
use ma_harness::provider::{CacheBreakpoints, ModelProviderRoute, ModelRequest, ProviderFailure};
use ma_provider::{ModelsClient, ProviderConfig, ProviderRouter};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// API key every suite client sends to the mock provider.
pub(super) const TEST_API_KEY: &str = "provider-secret-test-key";

/// One scripted upstream response served by [`MockProvider`].
#[derive(Clone)]
pub(super) struct MockResponse {
    status: StatusCode,
    headers: Vec<(String, String)>,
    body: String,
}

impl MockResponse {
    pub(super) fn json(status: StatusCode, body: Value) -> Self {
        Self {
            status,
            headers: vec![("content-type".to_owned(), "application/json".to_owned())],
            body: body.to_string(),
        }
    }

    /// Anthropic-compatible error envelope for a non-success status.
    pub(super) fn provider_error(status: StatusCode, error_type: &str, message: &str) -> Self {
        Self::json(
            status,
            json!({"type": "error", "error": {"type": error_type, "message": message}}),
        )
    }

    /// `text/event-stream` body with HTTP 200.
    pub(super) fn sse(frames: String) -> Self {
        Self {
            status: StatusCode::OK,
            headers: vec![("content-type".to_owned(), "text/event-stream".to_owned())],
            body: frames,
        }
    }

    /// Raw body with an arbitrary content type (used for non-JSON upstream payloads).
    pub(super) fn raw(status: StatusCode, content_type: &str, body: &str) -> Self {
        Self {
            status,
            headers: vec![("content-type".to_owned(), content_type.to_owned())],
            body: body.to_owned(),
        }
    }

    pub(super) fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }
}

/// One inbound request recorded by the mock provider.
#[derive(Debug, Clone)]
pub(super) struct RecordedRequest {
    pub(super) method: String,
    pub(super) path: String,
    pub(super) query: Option<String>,
    pub(super) api_key: Option<String>,
    pub(super) authorization: Option<String>,
    pub(super) anthropic_version: Option<String>,
    /// Parsed JSON body, or [`Value::Null`] when the body was absent or not JSON.
    pub(super) body: Value,
}

#[derive(Clone)]
struct MockState {
    script: Arc<Mutex<VecDeque<MockResponse>>>,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
}

async fn record_and_respond(State(state): State<MockState>, request: Request) -> Response {
    let method = request.method().as_str().to_owned();
    let uri = request.uri().clone();
    let headers = request.headers().clone();
    let raw = to_bytes(request.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap_or_default();
    let body = serde_json::from_slice::<Value>(&raw).unwrap_or(Value::Null);
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    state
        .recorded
        .lock()
        .expect("record lock")
        .push(RecordedRequest {
            method,
            path: uri.path().to_owned(),
            query: uri.query().map(str::to_owned),
            api_key: header("x-api-key"),
            authorization: header("authorization"),
            anthropic_version: header("anthropic-version"),
            body,
        });

    let response = state
        .script
        .lock()
        .expect("script lock")
        .pop_front()
        .unwrap_or_else(|| {
            MockResponse::provider_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_server_error",
                "mock script exhausted",
            )
        });

    let mut builder = Response::builder().status(response.status);
    for (name, value) in response.headers {
        builder = builder.header(
            HeaderName::from_bytes(name.as_bytes()).expect("header name"),
            HeaderValue::from_str(&value).expect("header value"),
        );
    }
    builder
        .body(Body::from(response.body))
        .expect("mock response")
        .into_response()
}

/// Local mock provider that records requests and replays a scripted response queue.
pub(super) struct MockProvider {
    addr: SocketAddr,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    server: JoinHandle<()>,
}

impl MockProvider {
    pub(super) async fn start(script: Vec<MockResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let state = MockState {
            script: Arc::new(Mutex::new(VecDeque::from(script))),
            recorded: Arc::new(Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .fallback(any(record_and_respond))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            addr,
            recorded: state.recorded,
            server,
        }
    }

    /// Base URL clients are pointed at, without a trailing slash.
    pub(super) fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub(super) fn requests(&self) -> Vec<RecordedRequest> {
        self.recorded.lock().expect("record lock").clone()
    }

    pub(super) fn request_count(&self) -> usize {
        self.recorded.lock().expect("record lock").len()
    }
}

impl Drop for MockProvider {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Router pointed at `base_url` with the suite API key.
pub(super) fn router_at(base_url: &str) -> ProviderRouter {
    ProviderRouter::new(ProviderConfig::new(
        None,
        Some(TEST_API_KEY.to_owned()),
        Some(base_url.to_owned()),
    ))
}

/// Router with prompt-cache breakpoints explicitly enabled or disabled.
pub(super) fn router_with_prompt_cache(base_url: &str, prompt_cache: bool) -> ProviderRouter {
    ProviderRouter::new(
        ProviderConfig::new(
            None,
            Some(TEST_API_KEY.to_owned()),
            Some(base_url.to_owned()),
        )
        .with_prompt_cache(prompt_cache),
    )
}

/// Models API client pointed at `base_url` with the suite API key.
pub(super) fn models_client_at(base_url: &str) -> ModelsClient {
    ModelsClient::new(ProviderConfig::new(
        None,
        Some(TEST_API_KEY.to_owned()),
        Some(base_url.to_owned()),
    ))
}

/// Models API client configured from explicit profiles.
pub(super) fn models_client_from(
    default_provider: &str,
    providers: Vec<ma_provider::ModelProviderProfile>,
) -> ModelsClient {
    ModelsClient::new(ProviderConfig::from_profiles(
        default_provider.to_owned(),
        providers,
    ))
}

/// Resolves the suite model against `base_url`.
pub(super) async fn resolve_route(router: &ProviderRouter) -> Arc<dyn ModelProviderRoute> {
    router
        .resolve(&json!("claude-sonnet-4-6"))
        .expect("resolve route")
}

/// Streams and drains `request`, returning the provider failure unchanged.
pub(super) async fn stream_response(
    route: &Arc<dyn ModelProviderRoute>,
    request: ModelRequest,
) -> Result<CollectedModelResponse, ProviderFailure> {
    route
        .stream(Arc::new(request))
        .await?
        .collect_response()
        .await
}

/// Request without cache breakpoints, tools, or an output cap.
pub(super) fn plain_request() -> ModelRequest {
    ModelRequest {
        system: String::new(),
        messages: vec![Message::user("hi")],
        tools: Vec::new(),
        max_tokens: None,
        session_id: None,
        cache: CacheBreakpoints::default(),
    }
}

/// Request with every prompt-cache section marked plus an output cap and affinity key.
pub(super) fn cached_request() -> ModelRequest {
    ModelRequest {
        system: "sys".to_owned(),
        messages: vec![Message::user("hi"), Message::user("again")],
        tools: vec![
            ToolEntry::Tool(Box::new(ToolDefinition::new(
                "alpha",
                "a",
                json!({"type": "object"}),
            ))),
            ToolEntry::Tool(Box::new(ToolDefinition::new(
                "zeta",
                "z",
                json!({"type": "object"}),
            ))),
        ],
        max_tokens: Some(64),
        session_id: Some("sess_affinity_key".to_owned()),
        cache: CacheBreakpoints {
            system: true,
            tools: true,
            stable_tool_index: None,
            message_index: Some(1),
        },
    }
}

/// Request whose message carries an explicit part-level cache hint.
pub(super) fn request_with_part_cache(cache: Value) -> ModelRequest {
    ModelRequest {
        system: String::new(),
        messages: vec![Message::User(UserMessage {
            content: vec![UserContentPart::Text(TextPart {
                text: "cached text".to_owned(),
                cache: Some(cache),
                native: None,
            })],
        })],
        tools: Vec::new(),
        max_tokens: None,
        session_id: None,
        cache: CacheBreakpoints::default(),
    }
}

/// Every `cache_control` object emitted anywhere in a wire body.
pub(super) fn cache_markers(body: &Value) -> Vec<Value> {
    match body {
        Value::Object(map) => {
            let mut found = map
                .get("cache_control")
                .cloned()
                .map(|value| vec![value])
                .unwrap_or_default();
            for value in map.values() {
                found.extend(cache_markers(value));
            }
            found
        }
        Value::Array(items) => items.iter().flat_map(cache_markers).collect(),
        _ => Vec::new(),
    }
}

/// Counts `cache_control` breakpoints in a wire body.
pub(super) fn count_cache_markers(body: &Value) -> usize {
    cache_markers(body).len()
}

/// Renders recorded upstream SSE fixtures (`[{event, data}]`) into wire frames.
/// A string `data` is emitted verbatim so malformed frames can be replayed.
pub(super) fn sse_frames(fixture: &str) -> String {
    let events: Vec<Value> = serde_json::from_str(fixture).expect("sse fixture");
    events
        .iter()
        .map(|event| {
            let name = event["event"].as_str().expect("fixture event name");
            let data = match event.get("data") {
                Some(Value::String(raw)) => raw.clone(),
                Some(value) => value.to_string(),
                None => String::new(),
            };
            format!("event: {name}\ndata: {data}\n\n")
        })
        .collect()
}

/// Normal Anthropic Messages stream fixture (redacted capture).
pub(super) fn basic_stream() -> String {
    sse_frames(include_str!("../fixtures/anthropic_messages_stream.json"))
}

/// Stream fixture with optional thinking, TTL cache usage, and unknown fields.
pub(super) fn extended_stream() -> String {
    sse_frames(include_str!(
        "../fixtures/anthropic_messages_stream_extended.json"
    ))
}

/// Stream fixture that fails mid-stream with an upstream error frame.
pub(super) fn upstream_error_stream() -> String {
    sse_frames(include_str!(
        "../fixtures/anthropic_messages_stream_error.json"
    ))
}

/// Stream fixture containing a malformed data frame.
pub(super) fn malformed_stream() -> String {
    sse_frames(include_str!(
        "../fixtures/anthropic_messages_stream_malformed.json"
    ))
}

/// Asserts a diagnostic message leaks neither credentials nor the upstream address.
pub(super) fn assert_no_leaks(message: &str, mock: &MockProvider) {
    assert!(!message.contains(TEST_API_KEY), "{message}");
    assert!(
        !message.contains(&mock.base_url().replace("http://", "")),
        "{message}"
    );
    assert!(!message.contains("127.0.0.1"), "{message}");
}
