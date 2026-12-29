// SPDX-License-Identifier: Apache-2.0

//! OpenAI catalog pagination, timestamp normalization, and upstream status mapping tests.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::models::normalize::{EPOCH_SENTINEL, NormalizedModel, parse_openai_catalog};
use crate::{
    ModelListQuery, ModelProviderProfile, ModelsClient, ModelsError, ProviderConfig,
    ProviderProtocol,
};

#[derive(Clone)]
struct MockResponse {
    status: StatusCode,
    body: Value,
    retry_after: Option<String>,
}

impl MockResponse {
    fn ok(body: Value) -> Self {
        Self {
            status: StatusCode::OK,
            body,
            retry_after: None,
        }
    }

    fn status(status: StatusCode) -> Self {
        Self {
            status,
            body: json!({"error": "secret detail"}),
            retry_after: None,
        }
    }

    fn with_retry_after(mut self, value: &str) -> Self {
        self.retry_after = Some(value.to_owned());
        self
    }
}

#[derive(Debug, Clone)]
struct Recorded {
    path: String,
    query: Option<String>,
    if_none_match: Option<String>,
}

#[derive(Clone)]
struct MockState {
    responses: Arc<Mutex<VecDeque<MockResponse>>>,
    recorded: Arc<Mutex<Vec<Recorded>>>,
}

async fn mock_handler(State(state): State<MockState>, uri: Uri, headers: HeaderMap) -> Response {
    state.recorded.lock().expect("lock").push(Recorded {
        path: uri.path().to_owned(),
        query: uri.query().map(str::to_owned),
        if_none_match: headers
            .get("if-none-match")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    });
    let reply = state
        .responses
        .lock()
        .expect("lock")
        .pop_front()
        .unwrap_or_else(|| MockResponse::status(StatusCode::INTERNAL_SERVER_ERROR));
    let mut response = (reply.status, axum::Json(reply.body)).into_response();
    if let Some(retry_after) = reply.retry_after
        && let Ok(value) = HeaderValue::from_str(&retry_after)
    {
        response.headers_mut().insert("retry-after", value);
    }
    response
}

async fn start_mock(
    responses: Vec<MockResponse>,
) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = MockState {
        responses: Arc::new(Mutex::new(VecDeque::from(responses))),
        recorded: recorded.clone(),
    };
    let app = Router::new().fallback(mock_handler).with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

fn openai_client(addr: SocketAddr) -> ModelsClient {
    ModelsClient::new(ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![ModelProviderProfile {
            id: "openai".to_owned(),
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: format!("http://{addr}/v1"),
            api_key: None,
            list_models: true,
            models: Vec::new(),
            catalog: None,
        }],
    ))
}

#[tokio::test]
async fn pagination_follows_has_more_and_last_id() {
    let (addr, recorded, server) = start_mock(vec![
        MockResponse::ok(json!({
            "data": [{"id": "model-a", "created": 1_700_000_000u64}],
            "has_more": true,
            "last_id": "model-a"
        })),
        MockResponse::ok(json!({
            "data": [{"id": "model-b"}],
            "has_more": false,
            "last_id": "model-b"
        })),
    ])
    .await;
    let client = openai_client(addr);
    let response = client
        .list_models(&ModelListQuery {
            limit: 1_000,
            ..ModelListQuery::default()
        })
        .await
        .expect("paginated catalog");
    assert_eq!(response["data"][0]["id"], "model-a");
    assert_eq!(response["data"][0]["created_at"], "2023-11-14T22:13:20Z");
    assert_eq!(response["data"][1]["id"], "model-b");
    assert_eq!(response["has_more"], false);
    {
        let requests = recorded.lock().expect("lock");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].path, "/v1/models");
        assert_eq!(requests[0].query, None);
        assert_eq!(requests[1].query.as_deref(), Some("after=model-a"));
    }

    let found = client
        .get_model("model-b", false)
        .await
        .expect("cached paginated model");
    assert_eq!(found["id"], "model-b");
    assert_eq!(recorded.lock().expect("lock").len(), 2);
    server.abort();
}

#[tokio::test]
async fn partial_catalog_skips_conditional_revalidation() {
    let (addr, recorded, server) =
        start_mock(vec![MockResponse::ok(json!({"data": [{"id": "model-a"}]}))]).await;
    let client = openai_client(addr);
    client
        .cache
        .lock()
        .expect("cache lock")
        .insert_with_partial(
            "openai",
            vec![NormalizedModel {
                id: "model-old".to_owned(),
                display_name: "Model Old".to_owned(),
                created_at: EPOCH_SENTINEL.to_owned(),
            }],
            Some("\"v1\"".to_owned()),
            Some(format!("http://{addr}/v1/models")),
            Instant::now() - Duration::from_secs(400),
            true,
        );
    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("refreshed catalog");
    assert_eq!(response["data"][0]["id"], "model-a");
    let requests = recorded.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].if_none_match, None);
    server.abort();
}

#[tokio::test]
async fn pagination_follows_relative_next_link() {
    let (addr, recorded, server) = start_mock(vec![
        MockResponse::ok(json!({
            "data": [{"id": "model-a"}],
            "has_more": true,
            "nextLink": "?page=2"
        })),
        MockResponse::ok(json!({
            "data": [{"id": "model-b"}],
            "has_more": false
        })),
    ])
    .await;
    let response = openai_client(addr)
        .list_models(&ModelListQuery::default())
        .await
        .expect("nextLink catalog");
    assert_eq!(response["data"][1]["id"], "model-b");
    let requests = recorded.lock().expect("lock");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].query.as_deref(), Some("page=2"));
    server.abort();
}

#[tokio::test]
async fn pagination_stops_on_repeated_cursor_and_marks_catalog_partial() {
    let (addr, recorded, server) = start_mock(vec![
        MockResponse::ok(json!({
            "data": [{"id": "model-a"}],
            "has_more": true,
            "last_id": "model-a"
        })),
        MockResponse::ok(json!({
            "data": [{"id": "model-a"}],
            "has_more": true,
            "last_id": "model-a"
        })),
    ])
    .await;
    let client = openai_client(addr);
    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("partial catalog");
    assert_eq!(response["data"].as_array().map(Vec::len), Some(1));
    assert_eq!(recorded.lock().expect("lock").len(), 2);
    let stored = client
        .cache
        .lock()
        .expect("cache lock")
        .last_good("openai")
        .expect("stored partial catalog");
    assert!(stored.partial);
    assert!(stored.etag.is_none());
    server.abort();
}

#[tokio::test]
async fn pagination_stops_at_page_budget_and_marks_catalog_partial() {
    let responses = (0..11)
        .map(|index| {
            MockResponse::ok(json!({
                "data": [{"id": format!("model-{index}")}],
                "has_more": true,
                "last_id": format!("model-{index}")
            }))
        })
        .collect();
    let (addr, recorded, server) = start_mock(responses).await;
    let client = openai_client(addr);
    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("page-bounded catalog");
    assert_eq!(response["data"].as_array().map(Vec::len), Some(10));
    assert_eq!(recorded.lock().expect("lock").len(), 10);
    let stored = client
        .cache
        .lock()
        .expect("cache lock")
        .last_good("openai")
        .expect("stored partial catalog");
    assert!(stored.partial);
    server.abort();
}

#[test]
fn numeric_created_timestamps_normalize_and_invalid_values_use_sentinel() {
    let value = json!({
        "data": [
            {"id": "m1", "created": 1_700_000_000u64},
            {"id": "m2", "created": -5},
            {"id": "m3", "created": 99_999_999_999_999u64},
            {"id": "m4", "created_at": "2026-01-02T03:04:05Z", "created": 1_700_000_000u64},
            {"id": "m5", "created": 0},
            {"id": "m6", "created": 4_102_444_800u64}
        ]
    });
    let catalog = parse_openai_catalog(&value).expect("catalog");
    let created = catalog
        .iter()
        .map(|model| (model.id.as_str(), model.created_at.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        created,
        vec![
            ("m1", "2023-11-14T22:13:20Z"),
            ("m2", EPOCH_SENTINEL),
            ("m3", EPOCH_SENTINEL),
            ("m4", "2026-01-02T03:04:05Z"),
            ("m5", "1970-01-01T00:00:00Z"),
            ("m6", "2100-01-01T00:00:00Z"),
        ]
    );
}

#[test]
fn parse_falls_back_to_models_when_data_is_null_or_empty() {
    let from_null = parse_openai_catalog(&json!({
        "data": null,
        "models": [{"id": "model-a"}]
    }))
    .expect("models fallback for null data");
    assert_eq!(from_null[0].id, "model-a");

    let from_empty = parse_openai_catalog(&json!({
        "data": [],
        "models": {"model-b": {"created": 1_700_000_000u64}}
    }))
    .expect("models map fallback for empty data");
    assert_eq!(from_empty[0].id, "model-b");
    assert_eq!(from_empty[0].created_at, "2023-11-14T22:13:20Z");

    let both_empty = parse_openai_catalog(&json!({"data": [], "models": []}))
        .expect("both shapes present and empty");
    assert!(both_empty.is_empty());

    assert!(parse_openai_catalog(&json!({"data": null})).is_err());
}

#[tokio::test]
async fn upstream_statuses_preserve_retryable_semantics_and_retry_after() {
    let cases: Vec<(MockResponse, ModelsError)> = vec![
        (
            MockResponse::status(StatusCode::BAD_GATEWAY),
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            MockResponse::status(StatusCode::SERVICE_UNAVAILABLE),
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            MockResponse::status(StatusCode::GATEWAY_TIMEOUT),
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            MockResponse::status(StatusCode::INTERNAL_SERVER_ERROR),
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            MockResponse::status(StatusCode::from_u16(408).expect("408")),
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            MockResponse::status(StatusCode::from_u16(425).expect("425")),
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            MockResponse::status(StatusCode::PAYLOAD_TOO_LARGE),
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
        (
            MockResponse::status(StatusCode::from_u16(415).expect("415")),
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
        (
            MockResponse::status(StatusCode::from_u16(431).expect("431")),
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
        (
            MockResponse::status(StatusCode::INSUFFICIENT_STORAGE),
            ModelsError::Api("model provider returned an error".to_owned()),
        ),
        (
            MockResponse::status(StatusCode::TOO_MANY_REQUESTS).with_retry_after("7"),
            ModelsError::RateLimit(
                "model provider rate limit exceeded".to_owned(),
                Some(Duration::from_secs(7)),
            ),
        ),
        (
            MockResponse::status(StatusCode::SERVICE_UNAVAILABLE).with_retry_after("120"),
            ModelsError::Unavailable(
                "model provider is unavailable".to_owned(),
                Some(Duration::from_secs(30)),
            ),
        ),
        (
            MockResponse::status(StatusCode::from_u16(529).expect("529")).with_retry_after("later"),
            ModelsError::Overloaded("model provider is overloaded".to_owned(), None),
        ),
    ];
    for (reply, expected) in cases {
        let (addr, _recorded, server) = start_mock(vec![reply]).await;
        let error = openai_client(addr)
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("upstream failure");
        assert_eq!(error, expected);
        server.abort();
    }
}
