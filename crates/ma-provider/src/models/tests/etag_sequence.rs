// SPDX-License-Identifier: Apache-2.0

//! ETag sequence tests: refreshed 304 validators, tagless 200 retention, and endpoint binding.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::models::normalize::NormalizedModel;
use crate::{ModelListQuery, ModelProviderProfile, ModelsClient, ProviderConfig, ProviderProtocol};

#[derive(Clone)]
struct Reply {
    status: StatusCode,
    body: Value,
    etag: Option<String>,
}

impl Reply {
    fn new(status: StatusCode, body: Value, etag: Option<&str>) -> Self {
        Self {
            status,
            body,
            etag: etag.map(str::to_owned),
        }
    }
}

#[derive(Debug, Clone)]
struct Recorded {
    path: String,
    if_none_match: Option<String>,
}

#[derive(Clone)]
struct SequenceState {
    replies: Arc<Mutex<VecDeque<Reply>>>,
    recorded: Arc<Mutex<Vec<Recorded>>>,
}

async fn sequence_handler(
    State(state): State<SequenceState>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    state.recorded.lock().expect("record lock").push(Recorded {
        path: uri.path().to_owned(),
        if_none_match: headers
            .get("if-none-match")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    });
    let reply = state
        .replies
        .lock()
        .expect("replies lock")
        .pop_front()
        .unwrap_or_else(|| {
            Reply::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "sequence exhausted"}),
                None,
            )
        });
    let mut response = (reply.status, axum::Json(reply.body)).into_response();
    if let Some(etag) = reply.etag
        && let Ok(value) = axum::http::HeaderValue::from_str(&etag)
    {
        response.headers_mut().insert("etag", value);
    }
    response
}

async fn start_sequence(
    replies: Vec<Reply>,
) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = SequenceState {
        replies: Arc::new(Mutex::new(VecDeque::from(replies))),
        recorded: recorded.clone(),
    };
    let app = Router::new().fallback(sequence_handler).with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

fn client_for(base_url: &str) -> ModelsClient {
    ModelsClient::new(ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![ModelProviderProfile {
            id: "openai".to_owned(),
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: base_url.to_owned(),
            api_key: None,
            list_models: true,
            models: Vec::new(),
            catalog: None,
        }],
    ))
}

fn catalog(id: &str) -> Vec<NormalizedModel> {
    vec![NormalizedModel {
        id: id.to_owned(),
        display_name: id.to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }]
}

fn past() -> Instant {
    Instant::now() - Duration::from_secs(400)
}

fn expire(client: &ModelsClient, provider_id: &str) {
    client
        .cache
        .lock()
        .expect("cache lock")
        .touch(provider_id, None, None, past());
}

#[tokio::test]
async fn not_modified_adopts_refreshed_etag_for_the_next_conditional_request() {
    let (addr, recorded, server) = start_sequence(vec![
        Reply::new(StatusCode::NOT_MODIFIED, json!({}), Some("\"v2\"")),
        Reply::new(StatusCode::NOT_MODIFIED, json!({}), None),
    ])
    .await;
    let base = format!("http://{addr}/v1");
    let endpoint = format!("{base}/models");
    let client = client_for(&base);
    client.cache.lock().expect("cache lock").insert(
        "openai",
        catalog("cached-model"),
        Some("\"v1\"".to_owned()),
        Some(endpoint),
        past(),
    );

    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("304 refresh");
    assert_eq!(response["data"][0]["id"], "cached-model");
    assert_eq!(
        client
            .cache
            .lock()
            .expect("cache lock")
            .last_good("openai")
            .and_then(|stored| stored.etag),
        Some("\"v2\"".to_owned())
    );
    assert_eq!(recorded.lock().expect("record lock").len(), 1);
    assert_eq!(
        recorded.lock().expect("record lock")[0]
            .if_none_match
            .as_deref(),
        Some("\"v1\"")
    );

    expire(&client, "openai");
    client
        .list_models(&ModelListQuery::default())
        .await
        .expect("second 304 refresh");
    let requests = recorded.lock().expect("record lock");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].path, "/v1/models");
    assert_eq!(requests[1].if_none_match.as_deref(), Some("\"v2\""));
    server.abort();
}

#[tokio::test]
async fn tagless_success_retains_previous_etag_for_revalidation() {
    let (addr, recorded, server) = start_sequence(vec![
        Reply::new(StatusCode::OK, json!({"data": [{"id": "model-b"}]}), None),
        Reply::new(StatusCode::NOT_MODIFIED, json!({}), None),
    ])
    .await;
    let base = format!("http://{addr}/v1");
    let endpoint = format!("{base}/models");
    let client = client_for(&base);
    client.cache.lock().expect("cache lock").insert(
        "openai",
        catalog("cached-model"),
        Some("\"v1\"".to_owned()),
        Some(endpoint.clone()),
        past(),
    );

    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("tagless success");
    assert_eq!(response["data"][0]["id"], "model-b");
    let stored = client
        .cache
        .lock()
        .expect("cache lock")
        .last_good("openai")
        .expect("stored catalog");
    assert_eq!(stored.etag.as_deref(), Some("\"v1\""));
    assert_eq!(stored.etag_endpoint.as_deref(), Some(endpoint.as_str()));

    expire(&client, "openai");
    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("revalidated");
    assert_eq!(response["data"][0]["id"], "model-b");
    let requests = recorded.lock().expect("record lock");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].if_none_match.as_deref(), Some("\"v1\""));
    server.abort();
}

#[tokio::test]
async fn validator_is_only_sent_to_the_endpoint_that_issued_it() {
    let (addr, recorded, server) = start_sequence(vec![
        Reply::new(StatusCode::NOT_FOUND, json!({"error": "missing"}), None),
        Reply::new(StatusCode::NOT_MODIFIED, json!({}), None),
    ])
    .await;
    let base = format!("http://{addr}");
    let client = client_for(&base);
    client.cache.lock().expect("cache lock").insert(
        "openai",
        catalog("cached-model"),
        Some("\"v1\"".to_owned()),
        Some(format!("{base}/models")),
        past(),
    );

    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("second candidate revalidates");
    assert_eq!(response["data"][0]["id"], "cached-model");
    let requests = recorded.lock().expect("record lock");
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[0].if_none_match, None);
    assert_eq!(requests[1].path, "/models");
    assert_eq!(requests[1].if_none_match.as_deref(), Some("\"v1\""));
    server.abort();
}
