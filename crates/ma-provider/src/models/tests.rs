// SPDX-License-Identifier: Apache-2.0

//! Models client unit tests: legacy Anthropic passthrough behavior and cache invariants.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::{
    DEFAULT_MODEL_LIST_LIMIT, MAX_MODEL_LIST_LIMIT, ModelListQuery, ModelProviderProfile,
    ModelsClient, ModelsError, ProviderConfig, ProviderProtocol,
};
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

#[path = "tests/catalog_behavior.rs"]
mod catalog_behavior;
#[path = "tests/coverage.rs"]
mod coverage;
#[path = "tests/cursor.rs"]
mod cursor;
#[path = "tests/etag_sequence.rs"]
mod etag_sequence;

#[derive(Debug, Clone)]
struct Recorded {
    path: String,
    query: Option<String>,
    x_api_key: Option<String>,
    anthropic_version: Option<String>,
    if_none_match: Option<String>,
}

#[derive(Clone)]
struct MockState {
    status: StatusCode,
    body: Value,
    etag: Option<String>,
    recorded: Arc<Mutex<Vec<Recorded>>>,
}

async fn mock_handler(State(state): State<MockState>, uri: Uri, headers: HeaderMap) -> Response {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    state.recorded.lock().expect("lock").push(Recorded {
        path: uri.path().to_owned(),
        query: uri.query().map(str::to_owned),
        x_api_key: header("x-api-key"),
        anthropic_version: header("anthropic-version"),
        if_none_match: header("if-none-match"),
    });
    let mut response = (state.status, axum::Json(state.body.clone())).into_response();
    if let Some(etag) = &state.etag
        && let Ok(value) = axum::http::HeaderValue::from_str(etag)
    {
        response.headers_mut().insert("etag", value);
    }
    response
}

async fn start_mock(
    status: StatusCode,
    body: Value,
) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = MockState {
        status,
        body,
        etag: None,
        recorded: recorded.clone(),
    };
    let app = Router::new().fallback(mock_handler).with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

async fn start_mock_etag(
    status: StatusCode,
    body: Value,
    etag: Option<&str>,
) -> (SocketAddr, Arc<Mutex<Vec<Recorded>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let state = MockState {
        status,
        body,
        etag: etag.map(str::to_owned),
        recorded: recorded.clone(),
    };
    let app = Router::new().fallback(mock_handler).with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, recorded, server)
}

fn openai_client(addr: SocketAddr, models: &[&str]) -> ModelsClient {
    ModelsClient::new(ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![ModelProviderProfile {
            id: "openai".to_owned(),
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: format!("http://{addr}"),
            api_key: None,
            list_models: true,
            models: models.iter().map(|model| (*model).to_owned()).collect(),
            catalog: None,
        }],
    ))
}

fn client(addr: SocketAddr) -> ModelsClient {
    ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some(format!("http://{addr}")),
    ))
}

fn seed_catalog(
    client: &ModelsClient,
    catalog: Vec<crate::models::normalize::NormalizedModel>,
    etag: &str,
    past: Instant,
) {
    client.cache.lock().expect("cache lock").insert(
        "openai",
        catalog,
        Some(etag.to_owned()),
        None,
        past,
    );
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
        "capabilities": null
    })
}

#[tokio::test]
async fn list_forwards_pagination_beta_and_auth_headers() {
    let body = list_fixture();
    let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
    let response = client(addr)
        .list_models(&ModelListQuery {
            before_id: None,
            after_id: Some("claude-sonnet-4-6".to_owned()),
            limit: 50,
            beta: true,
            provider: None,
        })
        .await
        .expect("list");
    assert_eq!(response, body);
    let requests = recorded.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.path, "/v1/models");
    let query = request.query.as_deref().unwrap_or("");
    assert!(query.contains("after_id=claude-sonnet-4-6"), "{query}");
    assert!(query.contains("limit=50"), "{query}");
    assert!(query.contains("beta=true"), "{query}");
    assert!(!query.contains("before_id"), "{query}");
    assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
    assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
    server.abort();
}

#[tokio::test]
async fn list_defaults_limit_and_forwards_before_cursor() {
    let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
    client(addr)
        .list_models(&ModelListQuery {
            before_id: Some("claude-opus-4-6".to_owned()),
            after_id: None,
            limit: DEFAULT_MODEL_LIST_LIMIT,
            beta: false,
            provider: None,
        })
        .await
        .expect("list");
    let requests = recorded.lock().expect("lock");
    let request = &requests[0];
    let query = request.query.as_deref().unwrap_or("");
    assert!(query.contains("before_id=claude-opus-4-6"), "{query}");
    assert!(query.contains("limit=20"), "{query}");
    assert!(!query.contains("beta="), "{query}");
    server.abort();
}

#[tokio::test]
async fn get_encodes_model_id_and_forwards_beta() {
    let body = model_fixture();
    let (addr, recorded, server) = start_mock(StatusCode::OK, body.clone()).await;
    let response = client(addr)
        .get_model("claude/sonnet 4", true)
        .await
        .expect("get");
    assert_eq!(response, body);
    let requests = recorded.lock().expect("lock");
    let request = &requests[0];
    assert_eq!(request.path, "/v1/models/claude%2Fsonnet%204");
    assert_eq!(request.query.as_deref(), Some("beta=true"));
    assert_eq!(request.x_api_key.as_deref(), Some("provider-secret-key"));
    assert_eq!(request.anthropic_version.as_deref(), Some("2023-06-01"));
    server.abort();
}

#[tokio::test]
async fn maps_upstream_statuses_to_provider_errors() {
    for (status, expected) in [
        (
            StatusCode::BAD_REQUEST,
            ModelsError::InvalidRequest("model provider rejected the request".to_owned()),
        ),
        (
            StatusCode::UNAUTHORIZED,
            ModelsError::Authentication("model provider authentication failed".to_owned()),
        ),
        (
            StatusCode::FORBIDDEN,
            ModelsError::Permission("model provider denied access".to_owned()),
        ),
        (
            StatusCode::NOT_FOUND,
            ModelsError::NotFound("model provider does not support listing models".to_owned()),
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            ModelsError::RateLimit("model provider rate limit exceeded".to_owned(), None),
        ),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None),
        ),
        (
            StatusCode::from_u16(529).expect("529"),
            ModelsError::Overloaded("model provider is overloaded".to_owned(), None),
        ),
    ] {
        let (addr, _recorded, server) = start_mock(status, json!({"error": "secret detail"})).await;
        let error = client(addr)
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("upstream failure");
        assert_eq!(error, expected);
        let message = error.to_string();
        assert!(!message.contains("provider-secret-key"), "{message}");
        assert!(!message.contains("127.0.0.1"), "{message}");
        server.abort();
    }
}

#[tokio::test]
async fn rejects_invalid_query_before_contacting_upstream() {
    let (addr, recorded, server) = start_mock(StatusCode::OK, list_fixture()).await;
    let client = client(addr);
    for query in [
        ModelListQuery {
            limit: 0,
            ..ModelListQuery::default()
        },
        ModelListQuery {
            limit: MAX_MODEL_LIST_LIMIT + 1,
            ..ModelListQuery::default()
        },
        ModelListQuery {
            before_id: Some("a".to_owned()),
            after_id: Some("b".to_owned()),
            ..ModelListQuery::default()
        },
        ModelListQuery {
            provider: Some("  ".to_owned()),
            ..ModelListQuery::default()
        },
    ] {
        let error = client.list_models(&query).await.expect_err("invalid query");
        assert!(matches!(error, ModelsError::InvalidRequest(_)), "{error:?}");
    }
    assert!(recorded.lock().expect("lock").is_empty());
    server.abort();
}

#[tokio::test]
async fn maps_network_failure_without_leaking_configuration() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });
    for _ in 0..2 {
        let error = client(addr)
            .list_models(&ModelListQuery::default())
            .await
            .expect_err("network failure");
        assert_eq!(
            error,
            ModelsError::Unavailable("model provider is unavailable".to_owned(), None)
        );
        assert!(!error.to_string().contains("provider-secret-key"));
        assert!(!error.to_string().contains("127.0.0.1"));
    }
    server.abort();
}

#[tokio::test]
async fn missing_credentials_and_invalid_base_url_fail_without_contacting_upstream() {
    let router = crate::ProviderRouter::new(ProviderConfig::new(
        None,
        None,
        Some("https://provider.example.test".to_owned()),
    ));
    let error = router
        .models_client()
        .list_models(&ModelListQuery::default())
        .await
        .expect_err("missing key");
    assert_eq!(
        error,
        ModelsError::Api("model provider is not configured".to_owned())
    );
    let invalid = ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some("http://provider.example.test".to_owned()),
    ));
    let error = invalid
        .list_models(&ModelListQuery::default())
        .await
        .expect_err("invalid base url");
    assert_eq!(
        error,
        ModelsError::Api("model provider is not configured".to_owned())
    );
    assert!(!error.to_string().contains("provider-secret-key"));
    assert!(!error.to_string().contains("provider.example.test"));
}

#[tokio::test]
async fn rejects_invalid_upstream_response_shape() {
    let (addr, _recorded, server) = start_mock(
        StatusCode::OK,
        json!({"data": [], "first_id": null, "has_more": false}),
    )
    .await;
    let error = client(addr)
        .list_models(&ModelListQuery::default())
        .await
        .expect_err("missing last_id");
    assert_eq!(
        error,
        ModelsError::Api("model provider returned an invalid response".to_owned())
    );
    server.abort();
}

#[test]
fn debug_redacts_credentials_and_urls() {
    let client = ModelsClient::new(ProviderConfig::new(
        None,
        Some("provider-secret-key".to_owned()),
        Some("https://provider.example.test".to_owned()),
    ));
    let debug = format!("{client:?}");
    assert!(!debug.contains("provider-secret-key"), "{debug}");
    assert!(!debug.contains("provider.example.test"), "{debug}");
}

#[tokio::test]
async fn list_and_get_time_out_and_map_to_unavailable() {
    use crate::{ModelProviderProfile, ProviderProtocol};
    use axum::Router;

    async fn pending_handler() -> Response {
        std::future::pending::<Response>().await
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let app = Router::new().fallback(pending_handler);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let config = ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![ModelProviderProfile {
            id: "openai".to_owned(),
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: format!("http://{addr}"),
            api_key: None,
            list_models: true,
            models: Vec::new(),
            catalog: None,
        }],
    );
    let client = ModelsClient::new_with_timeout(config, Duration::from_millis(25));
    let list = client
        .list_models(&ModelListQuery::default())
        .await
        .expect_err("list timeout");
    assert_eq!(
        list,
        ModelsError::Unavailable("model provider is unavailable".to_owned(), None)
    );
    let get = client
        .get_model("gpt-5", false)
        .await
        .expect_err("get timeout");
    assert_eq!(
        get,
        ModelsError::Unavailable("model provider is unavailable".to_owned(), None)
    );
    server.abort();
}

#[tokio::test]
async fn failed_refresh_does_not_overwrite_existing_cache_entries() {
    use crate::models::normalize::NormalizedModel;
    use crate::{ModelProviderProfile, ProviderProtocol};

    let (addr, _recorded, server) = start_mock(
        StatusCode::UNAUTHORIZED,
        json!({"error": {"type": "authentication_error", "message": "secret"}}),
    )
    .await;
    let config = ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![ModelProviderProfile {
            id: "openai".to_owned(),
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: format!("http://{addr}"),
            api_key: Some(secrecy::SecretString::from("provider-secret-key")),
            list_models: true,
            models: Vec::new(),
            catalog: None,
        }],
    );
    let client = ModelsClient::new(config);
    let old_catalog = vec![NormalizedModel {
        id: "old".to_owned(),
        display_name: "Old".to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }];
    let past = Instant::now() - Duration::from_secs(400);
    seed_catalog(&client, old_catalog.clone(), "v1", past);
    let error = client
        .list_models(&ModelListQuery::default())
        .await
        .expect_err("failure");
    assert_eq!(
        error,
        ModelsError::Authentication("model provider authentication failed".to_owned())
    );
    let remaining = client
        .cache
        .lock()
        .expect("cache lock")
        .get("openai", past + Duration::from_secs(1));
    assert_eq!(remaining, Some(old_catalog));
    server.abort();
}

#[test]
fn catalog_cache_expires_and_failures_do_not_replace_entries() {
    use crate::models::cache::CatalogCache;
    use crate::models::normalize::NormalizedModel;

    let mut cache = CatalogCache::new();
    let now = Instant::now();
    let cached = vec![NormalizedModel {
        id: "cached-model".to_owned(),
        display_name: "cached-model".to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }];
    cache.insert("openai", cached.clone(), Some("v1".to_owned()), None, now);
    assert_eq!(
        cache.get("openai", now + Duration::from_secs(60)),
        Some(cached.clone())
    );
    assert_eq!(cache.get("openai", now + Duration::from_secs(301)), None);
    assert_eq!(cache.get("anthropic", now), None);
    // Entries survive lookups after the TTL expires; only a successful refresh replaces them.
    assert_eq!(cache.get("openai", now + Duration::from_secs(400)), None);
    assert!(cache.get("openai", now).is_some());
    assert!(cache.last_good("openai").is_some());
    // An empty catalog never overwrites the last-good entry.
    cache.insert(
        "openai",
        Vec::new(),
        None,
        None,
        now + Duration::from_secs(500),
    );
    assert_eq!(
        cache.last_good("openai").map(|stored| stored.models),
        Some(cached)
    );
    // A 304 touch refreshes the TTL without changing models or the ETag.
    cache.touch("openai", None, None, now + Duration::from_secs(500));
    assert!(
        cache
            .get("openai", now + Duration::from_secs(700))
            .is_some()
    );
    assert_eq!(
        cache.last_good("openai").and_then(|stored| stored.etag),
        Some("v1".to_owned())
    );
}

#[tokio::test]
async fn etag_revalidation_refreshes_last_good_on_not_modified() {
    use crate::models::normalize::NormalizedModel;
    use crate::{ModelProviderProfile, ProviderProtocol};

    let (addr, recorded, server) = start_mock_etag(StatusCode::NOT_MODIFIED, json!({}), None).await;
    let config = ProviderConfig::from_profiles(
        "openai".to_owned(),
        vec![ModelProviderProfile {
            id: "openai".to_owned(),
            protocol: ProviderProtocol::OpenAiCompatible,
            base_url: format!("http://{addr}/v1"),
            api_key: Some(secrecy::SecretString::from("provider-secret-key")),
            list_models: true,
            models: Vec::new(),
            catalog: None,
        }],
    );
    let client = ModelsClient::new(config);
    let old_catalog = vec![NormalizedModel {
        id: "cached-model".to_owned(),
        display_name: "Cached Model".to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }];
    let past = Instant::now() - Duration::from_secs(400);
    seed_catalog(&client, old_catalog.clone(), "\"v1\"", past);

    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("304 refresh");
    assert_eq!(response["data"][0]["id"], "cached-model");
    let requests = recorded.lock().expect("lock");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/v1/models");
    assert_eq!(requests[0].if_none_match.as_deref(), Some("\"v1\""));
    let fresh = client
        .cache
        .lock()
        .expect("cache lock")
        .get("openai", Instant::now());
    assert_eq!(fresh, Some(old_catalog));
    server.abort();
}

#[tokio::test]
async fn empty_catalog_serves_last_good_without_overwriting_it() {
    use crate::models::normalize::NormalizedModel;
    use crate::{ModelProviderProfile, ProviderProtocol};

    let (addr, _recorded, server) =
        start_mock_etag(StatusCode::OK, json!({"data": []}), None).await;
    let config = ProviderConfig::from_profiles(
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
    );
    let client = ModelsClient::new(config);
    let old_catalog = vec![NormalizedModel {
        id: "last-good".to_owned(),
        display_name: "Last Good".to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }];
    let past = Instant::now() - Duration::from_secs(400);
    seed_catalog(&client, old_catalog.clone(), "v1", past);

    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("empty response falls back to last-good");
    assert_eq!(response["data"][0]["id"], "last-good");
    let stored = client
        .cache
        .lock()
        .expect("cache lock")
        .last_good("openai")
        .expect("last-good preserved");
    assert_eq!(stored.models, old_catalog);
    assert_eq!(stored.etag.as_deref(), Some("v1"));
    server.abort();
}

#[test]
fn unsupported_marker_expires_preserves_last_good_and_is_bounded() {
    use crate::models::cache::CatalogCache;
    use crate::models::normalize::NormalizedModel;

    let mut cache = CatalogCache::with_ttls(Duration::from_secs(300), Duration::from_secs(5));
    let now = Instant::now();
    let cached = vec![NormalizedModel {
        id: "cached-model".to_owned(),
        display_name: "cached-model".to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }];
    cache.insert("openai", cached.clone(), Some("v1".to_owned()), None, now);
    cache.mark_unsupported("openai", now);
    assert!(cache.is_unsupported("openai", now));
    assert!(cache.is_unsupported("openai", now + Duration::from_secs(4)));
    assert!(!cache.is_unsupported("openai", now + Duration::from_secs(5)));
    // The marker is separate from discovered catalogs and never replaces last-good.
    let stored = cache.last_good("openai").expect("last good");
    assert_eq!(stored.models, cached);
    assert_eq!(stored.etag.as_deref(), Some("v1"));
    cache.mark_unsupported("openai", now + Duration::from_secs(6));
    cache.insert(
        "openai",
        cached.clone(),
        Some("v2".to_owned()),
        None,
        now + Duration::from_secs(6),
    );
    assert!(!cache.is_unsupported("openai", now + Duration::from_secs(6)));
    cache.mark_unsupported("openai", now + Duration::from_secs(7));
    cache.clear_unsupported("openai");
    assert!(!cache.is_unsupported("openai", now + Duration::from_secs(7)));
    // The marker table is bounded; the oldest entry is evicted past capacity.
    for index in 0..70u64 {
        cache.mark_unsupported(
            &format!("provider-{index}"),
            now + Duration::from_secs(index),
        );
    }
    let check = now + Duration::from_secs(70);
    assert!(!cache.is_unsupported("provider-0", check));
    assert!(cache.is_unsupported("provider-69", check));
}

#[tokio::test]
async fn unsupported_marker_skips_upstream_until_ttl_expires() {
    use crate::models::cache::UNSUPPORTED_CACHE_TTL;

    let (addr, recorded, server) =
        start_mock(StatusCode::OK, json!({"data": [{"id": "model-a"}]})).await;
    let client = openai_client(addr, &["fallback"]);
    client
        .cache
        .lock()
        .expect("cache lock")
        .mark_unsupported("openai", Instant::now());
    let fallback = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("fresh marker serves explicit fallback");
    assert_eq!(fallback["data"][0]["id"], "fallback");
    assert!(recorded.lock().expect("lock").is_empty());

    let expired = Instant::now() - UNSUPPORTED_CACHE_TTL - Duration::from_secs(1);
    client
        .cache
        .lock()
        .expect("cache lock")
        .mark_unsupported("openai", expired);
    let refreshed = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("expired marker retries upstream");
    assert_eq!(refreshed["data"][0]["id"], "model-a");
    assert_eq!(recorded.lock().expect("lock").len(), 1);
    assert!(
        !client
            .cache
            .lock()
            .expect("cache lock")
            .is_unsupported("openai", Instant::now())
    );
    server.abort();
}

#[tokio::test]
async fn unsupported_fallback_preserves_discovered_last_good() {
    use crate::models::normalize::NormalizedModel;

    let (addr, recorded, server) =
        start_mock(StatusCode::NOT_FOUND, json!({"error": "missing"})).await;
    let client = openai_client(addr, &["fallback"]);
    let old = vec![NormalizedModel {
        id: "old".to_owned(),
        display_name: "Old".to_owned(),
        created_at: "1970-01-01T00:00:00Z".to_owned(),
    }];
    let past = Instant::now() - Duration::from_secs(400);
    seed_catalog(&client, old.clone(), "v1", past);
    let body = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("explicit fallback");
    assert_eq!(body["data"][0]["id"], "fallback");
    let found = client
        .get_model_for_provider("fallback", false, None)
        .await
        .expect("explicit get");
    assert_eq!(found["id"], "fallback");
    assert_eq!(recorded.lock().expect("lock").len(), 2);
    let stored = client
        .cache
        .lock()
        .expect("cache lock")
        .last_good("openai")
        .expect("last good preserved");
    assert_eq!(stored.models, old);
    assert_eq!(stored.etag.as_deref(), Some("v1"));
    server.abort();
}

#[tokio::test]
async fn empty_catalog_without_last_good_returns_empty_and_is_not_cached() {
    use crate::{ModelProviderProfile, ProviderProtocol};

    let (addr, _recorded, server) =
        start_mock_etag(StatusCode::OK, json!({"data": []}), None).await;
    let config = ProviderConfig::from_profiles(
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
    );
    let client = ModelsClient::new(config);
    let response = client
        .list_models(&ModelListQuery::default())
        .await
        .expect("empty catalog");
    assert_eq!(response["data"], json!([]));
    assert!(
        client
            .cache
            .lock()
            .expect("cache lock")
            .last_good("openai")
            .is_none()
    );
    server.abort();
}
