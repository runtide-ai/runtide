// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Json, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use secrecy::SecretString;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::config::WebConfig;
use crate::harness::web_runtime::{WebCallResult, WebRuntime, WebToolErrorCode};
use crate::runtime_settings::RuntimeSettingsOverrides;

fn dev_config() -> WebConfig {
    WebConfig {
        allowed_hosts: Vec::new(),
        timeout_seconds: 5,
        fetch_max_bytes: 64 * 1024,
        fetch_max_redirects: 3,
        search_endpoint: None,
        search_api_key: None,
    }
}

fn runtime(config: WebConfig, production: bool) -> WebRuntime {
    WebRuntime::new(config, production).expect("runtime")
}

async fn spawn(router: Router) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (addr, task)
}

fn result_text(result: &WebCallResult) -> String {
    result
        .content
        .iter()
        .filter_map(|block| block.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n")
}

async fn page() -> impl IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        "hello world",
    )
}

async fn redirect() -> impl IntoResponse {
    (
        StatusCode::FOUND,
        [(axum::http::header::LOCATION, "/page")],
        "",
    )
}

async fn redirect_loop() -> impl IntoResponse {
    (
        StatusCode::FOUND,
        [(axum::http::header::LOCATION, "/loop")],
        "",
    )
}

async fn pdf() -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "application/pdf")],
        "%PDF-1.4",
    )
}

async fn rate_limited() -> impl IntoResponse {
    (StatusCode::TOO_MANY_REQUESTS, "slow down")
}

async fn upstream_error() -> impl IntoResponse {
    (StatusCode::INTERNAL_SERVER_ERROR, "boom")
}

async fn hang() -> &'static str {
    std::future::pending::<()>().await;
    "never"
}

#[derive(Clone, Default)]
struct SearchState {
    authorization: Arc<Mutex<Option<String>>>,
}

async fn search_handler(
    State(state): State<SearchState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let auth = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    *state.authorization.lock().expect("auth lock") = auth;
    let query = body.get("query").and_then(Value::as_str).unwrap_or("");
    match query {
        "empty" => (StatusCode::OK, json!({"results": []}).to_string()),
        "rate" => (StatusCode::TOO_MANY_REQUESTS, "slow".to_owned()),
        "boom" => (StatusCode::INTERNAL_SERVER_ERROR, "boom".to_owned()),
        "badjson" => (StatusCode::OK, "not json".to_owned()),
        "malformed" => (
            StatusCode::OK,
            json!({"results": [{"title": "x", "url": "ftp://bad.example/x"}]}).to_string(),
        ),
        "missing" => (StatusCode::OK, json!({"other": []}).to_string()),
        _ => (
            StatusCode::OK,
            json!({
                "results": [
                    {
                        "title": "Rust Docs",
                        "url": "https://example.com/rust",
                        "content": "Rust language documentation"
                    },
                    {
                        "title": "",
                        "url": "https://example.com/second",
                        "snippet": "Second result"
                    }
                ]
            })
            .to_string(),
        ),
    }
}

#[tokio::test]
async fn fetch_success_redirect_limits_and_content_type() {
    let router = Router::new()
        .route("/page", get(page))
        .route("/redirect", get(redirect))
        .route("/loop", get(redirect_loop))
        .route("/pdf", get(pdf))
        .route("/rate", get(rate_limited))
        .route("/error", get(upstream_error));
    let (addr, task) = spawn(router).await;
    let web = runtime(dev_config(), false);

    let result = web
        .execute("web_fetch", &json!({"url": format!("http://{addr}/page")}))
        .await;
    assert!(!result.is_error, "{result:?}");
    let text = result_text(&result);
    assert!(text.starts_with("URL: http://"), "{text}");
    assert!(text.contains("Status: 200"), "{text}");
    assert!(
        text.contains("Content-Type: text/plain; charset=utf-8"),
        "{text}"
    );
    assert!(text.contains("Truncated: false"), "{text}");
    assert!(text.ends_with("hello world"), "{text}");

    let redirected = web
        .execute(
            "web_fetch",
            &json!({"url": format!("http://{addr}/redirect")}),
        )
        .await;
    assert!(!redirected.is_error, "{redirected:?}");
    let text = result_text(&redirected);
    assert!(text.contains(&format!("URL: http://{addr}/page")), "{text}");
    assert!(text.ends_with("hello world"), "{text}");

    let looped = web
        .execute("web_fetch", &json!({"url": format!("http://{addr}/loop")}))
        .await;
    assert!(looped.is_error);
    assert!(result_text(&looped).contains("too many redirects"));

    let unsupported = web
        .execute("web_fetch", &json!({"url": format!("http://{addr}/pdf")}))
        .await;
    assert!(unsupported.is_error);
    assert!(
        result_text(&unsupported).contains("unsupported_content_type"),
        "{unsupported:?}"
    );

    let limited = web
        .execute("web_fetch", &json!({"url": format!("http://{addr}/rate")}))
        .await;
    assert!(result_text(&limited).contains("too_many_requests"));

    let error = web
        .execute("web_fetch", &json!({"url": format!("http://{addr}/error")}))
        .await;
    assert!(result_text(&error).contains("url_not_accessible"));

    let mut truncated_config = dev_config();
    truncated_config.fetch_max_bytes = 5;
    let truncated = runtime(truncated_config, false)
        .execute("web_fetch", &json!({"url": format!("http://{addr}/page")}))
        .await;
    assert!(!truncated.is_error, "{truncated:?}");
    let text = result_text(&truncated);
    assert!(text.contains("Truncated: true"), "{text}");
    assert!(text.ends_with("hello"), "{text}");

    let mut restricted = web.default_limits();
    restricted.domain_filter.allowed_domains = vec!["allowed.example".to_owned()];
    let blocked = web
        .execute_with_limits(
            "web_fetch",
            &json!({"url": format!("http://{addr}/page")}),
            &restricted,
        )
        .await;
    assert!(blocked.is_error);
    assert!(result_text(&blocked).contains("url_not_allowed"));
    task.abort();
}

#[tokio::test]
async fn fetch_rejects_ssrf_and_invalid_inputs() {
    let (addr, task) = spawn(Router::new().route("/page", get(page))).await;
    let production = runtime(dev_config(), true);
    for url in [
        format!("http://127.0.0.1:{}/page", addr.port()),
        "http://169.254.169.254/latest/meta-data/".to_owned(),
        "http://10.0.0.1/internal".to_owned(),
        "http://[::1]/".to_owned(),
        "https://user:password@example.com/".to_owned(),
    ] {
        let result = production.execute("web_fetch", &json!({"url": url})).await;
        assert!(result.is_error, "{url}: {result:?}");
        assert!(
            result_text(&result).contains("url_not_allowed"),
            "{url}: {result:?}"
        );
    }
    let invalid = production
        .execute("web_fetch", &json!({"url": "not-a-url"}))
        .await;
    assert!(result_text(&invalid).contains("invalid_tool_input"));
    let missing = production.execute("web_fetch", &json!({})).await;
    assert!(result_text(&missing).contains("invalid_tool_input"));
    let too_long = production
        .execute(
            "web_fetch",
            &json!({"url": format!("https://example.com/{}", "a".repeat(2_100))}),
        )
        .await;
    assert!(result_text(&too_long).contains("url_too_long"));

    let mut allowed_config = dev_config();
    allowed_config.allowed_hosts = vec!["127.0.0.1".to_owned()];
    let allowed = runtime(allowed_config, true)
        .execute("web_fetch", &json!({"url": format!("http://{addr}/page")}))
        .await;
    assert!(!allowed.is_error, "{allowed:?}");
    task.abort();
}

#[tokio::test]
async fn fetch_timeout_is_typed() {
    let (addr, task) = spawn(Router::new().route("/hang", get(hang))).await;
    let mut config = dev_config();
    config.timeout_seconds = 1;
    let web = runtime(config, false);
    let result = web
        .execute("web_fetch", &json!({"url": format!("http://{addr}/hang")}))
        .await;
    assert!(result.is_error);
    let text = result_text(&result);
    assert!(text.contains("url_not_accessible"), "{text}");
    assert!(text.contains("timed out"), "{text}");
    task.abort();
}

#[tokio::test]
async fn search_success_empty_unconfigured_and_errors() {
    let state = SearchState::default();
    let router = Router::new()
        .route("/search", post(search_handler))
        .with_state(state.clone());
    let (addr, task) = spawn(router).await;
    let mut config = dev_config();
    config.search_endpoint = Some(format!("http://{addr}/search"));
    config.search_api_key = Some(SecretString::from("test-search-key"));
    let web = runtime(config, false);

    let result = web.execute("web_search", &json!({"query": "rust"})).await;
    assert!(!result.is_error, "{result:?}");
    assert_eq!(result.content.len(), 2, "{result:?}");
    let first = &result.content[0];
    assert_eq!(first["type"], "search_result");
    assert_eq!(first["source"], "https://example.com/rust");
    assert_eq!(first["title"], "Rust Docs");
    assert_eq!(first["content"][0]["text"], "Rust language documentation");
    assert_eq!(first["citations"]["enabled"], false);
    assert_eq!(result.content[1]["title"], "https://example.com/second");
    assert_eq!(result.content[1]["content"][0]["text"], "Second result");
    let serialized = serde_json::to_string(&result.content).expect("result json");
    assert!(!serialized.contains("test-search-key"), "{serialized}");
    assert_eq!(
        state.authorization.lock().expect("auth lock").as_deref(),
        Some("Bearer test-search-key")
    );

    let empty = web.execute("web_search", &json!({"query": "empty"})).await;
    assert!(!empty.is_error, "{empty:?}");
    assert!(result_text(&empty).contains("No web search results found."));

    for (query, code) in [
        ("rate", "too_many_requests"),
        ("boom", "unavailable"),
        ("badjson", "unavailable"),
        ("malformed", "unavailable"),
        ("missing", "unavailable"),
    ] {
        let error = web.execute("web_search", &json!({"query": query})).await;
        assert!(error.is_error, "{query}: {error:?}");
        let text = result_text(&error);
        assert!(text.contains(code), "{query}: {text}");
        assert!(!text.contains("test-search-key"), "{text}");
    }

    let invalid = web.execute("web_search", &json!({})).await;
    assert!(result_text(&invalid).contains("invalid_tool_input"));
    let too_long = web
        .execute("web_search", &json!({"query": "q".repeat(2_000)}))
        .await;
    assert!(result_text(&too_long).contains("query_too_long"));

    let unconfigured = runtime(dev_config(), false)
        .execute("web_search", &json!({"query": "rust"}))
        .await;
    assert!(unconfigured.is_error);
    assert!(result_text(&unconfigured).contains("not configured"));
    task.abort();
}

#[tokio::test]
async fn workspace_overrides_drive_effective_web_limits() {
    let router = Router::new()
        .route("/page", get(page))
        .route("/redirect", get(redirect))
        .route("/hang", get(hang));
    let (addr, task) = spawn(router).await;
    let web = runtime(dev_config(), false);
    let overrides = RuntimeSettingsOverrides {
        web_timeout_seconds: Some(1),
        web_fetch_max_bytes: Some(5),
        web_fetch_max_redirects: Some(0),
        ..RuntimeSettingsOverrides::default()
    };
    let limits = web.effective_limits(overrides);
    assert_eq!(limits.timeout, Duration::from_secs(1));
    assert_eq!(limits.fetch_max_bytes, 5);
    assert_eq!(limits.fetch_max_redirects, 0);

    let truncated = web
        .execute_with_limits(
            "web_fetch",
            &json!({"url": format!("http://{addr}/page")}),
            &limits,
        )
        .await;
    assert!(!truncated.is_error, "{truncated:?}");
    let text = result_text(&truncated);
    assert!(text.contains("Truncated: true"), "{text}");
    assert!(text.ends_with("hello"), "{text}");

    let redirect = web
        .execute_with_limits(
            "web_fetch",
            &json!({"url": format!("http://{addr}/redirect")}),
            &limits,
        )
        .await;
    assert!(redirect.is_error);
    assert!(result_text(&redirect).contains("too many redirects"));

    let timed_out = web
        .execute_with_limits(
            "web_fetch",
            &json!({"url": format!("http://{addr}/hang")}),
            &limits,
        )
        .await;
    assert!(timed_out.is_error);
    assert!(result_text(&timed_out).contains("timed out"));
    task.abort();
}

#[test]
fn web_runtime_validates_limits_and_production_search_endpoint() {
    let mut bad_limits = dev_config();
    bad_limits.timeout_seconds = 0;
    assert!(WebRuntime::new(bad_limits, false).is_err());

    let mut bad_redirects = dev_config();
    bad_redirects.fetch_max_redirects = 11;
    assert!(WebRuntime::new(bad_redirects, false).is_err());

    let mut production = dev_config();
    production.search_endpoint = Some("http://search.example.test/search".to_owned());
    assert!(WebRuntime::new(production, true).is_err());

    let mut production = dev_config();
    production.search_endpoint = Some("https://127.0.0.1/search".to_owned());
    assert!(WebRuntime::new(production.clone(), true).is_err());
    production.allowed_hosts = vec!["127.0.0.1".to_owned()];
    assert!(WebRuntime::new(production, true).is_ok());

    assert_eq!(WebToolErrorCode::UrlNotAllowed.as_str(), "url_not_allowed");
}

#[test]
fn web_domain_filter_enforces_allowed_and_blocked_domains() {
    use crate::harness::web_runtime::WebDomainFilter;
    let snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [
                {"name": "web_fetch", "allowed_domains": ["docs.rs", "*.example.com"]},
                {"name": "web_search", "blocked_domains": ["evil.test"]}
            ]
        }]
    });
    let fetch_filter = WebDomainFilter::from_agent_snapshot(&snapshot, "web_fetch");
    assert!(fetch_filter.allows_host("docs.rs"));
    assert!(fetch_filter.allows_host("api.docs.rs"));
    assert!(fetch_filter.allows_host("sub.example.com"));
    assert!(!fetch_filter.allows_host("notdocs.rs"));
    assert!(!fetch_filter.allows_host("other.org"));

    let search_filter = WebDomainFilter::from_agent_snapshot(&snapshot, "web_search");
    assert!(search_filter.allows_host("docs.rs"));
    assert!(!search_filter.allows_host("evil.test"));
    assert!(!search_filter.allows_host("a.evil.test"));

    // Layered primary + child filter: subdomain narrowing (both directions) and blocklist union.
    let primary_allow = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_fetch", "allowed_domains": ["example.com"]}]
        }]
    });
    let child_narrow = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_fetch", "allowed_domains": ["docs.example.com"]}]
        }]
    });
    let layered =
        WebDomainFilter::from_thread_snapshots(&primary_allow, Some(&child_narrow), "web_fetch");
    assert!(layered.allows_host("docs.example.com"));
    assert!(layered.allows_host("api.docs.example.com"));
    assert!(!layered.allows_host("example.com"));
    assert!(!layered.allows_host("blog.example.com"));

    // Reverse direction: parent narrower than child still enforces parent's narrower allowlist.
    let layered_rev =
        WebDomainFilter::from_thread_snapshots(&child_narrow, Some(&primary_allow), "web_fetch");
    assert!(layered_rev.allows_host("docs.example.com"));
    assert!(!layered_rev.allows_host("blog.example.com"));

    // Blocklists union across primary and child.
    let primary_block = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_search", "blocked_domains": ["a.test"]}]
        }]
    });
    let child_block = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_search", "blocked_domains": ["b.test"]}]
        }]
    });
    let union_block =
        WebDomainFilter::from_thread_snapshots(&primary_block, Some(&child_block), "web_search");
    assert!(!union_block.allows_host("a.test"));
    assert!(!union_block.allows_host("b.test"));
    assert!(union_block.allows_host("c.test"));

    // Pre-existing stored path-suffix entries (including trailing slashes) fail closed:
    // allowlist never matches, blocklist conservatively blocks the full host.
    for raw_allow in ["example.com/private", "example.com/", "example.com//"] {
        let stored_path_allow = json!({
            "tools": [{
                "type": "agent_toolset_20260401",
                "configs": [{"name": "web_search", "allowed_domains": [raw_allow]}]
            }]
        });
        let allow_path_filter =
            WebDomainFilter::from_agent_snapshot(&stored_path_allow, "web_search");
        assert!(
            !allow_path_filter.allows_host("example.com"),
            "{raw_allow} must not widen to host"
        );
        assert!(
            !allow_path_filter.allows_host("sub.example.com"),
            "{raw_allow} must not widen to subdomain"
        );
    }

    let stored_path_block = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_search", "blocked_domains": ["example.com/blog"]}]
        }]
    });
    let block_path_filter = WebDomainFilter::from_agent_snapshot(&stored_path_block, "web_search");
    assert!(!block_path_filter.allows_host("example.com"));
    assert!(!block_path_filter.allows_host("sub.example.com"));
    assert!(block_path_filter.allows_host("other.org"));
}

#[tokio::test]
async fn layered_child_web_fetch_blocks_redirect_to_parent_disallowed_host() {
    use crate::harness::web_runtime::WebDomainFilter;
    let router = Router::new().route(
        "/bounce",
        get(|| async {
            (
                StatusCode::FOUND,
                [(
                    axum::http::header::LOCATION,
                    "https://blocked.example/secret",
                )],
                "",
            )
        }),
    );
    let (addr, task) = spawn(router).await;
    let web = runtime(dev_config(), false);
    let primary_snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_fetch", "blocked_domains": ["blocked.example"]}]
        }]
    });
    let child_snapshot = json!({
        "tools": [{
            "type": "agent_toolset_20260401",
            "configs": [{"name": "web_fetch", "allowed_domains": ["127.0.0.1", "blocked.example"]}]
        }]
    });
    let mut limits = web.default_limits();
    limits.domain_filter = WebDomainFilter::from_thread_snapshots(
        &primary_snapshot,
        Some(&child_snapshot),
        "web_fetch",
    );
    let result = web
        .execute_with_limits(
            "web_fetch",
            &json!({"url": format!("http://{addr}/bounce")}),
            &limits,
        )
        .await;
    assert!(result.is_error, "{result:?}");
    assert!(
        result_text(&result).contains("url_not_allowed"),
        "redirect to parent-blocked host must fail closed: {result:?}"
    );
    task.abort();
}
