// SPDX-License-Identifier: Apache-2.0

//! End-to-end runtime-settings overrides driving model attempts, timeouts, and
//! server-side web tool execution.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use ma_harness::model::{ModelEventStream as EventStream, ModelStreamEvent as StreamEvent};
use ma_harness::provider::{ModelProviderRoute, ModelRequest, ModelRouteResolver, ProviderFailure};
use ma_server::config::WebConfig;
use ma_server::harness::HarnessRuntime;
use ma_server::harness::web_runtime::WebRuntime;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::{
    ScriptedReply, ScriptedResolver, ScriptedRoute, create_agent, create_environment,
    create_session, events, setup,
};

struct RetryableFailureRoute {
    calls: AtomicUsize,
}

impl RetryableFailureRoute {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for RetryableFailureRoute {
    fn provider_id(&self) -> &str {
        "failing"
    }

    fn route(&self) -> &str {
        "failing://local"
    }

    fn wire_model(&self) -> &str {
        "failing-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(ProviderFailure {
            message: "upstream unavailable".to_owned(),
            retryable: true,
            retry_after: None,
            error_type: "model_request_failed_error".to_owned(),
            context_overflow: false,
        })
    }
}

struct FailingResolver(Arc<RetryableFailureRoute>);

impl ModelRouteResolver for FailingResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

struct HangingRoute {
    calls: AtomicUsize,
    _sender: Mutex<Option<tokio::sync::mpsc::Sender<Result<StreamEvent, ProviderFailure>>>>,
    receiver: Mutex<Option<tokio::sync::mpsc::Receiver<Result<StreamEvent, ProviderFailure>>>>,
}

impl HangingRoute {
    fn new() -> Arc<Self> {
        let (sender, receiver) = tokio::sync::mpsc::channel(4);
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            _sender: Mutex::new(Some(sender)),
            receiver: Mutex::new(Some(receiver)),
        })
    }
}

#[async_trait]
impl ModelProviderRoute for HangingRoute {
    fn provider_id(&self) -> &str {
        "hanging"
    }

    fn route(&self) -> &str {
        "hanging://local"
    }

    fn wire_model(&self) -> &str {
        "hanging-model"
    }

    async fn stream(&self, _request: Arc<ModelRequest>) -> Result<EventStream, ProviderFailure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let receiver = self
            .receiver
            .lock()
            .expect("receiver lock")
            .take()
            .ok_or_else(|| ProviderFailure {
                message: "stream already taken".to_owned(),
                retryable: false,
                retry_after: None,
                error_type: "model_request_failed_error".to_owned(),
                context_overflow: false,
            })?;
        Ok(EventStream::new(
            tokio_stream::wrappers::ReceiverStream::new(receiver),
        ))
    }
}

struct HangingResolver(Arc<HangingRoute>);

impl ModelRouteResolver for HangingResolver {
    fn resolve(&self, _model: &Value) -> Result<Arc<dyn ModelProviderRoute>, ProviderFailure> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn harness_attempt_limit_override_drives_retry_count() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;

    let route = RetryableFailureRoute::new();
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(FailingResolver(route.clone())),
        "attempts-owner".to_owned(),
        30,
        3,
        10,
    );

    // Base deployment allows three attempts.
    let base_session = create_session(&router, &admin_key, &agent_id, &env_id).await;
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.calls.load(Ordering::SeqCst), 3);
    let base_events = events(&router, &admin_key, &base_session).await;
    assert!(
        base_events.iter().any(|event| {
            event["type"] == "session.status_terminated" || event["type"] == "session.error"
        }),
        "{base_events:?}"
    );

    // A workspace override narrows the next step to one attempt.
    route.calls.store(0, Ordering::SeqCst);
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({"harness_max_model_attempts": 1}),
            "test",
        )
        .await
        .expect("set override");
    let overridden_session = create_session(&router, &admin_key, &agent_id, &env_id).await;
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));
    assert_eq!(route.calls.load(Ordering::SeqCst), 1);
    let overridden_events = events(&router, &admin_key, &overridden_session).await;
    assert!(
        overridden_events
            .iter()
            .any(|event| event["type"] == "session.error"),
        "{overridden_events:?}"
    );
}

#[tokio::test]
async fn harness_model_timeout_override_bounds_step_execution() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let route = HangingRoute::new();
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(HangingResolver(route.clone())),
        "timeout-owner".to_owned(),
        30,
        1,
        60,
    );
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({
                "harness_max_model_attempts": 1,
                "harness_model_timeout_seconds": 1,
            }),
            "test",
        )
        .await
        .expect("set override");

    tokio::time::timeout(
        Duration::from_secs(10),
        runtime.run_once(Some(&workspace_id)),
    )
    .await
    .expect("override timeout must bound execution")
    .expect("run");
    assert_eq!(route.calls.load(Ordering::SeqCst), 1);
    let listing = events(&router, &admin_key, &session_id).await;
    assert!(
        listing.iter().any(|event| {
            event["type"] == "session.error"
                && event["error"]["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("timed out"))
        }),
        "{listing:?}"
    );
}

async fn spawn_router(router: Router) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (addr, task)
}

async fn page() -> impl IntoResponse {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        "0123456789",
    )
}

async fn redirect() -> impl IntoResponse {
    (
        StatusCode::FOUND,
        [(axum::http::header::LOCATION, "/page")],
        "",
    )
}

async fn hang() -> &'static str {
    std::future::pending::<()>().await;
    "never"
}

fn web_runtime() -> Arc<WebRuntime> {
    Arc::new(
        WebRuntime::new(
            WebConfig {
                allowed_hosts: Vec::new(),
                timeout_seconds: 30,
                fetch_max_bytes: 64 * 1024,
                fetch_max_redirects: 3,
                search_endpoint: None,
                search_api_key: None,
            },
            false,
        )
        .expect("web runtime"),
    )
}

#[tokio::test]
async fn web_runtime_setting_overrides_drive_fetch_execution() {
    let (router, store, workspace_id, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let session_id = create_session(&router, &admin_key, &agent_id, &env_id).await;
    let (addr, server_task) = spawn_router(
        Router::new()
            .route("/page", get(page))
            .route("/redirect", get(redirect))
            .route("/hang", get(hang)),
    )
    .await;
    store
        .set_workspace_runtime_settings(
            &workspace_id,
            &json!({
                "web_timeout_seconds": 1,
                "web_fetch_max_bytes": 5,
                "web_fetch_max_redirects": 0,
            }),
            "test",
        )
        .await
        .expect("set overrides");
    let route = ScriptedRoute::new(
        &store,
        &workspace_id,
        &session_id,
        vec![
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/page")}),
            },
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/redirect")}),
            },
            ScriptedReply::Tool {
                name: "web_fetch".to_owned(),
                input: json!({"url": format!("http://{addr}/hang")}),
            },
            ScriptedReply::Text("handled".to_owned()),
        ],
        None,
    );
    let runtime = HarnessRuntime::new(
        store.clone(),
        Arc::new(ScriptedResolver(route.clone())),
        "web-settings-owner".to_owned(),
        30,
        3,
        60,
    )
    .with_web(web_runtime());
    assert!(runtime.run_once(Some(&workspace_id)).await.expect("run"));

    let listing = events(&router, &admin_key, &session_id).await;
    let results: Vec<&Value> = listing
        .iter()
        .filter(|event| event["type"] == "agent.tool_result")
        .collect();
    assert_eq!(results.len(), 3, "{listing:?}");
    let first_text = results[0]["content"][0]["text"]
        .as_str()
        .unwrap_or_default();
    assert!(first_text.contains("Truncated: true"), "{first_text}");
    assert!(first_text.ends_with("01234"), "{first_text}");
    let second_text = results[1]["content"][0]["text"]
        .as_str()
        .unwrap_or_default();
    assert_eq!(results[1]["is_error"], true, "{}", results[1]);
    assert!(second_text.contains("too many redirects"), "{second_text}");
    let third_text = results[2]["content"][0]["text"]
        .as_str()
        .unwrap_or_default();
    assert_eq!(results[2]["is_error"], true, "{}", results[2]);
    assert!(third_text.contains("timed out"), "{third_text}");
    server_task.abort();
}
