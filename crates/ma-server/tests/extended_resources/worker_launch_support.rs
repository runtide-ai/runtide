// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for Environment worker auto-launch extension HTTP tests.

use std::collections::BTreeSet;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use base64::Engine;
use ma_api::MANAGED_AGENTS_BETA;
use ma_api::ids::{IdPrefix, new_id};
use ma_server::build_router;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::common::{Auth, SetupOptions, TestContext};

pub(crate) async fn send_raw_body(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: &[u8],
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .header("anthropic-version", "2023-06-01")
        .header("x-api-key", key)
        .header("content-type", "application/json")
        .body(Body::from(body.to_vec()))
        .expect("request");
    let response = router.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

pub(crate) fn enabled_router(context: &TestContext) -> Router {
    build_router(context.state_with_worker_launch(|config| {
        config.enabled = true;
        config.change_limit_per_minute = 1_000;
    }))
}

pub(crate) fn disabled_router(context: &TestContext) -> Router {
    build_router(context.state_with_worker_launch(|config| {
        config.enabled = false;
        config.change_limit_per_minute = 1_000;
    }))
}

pub(crate) async fn create_environment(router: &Router, key: &str) -> String {
    let (status, body) = crate::common::send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({"name": "wl-env", "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["id"].as_str().expect("env id").to_owned()
}

pub(crate) async fn put_desired(
    router: &Router,
    key: &str,
    environment_id: &str,
    body: Value,
) -> (StatusCode, Value) {
    let (status, _, response) = crate::common::send_with_headers(
        router,
        "PUT",
        &format!("/v1/runtide/environments/{environment_id}/worker-desired-state"),
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await;
    (status, response)
}

pub(crate) async fn get_status(
    router: &Router,
    key: &str,
    environment_id: &str,
) -> (StatusCode, Value) {
    crate::common::send(
        router,
        "GET",
        &format!("/v1/runtide/environments/{environment_id}/worker-status"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await
}

pub(crate) async fn retry_launch(
    router: &Router,
    key: &str,
    environment_id: &str,
) -> (StatusCode, Value) {
    crate::common::send(
        router,
        "POST",
        &format!("/v1/runtide/environments/{environment_id}/worker-retry"),
        Auth::ApiKey(key),
        Some(json!({})),
        &[],
    )
    .await
}

pub(crate) fn error_code(body: &Value) -> Option<&str> {
    body["error"]["details"]["error_code"].as_str()
}

pub(crate) fn assert_error_code(
    status: StatusCode,
    body: &Value,
    expected_status: StatusCode,
    code: &str,
) {
    assert_eq!(status, expected_status, "{body}");
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(error_code(body), Some(code), "{body}");
}

pub(crate) fn assert_object_keys(value: &Value, expected: &[&str]) {
    let actual: BTreeSet<&str> = value
        .as_object()
        .unwrap_or_else(|| panic!("expected object: {value}"))
        .keys()
        .map(String::as_str)
        .collect();
    let expected: BTreeSet<&str> = expected.iter().copied().collect();
    assert_eq!(actual, expected, "unexpected keys in {value}");
}

pub(crate) const STATUS_KEYS: [&str; 8] = [
    "environment_id",
    "desired_state",
    "effective_state",
    "state_gate",
    "profile",
    "revision",
    "launch",
    "workers",
];
pub(crate) const LAUNCH_KEYS: [&str; 24] = [
    "launch_request_id",
    "state",
    "is_current",
    "revision",
    "profile",
    "attempt_count",
    "consecutive_failures",
    "next_attempt_at",
    "lease_owner",
    "lease_expires_at",
    "worker_id",
    "provider_ref",
    "credential_active",
    "last_error_code",
    "last_error_message",
    "first_online_at",
    "presence_last_seen_at",
    "presence_fresh",
    "cleanup_required",
    "blocked_by_launch_id",
    "waiting_for_cleanup",
    "terminal_reason",
    "requested_at",
    "updated_at",
];
pub(crate) const WORKERS_KEYS: [&str; 4] = ["total", "active", "auto_online", "observed"];
pub(crate) const SNAPSHOT_ROW_KEYS: [&str; 21] = [
    "launch_request_id",
    "workspace_id",
    "environment_id",
    "revision",
    "profile",
    "state",
    "is_current",
    "desired_state",
    "effective_desired_state",
    "state_gate",
    "cleanup_required",
    "blocked_by_launch_id",
    "worker_id",
    "provider_ref",
    "labels",
    "next_attempt_at",
    "lease_expires_at",
    "credential_active",
    "presence_last_seen_at",
    "requested_at",
    "updated_at",
];
pub(crate) const OBSERVED_KEYS: [&str; 7] = [
    "worker_id",
    "last_polled_at",
    "source",
    "launch_request_id",
    "worker_type",
    "sandbox_provider",
    "runtime_version",
];

pub(crate) async fn bootstrap_second_workspace(store: &ma_store::Store) -> (String, String) {
    let workspace_id = new_id(IdPrefix::Workspace);
    let (workspace, issued) = store
        .bootstrap_workspace(
            &workspace_id,
            &new_id(IdPrefix::ApiKey),
            &workspace_id,
            true,
        )
        .await
        .expect("bootstrap second workspace");
    (workspace.id, issued.key)
}

pub(crate) async fn create_env_key(
    router: &Router,
    admin_key: &str,
    environment_id: &str,
) -> String {
    let (status, body) = crate::common::send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{environment_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["key"].as_str().expect("env key").to_owned()
}

fn parse_session_token(work: &Value) -> String {
    let secret = work["secret"].as_str().expect("work secret");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    parsed["sessions_token"]
        .as_str()
        .expect("sessions_token")
        .to_owned()
}

pub(crate) async fn session_token_for(
    router: &Router,
    admin_key: &str,
    env_key: &str,
    environment_id: &str,
) -> String {
    let (status, agent) = crate::common::send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(admin_key),
        Some(json!({"name": "wl-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id");
    let (status, _session) = crate::common::send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "initial_events": [{
                "id": new_id(IdPrefix::Event),
                "type": "user.message",
                "content": [{"type": "text", "text": "hi"}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, claimed) = crate::common::send(
        router,
        "GET",
        &format!("/v1/environments/{environment_id}/work/poll"),
        Auth::Bearer(env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    parse_session_token(&claimed)
}

pub(crate) async fn with_isolated_context<F, Fut>(prefix: &str, run: F)
where
    F: FnOnce(TestContext) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let admin = crate::support::db::connect_admin().await;
    let (name, url) = crate::support::db::create_temp_database(&admin, prefix).await;
    let outcome = crate::support::db::catch_unwind(async {
        let context = TestContext::connect_at(&url, SetupOptions::new(true, 4 * 1024 * 1024)).await;
        let handle = tokio::spawn(async move { run(context).await });
        if let Err(error) = handle.await {
            std::panic::resume_unwind(error.into_panic());
        }
    })
    .await;
    crate::support::db::drop_temp_database(&admin, &name).await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

pub(crate) async fn audit_rows(
    store: &ma_store::Store,
    workspace_id: &str,
    action: &str,
) -> Vec<(String, Option<String>, Option<String>, Option<String>)> {
    sqlx::query_as(
        "SELECT actor, resource_type, resource_id, details::text FROM audit_log \
         WHERE workspace_id = $1 AND action = $2 ORDER BY id",
    )
    .bind(workspace_id)
    .bind(action)
    .fetch_all(store.pool())
    .await
    .expect("audit rows")
}

pub(crate) fn launcher_token(fill: char) -> String {
    format!("ma_lau_{}", fill.to_string().repeat(43))
}

pub(crate) fn launcher_router(context: &TestContext, tokens: &[&str]) -> Router {
    launcher_router_with_config(context, tokens, |_| {})
}

pub(crate) fn launcher_router_with_config(
    context: &TestContext,
    tokens: &[&str],
    configure: impl FnOnce(&mut ma_server::config::WorkerLaunchConfig),
) -> Router {
    build_router(context.state_with_worker_launch(|config| {
        config.enabled = true;
        config.change_limit_per_minute = 1_000;
        for token in tokens {
            config
                .add_launcher_credential(token)
                .expect("valid launcher token");
        }
        configure(config);
    }))
}

pub(crate) fn disabled_launcher_router(context: &TestContext, tokens: &[&str]) -> Router {
    build_router(context.state_with_worker_launch(|config| {
        config.enabled = false;
        for token in tokens {
            config
                .add_launcher_credential(token)
                .expect("valid launcher token");
        }
    }))
}

pub(crate) async fn launcher_send_raw(
    router: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: Vec<u8>,
    content_type: Option<&str>,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    if let Some(content_type) = content_type {
        builder = builder.header("content-type", content_type);
    }
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body)).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, value)
}

pub(crate) async fn launcher_send(
    router: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: Option<&Value>,
    content_type: Option<&str>,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Value) {
    let bytes = body
        .map(|value| serde_json::to_vec(value).expect("json body"))
        .unwrap_or_default();
    launcher_send_raw(router, method, uri, token, bytes, content_type, headers).await
}

pub(crate) async fn launcher_post(
    router: &Router,
    uri: &str,
    token: &str,
    body: Value,
) -> (StatusCode, HeaderMap, Value) {
    launcher_send(
        router,
        "POST",
        uri,
        Some(token),
        Some(&body),
        Some("application/json"),
        &[],
    )
    .await
}

pub(crate) async fn launcher_snapshot(
    router: &Router,
    token: &str,
    query: &str,
) -> (StatusCode, HeaderMap, Value) {
    let uri = if query.is_empty() {
        "/internal/launcher/snapshot".to_owned()
    } else {
        format!("/internal/launcher/snapshot?{query}")
    };
    launcher_send(router, "GET", &uri, Some(token), None, None, &[]).await
}

pub(crate) async fn metrics_text(router: &Router) -> String {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("metrics response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .expect("metrics body");
    String::from_utf8(bytes.to_vec()).expect("metrics utf8")
}

pub(crate) fn assert_no_store(headers: &HeaderMap) {
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store"),
        "{headers:?}"
    );
}

pub(crate) fn assert_launcher_error(
    status: StatusCode,
    body: &Value,
    expected_status: StatusCode,
    expected_kind: &str,
    expected_code: Option<&str>,
) {
    assert_eq!(status, expected_status, "{body}");
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(body["error"]["type"], expected_kind, "{body}");
    match expected_code {
        Some(code) => assert_eq!(error_code(body), Some(code), "{body}"),
        None => assert!(error_code(body).is_none(), "{body}"),
    }
}
