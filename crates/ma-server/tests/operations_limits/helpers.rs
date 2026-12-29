// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use axum::Router;
use ma_api::ids::{IdPrefix, new_id};
use ma_server::build_router;
use ma_server::session_fanout::SessionEventFanout;
use ma_server::state::AppState;
use ma_store::Store;
use ma_store::blob::LocalBlobStore;
use ma_store::kms::LocalKms;
use serde_json::{Value, json};

use crate::common::{Auth, send};
use crate::support;
use crate::support::db::unique;

pub(super) async fn connect_migrated(url: &str) -> Result<Store, String> {
    support::db::connect_migrated(url)
        .await
        .map_err(|error| error.to_string())
}

pub(super) async fn bootstrap_workspace(
    store: &Store,
    admin: bool,
) -> Result<(String, String), String> {
    let workspace_id = new_id(IdPrefix::Workspace);
    let key_id = new_id(IdPrefix::ApiKey);
    let (workspace, issued) = store
        .bootstrap_workspace(&workspace_id, &key_id, &workspace_id, admin)
        .await
        .map_err(|error| error.to_string())?;
    Ok((workspace.id, issued.key))
}

pub(super) fn router_for(store: &Store) -> Router {
    let state = AppState {
        store: store.clone(),
        blob: Arc::new(LocalBlobStore::new(
            std::env::temp_dir().join(unique("ops-blobs")),
        )),
        kms: Arc::new(LocalKms::new("operations-test-secret")),
        max_body_bytes: 4 * 1024 * 1024,
        request_body_timeout: std::time::Duration::from_secs(60),
        enrollment_base_url: "http://127.0.0.1:8080".to_owned(),
        session_fanout: Arc::new(SessionEventFanout::new(store.clone())),
        models: ma_server::default_models_client(),
        auth_limiter: Arc::new(ma_server::PreAuthLimiter::default()),
        oidc_issuer: None,
        oauth_runtime: ma_server::mcp_oauth::OAuthRuntimeConfig::default(),
        harnesses: Arc::new(ma_harness::registry::HarnessRegistry::new()),
        runtime_settings_defaults: ma_server::runtime_settings::RuntimeSettings::default(),
        isolation_guard: Arc::new(ma_runtime::isolation::IsolationGuard::default()),
        worker_launch: ma_server::config::WorkerLaunchConfig::default(),
        extensions: ma_server::config::ExtensionsConfig::default(),
    };
    build_router(state)
}

pub(super) async fn create_agent(router: &Router, key: &str) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({"name": "ops-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

pub(super) async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({
            "name": unique("ops-env"),
            "config": {"type": "self_hosted"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{environment}");
    environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned()
}

pub(super) async fn create_session(
    router: &Router,
    key: &str,
    agent_id: &str,
    environment_id: &str,
) -> String {
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "initial_events": [{
                "id": unique("sevt"),
                "type": "user.message",
                "content": [{"type": "text", "text": "hello"}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

pub(super) async fn events(router: &Router, key: &str, session_id: &str) -> Vec<Value> {
    let (status, listing) = send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=100"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{listing}");
    listing["data"].as_array().expect("events data").clone()
}
