// SPDX-License-Identifier: Apache-2.0

//! Session-token work control and graceful SSE shutdown tests against Postgres.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use base64::Engine;
use common::{Auth, SetupOptions, TestContext};
use ma_server::build_router_with_shutdown;
use ma_server::state::AppState;
use ma_store::Store;
use ma_store::StoreError;
use ma_store::work::SessionFence;
use serde_json::{Value, json};
use tokio::sync::watch;

async fn setup() -> (AppState, Store, String, String) {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let state = context.state();
    (
        state,
        context.store,
        context.workspace_id,
        context.admin_key,
    )
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, &[]).await
}

async fn raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
) -> axum::response::Response {
    common::raw_send(router, method, uri, auth, body, &[]).await
}

async fn create_agent(router: &Router, key: &str) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({"name": "lifecycle-agent", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({"name": "lifecycle-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

async fn create_env_key(router: &Router, admin_key: &str, env_id: &str) -> String {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    issued["key"].as_str().expect("env key").to_owned()
}

fn parsed_secret_token(work: &Value) -> String {
    let secret = work["secret"].as_str().expect("secret string");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    let token = parsed["sessions_token"].as_str().expect("sessions_token");
    assert!(token.starts_with("ma_st_"));
    token.to_owned()
}

#[tokio::test]
async fn expired_session_token_cannot_stop_or_heartbeat_work() {
    let (state, store, workspace, admin_key) = setup().await;
    let router = ma_server::build_router(state);
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let env_key = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "id": "sevt_lifecycle_initial_1",
                "type": "user.message",
                "content": [{"type": "text", "text": "start work"}]
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["state"], "active");

    sqlx::query(
        "UPDATE environment_work SET claimed_at = now() - interval '1 hour', \
         acknowledged_at = now() - interval '1 hour', \
         latest_heartbeat_at = now() - interval '1 hour', heartbeat_ttl_seconds = 30 \
         WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("expire lease");

    let (status, rejected_stop) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&token),
        Some(json!({"force": true})),
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{rejected_stop}");

    let work = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "active");
    assert!(work.stop_requested_at.is_none());

    let (status, rejected_heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::PRECONDITION_FAILED,
        "{rejected_heartbeat}"
    );
    let after_heartbeat = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(after_heartbeat.state, "active");
    assert_eq!(
        after_heartbeat.latest_heartbeat_at,
        work.latest_heartbeat_at
    );
    assert_eq!(after_heartbeat.claimed_at, work.claimed_at);

    let token_auth = store
        .authenticate_session_token(&token)
        .await
        .expect("auth")
        .expect("token row");
    let fence = SessionFence {
        workspace_id: workspace.clone(),
        session_id: session_id.clone(),
        work_id: work_id.clone(),
        token_id: token_auth.token_id,
        claim_generation: token_auth.claim_generation,
    };
    let error = store
        .stop_environment_work(&workspace, &env_id, &work_id, true, Some(&fence))
        .await
        .expect_err("expired fence must not stop work");
    assert!(matches!(error, StoreError::SessionTokenStale), "{error:?}");
    let work = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "active");
}

#[tokio::test]
async fn graceful_shutdown_closes_open_sse_streams_promptly() {
    let (state, _store, _workspace, admin_key) = setup().await;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let router = build_router_with_shutdown(state, shutdown_rx);
    let agent_id = create_agent(&router, &admin_key).await;
    let env_id = create_environment(&router, &admin_key).await;
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": agent_id, "environment_id": env_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        Auth::ApiKey(&admin_key),
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    shutdown_tx.send(true).expect("trigger shutdown");
    let body = tokio::time::timeout(
        Duration::from_secs(1),
        axum::body::to_bytes(response.into_body(), 1024 * 1024),
    )
    .await
    .expect("SSE stream must end promptly on shutdown")
    .expect("stream body");
    let _ = body;
}
