// SPDX-License-Identifier: Apache-2.0

//! End-to-end work queue, credential, and admin tests against Postgres.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]
#[path = "work_queue_credentials/admin_work.rs"]
mod admin_work;
mod common;
#[path = "work_queue_credentials/stopping_timeout.rs"]
mod stopping_timeout;
use std::time::Duration;

use base64::Engine;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{Auth, SetupOptions, TestServer};
use ma_api::MANAGED_AGENTS_BETA;
use ma_api::ids::{IdPrefix, new_id};
use ma_store::Store;
use ma_store::StoreError;
use ma_store::work::SessionFence;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn setup() -> (Router, Store, String, String) {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    (
        server.router,
        server.store,
        server.workspace_id,
        server.admin_key,
    )
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    common::send(router, method, uri, auth, body, headers).await
}

async fn raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> axum::response::Response {
    common::raw_send(router, method, uri, auth, body, headers).await
}

async fn create_agent(router: &Router, key: &str, skills: Vec<Value>) -> String {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(key),
        Some(json!({"name": "worker-agent", "model": "claude-sonnet-4-6", "skills": skills})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, key: &str, self_hosted: bool) -> String {
    let config = if self_hosted {
        json!({"type": "self_hosted"})
    } else {
        json!({"type": "cloud"})
    };
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({"name": format!("env-{}", new_id(IdPrefix::Environment)), "config": config})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

async fn create_session(router: &Router, key: &str, body: Value) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(body),
        &[],
    )
    .await
}

async fn create_env_key(router: &Router, admin_key: &str, env_id: &str) -> (String, String) {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    assert!(issued["key"].as_str().expect("key").starts_with("ma_env_"));
    (
        issued["key"].as_str().expect("key").to_owned(),
        issued["id"].as_str().expect("id").to_owned(),
    )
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

fn multipart_request(
    uri: &str,
    key: &str,
    boundary: &str,
    parts: &[(&str, Option<&str>, &str, &[u8])],
) -> Request<Body> {
    let mut body = Vec::new();
    for (name, filename, content_type, bytes) in parts {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        match filename {
            Some(filename) => body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\n"
                )
                .as_bytes(),
            ),
            None => body.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n").as_bytes(),
            ),
        }
        body.extend_from_slice(format!("Content-Type: {content_type}\r\n\r\n").as_bytes());
        body.extend_from_slice(bytes);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("x-api-key", key)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("request")
}

async fn upload_file(router: &Router, key: &str, filename: &str, bytes: &[u8]) -> String {
    let boundary = "p3fileboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/files",
            key,
            boundary,
            &[("file", Some(filename), "text/plain", bytes)],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let file: Value = serde_json::from_slice(&body).expect("json");
    file["id"].as_str().expect("file id").to_owned()
}

async fn upload_skill(router: &Router, key: &str) -> String {
    let boundary = "p3skillboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            key,
            boundary,
            &[
                (
                    "files",
                    Some("p3-skill/SKILL.md"),
                    "text/markdown",
                    b"# Skill\n",
                ),
                ("display_title", None, "text/plain", b"Worker Skill"),
            ],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let skill: Value = serde_json::from_slice(&body).expect("json");
    skill["id"].as_str().expect("skill id").to_owned()
}

#[tokio::test]
async fn work_queue_claim_lifecycle_reclaim_and_fencing() {
    let (router, store, _workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _env_key_id) = create_env_key(&router, &admin_key, &env_id).await;

    let (status, session_one) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session_one}");
    let session_one_id = session_one["id"].as_str().expect("id").to_owned();
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_one_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_one_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "again"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
    assert_eq!(listed["next_page"], Value::Null);
    let (status, locked) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_one_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": {"tools": [{"type": "agent_toolset_20260401"}]}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{locked}");

    let (status, session_two) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session_two}");
    let session_two_id = session_two["id"].as_str().expect("id").to_owned();
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_two_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.interrupt"}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_two_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "second"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);

    let (status, stats) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/stats"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    assert_eq!(stats["type"], "work_queue_stats");
    assert_eq!(stats["depth"], 2);
    assert_eq!(stats["pending"], 0);
    assert!(stats["oldest_queued_at"].is_string());
    assert_eq!(stats["workers_polling"], Value::Null);

    let poll_response = raw_send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "worker-a")],
    )
    .await;
    assert_eq!(poll_response.status(), StatusCode::OK);
    assert_eq!(
        poll_response
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        poll_response
            .headers()
            .get("pragma")
            .and_then(|value| value.to_str().ok()),
        Some("no-cache")
    );
    let poll_bytes = axum::body::to_bytes(poll_response.into_body(), 1024 * 1024)
        .await
        .expect("poll body");
    let claimed: Value = serde_json::from_slice(&poll_bytes).expect("poll json");
    let work_a_id = claimed["id"].as_str().expect("work id").to_owned();
    assert_eq!(claimed["state"], "queued");
    assert_eq!(claimed["data"]["type"], "session");
    let token_a = parsed_secret_token(&claimed);
    let session_a_id = claimed["data"]["id"]
        .as_str()
        .expect("session a")
        .to_owned();
    assert_eq!(claimed["metadata"], json!({}));

    let (status, stats) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/stats"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stats}");
    assert_eq!(stats["depth"], 1);
    assert_eq!(stats["pending"], 1);
    assert_eq!(stats["workers_polling"], 1);

    let (status, acked) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_a_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["state"], "starting");

    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!(
            "/v1/environments/{env_id}/work/{work_a_id}/heartbeat?expected_last_heartbeat=NO_HEARTBEAT"
        ),
        Auth::Bearer(&token_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["type"], "work_heartbeat");
    assert_eq!(heartbeat["state"], "active");
    assert_eq!(heartbeat["lease_extended"], true);
    assert_eq!(heartbeat["ttl_seconds"], 90);
    let last_heartbeat = heartbeat["last_heartbeat"].as_str().expect("heartbeat");

    let (status, heartbeat_two) = send(
        &router,
        "POST",
        &format!(
            "/v1/environments/{env_id}/work/{work_a_id}/heartbeat?expected_last_heartbeat={last_heartbeat}"
        ),
        Auth::Bearer(&token_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat_two}");
    assert_eq!(heartbeat_two["state"], "active");
    let latest_heartbeat = heartbeat_two["last_heartbeat"]
        .as_str()
        .expect("latest heartbeat");
    let (status, failed) = send(
        &router,
        "POST",
        &format!(
            "/v1/environments/{env_id}/work/{work_a_id}/heartbeat?expected_last_heartbeat=2020-01-01T00:00:00.000Z"
        ),
        Auth::Bearer(&token_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{failed}");
    assert_eq!(
        failed["error"]["details"]["error_code"],
        "heartbeat_precondition_failed"
    );

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_a_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"metadata": {"owner": "worker-a"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["metadata"]["owner"], "worker-a");
    assert_eq!(updated["secret"], Value::Null);
    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_a_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"metadata": {"owner": null, "phase": "running"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["metadata"], json!({"phase": "running"}));
    let (status, got) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/{work_a_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["metadata"]["phase"], "running");
    assert_eq!(got["secret"], Value::Null);

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_a_id}/stop"),
        Auth::Bearer(&token_a),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, stopping) = send(
        &router,
        "POST",
        &format!(
            "/v1/environments/{env_id}/work/{work_a_id}/heartbeat?expected_last_heartbeat={latest_heartbeat}"
        ),
        Auth::Bearer(&token_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopping}");
    assert_eq!(stopping["state"], "stopping");
    assert_eq!(stopping["lease_extended"], false);
    let (status, stopped) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_a_id}/stop"),
        Auth::Bearer(&token_a),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    assert_eq!(stopped["state"], "stopped");
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_a_id}"),
        Auth::Bearer(&token_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);

    let (status, claimed_two) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "worker-b")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed_two}");
    let work_two_id = claimed_two["id"].as_str().expect("work id").to_owned();
    assert_ne!(work_two_id, work_a_id);
    let token_b = parsed_secret_token(&claimed_two);
    let session_two_id = claimed_two["data"]["id"]
        .as_str()
        .expect("session b")
        .to_owned();
    sqlx::query(
        "UPDATE environment_work SET claimed_at = now() - interval '10 seconds' WHERE id = $1",
    )
    .bind(&work_two_id)
    .execute(store.pool())
    .await
    .expect("backdate claim");
    let (status, reclaimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll?reclaim_older_than_ms=1"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "worker-c")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reclaimed}");
    assert_eq!(reclaimed["id"], work_two_id);
    let token_c = parsed_secret_token(&reclaimed);
    assert_ne!(token_b, token_c);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_two_id}"),
        Auth::Bearer(&token_b),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_two_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_two_id}"),
        Auth::Bearer(&token_c),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["id"], session_two_id);

    let (status, stopped) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_two_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    assert_eq!(stopped["state"], "stopped");
    let (status, empty) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(empty, Value::Null);
    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 2);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/{work_a_id}"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, overflow) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll?reclaim_older_than_ms=9223372036854775807"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{overflow}");
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let status = raw_send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/stats"),
        Auth::ApiKey(&env_key),
        None,
        &[],
    )
    .await
    .status();
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn admin_keys_and_auth_boundaries() {
    let (router, store, workspace_id, admin_key) = setup().await;

    let (status, workspace) = send(
        &router,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{workspace}");
    assert_eq!(workspace["id"], workspace_id);
    let new_name = format!("renamed-{}", new_id(IdPrefix::Workspace));
    let (status, workspace) = send(
        &router,
        "PATCH",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(&admin_key),
        Some(json!({"name": new_name})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{workspace}");
    assert_eq!(workspace["name"], new_name);

    let (status, issued) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let read_key = issued["key"].as_str().expect("key").to_owned();
    let read_key_id = issued["id"].as_str().expect("id").to_owned();
    let (status, listed) = send(
        &router,
        "GET",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(listed["data"].as_array().expect("data").len() >= 2);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(&read_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&read_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, revoked) = send(
        &router,
        "DELETE",
        &format!("/v1/runtide/admin/api_keys/{read_key_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked}");
    assert!(revoked["revoked_at"].is_string());
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&read_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["session_claimed"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["environment_work"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let env_a = create_environment(&router, &admin_key, true).await;
    let env_b = create_environment(&router, &admin_key, true).await;
    let (env_key, env_key_id) = create_env_key(&router, &admin_key, &env_a).await;
    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/runtide/admin/environments/{env_a}/keys"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
    let (status, polled) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_a}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(polled, Value::Null);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_b}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_a}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-workspace-id", "ws_other")],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/agents",
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let status = raw_send(
        &router,
        "GET",
        "/v1/agents",
        Auth::ApiKey(&env_key),
        None,
        &[],
    )
    .await
    .status();
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, revoked_env) = send(
        &router,
        "DELETE",
        &format!("/v1/runtide/admin/environments/{env_a}/keys/{env_key_id}"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{revoked_env}");
    assert!(revoked_env["revoked_at"].is_string());
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_a}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let audit_rows: Vec<(Option<String>, String, String)> =
        sqlx::query_as("SELECT request_id, action, outcome FROM audit_log WHERE workspace_id = $1")
            .bind(&workspace_id)
            .fetch_all(store.pool())
            .await
            .expect("audit rows");
    assert!(!audit_rows.is_empty());
    assert!(audit_rows.iter().all(|(request_id, _, _)| {
        request_id
            .as_deref()
            .is_some_and(|value| value.starts_with("req_"))
    }));
    assert!(audit_rows.iter().any(|(_, action, outcome)| {
        action.starts_with("admin.request.failed") && outcome == "failure"
    }));
}

#[tokio::test]
async fn admin_workspace_routes_are_workspace_isolated() {
    let (router_a, _store_a, workspace_a, key_a) = setup().await;
    let (router_b, _store_b, workspace_b, key_b) = setup().await;
    let env_b = create_environment(&router_b, &key_b, true).await;

    for (method, path, body) in [
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_b}"),
            None,
        ),
        (
            "POST",
            format!("/v1/runtide/admin/workspaces/{workspace_b}"),
            Some(json!({"name": "renamed"})),
        ),
        (
            "GET",
            format!("/v1/runtide/admin/workspaces/{workspace_b}/api-keys"),
            None,
        ),
        (
            "POST",
            format!("/v1/runtide/admin/workspaces/{workspace_b}/api-keys"),
            Some(json!({"scopes": ["workspace_read"]})),
        ),
        (
            "DELETE",
            format!(
                "/v1/runtide/admin/workspaces/{workspace_b}/api-keys/{}",
                new_id(IdPrefix::ApiKey)
            ),
            None,
        ),
        (
            "GET",
            format!("/v1/runtide/admin/environments/{env_b}/keys"),
            None,
        ),
        (
            "POST",
            format!("/v1/runtide/admin/environments/{env_b}/keys"),
            Some(json!({})),
        ),
        (
            "DELETE",
            format!(
                "/v1/runtide/admin/environments/{env_b}/keys/{}",
                new_id(IdPrefix::EnvironmentKey)
            ),
            None,
        ),
    ] {
        let (status, response) =
            send(&router_a, method, &path, Auth::ApiKey(&key_a), body, &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {response}");
    }

    let (status, workspace) = send(
        &router_a,
        "GET",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(&key_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{workspace}");
    assert_eq!(workspace["id"], workspace_a);
    assert_ne!(workspace["id"], workspace_b);
}

#[tokio::test]
async fn session_token_route_scopes_and_resource_access() {
    let (router, store, _workspace, admin_key) = setup().await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;

    let skill_id = upload_skill(&router, &admin_key).await;
    let agent_id = create_agent(
        &router,
        &admin_key,
        vec![json!({"type": "custom", "skill_id": skill_id, "version": "1"})],
    )
    .await;
    let agent_plain = create_agent(&router, &admin_key, vec![]).await;
    let file_id = upload_file(&router, &admin_key, "attached.txt", b"attached").await;
    let other_file_id = upload_file(&router, &admin_key, "other.txt", b"other").await;

    let (status, read_only_store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "read-only"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read_only_store}");
    let read_only_id = read_only_store["id"].as_str().expect("id").to_owned();
    let (status, read_write_store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&admin_key),
        Some(json!({"name": "read-write"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read_write_store}");
    let read_write_id = read_write_store["id"].as_str().expect("id").to_owned();

    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "resources": [
                {"type": "file", "file_id": file_id, "mount_path": "/uploads/attached.txt"},
                {"type": "memory_store", "memory_store_id": read_only_id, "access": "read_only"},
                {"type": "memory_store", "memory_store_id": read_write_id, "access": "read_write"}
            ],
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "run"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("id").to_owned();
    let (status, other_session) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_plain, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other_session}");
    let other_session_id = other_session["id"].as_str().expect("id").to_owned();

    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "scope-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    assert_eq!(claimed["data"]["id"], session_id);
    let token = parsed_secret_token(&claimed);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["state"], "active");

    let (status, read_session) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read_session}");
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{other_session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[("anthropic-workspace-id", "ws_other")],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, events) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?limit=10"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{events}");
    assert!(!events["data"].as_array().expect("data").is_empty());
    let (status, threads) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let workspace_id: String =
        sqlx::query_scalar("SELECT workspace_id FROM sessions WHERE id = $1")
            .bind(&session_id)
            .fetch_one(store.pool())
            .await
            .expect("workspace id");
    let run_id: String = sqlx::query_scalar(
        "SELECT id FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 LIMIT 1",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("harness run");
    let claim_generation: i64 = sqlx::query_scalar(
        "SELECT claim_generation FROM environment_work WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace_id)
    .bind(&work_id)
    .fetch_one(store.pool())
    .await
    .expect("claim generation");
    let tool_use_id = format!("sevt_{session_id}");
    sqlx::query(
        "INSERT INTO harness_tool_calls \
         (tool_use_id, workspace_id, session_id, thread_id, run_id, family, name, state, work_id, claim_generation) \
         VALUES ($6, $1, $2, (SELECT id FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND parent_thread_id IS NULL), $3, 'builtin', 'bash', 'dispatched', $4, $5)",
    )
    .bind(&workspace_id)
    .bind(&session_id)
    .bind(&run_id)
    .bind(&work_id)
    .bind(claim_generation)
    .bind(&tool_use_id)
    .execute(store.pool())
    .await
    .expect("seed open tool call");
    let (status, sent) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{"type": "user.tool_result", "tool_use_id": tool_use_id, "content": [{"type": "text", "text": "ok"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sent}");
    let (status, denied) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::Bearer(&token),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "no"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (status, _) = send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let status = raw_send(
        &router,
        "GET",
        &format!("/v1/files/{file_id}/content"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await
    .status();
    assert_eq!(status, StatusCode::OK);
    let (status, file) = send(
        &router,
        "GET",
        &format!("/v1/files/{file_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{file}");
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/files/{other_file_id}/content"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, versions) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    let (status, version) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions/1"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version}");
    let version_id = version["id"].as_str().expect("version id").to_owned();
    let status = raw_send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions/{version_id}/content"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await
    .status();
    assert_eq!(status, StatusCode::OK);
    let (status, latest) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions/latest"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{latest}");
    assert_eq!(latest["id"], version_id);
    let other_skill = upload_skill(&router, &admin_key).await;
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/skills/{other_skill}/versions"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, store) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{read_only_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let (status, memories) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{read_only_id}/memories"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memories}");
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{read_only_id}/memories"),
        Auth::Bearer(&token),
        Some(json!({"path": "/notes/a.md", "content": "denied"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, memory) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{read_write_id}/memories"),
        Auth::Bearer(&token),
        Some(json!({"path": "/notes/a.md", "content": "allowed"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let (status, _) = send(
        &router,
        "DELETE",
        &format!("/v1/memory_stores/{read_write_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &router,
        "GET",
        "/v1/memory_stores",
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let stream_response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream?replay=1"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(stream_response.status(), StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&token),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(stream_response.into_body(), 1024 * 1024),
    )
    .await
    .expect("stream closes after token revocation")
    .expect("stream body");
    let _ = body;
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
}

#[tokio::test]
async fn stale_claim_fence_rejects_event_heartbeat_and_stop_writes() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        }),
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
        &[("anthropic-worker-id", "fence-worker-a")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let token_auth = store
        .authenticate_session_token(&token)
        .await
        .expect("auth")
        .expect("token row");
    let fence = SessionFence {
        workspace_id: workspace.clone(),
        session_id: session_id.clone(),
        work_id: work_id.clone(),
        token_id: token_auth.token_id.clone(),
        claim_generation: token_auth.claim_generation,
    };
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '1 hour', \
             acknowledged_at = now() - interval '1 hour', \
             latest_heartbeat_at = CASE WHEN latest_heartbeat_at IS NOT NULL THEN now() - interval '1 hour' END \
         WHERE id = $1",
    )
        .bind(&work_id)
        .execute(store.pool())
        .await
        .expect("expire claim");
    let (status, reclaimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "fence-worker-b")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reclaimed}");
    assert_eq!(reclaimed["id"], work_id);
    assert_ne!(parsed_secret_token(&reclaimed), token);

    let error = store
        .append_events(&workspace, &session_id, &[], None, Some(&fence), "test")
        .await
        .expect_err("stale event write must fail");
    assert!(matches!(error, StoreError::SessionTokenStale), "{error:?}");
    let error = store
        .heartbeat_environment_work(&workspace, &env_id, &work_id, None, None, Some(&fence))
        .await
        .expect_err("stale heartbeat must fail");
    assert!(
        matches!(error, StoreError::PreconditionFailed(_)),
        "{error:?}"
    );
    let error = store
        .stop_environment_work(&workspace, &env_id, &work_id, false, Some(&fence))
        .await
        .expect_err("stale stop must fail");
    assert!(matches!(error, StoreError::SessionTokenStale), "{error:?}");
}

#[tokio::test]
async fn concurrent_poll_claims_are_exclusive() {
    let (router, _store, _workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    for index in 0..2 {
        let (status, session) = create_session(
            &router,
            &admin_key,
            json!({
                "agent": agent_id,
                "environment_id": env_id,
                "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": format!("hello {index}")}]}]
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
    }
    let poll_uri = format!("/v1/environments/{env_id}/work/poll");
    let poll_a = send(
        &router,
        "GET",
        &poll_uri,
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "concurrent-a")],
    );
    let poll_b = send(
        &router,
        "GET",
        &poll_uri,
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "concurrent-b")],
    );
    let ((status_a, claimed_a), (status_b, claimed_b)) = tokio::join!(poll_a, poll_b);
    assert_eq!(status_a, StatusCode::OK, "{claimed_a}");
    assert_eq!(status_b, StatusCode::OK, "{claimed_b}");
    let id_a = claimed_a["id"].as_str().expect("work a");
    let id_b = claimed_b["id"].as_str().expect("work b");
    assert_ne!(id_a, id_b);
    let (status, empty) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(empty, Value::Null);
}

#[tokio::test]
async fn archive_session_stops_active_work_and_revokes_token() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        }),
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
        &[],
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
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    let work = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("work");
    assert_eq!(work.state, "stopped");
    let run_state: String = sqlx::query_scalar(
        "SELECT state FROM harness_runs WHERE workspace_id = $1 AND session_id = $2 LIMIT 1",
    )
    .bind(&workspace)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("harness run");
    assert_eq!(run_state, "cancelled");
}

#[tokio::test]
async fn credential_issuance_rejects_idempotency_key() {
    let (router, _store, _workspace, admin_key) = setup().await;
    let (status, body) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[("idempotency-key", "secret-issuance-key")],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let env_id = create_environment(&router, &admin_key, true).await;
    let (status, body) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(&admin_key),
        Some(json!({})),
        &[("idempotency-key", "secret-issuance-key-2")],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn archived_environment_rejects_all_work_endpoints() {
    let (router, _store, _workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    for (method, uri) in [
        ("GET", format!("/v1/environments/{env_id}/work/{work_id}")),
        ("POST", format!("/v1/environments/{env_id}/work/{work_id}")),
    ] {
        let (status, _) = send(
            &router,
            method,
            &uri,
            Auth::ApiKey(&admin_key),
            Some(json!({"metadata": {}})),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}");
    }
    let (status, _) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn session_stream_closes_when_lease_expires() {
    let (router, store, _workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        }),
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
        &[],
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
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    let stream_response = raw_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events/stream"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(stream_response.status(), StatusCode::OK);
    sqlx::query(
        "UPDATE environment_work SET claimed_at = now() - interval '1 hour', \
         latest_heartbeat_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("expire lease");
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(stream_response.into_body(), 1024 * 1024),
    )
    .await
    .expect("stream closes after lease expiry")
    .expect("stream body");
    let _ = body;
}

#[tokio::test]
async fn idempotent_replay_respects_route_and_scope_authorization() {
    let (router, _store, _workspace, admin_key) = setup().await;

    let (status, issued_read) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued_read}");
    let read_key = issued_read["key"].as_str().expect("key").to_owned();
    let (status, issued_write) = send(
        &router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued_write}");
    let write_key = issued_write["key"].as_str().expect("key").to_owned();

    // An unauthorized keyed request must fail before storing an idempotency record.
    let poison_body = json!({"name": "poisoned", "model": "claude-sonnet-4-6"});
    let (status, denied) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&read_key),
        Some(poison_body.clone()),
        &[("idempotency-key", "poison-key")],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (status, created) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(poison_body),
        &[("idempotency-key", "poison-key")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");

    let replay_body = json!({"name": "replay-target", "model": "claude-sonnet-4-6"});
    let (status, first) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(replay_body.clone()),
        &[("idempotency-key", "replay-key")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let first_id = first["id"].as_str().expect("agent id").to_owned();

    let (status, denied) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&read_key),
        Some(replay_body.clone()),
        &[("idempotency-key", "replay-key")],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
    let (status, replayed) = send(
        &router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&admin_key),
        Some(replay_body),
        &[("idempotency-key", "replay-key")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["id"], first_id);

    // A workspace-write key must not replay a privileged admin response.
    let rename_body = json!({"name": format!("renamed-{}", new_id(IdPrefix::Workspace))});
    let (status, renamed) = send(
        &router,
        "PATCH",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(&admin_key),
        Some(rename_body.clone()),
        &[("idempotency-key", "admin-replay-key")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{renamed}");
    let (status, denied) = send(
        &router,
        "PATCH",
        "/v1/runtide/admin/workspaces",
        Auth::ApiKey(&write_key),
        Some(rename_body),
        &[("idempotency-key", "admin-replay-key")],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");
}

#[tokio::test]
async fn ack_rejects_worker_mismatch_is_idempotent_and_rejects_zero_ttl() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "hello"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "ack-worker-a")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);

    let (status, mismatch) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "ack-worker-b")],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{mismatch}");

    let (status, acked) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "ack-worker-a")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert_eq!(acked["state"], "starting");
    let (status, repeated) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "ack-worker-a")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{repeated}");
    assert_eq!(repeated["state"], "starting");
    assert_eq!(repeated["id"], work_id);

    let (status, zero_ttl) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat?desired_ttl_seconds=0"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{zero_ttl}");
    let error = store
        .heartbeat_environment_work(&workspace, &env_id, &work_id, None, Some(0), None)
        .await
        .expect_err("zero ttl must be rejected by store");
    assert!(matches!(error, StoreError::Invalid(_)), "{error:?}");
    let (status, heartbeat) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat?desired_ttl_seconds=30"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["state"], "active");
    assert_eq!(heartbeat["ttl_seconds"], 30);
}

#[tokio::test]
async fn ensure_harness_work_respects_archived_terminated_and_stopping_sessions() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;

    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let first = store
        .ensure_harness_work(&workspace, &session_id, &env_id)
        .await
        .expect("ensure work")
        .expect("work row");
    let repeated = store
        .ensure_harness_work(&workspace, &session_id, &env_id)
        .await
        .expect("ensure work again")
        .expect("same work row");
    assert_eq!(first.id, repeated.id);

    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "guard-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    assert_eq!(claimed["id"], first.id);
    let token = parsed_secret_token(&claimed);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{}/ack", first.id),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "guard-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{}/heartbeat", first.id),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, stopping) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{}/stop", first.id),
        Auth::Bearer(&env_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopping}");
    assert_eq!(stopping["state"], "stopping");

    assert!(
        store
            .ensure_harness_work(&workspace, &session_id, &env_id)
            .await
            .expect("ensure stopping")
            .is_none(),
        "stopping work must not produce another worker"
    );
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        Auth::ApiKey(&admin_key),
        Some(json!({"events": [{"type": "user.message", "content": [{"type": "text", "text": "while stopping"}]}]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let work_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace)
    .bind(&session_id)
    .fetch_one(store.pool())
    .await
    .expect("work count");
    assert_eq!(
        work_count, 1,
        "ensure_session_work must not add work while stopping"
    );

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{}/stop", first.id),
        Auth::Bearer(&env_key),
        Some(json!({"force": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let replacement = store
        .ensure_harness_work(&workspace, &session_id, &env_id)
        .await
        .expect("ensure after stop")
        .expect("new work row");
    assert_ne!(replacement.id, first.id);

    let (status, archived_session) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_session}");
    let archived_id = archived_session["id"]
        .as_str()
        .expect("archived session id")
        .to_owned();
    let archived_work = store
        .ensure_harness_work(&workspace, &archived_id, &env_id)
        .await
        .expect("ensure archived work")
        .expect("work");
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{archived_id}/archive"),
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        store
            .ensure_harness_work(&workspace, &archived_id, &env_id)
            .await
            .expect("ensure archived")
            .is_none()
    );
    let archived_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace)
    .bind(&archived_id)
    .fetch_one(store.pool())
    .await
    .expect("archived count");
    assert_eq!(archived_count, 1);
    assert_eq!(
        store
            .get_environment_work(&workspace, &env_id, &archived_work.id)
            .await
            .expect("archived work")
            .state,
        "stopped"
    );

    let (status, terminated_session) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{terminated_session}");
    let terminated_id = terminated_session["id"]
        .as_str()
        .expect("terminated session id")
        .to_owned();
    store
        .set_session_status(&workspace, &terminated_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(&workspace, &terminated_id, "terminated", None, "test")
        .await
        .expect("terminated");
    assert!(
        store
            .ensure_harness_work(&workspace, &terminated_id, &env_id)
            .await
            .expect("ensure terminated")
            .is_none()
    );
    let terminated_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM environment_work \
         WHERE workspace_id = $1 AND data_type = 'session' AND data_id = $2",
    )
    .bind(&workspace)
    .bind(&terminated_id)
    .fetch_one(store.pool())
    .await
    .expect("terminated count");
    assert_eq!(terminated_count, 0);
}

#[tokio::test]
async fn update_session_protects_rescheduling_and_stopping_sessions() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({"agent": agent_id, "environment_id": env_id}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    store
        .set_session_status(&workspace, &session_id, "running", None, "test")
        .await
        .expect("running");
    store
        .set_session_status(&workspace, &session_id, "rescheduling", None, "test")
        .await
        .expect("rescheduling");
    let (status, rejected) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": {"tools": [{"type": "agent_toolset_20260401"}]}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");

    let (status, second) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "second"}]}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let second_id = second["id"].as_str().expect("session id").to_owned();
    let (status, claimed) = send(
        &router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "update-guard")],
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
        &[("anthropic-worker-id", "update-guard")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, stopping) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/stop"),
        Auth::Bearer(&env_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopping}");
    assert_eq!(stopping["state"], "stopping");
    let (status, rejected) = send(
        &router,
        "POST",
        &format!("/v1/sessions/{second_id}"),
        Auth::ApiKey(&admin_key),
        Some(json!({"agent": {"tools": [{"type": "agent_toolset_20260401"}]}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
}

#[tokio::test]
async fn expired_heartbeat_lease_fences_writes_and_old_claimed_at_stays_live() {
    let (router, store, workspace, admin_key) = setup().await;
    let agent_id = create_agent(&router, &admin_key, vec![]).await;
    let env_id = create_environment(&router, &admin_key, true).await;
    let (env_key, _env_key_id) = create_env_key(&router, &admin_key, &env_id).await;
    let (status, session) = create_session(
        &router,
        &admin_key,
        json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "hello"}]
            }]
        }),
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
        &[("anthropic-worker-id", "lease-fence-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    let token = parsed_secret_token(&claimed);
    let token_auth = store
        .authenticate_session_token(&token)
        .await
        .expect("auth query")
        .expect("session token auth");
    let fence = SessionFence {
        workspace_id: workspace.clone(),
        session_id: session_id.clone(),
        work_id: work_id.clone(),
        token_id: token_auth.token_id.clone(),
        claim_generation: token_auth.claim_generation,
    };

    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/ack"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "lease-fence-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        "POST",
        &format!("/v1/environments/{env_id}/work/{work_id}/heartbeat"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Backdate claimed_at past the TTL while keeping latest_heartbeat_at fresh.
    // Long-running active work must keep its original claimed_at (for HOT updates),
    // must NOT be reclaimed, and must remain writable.
    sqlx::query(
        "UPDATE environment_work \
         SET claimed_at = now() - interval '2 hours', \
             acknowledged_at = now() - interval '2 hours', \
             latest_heartbeat_at = now() \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace)
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("backdate claimed_at");
    let before = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("before heartbeat");

    let reclaimed = store
        .poll_environment_work(&workspace, &env_id, Some("other-worker"), 1_000)
        .await
        .expect("poll");
    assert!(
        reclaimed.is_none(),
        "active work with fresh latest_heartbeat_at must not be reclaimed"
    );
    let hb = store
        .heartbeat_environment_work(&workspace, &env_id, &work_id, None, None, Some(&fence))
        .await
        .expect("heartbeat with fresh lease");
    assert!(hb.lease_extended);
    let after = store
        .get_environment_work(&workspace, &env_id, &work_id)
        .await
        .expect("after heartbeat");
    assert_eq!(
        after.claimed_at, before.claimed_at,
        "steady-state heartbeat must not rewrite claimed_at"
    );
    store
        .append_events(&workspace, &session_id, &[], None, Some(&fence), "test")
        .await
        .expect("live lease fence must allow writes");

    // Now expire the heartbeat lease without reclaiming or stopping the work row.
    // Transactional write fences must immediately reject stale session tokens.
    sqlx::query(
        "UPDATE environment_work \
         SET latest_heartbeat_at = now() - interval '2 hours' \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&workspace)
    .bind(&work_id)
    .execute(store.pool())
    .await
    .expect("expire heartbeat lease");

    let err = store
        .append_events(&workspace, &session_id, &[], None, Some(&fence), "test")
        .await
        .expect_err("expired heartbeat lease must reject fenced event writes");
    assert!(matches!(err, StoreError::SessionTokenStale), "{err:?}");

    let err = store
        .heartbeat_environment_work(&workspace, &env_id, &work_id, None, None, None)
        .await
        .expect_err("expired heartbeat lease must reject unfenced heartbeat");
    assert!(matches!(err, StoreError::PreconditionFailed(_)), "{err:?}");
}
