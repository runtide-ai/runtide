// SPDX-License-Identifier: Apache-2.0

//! Session effective-tools extension route contract tests against Postgres.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tower::ServiceExt;

use crate::common::{Auth, SetupOptions, TestServer, assert_error, send};
use crate::worker_launch_support::assert_object_keys;

const ROUTE_KEYS: [&str; 5] = [
    "type",
    "session_id",
    "tools",
    "mcp_servers",
    "latest_manifest",
];
const MANIFEST_KEYS: [&str; 8] = [
    "provider_id",
    "wire_model",
    "message_count",
    "tool_count",
    "tools_sha256",
    "system_sha256",
    "state",
    "started_at",
];
const TOOL_KEYS: [&str; 2] = ["name", "kind"];

fn builtin_tool(name: &str) -> Value {
    json!({"name": name, "kind": "builtin"})
}

fn custom_tool(name: &str) -> Value {
    json!({"name": name, "kind": "custom"})
}

fn legacy_builtin_tools() -> Vec<Value> {
    [
        "bash",
        "edit",
        "glob",
        "grep",
        "read",
        "web_fetch",
        "web_search",
        "write",
    ]
    .into_iter()
    .map(builtin_tool)
    .collect()
}

async fn setup_server() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await
}

async fn create_environment(server: &TestServer) -> String {
    let (status, environment) = send(
        &server.router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": format!("effective-env-{}", uuid::Uuid::now_v7().simple()),
            "config": {"type": "self_hosted"},
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned()
}

async fn create_session_with_config(
    server: &TestServer,
    environment_id: &str,
    tools: Value,
    mcp_servers: Value,
) -> String {
    let suffix = uuid::Uuid::now_v7().simple();
    let (status, agent) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": format!("effective-agent-{suffix}"),
            "model": "claude-sonnet-4-6",
            "tools": tools,
            "mcp_servers": mcp_servers,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id");
    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

async fn create_legacy_session(server: &TestServer, environment_id: &str) -> String {
    create_session_with_config(
        server,
        environment_id,
        json!([{"type": "agent_toolset_20260401"}]),
        json!([]),
    )
    .await
}

async fn get_effective(router: &Router, key: &str, session_id: &str) -> (StatusCode, Value) {
    send(
        router,
        "GET",
        &format!("/v1/runtide/sessions/{session_id}/effective-tools"),
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await
}

async fn get_effective_ok(server: &TestServer, session_id: &str) -> Value {
    let (status, body) = get_effective(&server.router, &server.admin_key, session_id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_object_keys(&body, &ROUTE_KEYS);
    assert_eq!(body["type"], "session_effective_tools");
    assert_eq!(body["session_id"], session_id);
    for tool in body["tools"].as_array().expect("tools array") {
        assert_object_keys(tool, &TOOL_KEYS);
    }
    body
}

fn timestamp(value: &str) -> OffsetDateTime {
    OffsetDateTime::parse(value, &Rfc3339).expect("valid timestamp")
}

fn unique_attempt_id(server: &TestServer, tag: &str) -> String {
    format!("mat_{}_{tag}", server.workspace_id)
}

async fn cleanup_harness_attempts(server: &TestServer) {
    sqlx::query("DELETE FROM harness_model_attempts WHERE workspace_id = $1")
        .bind(&server.workspace_id)
        .execute(server.store.pool())
        .await
        .expect("cleanup harness attempts");
    sqlx::query("DELETE FROM harness_runs WHERE workspace_id = $1")
        .bind(&server.workspace_id)
        .execute(server.store.pool())
        .await
        .expect("cleanup harness runs");
}

async fn insert_attempt(
    server: &TestServer,
    session_id: &str,
    attempt_id: &str,
    started_at: &str,
    state: &str,
    request_manifest: Value,
) {
    let workspace_id = server.workspace_id.as_str();
    let thread_id = server
        .store
        .session_primary_thread_id(workspace_id, session_id)
        .await
        .expect("primary thread");
    let run_id = format!("hrun_{}", uuid::Uuid::now_v7().simple());
    sqlx::query(
        "INSERT INTO harness_runs (id, workspace_id, session_id, thread_id, state, runnable) \
         VALUES ($1, $2, $3, $4, 'completed', false)",
    )
    .bind(&run_id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(&thread_id)
    .execute(server.store.pool())
    .await
    .expect("insert harness run");
    let started_at = timestamp(started_at);
    sqlx::query(
        "INSERT INTO harness_model_attempts \
         (id, workspace_id, session_id, thread_id, run_id, start_event_id, provider_id, \
          wire_model, request_manifest, state, provider_state, usage, error, started_at) \
         VALUES ($1, $2, $3, $4, $5, $6, 'anthropic', 'claude-sonnet-4-6', $7, $8, \
                 $9, $10, $11, $12)",
    )
    .bind(attempt_id)
    .bind(workspace_id)
    .bind(session_id)
    .bind(&thread_id)
    .bind(&run_id)
    .bind(format!("sevt_start_{attempt_id}"))
    .bind(&request_manifest)
    .bind(state)
    .bind(json!({"message": "provider-state-secret"}))
    .bind(json!({"input_tokens": 999}))
    .bind(json!({"message": "error-secret"}))
    .bind(started_at)
    .execute(server.store.pool())
    .await
    .expect("insert harness model attempt");
}

fn parse_work_session_token(work: &Value) -> String {
    use base64::Engine as _;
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

async fn claim_bound_session(
    server: &TestServer,
    environment_id: &str,
    environment_key: &str,
) -> (String, String) {
    let (status, agent) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": format!("claim-agent-{}", uuid::Uuid::now_v7().simple()),
            "model": "claude-sonnet-4-6",
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id");
    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "claim effective tools"}]
            }]
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, claimed) = send(
        &server.router,
        "GET",
        &format!("/v1/environments/{environment_id}/work/poll"),
        Auth::Bearer(environment_key),
        None,
        &[("anthropic-worker-id", "effective-tools-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    (session_id, parse_work_session_token(&claimed))
}

async fn create_coordinator_session(server: &TestServer, environment_id: &str) -> String {
    let suffix = uuid::Uuid::now_v7().simple();
    let (status, member) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": format!("effective-member-{suffix}"),
            "model": "claude-sonnet-4-6",
            "system": "Member system prompt."
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{member}");
    let member_id = member["id"].as_str().expect("member id");
    let (status, coordinator) = send(
        &server.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "name": format!("effective-coordinator-{suffix}"),
            "model": "claude-sonnet-4-6",
            "tools": [{
                "type": "agent_toolset_20260401",
                "default_config": {"enabled": false}
            }],
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "inline_agents": {"type": "enabled"},
                    "predefined_agents": [member_id, {"type": "self"}]
                },
                "workflows": {"type": "disabled"}
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{coordinator}");
    let coordinator_id = coordinator["id"].as_str().expect("coordinator id");
    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&server.admin_key),
        Some(json!({
            "agent": coordinator_id,
            "environment_id": environment_id,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session["id"].as_str().expect("session id").to_owned()
}

async fn send_without_beta(router: &Router, uri: &str, key: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .header("x-api-key", key)
        .body(Body::empty())
        .expect("request");
    let response = router.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn effective_tools_contract_from_snapshot_configs_and_custom_tools() {
    let server = setup_server().await;
    let environment_id = create_environment(&server).await;

    let legacy = create_legacy_session(&server, &environment_id).await;
    let body = get_effective_ok(&server, &legacy).await;
    assert_eq!(body["tools"], Value::Array(legacy_builtin_tools()));
    assert_eq!(body["mcp_servers"], json!([]));
    assert!(body["latest_manifest"].is_null(), "{body}");

    let partial = create_session_with_config(
        &server,
        &environment_id,
        json!([{
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": false},
            "configs": [
                {"name": "bash", "enabled": true},
                {"name": "read", "enabled": false},
                {"name": "web_search", "enabled": true}
            ]
        }]),
        json!([]),
    )
    .await;
    let body = get_effective_ok(&server, &partial).await;
    assert_eq!(
        body["tools"],
        json!([builtin_tool("bash"), builtin_tool("web_search")])
    );
    assert_eq!(body["mcp_servers"], json!([]));
    assert!(body["latest_manifest"].is_null(), "{body}");

    let mixed = create_session_with_config(
        &server,
        &environment_id,
        json!([
            {"type": "agent_toolset_20260401"},
            {
                "type": "custom",
                "name": "my_custom",
                "description": "custom",
                "input_schema": {"type": "object"}
            },
            {
                "type": "custom",
                "name": "alpha_custom",
                "description": "custom",
                "input_schema": {"type": "object"}
            }
        ]),
        json!([]),
    )
    .await;
    let body = get_effective_ok(&server, &mixed).await;
    let mut expected = legacy_builtin_tools();
    expected.push(custom_tool("alpha_custom"));
    expected.push(custom_tool("my_custom"));
    expected.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
    assert_eq!(body["tools"], Value::Array(expected));
    assert_eq!(body["mcp_servers"], json!([]));

    let empty = create_session_with_config(&server, &environment_id, json!([]), json!([])).await;
    let body = get_effective_ok(&server, &empty).await;
    assert_eq!(body["tools"], json!([]));
    assert_eq!(body["mcp_servers"], json!([]));
    assert!(body["latest_manifest"].is_null(), "{body}");
}

#[tokio::test]
async fn effective_tools_declare_mcp_servers_dedup_sorted() {
    let server = setup_server().await;
    let environment_id = create_environment(&server).await;
    let session = create_session_with_config(
        &server,
        &environment_id,
        json!([
            {
                "type": "agent_toolset_20260401",
                "default_config": {"enabled": false}
            },
            {"type": "mcp_toolset", "mcp_server_name": "zeta"},
            {"type": "mcp_toolset", "mcp_server_name": "alpha"}
        ]),
        json!([
            {"type": "url", "name": "zeta", "url": "https://zeta.example/mcp"},
            {"type": "url", "name": "alpha", "url": "https://alpha.example/mcp"}
        ]),
    )
    .await;
    let body = get_effective_ok(&server, &session).await;
    assert_eq!(body["tools"], json!([]));
    assert_eq!(body["mcp_servers"], json!(["alpha", "zeta"]));

    let duplicated = json!([
        {"type": "url", "name": "zeta", "url": "https://zeta.example/mcp"},
        {"type": "url", "name": "alpha", "url": "https://alpha.example/mcp"},
        {"type": "url", "name": "zeta", "url": "https://zeta-alt.example/mcp"}
    ]);
    sqlx::query(
        "UPDATE sessions SET agent_snapshot = jsonb_set(agent_snapshot, '{mcp_servers}', $3) \
         WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&server.workspace_id)
    .bind(&session)
    .bind(&duplicated)
    .execute(server.store.pool())
    .await
    .expect("update snapshot mcp servers");
    let body = get_effective_ok(&server, &session).await;
    assert_eq!(body["mcp_servers"], json!(["alpha", "zeta"]));
}

#[tokio::test]
async fn effective_tools_map_latest_attempt_and_missing_manifest_fields() {
    let server = setup_server().await;
    let environment_id = create_environment(&server).await;
    let session = create_legacy_session(&server, &environment_id).await;
    let body = get_effective_ok(&server, &session).await;
    assert!(body["latest_manifest"].is_null(), "{body}");

    let attempt_old = unique_attempt_id(&server, "old");
    let attempt_a = unique_attempt_id(&server, "a");
    let attempt_b = unique_attempt_id(&server, "b");
    insert_attempt(
        &server,
        &session,
        &attempt_old,
        "2026-01-02T03:04:05.678Z",
        "failed",
        json!({
            "message_count": 1,
            "tool_count": 99,
            "tools_sha256": "old-tools",
            "system_sha256": "old-system"
        }),
    )
    .await;
    insert_attempt(
        &server,
        &session,
        &attempt_a,
        "2026-01-03T00:00:00.000Z",
        "started",
        json!({
            "message_count": 2,
            "tool_count": 7,
            "tools_sha256": "a-tools",
            "system_sha256": "a-system"
        }),
    )
    .await;
    insert_attempt(
        &server,
        &session,
        &attempt_b,
        "2026-01-03T00:00:00.000Z",
        "completed",
        json!({
            "system_sha256": "system-digest",
            "message_count": 3,
            "tool_count": 8,
            "tools_sha256": "tools-digest"
        }),
    )
    .await;
    let body = get_effective_ok(&server, &session).await;
    let manifest = &body["latest_manifest"];
    assert_object_keys(manifest, &MANIFEST_KEYS);
    assert_eq!(
        manifest,
        &json!({
            "provider_id": "anthropic",
            "wire_model": "claude-sonnet-4-6",
            "message_count": 3,
            "tool_count": 8,
            "tools_sha256": "tools-digest",
            "system_sha256": "system-digest",
            "state": "completed",
            "started_at": "2026-01-03T00:00:00.000Z"
        })
    );
    let rendered = body.to_string();
    assert!(!rendered.contains("provider-state-secret"), "{rendered}");
    assert!(!rendered.contains("error-secret"), "{rendered}");
    assert!(!rendered.contains("input_tokens"), "{rendered}");

    let missing = create_legacy_session(&server, &environment_id).await;
    let attempt_empty = unique_attempt_id(&server, "empty");
    insert_attempt(
        &server,
        &missing,
        &attempt_empty,
        "2026-02-01T10:20:30.400Z",
        "started",
        json!({}),
    )
    .await;
    let body = get_effective_ok(&server, &missing).await;
    let manifest = &body["latest_manifest"];
    assert_object_keys(manifest, &MANIFEST_KEYS);
    assert_eq!(manifest["provider_id"], "anthropic");
    assert_eq!(manifest["wire_model"], "claude-sonnet-4-6");
    assert_eq!(manifest["state"], "started");
    assert_eq!(manifest["started_at"], "2026-02-01T10:20:30.400Z");
    for field in [
        "message_count",
        "tool_count",
        "tools_sha256",
        "system_sha256",
    ] {
        assert!(manifest[field].is_null(), "{field} must be null: {body}");
    }
    cleanup_harness_attempts(&server).await;
}

#[tokio::test]
async fn effective_tools_include_coordinator_delegation_as_builtin() {
    let server = setup_server().await;
    let environment_id = create_environment(&server).await;
    let session = create_coordinator_session(&server, &environment_id).await;
    let body = get_effective_ok(&server, &session).await;
    assert_eq!(
        body["tools"],
        json!([
            builtin_tool("list_agents"),
            builtin_tool("send_to_agent"),
            builtin_tool("spawn_inline_agent")
        ])
    );
    assert_eq!(body["mcp_servers"], json!([]));
    assert!(body["latest_manifest"].is_null(), "{body}");

    // inline_agents: disabled omits spawn_inline_agent while keeping list_agents and send_to_agent.
    for (name, multiagent, expected) in [
        (
            "effective-no-inline",
            json!({
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "inline_agents": {"type": "disabled"},
                    "predefined_agents": [{"type": "self"}]
                },
                "workflows": {"type": "disabled"}
            }),
            json!([builtin_tool("list_agents"), builtin_tool("send_to_agent")]),
        ),
        (
            "effective-sub-disabled",
            json!({
                "type": "multiagent_20261001",
                "subagents": {"type": "disabled"},
                "workflows": {"type": "disabled"}
            }),
            json!([]),
        ),
    ] {
        let (status, agent) = send(
            &server.router,
            "POST",
            "/v1/agents",
            Auth::ApiKey(&server.admin_key),
            Some(json!({
                "name": name,
                "model": "claude-sonnet-4-6",
                "tools": [{"type": "agent_toolset_20260401", "default_config": {"enabled": false}}],
                "multiagent": multiagent
            })),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{agent}");
        let (status, sess) = send(
            &server.router,
            "POST",
            "/v1/sessions",
            Auth::ApiKey(&server.admin_key),
            Some(json!({"agent": agent["id"], "environment_id": environment_id})),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{sess}");
        let sess_id = sess["id"].as_str().expect("session id");
        let resp = get_effective_ok(&server, sess_id).await;
        assert_eq!(resp["tools"], expected, "{name}: {resp}");
    }
}

#[tokio::test]
async fn effective_tools_enforce_beta_read_permission_and_credentials() {
    let server = setup_server().await;
    let environment_id = create_environment(&server).await;
    let session = create_legacy_session(&server, &environment_id).await;
    let uri = format!("/v1/runtide/sessions/{session}/effective-tools");

    let (status, read_only) = send(
        &server.router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read_only}");
    let read_key = read_only["key"].as_str().expect("read key");
    let (status, body) = get_effective(&server.router, read_key, &session).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["type"], "session_effective_tools");

    let (status, write_only) = send(
        &server.router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(&server.admin_key),
        Some(json!({"scopes": ["workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{write_only}");
    let write_key = write_only["key"].as_str().expect("write key");
    let (status, denied) = get_effective(&server.router, write_key, &session).await;
    assert_error(
        status,
        StatusCode::FORBIDDEN,
        &denied,
        "permission_error",
        "lacks workspace read scope",
    );

    let (status, missing_beta) = send_without_beta(&server.router, &uri, &server.admin_key).await;
    assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &missing_beta,
        "invalid_request_error",
        "anthropic-beta must include",
    );

    let (status, environment_key) = send(
        &server.router,
        "POST",
        &format!("/v1/runtide/admin/environments/{environment_id}/keys"),
        Auth::ApiKey(&server.admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment_key}");
    let environment_key = environment_key["key"].as_str().expect("environment key");
    let (status, denied) = send(
        &server.router,
        "GET",
        &uri,
        Auth::Bearer(environment_key),
        None,
        &[],
    )
    .await;
    assert_error(
        status,
        StatusCode::FORBIDDEN,
        &denied,
        "permission_error",
        "environment key cannot access",
    );

    let (claimed_session, session_token) =
        claim_bound_session(&server, &environment_id, environment_key).await;
    let claimed_uri = format!("/v1/runtide/sessions/{claimed_session}/effective-tools");
    let (status, denied) = send(
        &server.router,
        "GET",
        &claimed_uri,
        Auth::Bearer(&session_token),
        None,
        &[],
    )
    .await;
    assert_error(
        status,
        StatusCode::FORBIDDEN,
        &denied,
        "permission_error",
        "session token cannot access this route",
    );
    assert!(!denied.to_string().contains(&claimed_session), "{denied}");

    let (status, missing) = get_effective(&server.router, &server.admin_key, "sesn_missing").await;
    assert_error(
        status,
        StatusCode::NOT_FOUND,
        &missing,
        "not_found_error",
        "",
    );
}
