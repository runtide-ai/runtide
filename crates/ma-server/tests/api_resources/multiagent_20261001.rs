// SPDX-License-Identifier: Apache-2.0

//! HTTP API contract tests for `multiagent_20261001` create/update merge, `null` clearing,
//! fail-closed envelopes, cross-workspace roster isolation, `web_search`/`web_fetch` path-suffix
//! rejection, and `GET /v1/sessions/{id}/threads` `workflow_run_id`/inline shape (ADR 0072).

use axum::http::StatusCode;
use serde_json::{Value, json};

use crate::common::{Auth, SetupOptions, TestServer, send};
use crate::{key_send, setup};

fn assert_invalid_request(status: StatusCode, body: &Value, needle: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(body["error"]["type"], "invalid_request_error", "{body}");
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains(needle),
        "expected {needle:?} in error message {message:?}"
    );
}

#[tokio::test]
async fn multiagent_20261001_http_create_update_merge_null_clear_and_error_envelopes() {
    let (router, _ws, key) = setup().await;

    let (status, sub) = key_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "Member",
            "model": "claude-sonnet-4-6"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sub}");
    let member_id = sub["id"].as_str().expect("member id").to_owned();

    // Fail-closed create envelopes (including legacy coordinator, workflows, advisor, web paths).
    for (body, needle) in [
        (
            json!({"name": "Bad1", "model": "claude-sonnet-4-6", "multiagent": {"type": "coordinator", "agents": [member_id]}}),
            "multiagent_20261001",
        ),
        (
            json!({"name": "Bad2", "model": "claude-sonnet-4-6", "multiagent": {"type": "multiagent_20261001"}}),
            "workflows",
        ),
        (
            json!({"name": "Bad3", "model": "claude-sonnet-4-6", "multiagent": {"type": "multiagent_20261001", "workflows": null}}),
            "workflows",
        ),
        (
            json!({"name": "Bad4", "model": "claude-sonnet-4-6", "multiagent": {"type": "multiagent_20261001", "workflows": {"type": "enabled"}}}),
            "workflows",
        ),
        (
            json!({"name": "Bad5", "model": "claude-sonnet-4-6", "multiagent": {"type": "multiagent_20261001", "workflows": {"type": "disabled"}, "advisor": {"type": "enabled"}}}),
            "advisor",
        ),
        (
            json!({"name": "Bad6", "model": "claude-sonnet-4-6", "multiagent": {"type": "multiagent_20261001", "subagents": {"type": "enabled", "inline_agents": {"type": "disabled"}, "predefined_agents": []}, "workflows": {"type": "disabled"}}}),
            "1-20 entries",
        ),
        (
            json!({"name": "BadWebSearch", "model": "claude-sonnet-4-6", "tools": [{"type": "agent_toolset_20260401", "configs": [{"name": "web_search", "allowed_domains": ["example.com/private"]}]}]}),
            "without a path",
        ),
        (
            json!({"name": "BadWebSearchSlash", "model": "claude-sonnet-4-6", "tools": [{"type": "agent_toolset_20260401", "configs": [{"name": "web_search", "allowed_domains": ["example.com/"]}]}]}),
            "without a path",
        ),
        (
            json!({"name": "BadWebFetch", "model": "claude-sonnet-4-6", "tools": [{"type": "agent_toolset_20260401", "configs": [{"name": "web_fetch", "blocked_domains": ["example.com/blog"]}]}]}),
            "without a path",
        ),
        (
            json!({"name": "BadWebFetchSlash", "model": "claude-sonnet-4-6", "tools": [{"type": "agent_toolset_20260401", "configs": [{"name": "web_fetch", "allowed_domains": ["example.com/"]}]}]}),
            "without a path",
        ),
    ] {
        let (status, err) = key_send(&router, "POST", "/v1/agents", &key, Some(body)).await;
        assert_invalid_request(status, &err, needle);
    }

    // Minimal valid create normalizes subagents/advisor defaults.
    let (status, created) = key_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "Lead",
            "model": "claude-sonnet-4-6",
            "multiagent": {
                "type": "multiagent_20261001",
                "workflows": {"type": "disabled"}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let lead_id = created["id"].as_str().expect("lead id").to_owned();
    assert_eq!(
        created["multiagent"],
        json!({
            "type": "multiagent_20261001",
            "subagents": {
                "type": "enabled",
                "inline_agents": {"type": "enabled"},
                "predefined_agents": []
            },
            "workflows": {"type": "disabled"},
            "advisor": {"type": "disabled"}
        })
    );

    // Update omitting workflows preserves disabled and replaces predefined_agents wholesale.
    let (status, v2) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{lead_id}"),
        &key,
        Some(json!({
            "version": 1,
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {
                    "type": "enabled",
                    "predefined_agents": [member_id.clone()]
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v2}");
    assert_eq!(
        v2["multiagent"]["subagents"]["predefined_agents"],
        json!([{"type": "agent", "id": member_id, "version": 1}])
    );

    // Update with subagents: null resets to enabled + inline + empty predefined_agents.
    let (status, v3) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{lead_id}"),
        &key,
        Some(json!({
            "version": 2,
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": null
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v3}");
    assert_eq!(
        v3["multiagent"]["subagents"]["predefined_agents"],
        json!([])
    );
    assert_eq!(
        v3["multiagent"]["subagents"]["inline_agents"],
        json!({"type": "enabled"})
    );

    // Explicit multiagent: null clears multiagent.
    let (status, v4) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{lead_id}"),
        &key,
        Some(json!({
            "version": 3,
            "multiagent": null
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v4}");
    assert!(v4["multiagent"].is_null());

    // Re-enabling from null without workflows fails closed.
    let (status, err) = key_send(
        &router,
        "POST",
        &format!("/v1/agents/{lead_id}"),
        &key,
        Some(json!({
            "version": 4,
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {"type": "disabled"}
            }
        })),
    )
    .await;
    assert_invalid_request(status, &err, "workflows");
}

#[tokio::test]
async fn multiagent_roster_blocks_cross_workspace_agent_references_and_renders_inline_threads() {
    let server_a = TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await;
    let server_b = TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await;

    let (status, foreign) = send(
        &server_a.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server_a.admin_key),
        Some(json!({"name": "Foreign", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{foreign}");
    let foreign_id = foreign["id"].as_str().expect("foreign id").to_owned();

    // Workspace B cannot reference Workspace A's agent in predefined_agents on create.
    let (status, err) = send(
        &server_b.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server_b.admin_key),
        Some(json!({
            "name": "CrossWsLead",
            "model": "claude-sonnet-4-6",
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {"type": "enabled", "predefined_agents": [foreign_id]},
                "workflows": {"type": "disabled"}
            }
        })),
        &[],
    )
    .await;
    assert_invalid_request(status, &err, "does not exist in this workspace");

    // Verify GET /v1/sessions/{id}/threads renders workflow_run_id: null and inline agent shape.
    let (status, env) = send(
        &server_a.router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(&server_a.admin_key),
        Some(json!({"name": "Env", "config": {"type": "self_hosted"}})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env}");
    let env_id = env["id"].as_str().expect("env id").to_owned();

    let (status, lead) = send(
        &server_a.router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(&server_a.admin_key),
        Some(json!({
            "name": "Lead",
            "model": "claude-sonnet-4-6",
            "multiagent": {
                "type": "multiagent_20261001",
                "subagents": {"type": "enabled", "inline_agents": {"type": "enabled"}},
                "workflows": {"type": "disabled"}
            }
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{lead}");
    let lead_id = lead["id"].as_str().expect("lead id").to_owned();

    let (status, session) = send(
        &server_a.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&server_a.admin_key),
        Some(json!({"agent": lead_id, "environment_id": env_id})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let (status, initial_threads) = send(
        &server_a.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        Auth::ApiKey(&server_a.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{initial_threads}");
    let primary_id = initial_threads["data"][0]["id"]
        .as_str()
        .expect("primary id")
        .to_owned();
    assert!(initial_threads["data"][0]["workflow_run_id"].is_null());

    // Seed an inline child thread and confirm HTTP thread serialization omits id/version/multiagent.
    let inline_snapshot = json!({
        "type": "inline",
        "name": "Inline Reviewer",
        "description": "Checks diffs",
        "model": {"id": "claude-sonnet-4-6"},
        "system": "Be strict.",
        "tools": [],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": {"type": "service_account"}
    });
    let inline_tid = ma_api::ids::new_id(ma_api::ids::IdPrefix::Thread);
    sqlx::query(
        "INSERT INTO session_threads \
         (id, workspace_id, session_id, parent_thread_id, workflow_run_id, spawn_tool_use_id, \
          spawn_seq, status, agent_snapshot, active_seconds, harness_id, harness_version) \
         VALUES ($1, $2, $3, $4, NULL, 'sevt_seed', 1, 'idle', $5, 0, 'native', 1)",
    )
    .bind(&inline_tid)
    .bind(&server_a.workspace_id)
    .bind(&session_id)
    .bind(&primary_id)
    .bind(&inline_snapshot)
    .execute(server_a.store.pool())
    .await
    .expect("seed inline thread");

    let (status, listed) = send(
        &server_a.router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        Auth::ApiKey(&server_a.admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let child = &listed["data"][1];
    assert_eq!(child["id"], inline_tid);
    assert!(child["workflow_run_id"].is_null());
    assert_eq!(child["agent"]["type"], "inline");
    assert_eq!(child["agent"]["name"], "Inline Reviewer");
    assert!(child["agent"].get("id").is_none());
    assert!(child["agent"].get("version").is_none());
    assert!(child["agent"].get("multiagent").is_none());
}
