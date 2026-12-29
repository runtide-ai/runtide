// SPDX-License-Identifier: Apache-2.0

//! Workspace runtime-settings extension API, validation, audit, authorization,
//! deployment defaults, and cross-workspace isolation.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use ma_server::config::OidcConfig;
use ma_server::runtime_settings::RuntimeSettings;
use ma_server::{OidcVerifier, build_router, build_router_with_oidc};
use ma_store::audit::AuditQuery;
use serde_json::{Value, json};
use time::OffsetDateTime;
use tower::ServiceExt;

use crate::common::{
    Auth, SetupOptions, TestContext, TestServer, assert_error, create_human_member, send,
};

const ALL_KEYS: [&str; 21] = [
    "thinking_content_enabled",
    "thinking_content_max_bytes",
    "harness_max_model_attempts",
    "harness_model_timeout_seconds",
    "multiagent_max_concurrent_threads",
    "multiagent_max_threads_per_session",
    "mcp_discovery_timeout_seconds",
    "mcp_max_list_pages",
    "mcp_max_tools",
    "mcp_max_cursor_bytes",
    "mcp_max_tool_name_bytes",
    "mcp_max_tool_schema_bytes",
    "mcp_max_catalog_bytes",
    "mcp_max_page_response_bytes",
    "mcp_max_description_chars",
    "mcp_load_mode",
    "mcp_max_eager_tools",
    "mcp_max_eager_catalog_bytes",
    "web_timeout_seconds",
    "web_fetch_max_bytes",
    "web_fetch_max_redirects",
];

async fn send_without_beta(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::from_bytes(method.as_bytes()).expect("method"))
        .uri(uri)
        .header("x-api-key", key);
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = router
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn create_environment(router: &Router, key: &str) -> String {
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(key),
        Some(json!({
            "name": format!("runtime-env-{}", uuid::Uuid::now_v7().simple()),
            "config": {"type": "self_hosted"},
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"].as_str().expect("env id").to_owned()
}

fn assert_all_keys(object: &Value) {
    let map = object.as_object().expect("object");
    assert_eq!(map.len(), ALL_KEYS.len(), "{object}");
    for key in ALL_KEYS {
        assert!(map.contains_key(key), "missing key {key}: {object}");
    }
}

#[tokio::test]
async fn runtime_settings_defaults_patch_clear_validation_and_audit() {
    let server = TestServer::connect(SetupOptions::new(false, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let key = &server.admin_key;
    let defaults = RuntimeSettings::default().to_json();

    let (status, initial) = send(
        router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{initial}");
    assert_eq!(initial["type"], "workspace_runtime_settings");
    assert_all_keys(&initial["values"]);
    assert_all_keys(&initial["defaults"]);
    assert_eq!(initial["values"], defaults);
    assert_eq!(initial["defaults"], defaults);
    assert_eq!(initial["overrides"], json!({}));

    let patch = json!({
        "thinking_content_enabled": true,
        "thinking_content_max_bytes": 2048,
        "web_timeout_seconds": 7,
        "mcp_load_mode": "discoverable",
    });
    let (status, patched) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        Some(patch.clone()),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["type"], "workspace_runtime_settings");
    assert_eq!(patched["overrides"], patch);
    assert_eq!(patched["values"]["thinking_content_enabled"], true);
    assert_eq!(patched["values"]["thinking_content_max_bytes"], 2048);
    assert_eq!(patched["values"]["web_timeout_seconds"], 7);
    assert_eq!(patched["values"]["mcp_load_mode"], "discoverable");
    assert_eq!(patched["defaults"], defaults);

    let (status, fetched) = send(
        router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched, patched);

    // Empty patch is an allowed no-op and does not add an audit record.
    let (status, unchanged) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unchanged}");
    assert_eq!(unchanged, patched);

    // null clears an override and falls back to the deployment default.
    let (status, cleared) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        Some(json!({"thinking_content_enabled": null})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");
    assert!(
        cleared["overrides"]
            .as_object()
            .is_some_and(|object| !object.contains_key("thinking_content_enabled")),
        "{cleared}"
    );
    assert_eq!(cleared["values"]["thinking_content_enabled"], false);
    assert_eq!(cleared["values"]["web_timeout_seconds"], 7);
    assert_eq!(cleared["overrides"]["web_timeout_seconds"], 7);

    for body in [
        json!({"unknown_key": 1}),
        json!({"thinking_content_enabled": "true"}),
        json!({"thinking_content_max_bytes": 1023}),
        json!({"thinking_content_max_bytes": 1_048_577}),
        json!({"thinking_content_max_bytes": "2048"}),
        json!({"harness_max_model_attempts": 0}),
        json!({"harness_max_model_attempts": 11}),
        json!({"harness_model_timeout_seconds": 0}),
        json!({"harness_model_timeout_seconds": 3601}),
        json!({"multiagent_max_concurrent_threads": 0}),
        json!({"multiagent_max_concurrent_threads": 26}),
        json!({"multiagent_max_threads_per_session": 0}),
        json!({"multiagent_max_threads_per_session": 1001}),
        json!({"mcp_discovery_timeout_seconds": 0}),
        json!({"mcp_discovery_timeout_seconds": 301}),
        json!({"mcp_max_list_pages": 0}),
        json!({"mcp_max_list_pages": 1025}),
        json!({"mcp_max_tools": 0}),
        json!({"mcp_max_tools": 65537}),
        json!({"mcp_max_cursor_bytes": 0}),
        json!({"mcp_max_cursor_bytes": 1048577}),
        json!({"mcp_max_tool_name_bytes": 0}),
        json!({"mcp_max_tool_name_bytes": 4097}),
        json!({"mcp_max_tool_schema_bytes": 0}),
        json!({"mcp_max_tool_schema_bytes": 16777217}),
        json!({"mcp_max_catalog_bytes": 0}),
        json!({"mcp_max_catalog_bytes": 33554433}),
        json!({"mcp_max_page_response_bytes": 0}),
        json!({"mcp_max_page_response_bytes": 67108865}),
        json!({"mcp_max_description_chars": 0}),
        json!({"mcp_max_description_chars": 65537}),
        json!({"mcp_load_mode": "eager"}),
        json!({"mcp_max_eager_tools": 0}),
        json!({"mcp_max_eager_tools": 1025}),
        json!({"mcp_max_eager_catalog_bytes": 0}),
        json!({"mcp_max_eager_catalog_bytes": 16777217}),
        json!({"web_timeout_seconds": 0}),
        json!({"web_timeout_seconds": 301}),
        json!({"web_fetch_max_bytes": 0}),
        json!({"web_fetch_max_bytes": 16777217}),
        json!({"web_fetch_max_redirects": 11}),
        json!({"web_fetch_max_redirects": -1}),
        json!({"web_fetch_max_bytes": 1.5}),
        // Cross-field: page response must be >= effective catalog bytes.
        json!({"mcp_max_catalog_bytes": 8_388_609}),
        json!([]),
        json!("not an object"),
    ] {
        let (status, rejected) = send(
            router,
            "PATCH",
            "/v1/runtide/runtime-settings",
            Auth::ApiKey(key),
            Some(body.clone()),
            &[],
        )
        .await;
        assert_error(
            status,
            StatusCode::BAD_REQUEST,
            &rejected,
            "invalid_request_error",
            "",
        );
    }

    // A subset patch cannot leave the merged cross-field constraint unsatisfied.
    let (status, both) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        Some(json!({
            "mcp_max_catalog_bytes": 9_000_000,
            "mcp_max_page_response_bytes": 9_000_000,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{both}");
    let (status, rejected_clear) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        Some(json!({"mcp_max_page_response_bytes": null})),
        &[],
    )
    .await;
    assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &rejected_clear,
        "invalid_request_error",
        "",
    );

    let audit = server
        .store
        .list_audit_log(&AuditQuery {
            workspace_id: server.workspace_id.clone(),
            action: Some("workspace.runtime_settings.update".to_owned()),
            resource_type: None,
            resource_id: None,
            actor: None,
            outcome: None,
            from: None,
            to: None,
            before_id: None,
            limit: 10,
        })
        .await
        .expect("audit query");
    // Three mutating patches: initial set, clear, and cross-field pair.
    assert_eq!(audit.len(), 3, "{audit:?}");
    assert!(audit.iter().all(|record| {
        record.actor.starts_with("api_key:")
            && record.resource_type.as_deref() == Some("workspace")
            && record.resource_id.as_deref() == Some(server.workspace_id.as_str())
            && record.outcome == "success"
    }));
}

#[tokio::test]
async fn runtime_settings_respects_deployment_defaults_and_workspace_isolation() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let workspace_a = context.workspace_id.clone();
    let key_a = context.admin_key.clone();
    let router = build_router(context.state_with_runtime_settings(|settings| {
        settings.thinking_content_enabled = true;
        settings.thinking_content_max_bytes = 2_048;
        settings.web_timeout_seconds = 12;
    }));

    let (status, initial) = send(
        &router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&key_a),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{initial}");
    assert_eq!(initial["values"]["thinking_content_enabled"], true);
    assert_eq!(initial["defaults"]["thinking_content_enabled"], true);
    assert_eq!(initial["defaults"]["thinking_content_max_bytes"], 2_048);
    assert_eq!(initial["defaults"]["web_timeout_seconds"], 12);
    assert_eq!(initial["overrides"], json!({}));

    let (status, overridden) = send(
        &router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&key_a),
        Some(json!({"thinking_content_enabled": false, "web_fetch_max_bytes": 4096})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{overridden}");
    assert_eq!(overridden["values"]["thinking_content_enabled"], false);
    assert_eq!(overridden["values"]["web_fetch_max_bytes"], 4096);

    let workspace_b = format!("ws_runtime_b_{}", uuid::Uuid::now_v7().simple());
    let (_, issued_b) = context
        .store
        .bootstrap_workspace(
            &workspace_b,
            &format!("key_runtime_b_{}", uuid::Uuid::now_v7().simple()),
            &workspace_b,
            true,
        )
        .await
        .expect("bootstrap workspace B");
    let key_b = issued_b.key;
    let (status, workspace_b_initial) = send(
        &router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&key_b),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{workspace_b_initial}");
    assert_eq!(
        workspace_b_initial["values"]["thinking_content_enabled"],
        true
    );
    assert_eq!(
        workspace_b_initial["values"]["web_fetch_max_bytes"],
        1_048_576
    );
    assert_eq!(workspace_b_initial["overrides"], json!({}));

    let (status, mismatch) = send(
        &router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&key_a),
        None,
        &[("anthropic-workspace-id", workspace_b.as_str())],
    )
    .await;
    assert_error(
        status,
        StatusCode::NOT_FOUND,
        &mismatch,
        "not_found_error",
        "workspace not found",
    );
    assert_ne!(workspace_a, workspace_b);
}

#[tokio::test]
async fn runtime_settings_enforces_scopes_credentials_and_beta_header() {
    let server = TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let admin_key = &server.admin_key;

    let (status, read_only) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read_only}");
    let read_key = read_only["key"].as_str().expect("read key").to_owned();
    let (status, read_body) = send(
        router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&read_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{read_body}");
    let (status, denied_write) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&read_key),
        Some(json!({"thinking_content_enabled": true})),
        &[],
    )
    .await;
    assert_error(
        status,
        StatusCode::FORBIDDEN,
        &denied_write,
        "permission_error",
        "",
    );

    let (status, write_key) = send(
        router,
        "POST",
        "/v1/runtide/admin/api_keys",
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read", "workspace_write"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{write_key}");
    let write_key = write_key["key"].as_str().expect("write key").to_owned();
    let (status, written) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(&write_key),
        Some(json!({"thinking_content_enabled": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{written}");
    assert_eq!(written["values"]["thinking_content_enabled"], true);

    let (status, missing_beta) = send_without_beta(
        router,
        "GET",
        "/v1/runtide/runtime-settings",
        admin_key,
        None,
    )
    .await;
    assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &missing_beta,
        "invalid_request_error",
        "anthropic-beta must include",
    );
    let (status, missing_beta) = send_without_beta(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        admin_key,
        Some(json!({})),
    )
    .await;
    assert_error(
        status,
        StatusCode::BAD_REQUEST,
        &missing_beta,
        "invalid_request_error",
        "anthropic-beta must include",
    );

    let env_id = create_environment(router, admin_key).await;
    let (status, env_key) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{env_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env_key}");
    let env_key = env_key["key"].as_str().expect("env key").to_owned();
    for (method, body) in [
        ("GET", None),
        ("PATCH", Some(json!({"thinking_content_enabled": true}))),
    ] {
        let (status, denied) = send(
            router,
            method,
            "/v1/runtide/runtime-settings",
            Auth::Bearer(&env_key),
            body,
            &[],
        )
        .await;
        assert_error(
            status,
            StatusCode::FORBIDDEN,
            &denied,
            "permission_error",
            "environment key cannot access this route",
        );
    }

    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(admin_key),
        Some(json!({"name": "runtime-agent", "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id");
    let (status, session) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(admin_key),
        Some(json!({
            "agent": agent_id,
            "environment_id": env_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "run"}],
            }],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let (status, claimed) = send(
        router,
        "GET",
        &format!("/v1/environments/{env_id}/work/poll"),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "runtime-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let session_token = crate::parse_secret_token(&claimed);
    for (method, body) in [
        ("GET", None),
        ("PATCH", Some(json!({"thinking_content_enabled": true}))),
    ] {
        let (status, denied) = send(
            router,
            method,
            "/v1/runtide/runtime-settings",
            Auth::Bearer(&session_token),
            body,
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
    }
}

#[tokio::test]
async fn runtime_settings_accepts_oidc_and_respects_role_permissions() {
    let context = TestContext::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let workspace_id = context.workspace_id.clone();
    let admin_key = context.admin_key.clone();
    let issuer = format!(
        "https://issuer-{}.runtime.test",
        uuid::Uuid::now_v7().simple()
    );
    let audience = "runtide-runtime";
    let (jwks_uri, _hits, jwks_task) = crate::start_jwks_server("runtime-key").await;
    let verifier = OidcVerifier::new(OidcConfig {
        issuer: issuer.clone(),
        audience: audience.to_owned(),
        jwks_uri,
        workspace_claim: "workspace_id".to_owned(),
        roles_claim: "roles".to_owned(),
        subject_claim: "sub".to_owned(),
    })
    .expect("oidc verifier");
    let router = build_router_with_oidc(context.state(), Arc::new(verifier));
    let now = OffsetDateTime::now_utc().unix_timestamp();
    let token = crate::sign_oidc_token(
        &json!({
            "iss": issuer.as_str(),
            "aud": audience,
            "sub": "runtime-subject",
            "workspace_id": workspace_id,
            "roles": ["developer"],
            "exp": now + 300,
            "nbf": now - 10,
        }),
        Some("runtime-key"),
    );
    create_human_member(
        &context.store,
        &workspace_id,
        &issuer,
        "runtime-subject",
        "Runtime Example",
        "viewer",
    )
    .await;

    let (status, fetched) = send(
        &router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["type"], "workspace_runtime_settings");
    let (status, denied) = send(
        &router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::Bearer(&token),
        Some(json!({"thinking_content_enabled": true})),
        &[],
    )
    .await;
    assert_error(
        status,
        StatusCode::FORBIDDEN,
        &denied,
        "permission_error",
        "",
    );

    let (status, principals) = send(
        &router,
        "GET",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(&admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{principals}");
    let principal_id = principals["data"]
        .as_array()
        .expect("principals")
        .iter()
        .find(|principal| principal["external_subject"] == "runtime-subject")
        .and_then(|principal| principal["id"].as_str())
        .expect("provisioned OIDC principal")
        .to_owned();
    let (status, granted) = send(
        &router,
        "POST",
        &format!("/v1/runtide/admin/principals/{principal_id}/roles"),
        Auth::ApiKey(&admin_key),
        Some(json!({"role": "developer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{granted}");
    let (status, updated) = send(
        &router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::Bearer(&token),
        Some(json!({"thinking_content_enabled": true})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["values"]["thinking_content_enabled"], true);
    assert_eq!(updated["overrides"]["thinking_content_enabled"], true);
    jwks_task.abort();
}

#[tokio::test]
async fn runtime_settings_recovers_from_invalid_stored_overrides() {
    let server = TestServer::connect(SetupOptions::new(false, 4 * 1024 * 1024)).await;
    let router = &server.router;
    let key = &server.admin_key;
    server
        .store
        .set_workspace_runtime_settings(
            &server.workspace_id,
            &json!({
                "thinking_content_enabled": true,
                "web_timeout_seconds": 0,
                "unknown_key": 1,
                "mcp_max_tools": null,
            }),
            "test",
        )
        .await
        .expect("seed invalid stored overrides");
    let (status, got) = send(
        router,
        "GET",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{got}");
    assert_eq!(got["values"]["thinking_content_enabled"], true);
    assert_eq!(
        got["values"]["web_timeout_seconds"],
        got["defaults"]["web_timeout_seconds"]
    );
    assert_eq!(got["overrides"], json!({"thinking_content_enabled": true}));
    let (status, patched) = send(
        router,
        "PATCH",
        "/v1/runtide/runtime-settings",
        Auth::ApiKey(key),
        Some(json!({"web_timeout_seconds": 5})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["values"]["web_timeout_seconds"], 5);
    assert_eq!(
        patched["overrides"],
        json!({"thinking_content_enabled": true, "web_timeout_seconds": 5})
    );
    let stored = server
        .store
        .get_workspace_runtime_settings(&server.workspace_id)
        .await
        .expect("stored overrides")
        .expect("stored row");
    assert_eq!(
        stored,
        json!({"thinking_content_enabled": true, "web_timeout_seconds": 5})
    );
}
