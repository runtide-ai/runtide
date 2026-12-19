// SPDX-License-Identifier: Apache-2.0

//! Resource policy regression tests for mount validation and GitHub URL policy.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

mod common;

#[path = "resource_policy/referenced_delete_semantics.rs"]
mod referenced_delete_semantics;

use axum::Router;
use axum::http::StatusCode;
use common::{Auth, SetupOptions, TestServer};
use serde_json::{Value, json};

async fn setup() -> TestServer {
    TestServer::connect(SetupOptions::new(false, 4 * 1024 * 1024)).await
}

async fn send(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    common::send(router, method, uri, Auth::ApiKey(key), body, &[]).await
}

async fn create_agent_and_environment(router: &Router, key: &str) -> (String, String) {
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        key,
        Some(json!({"name": "resource-agent", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        key,
        Some(json!({"name": "resource-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    (
        agent["id"].as_str().expect("agent id").to_owned(),
        environment["id"].as_str().expect("env id").to_owned(),
    )
}

async fn create_memory_store(router: &Router, key: &str, name: &str) -> String {
    let (status, store) = send(
        router,
        "POST",
        "/v1/memory_stores",
        key,
        Some(json!({"name": name})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    store["id"].as_str().expect("store id").to_owned()
}

#[tokio::test]
async fn resource_mounts_overlap_and_memory_paths_are_unique() {
    let server = setup().await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&server.router, &server.admin_key).await;
    let first_store = create_memory_store(&server.router, &server.admin_key, "Notes").await;
    let second_store = create_memory_store(&server.router, &server.admin_key, "Notes").await;

    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        &server.admin_key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": [
                {"type": "memory_store", "memory_store_id": first_store},
                {"type": "memory_store", "memory_store_id": second_store}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let resources = session["resources"].as_array().expect("resources");
    let paths: Vec<&str> = resources
        .iter()
        .filter(|resource| resource["type"] == "memory_store")
        .filter_map(|resource| resource["mount_path"].as_str())
        .collect();
    assert_eq!(paths.len(), 2, "{session}");
    assert_ne!(paths[0], paths[1], "{session}");
    assert_eq!(paths[0], "/mnt/memory/notes");

    let (status, _) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &server.admin_key,
        Some(json!({"type": "memory_store", "memory_store_id": first_store})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, github) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &server.admin_key,
        Some(json!({
            "type": "github_repository",
            "url": "https://github.com/example/repo.git",
            "authorization_token": "ghp_secret",
            "mount_path": "/workspace/repo"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{github}");

    for overlapping in ["/workspace/repo", "/workspace/repo/sub"] {
        let (status, body) = send(
            &server.router,
            "POST",
            &format!("/v1/sessions/{session_id}/resources"),
            &server.admin_key,
            Some(json!({
                "type": "github_repository",
                "url": "https://github.com/example/other.git",
                "authorization_token": "ghp_secret",
                "mount_path": overlapping
            })),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{overlapping}: {body}");
    }
    for invalid_mount in [
        "/",
        "/workspace/repo/",
        "/workspace//repo",
        "/workspace/./repo",
    ] {
        let (status, body) = send(
            &server.router,
            "POST",
            &format!("/v1/sessions/{session_id}/resources"),
            &server.admin_key,
            Some(json!({
                "type": "github_repository",
                "url": "https://github.com/example/other.git",
                "authorization_token": "ghp_secret",
                "mount_path": invalid_mount
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid_mount}: {body}");
    }
    for (index, (checkout, allowed)) in [
        (json!({"type": "branch", "name": "-evil"}), false),
        (json!({"type": "branch", "name": "feature/ok"}), true),
        (json!({"type": "commit", "sha": "ABCDEF1"}), false),
        (json!({"type": "commit", "sha": "abcdef1"}), true),
    ]
    .into_iter()
    .enumerate()
    {
        let (status, body) = send(
            &server.router,
            "POST",
            &format!("/v1/sessions/{session_id}/resources"),
            &server.admin_key,
            Some(json!({
                "type": "github_repository",
                "url": format!("https://github.com/example/checkout-{index}.git"),
                "authorization_token": "ghp_secret",
                "mount_path": format!("/workspace/checkout-{index}"),
                "checkout": checkout
            })),
        )
        .await;
        if allowed {
            assert_eq!(status, StatusCode::OK, "{body}");
        } else {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        }
    }
    let (status, added) = send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &server.admin_key,
        Some(json!({
            "type": "github_repository",
            "url": "https://github.com/example/other.git",
            "authorization_token": "ghp_secret",
            "mount_path": "/workspace/other"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{added}");
}

#[tokio::test]
async fn github_resources_require_https_urls_without_credentials_or_fragments() {
    let server = setup().await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&server.router, &server.admin_key).await;
    for url in [
        "http://github.com/example/repo.git",
        "ssh://git@github.com/example/repo.git",
        "git://github.com/example/repo.git",
        "git@github.com:example/repo.git",
        "https://user:token@github.com/example/repo.git",
        "https://github.com/example/repo.git#main",
        "not-a-url",
    ] {
        let (status, body) = send(
            &server.router,
            "POST",
            "/v1/sessions",
            &server.admin_key,
            Some(json!({
                "agent": agent_id,
                "environment_id": environment_id,
                "resources": [{
                    "type": "github_repository",
                    "url": url,
                    "authorization_token": "ghp_secret"
                }]
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{url}: {body}");
    }
    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        &server.admin_key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": [{
                "type": "github_repository",
                "url": "https://github.com/example/repo.git",
                "authorization_token": "ghp_secret"
            }]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert!(!session.to_string().contains("ghp_secret"));
}

#[tokio::test]
async fn memory_paths_are_case_insensitively_unique_and_referenced_environment_delete_conflicts() {
    let server = setup().await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&server.router, &server.admin_key).await;
    let store_id = create_memory_store(&server.router, &server.admin_key, "CaseNotes").await;
    let (status, created) = send(
        &server.router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &server.admin_key,
        Some(json!({"path": "/Notes.md", "content": "first"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let (status, conflict) = send(
        &server.router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &server.admin_key,
        Some(json!({"path": "/notes.md", "content": "second"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(
        conflict["error"]["type"], "memory_path_conflict_error",
        "{conflict}"
    );

    let (status, session) = send(
        &server.router,
        "POST",
        "/v1/sessions",
        &server.admin_key,
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let (status, deleted) = send(
        &server.router,
        "DELETE",
        &format!("/v1/environments/{environment_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{deleted}");
}
