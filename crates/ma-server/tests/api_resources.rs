// SPDX-License-Identifier: Apache-2.0

//! End-to-end agent, environment, file, memory, skill, and vault resource tests against
//! Postgres. `MA_DATABASE_URL` is required; CI sets it.

#![allow(
    clippy::disallowed_methods,
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used
)]

#[path = "api_resources/blob_failure_contracts.rs"]
mod blob_failure_contracts;
mod common;
#[path = "api_resources/cross_workspace_writes.rs"]
mod cross_workspace_writes;
#[path = "api_resources/idempotency_contracts.rs"]
mod idempotency_contracts;
#[path = "api_resources/mcp_reference_validation.rs"]
mod mcp_reference_validation;
#[path = "api_resources/skills_source_contracts.rs"]
mod skills_source_contracts;
#[path = "api_resources/upload_rejection_contracts.rs"]
mod upload_rejection_contracts;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::{Auth, SetupOptions, TestServer};
use ma_api::MANAGED_AGENTS_BETA;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn setup() -> (Router, String, String) {
    let server = TestServer::connect(SetupOptions::new(true, 1024 * 1024)).await;
    (server.router, server.workspace_id, server.admin_key)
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

async fn raw_send(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    extra_headers: &[(&str, &str)],
) -> axum::response::Response {
    common::raw_send(router, method, uri, Auth::ApiKey(key), body, extra_headers).await
}

#[tokio::test]
async fn agents_crud_versioning_archive_and_isolation() {
    let (router, _workspace, key) = setup().await;
    let (other_router, _other_workspace, other_key) = setup().await;

    let (status, created) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "agent-one",
            "model": {"id": "claude-sonnet-4-6", "effort": "high"},
            "description": "initial",
            "system": "prompt",
            "tools": [
                {"type": "agent_toolset_20260401"},
                {"type": "mcp_toolset", "mcp_server_name": "mcp"}
            ],
            "mcp_servers": [{"type": "url", "name": "mcp", "url": "https://example.com"}],
            "skills": [{"type": "anthropic", "skill_id": "xlsx"}],
            "multiagent": {"type": "coordinator", "agents": [{"type": "self"}]},
            "metadata": {"team": "docs"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["type"], "agent");
    assert_eq!(created["version"], 1);
    assert_eq!(created["name"], "agent-one");
    assert_eq!(created["model"]["id"], "claude-sonnet-4-6");
    assert_eq!(created["model"]["effort"]["type"], "high");
    let agent_id = created["id"].as_str().expect("agent id").to_owned();

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["id"], agent_id);

    let (status, isolated) = send(
        &other_router,
        "GET",
        &format!("/v1/agents/{agent_id}"),
        &other_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{isolated}");

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({"version": 1, "name": "agent-renamed", "metadata": {"owner": "eng"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["version"], 2);
    assert_eq!(updated["name"], "agent-renamed");
    assert_eq!(updated["metadata"]["team"], "docs");
    assert_eq!(updated["metadata"]["owner"], "eng");

    let (status, cleared) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({
            "version": 2,
            "description": null,
            "system": null,
            "tools": null,
            "mcp_servers": null,
            "skills": null,
            "metadata": null,
            "multiagent": null,
            "model": {"id": "claude-sonnet-4-6", "effort": {"type": "low"}}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");
    assert_eq!(cleared["version"], 3);
    assert_eq!(cleared["description"], "");
    assert_eq!(cleared["system"], "");
    assert_eq!(cleared["tools"], json!([]));
    assert_eq!(cleared["mcp_servers"], json!([]));
    assert_eq!(cleared["skills"], json!([]));
    assert_eq!(cleared["metadata"], json!({}));
    assert!(cleared["multiagent"].is_null());
    assert_eq!(cleared["model"]["effort"]["type"], "low");

    let (status, stale) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({"version": 1, "name": "stale"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale}");

    let (status, versions) = send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}/versions"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert_eq!(versions["data"].as_array().expect("data").len(), 3);
    assert_eq!(versions["data"][0]["version"], 1);
    assert_eq!(versions["data"][1]["version"], 2);
    assert_eq!(versions["data"][2]["version"], 3);

    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string());

    let (status, listed) = send(&router, "GET", "/v1/agents", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 0);

    let (status, listed) = send(
        &router,
        "GET",
        "/v1/agents?include_archived=true",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
}

#[tokio::test]
async fn environments_crud_and_cloud_rejection() {
    let (router, _workspace, key) = setup().await;

    let (status, created) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({
            "name": "local",
            "config": {"type": "self_hosted"},
            "metadata": {"keep": "1", "drop": "2"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["config"]["type"], "self_hosted");
    let environment_id = created["id"].as_str().expect("id").to_owned();

    let (status, rejected) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "cloud", "config": {"type": "cloud"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    assert_eq!(rejected["error"]["type"], "invalid_request_error");

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/environments/{environment_id}"),
        &key,
        Some(json!({
            "description": "updated",
            "metadata": {"drop": "", "added": "3"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["description"], "updated");
    assert_eq!(updated["metadata"]["keep"], "1");
    assert_eq!(updated["metadata"]["added"], "3");
    assert_eq!(updated["metadata"]["drop"], "");

    let (status, patched) = send(
        &router,
        "POST",
        &format!("/v1/environments/{environment_id}"),
        &key,
        Some(json!({"metadata": {"keep": null}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert!(patched["metadata"].get("keep").is_none());
    assert_eq!(patched["metadata"]["added"], "3");

    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/environments/{environment_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string());

    let (status, listed) = send(
        &router,
        "GET",
        "/v1/environments?include_archived=true",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(listed["next_page"].is_null());

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/environments/{environment_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "environment_deleted");
}

#[tokio::test]
async fn remaining_resources_are_workspace_isolated() {
    let (router, _workspace, key) = setup().await;
    let (other_router, _other_workspace, other_key) = setup().await;

    let (_, environment) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "isolated-env"})),
    )
    .await;
    let environment_id = environment["id"].as_str().expect("env id").to_owned();

    let boundary = "isolationboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/files",
            &key,
            boundary,
            &[("file", Some("secret.txt"), "text/plain", b"secret")],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let file: Value = serde_json::from_slice(&bytes).expect("json");
    let file_id = file["id"].as_str().expect("file id").to_owned();

    let (_, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "isolated-memory"})),
    )
    .await;
    let store_id = store["id"].as_str().expect("store id").to_owned();
    let (_, memory) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/secret.md", "content": "secret"})),
    )
    .await;
    let memory_id = memory["id"].as_str().expect("memory id").to_owned();

    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            &key,
            "skillisolation",
            &[(
                "files",
                Some("iso-skill/SKILL.md"),
                "text/markdown",
                b"# Iso\n",
            )],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let skill: Value = serde_json::from_slice(&bytes).expect("json");
    let skill_id = skill["id"].as_str().expect("skill id").to_owned();

    let (_, vault) = send(
        &router,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "isolated-vault"})),
    )
    .await;
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (_, credential) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "display_name": "isolated-cred",
            "auth": {
                "type": "static_bearer",
                "token": "secret-token",
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        })),
    )
    .await;
    let credential_id = credential["id"].as_str().expect("credential id").to_owned();

    for (method, uri) in [
        ("GET", format!("/v1/environments/{environment_id}")),
        ("GET", format!("/v1/files/{file_id}")),
        ("GET", format!("/v1/files/{file_id}/content")),
        ("GET", format!("/v1/memory_stores/{store_id}")),
        (
            "GET",
            format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        ),
        ("GET", format!("/v1/skills/{skill_id}")),
        ("GET", format!("/v1/vaults/{vault_id}")),
        (
            "GET",
            format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        ),
    ] {
        let (status, body) = send(&other_router, method, &uri, &other_key, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {body}");
    }
    for uri in [
        "/v1/environments",
        "/v1/files",
        "/v1/memory_stores",
        "/v1/skills",
        "/v1/vaults",
    ] {
        let (status, listed) = send(&other_router, "GET", uri, &other_key, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {listed}");
        assert_eq!(listed["data"], json!([]), "{uri}: {listed}");
    }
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

#[tokio::test]
async fn files_upload_download_list_delete() {
    let (router, _workspace, key) = setup().await;
    let boundary = "runtideboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/files",
            &key,
            boundary,
            &[("file", Some("hello.txt"), "text/plain", b"hello world")],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let metadata: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(metadata["filename"], "hello.txt");
    assert_eq!(metadata["size_bytes"], 11);
    let file_id = metadata["id"].as_str().expect("id").to_owned();

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/files/{file_id}/content"))
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/plain");
    let content = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    assert_eq!(&content[..], b"hello world");

    let (status, listed) = send(&router, "GET", "/v1/files", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["has_more"], false);
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/files/{file_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "file_deleted");

    let (status, _missing) =
        send(&router, "GET", &format!("/v1/files/{file_id}"), &key, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn files_duplicate_blobs_and_before_id_pagination() {
    let (router, _workspace, key) = setup().await;
    let boundary = "dupboundary";
    let upload = |payload: &'static [u8]| {
        let router = router.clone();
        let key = key.clone();
        async move {
            let response = router
                .oneshot(multipart_request(
                    "/v1/files",
                    &key,
                    boundary,
                    &[("file", Some("dup.txt"), "text/plain", payload)],
                ))
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            let value: Value = serde_json::from_slice(&bytes).expect("json");
            value["id"].as_str().expect("id").to_owned()
        }
    };
    let first = upload(b"same content").await;
    let second = upload(b"same content").await;
    let third = upload(b"third").await;

    let (status, deleted) =
        send(&router, "DELETE", &format!("/v1/files/{first}"), &key, None).await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/files/{second}/content"))
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let content = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    assert_eq!(&content[..], b"same content");

    let (status, page) = send(
        &router,
        "GET",
        &format!("/v1/files?before_id={third}&limit=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["data"].as_array().expect("data").len(), 1);
    assert_eq!(page["data"][0]["id"], second);
}

#[tokio::test]
async fn memory_store_memory_versions_preconditions_and_redact() {
    let (router, _workspace, key) = setup().await;
    let (status, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "notes", "description": "memory"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let store_id = store["id"].as_str().expect("id").to_owned();

    let (status, memory) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/a.md", "content": "one"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let memory_id = memory["id"].as_str().expect("id").to_owned();
    let original_sha = memory["content_sha256"].as_str().expect("sha").to_owned();
    let first_version_id = memory["memory_version_id"]
        .as_str()
        .expect("version")
        .to_owned();

    let (status, failed) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        Some(json!({
            "content": "two",
            "precondition": {"type": "content_sha256", "content_sha256": "0".repeat(64)}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{failed}");
    assert_eq!(failed["error"]["type"], "memory_precondition_failed_error");

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        Some(json!({
            "content": "two",
            "precondition": {"type": "content_sha256", "content_sha256": original_sha}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["content"], "two");
    let second_version_id = updated["memory_version_id"]
        .as_str()
        .expect("version")
        .to_owned();
    assert_ne!(first_version_id, second_version_id);

    let (status, noop) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        Some(json!({"content": "two"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{noop}");
    assert_eq!(noop["memory_version_id"], second_version_id);

    let (status, other) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/b.md", "content": "blocking"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{other}");
    let (status, conflict) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        Some(json!({"path": "/notes/b.md"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["error"]["type"], "memory_path_conflict_error");

    let (status, versions) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions?memory_id={memory_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert_eq!(versions["data"].as_array().expect("data").len(), 2);

    let (status, redacted) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memory_versions/{first_version_id}/redact"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{redacted}");
    assert!(redacted["content"].is_null());
    assert!(redacted["path"].is_null());
    assert!(redacted["redacted_at"].is_string());

    for child_path in ["/notes/a.md/child.md", "/notes"] {
        let (status, conflict) = send(
            &router,
            "POST",
            &format!("/v1/memory_stores/{store_id}/memories"),
            &key,
            Some(json!({"path": child_path, "content": "conflict"})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
        assert_eq!(conflict["error"]["type"], "memory_path_conflict_error");
    }

    let current_sha = noop["content_sha256"].as_str().expect("sha").to_owned();
    let (status, malformed) = send(
        &router,
        "DELETE",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}?expected_content_sha256=short"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{malformed}");
    assert_eq!(malformed["error"]["type"], "invalid_request_error");
    let (status, unknown) = send(
        &router,
        "DELETE",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}?bogus=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unknown}");
    let (status, mismatch) = send(
        &router,
        "DELETE",
        &format!(
            "/v1/memory_stores/{store_id}/memories/{memory_id}?expected_content_sha256={}",
            "0".repeat(64)
        ),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{mismatch}");
    assert_eq!(
        mismatch["error"]["type"],
        "memory_precondition_failed_error"
    );
    let (status, still_there) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{still_there}");
    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!(
            "/v1/memory_stores/{store_id}/memories/{memory_id}?expected_content_sha256={current_sha}&beta=true"
        ),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "memory_deleted");
}

#[tokio::test]
async fn skills_create_versions_content_and_delete() {
    let (router, _workspace, key) = setup().await;
    let boundary = "skillboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            &key,
            boundary,
            &[
                (
                    "files",
                    Some("my-skill/SKILL.md"),
                    "text/markdown",
                    b"# Skill\n",
                ),
                ("files", Some("my-skill/notes.txt"), "text/plain", b"notes"),
                ("display_title", None, "text/plain", b"My Skill"),
            ],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let skill: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(skill["type"], "skill");
    assert_eq!(skill["latest_version"], "1");
    let skill_id = skill["id"].as_str().expect("id").to_owned();

    let response = router
        .clone()
        .oneshot(multipart_request(
            &format!("/v1/skills/{skill_id}/versions"),
            &key,
            boundary,
            &[(
                "files",
                Some("my-skill/SKILL.md"),
                "text/markdown",
                b"# Skill\n",
            )],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let version: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(version["version"], "2");

    let (status, versions) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert_eq!(versions["data"].as_array().expect("data").len(), 2);
    let (status, skills_beta) = send(&router, "GET", "/v1/skills?beta=true", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{skills_beta}");
    let (status, versions_beta) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions?beta=true"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions_beta}");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/skills/{skill_id}/versions/1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "skill_version_deleted");

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/skills/{skill_id}/versions/2/content"))
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    assert_eq!(&bytes[..2], b"PK");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/skills/{skill_id}/versions/2"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");

    let response = router
        .clone()
        .oneshot(multipart_request(
            &format!("/v1/skills/{skill_id}/versions"),
            &key,
            boundary,
            &[(
                "files",
                Some("my-skill/SKILL.md"),
                "text/markdown",
                b"# Skill v3\n",
            )],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let version: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(version["version"], "3");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/skills/{skill_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "skill_deleted");
}

#[tokio::test]
async fn vaults_credentials_encrypt_and_never_leak_secrets() {
    let (router, _workspace, key) = setup().await;
    let (status, vault) = send(
        &router,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "vault-one"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("id").to_owned();

    let secret = "super-secret-token-value";
    let (status, credential) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "display_name": "mcp docs",
            "auth": {
                "type": "static_bearer",
                "token": secret,
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    assert!(!credential.to_string().contains(secret));
    assert_eq!(credential["auth"]["type"], "static_bearer");
    assert!(credential["auth"].get("token").is_none());
    let credential_id = credential["id"].as_str().expect("id").to_owned();

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        &key,
        Some(json!({"auth": {"type": "static_bearer", "token": "rotated-token"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert!(!updated.to_string().contains("rotated-token"));

    let (status, validation) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{validation}");

    let (status, missing) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/vcrd_missing/mcp_oauth_validate"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "vault_credential_deleted");
}

#[tokio::test]
async fn idempotency_replays_and_rejects_payload_mismatch() {
    let (router, _workspace, key) = setup().await;
    let too_long = "k".repeat(256);
    let response = raw_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({"name": "rejected-overlong", "model": "claude-sonnet-4-6"})),
        &[("idempotency-key", too_long.as_str())],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = raw_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({"name": "rejected-charset", "model": "claude-sonnet-4-6"})),
        &[("idempotency-key", "bad key")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = json!({"name": "idempotent", "model": "claude-sonnet-4-6"});
    let response = raw_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(body.clone()),
        &[("idempotency-key", "agent-key-1")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let first: Value = serde_json::from_slice(&bytes).expect("json");

    let response = raw_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(body),
        &[("idempotency-key", "agent-key-1")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let replay: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(replay["id"], first["id"]);

    let response = raw_send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({"name": "different", "model": "claude-sonnet-4-6"})),
        &[("idempotency-key", "agent-key-1")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let (status, listed) = send(&router, "GET", "/v1/agents", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
}

#[tokio::test]
async fn memory_store_lifecycle_and_filters() {
    let (router, _workspace, key) = setup().await;
    let (status, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "lifecycle"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let store_id = store["id"].as_str().expect("id").to_owned();

    let (status, listed) = send(&router, "GET", "/v1/memory_stores", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}"),
        &key,
        Some(json!({"name": "lifecycle-renamed", "metadata": {"k": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["name"], "lifecycle-renamed");

    let (status, first) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/a.md", "content": "alpha"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let memory_id = first["id"].as_str().expect("id").to_owned();
    let (status, _second) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/b.md", "content": "beta"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, filtered) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories?path_prefix=/notes/"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["data"].as_array().expect("data").len(), 2);

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["content"], "alpha");

    let (status, renamed) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        Some(json!({"path": "/other/a.md"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{renamed}");
    assert_eq!(renamed["path"], "/other/a.md");
    let renamed_version = renamed["memory_version_id"]
        .as_str()
        .expect("version")
        .to_owned();

    let (status, version) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions/{renamed_version}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version}");
    assert_eq!(version["operation"], "modified");

    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string());

    let (status, rejects_new) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/c.md", "content": "nope"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejects_new}");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/memory_stores/{store_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "memory_store_deleted");
}

#[tokio::test]
async fn vault_lifecycle_and_credential_auth_types() {
    let (router, _workspace, key) = setup().await;
    let (status, vault) = send(
        &router,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "lifecycle-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("id").to_owned();

    let (status, listed) = send(&router, "GET", "/v1/vaults", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}"),
        &key,
        Some(json!({"display_name": "renamed-vault", "metadata": {"env": "dev"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["display_name"], "renamed-vault");

    let secret_value = "env-secret-value";
    let (status, env_credential) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "auth": {
                "type": "environment_variable",
                "secret_name": "API_TOKEN",
                "secret_value": secret_value,
                "networking": {"type": "unrestricted"}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env_credential}");
    assert!(!env_credential.to_string().contains(secret_value));
    assert_eq!(env_credential["auth"]["secret_name"], "API_TOKEN");
    let env_credential_id = env_credential["id"].as_str().expect("id").to_owned();

    let (status, updated_env) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{env_credential_id}"),
        &key,
        Some(json!({
            "auth": {
                "type": "environment_variable",
                "secret_name": "API_TOKEN",
                "secret_value": "rotated-env-secret",
                "networking": {"type": "unrestricted"},
                "injection_location": {"header": false, "body": true}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_env}");
    assert_eq!(updated_env["auth"]["injection_location"]["header"], false);
    assert!(!updated_env.to_string().contains("rotated-env-secret"));

    let (status, immutable) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{env_credential_id}"),
        &key,
        Some(json!({
            "auth": {"type": "environment_variable", "secret_name": "OTHER"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{immutable}");

    let (status, oauth) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "access_token": "oauth-access",
                "mcp_server_url": "http://127.0.0.1:1/mcp",
                "expires_at": "2030-01-01T00:00:00.000Z",
                "refresh": {
                    "refresh_token": "oauth-refresh",
                    "token_endpoint": "http://127.0.0.1:1/token",
                    "client_id": "client",
                    "scope": "read",
                    "resource": "https://mcp.example.com/mcp",
                    "token_endpoint_auth": {
                        "type": "client_secret_post",
                        "client_secret": "client-secret"
                    }
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{oauth}");
    assert!(!oauth.to_string().contains("oauth-access"));
    assert!(!oauth.to_string().contains("oauth-refresh"));
    assert!(!oauth.to_string().contains("client-secret"));
    assert_eq!(
        oauth["auth"]["refresh"]["token_endpoint"],
        "http://127.0.0.1:1/token"
    );
    assert_eq!(oauth["auth"]["refresh"]["client_id"], "client");
    assert_eq!(oauth["auth"]["refresh"]["scope"], "read");
    assert_eq!(
        oauth["auth"]["refresh"]["token_endpoint_auth"]["type"],
        "client_secret_post"
    );
    assert!(oauth["auth"]["refresh"].get("refresh_token").is_none());
    assert!(
        oauth["auth"]["refresh"]["token_endpoint_auth"]
            .get("client_secret")
            .is_none()
    );
    let oauth_id = oauth["id"].as_str().expect("id").to_owned();

    let (status, incomplete_refresh) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "access_token": "oauth-access",
                "mcp_server_url": "https://mcp.example.com/mcp",
                "refresh": {"token_endpoint": "https://auth.example.com/token", "client_id": "client"}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{incomplete_refresh}");
    let (status, missing_secret) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "access_token": "oauth-access",
                "mcp_server_url": "https://mcp.example.com/mcp",
                "refresh": {
                    "refresh_token": "r",
                    "token_endpoint": "https://auth.example.com/token",
                    "client_id": "client",
                    "token_endpoint_auth": {"type": "client_secret_basic"}
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{missing_secret}");
    let (status, bad_expiry) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "access_token": "oauth-access",
                "mcp_server_url": "https://mcp.example.com/mcp",
                "expires_at": "tomorrow",
                "refresh": {
                    "refresh_token": "r",
                    "token_endpoint": "https://auth.example.com/token",
                    "client_id": "client",
                    "token_endpoint_auth": {"type": "none"}
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_expiry}");

    let (status, validation) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}/mcp_oauth_validate"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{validation}");
    assert_eq!(validation["has_refresh_token"], true);

    let (status, merged_refresh) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "refresh": {"scope": "read", "client_id": "client-2"}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{merged_refresh}");
    let (status, partial_null) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "refresh": {
                    "scope": null,
                    "token_endpoint_auth": {"type": "none", "client_secret": null}
                }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{partial_null}");
    let (status, dropped_required) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "refresh": {"refresh_token": null}
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{dropped_required}");
    let (status, bad_expiry_update) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}"),
        &key,
        Some(json!({
            "auth": {"type": "mcp_oauth", "expires_at": "not-a-timestamp"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_expiry_update}");

    let (status, updated_oauth) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}"),
        &key,
        Some(json!({
            "auth": {
                "type": "mcp_oauth",
                "access_token": "oauth-access-2",
                "expires_at": null,
                "refresh": null
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_oauth}");
    assert!(updated_oauth["auth"].get("expires_at").is_none());

    let (status, credentials) = send(
        &router,
        "GET",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credentials}");
    assert_eq!(credentials["data"].as_array().expect("data").len(), 2);

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/vaults/{vault_id}/credentials/{env_credential_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");

    let (status, archived) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{env_credential_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    assert!(archived["archived_at"].is_string());

    let (status, archived_vault) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived_vault}");

    let (status, rejected) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{oauth_id}"),
        &key,
        Some(json!({"display_name": "should-fail"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");

    let (status, deleted) = send(
        &router,
        "DELETE",
        &format!("/v1/vaults/{vault_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "vault_deleted");
}

#[tokio::test]
async fn skills_list_and_fetch_metadata() {
    let (router, _workspace, key) = setup().await;
    let boundary = "skilllistboundary";
    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            &key,
            boundary,
            &[(
                "files",
                Some("listed/SKILL.md"),
                "text/markdown",
                b"# Listed\n",
            )],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let skill: Value = serde_json::from_slice(&bytes).expect("json");
    let skill_id = skill["id"].as_str().expect("id").to_owned();
    let (status, listed) = send(&router, "GET", "/v1/skills?source=custom", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["has_more"], false);
    assert_eq!(listed["data"].as_array().expect("data").len(), 1);
    let (status, anthropic) = send(&router, "GET", "/v1/skills?source=anthropic", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{anthropic}");
    assert_eq!(anthropic["data"], json!([]), "{anthropic}");

    let (status, fetched) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");

    let (status, version) = send(
        &router,
        "GET",
        &format!("/v1/skills/{skill_id}/versions/1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version}");
    assert_eq!(version["version"], "1");
    assert_eq!(version["name"], "listed");
}

#[tokio::test]
async fn headers_auth_and_workspace_selection_errors() {
    let (router, workspace_id, key) = setup().await;

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/agents")
                .header("x-api-key", &key)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/agents")
                .header("x-api-key", "ma_key_wrong")
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/agents")
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .header("anthropic-workspace-id", "ws_unknown")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/agents")
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .header("anthropic-version", "1999-01-01")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/agents")
                .header("x-api-key", &key)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .header("anthropic-workspace-id", &workspace_id)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn memory_views_project_basic_and_full() {
    let (router, _workspace, key) = setup().await;
    let (status, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "views"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let store_id = store["id"].as_str().expect("id").to_owned();

    let (status, created) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories?view=basic"),
        &key,
        Some(json!({"path": "/views/a.md", "content": "alpha"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert!(created["content"].is_null());
    assert_eq!(created["content_size_bytes"], 5);
    assert!(created["content_sha256"].is_string());
    let memory_id = created["id"].as_str().expect("id").to_owned();
    let version_id = created["memory_version_id"]
        .as_str()
        .expect("version")
        .to_owned();

    let (status, full) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{full}");
    assert_eq!(full["content"], "alpha");
    let (status, basic) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}?view=basic"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{basic}");
    assert!(basic["content"].is_null());
    assert_eq!(basic["content_sha256"], created["content_sha256"]);
    let (status, invalid) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}?view=terse"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");

    let (status, updated) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}?view=basic"),
        &key,
        Some(json!({"content": "beta"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert!(updated["content"].is_null());
    assert_eq!(updated["content_size_bytes"], 4);
    let (status, updated_full) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories/{memory_id}?view=full"),
        &key,
        Some(json!({"content": "beta"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_full}");
    assert_eq!(updated_full["content"], "beta");

    let (status, version) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions/{version_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version}");
    assert_eq!(version["content"], "alpha");
    let (status, version_basic) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions/{version_id}?view=basic"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version_basic}");
    assert!(version_basic["content"].is_null());
    assert_eq!(version_basic["content_sha256"], version["content_sha256"]);

    let (status, listed) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories?view=basic"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(listed["data"][0]["content"].is_null());
    let (status, versions) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions?view=basic"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert!(versions["data"][0]["content"].is_null());
}

#[tokio::test]
async fn metadata_bags_are_bounded_on_create_update_and_merge() {
    let (router, _workspace, key) = setup().await;
    let mut sixteen = serde_json::Map::new();
    for index in 0..16 {
        sixteen.insert(format!("k{index}"), json!("v"));
    }
    let sixteen_value = Value::Object(sixteen.clone());

    let (status, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "bounded", "metadata": sixteen_value})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let store_id = store["id"].as_str().expect("id").to_owned();
    let (status, overflow) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}"),
        &key,
        Some(json!({"metadata": {"extra": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{overflow}");
    let (status, replaced) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}"),
        &key,
        Some(json!({"metadata": {"k0": null, "extra": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{replaced}");
    assert_eq!(
        replaced["metadata"].as_object().expect("metadata").len(),
        16
    );
    let (status, bad_description) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "long", "description": "x".repeat(1025)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_description}");

    let (status, environment) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "bounded-env", "metadata": sixteen_value})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"].as_str().expect("id").to_owned();
    let (status, overflow) = send(
        &router,
        "POST",
        &format!("/v1/environments/{environment_id}"),
        &key,
        Some(json!({"metadata": {"extra": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{overflow}");

    let (status, vault) = send(
        &router,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "bounded-vault", "metadata": sixteen_value})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("id").to_owned();
    let (status, overflow) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}"),
        &key,
        Some(json!({"metadata": {"extra": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{overflow}");

    let (status, invalid_credential) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "display_name": "x".repeat(256),
            "auth": {"type": "static_bearer", "token": "t", "mcp_server_url": "https://example.com"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid_credential}");
    let (status, credential) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &key,
        Some(json!({
            "auth": {"type": "static_bearer", "token": "t", "mcp_server_url": "https://example.com"},
            "metadata": sixteen_value
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let credential_id = credential["id"].as_str().expect("id").to_owned();
    let (status, overflow) = send(
        &router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials/{credential_id}"),
        &key,
        Some(json!({"metadata": {"extra": "v"}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{overflow}");

    let (status, long_agent) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "long",
            "model": "claude-sonnet-4-6",
            "description": "x".repeat(2049)
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{long_agent}");
    let (status, unreferenced) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "mcp",
            "model": "claude-sonnet-4-6",
            "mcp_servers": [{"type": "url", "name": "solo", "url": "https://example.com"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{unreferenced}");
}

#[tokio::test]
async fn control_plane_filters_versions_lengths_and_paths() {
    let (router, _workspace, key) = setup().await;

    let (status, environment) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "null-config", "config": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    assert_eq!(environment["config"]["type"], "self_hosted");
    let environment_id = environment["id"].as_str().expect("env id").to_owned();

    let unicode_env_name = "é".repeat(256);
    let (status, env_ok) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": unicode_env_name})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{env_ok}");
    let (status, env_long) = send(
        &router,
        "POST",
        "/v1/environments",
        &key,
        Some(json!({"name": "é".repeat(257)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{env_long}");

    let (status, agent) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({
            "name": "é".repeat(256),
            "model": {"id": "claude-sonnet-4-6", "effort": null, "speed": null}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    assert!(agent["model"].get("effort").is_none());
    assert!(agent["model"].get("speed").is_none());
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();
    let (status, agent_long) = send(
        &router,
        "POST",
        "/v1/agents",
        &key,
        Some(json!({"name": "é".repeat(257), "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{agent_long}");

    let (status, updated_agent) = send(
        &router,
        "POST",
        &format!("/v1/agents/{agent_id}"),
        &key,
        Some(json!({"name": "renamed"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated_agent}");
    let (status, version_one) = send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}?version=1"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{version_one}");
    assert_eq!(version_one["version"], 1);
    assert_eq!(version_one["name"], "é".repeat(256));
    let (status, missing_version) = send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}?version=99"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing_version}");
    let (status, zero_version) = send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}?version=0"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{zero_version}");
    let (status, beta_agent) = send(
        &router,
        "GET",
        &format!("/v1/agents/{agent_id}?beta=true"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{beta_agent}");

    for uri in [
        "/v1/agents?beta=true",
        "/v1/environments?beta=true",
        "/v1/memory_stores?beta=true",
        "/v1/vaults?beta=true",
        "/v1/files?beta=true",
    ] {
        let (status, listed) = send(&router, "GET", uri, &key, None).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {listed}");
    }

    let window = "created_at[gte]=2000-01-01T00:00:00Z&created_at[lte]=2999-01-01T00:00:00Z";
    let (status, filtered_agents) =
        send(&router, "GET", &format!("/v1/agents?{window}"), &key, None).await;
    assert_eq!(status, StatusCode::OK, "{filtered_agents}");
    assert_eq!(filtered_agents["data"].as_array().expect("data").len(), 1);
    let (status, future_agents) = send(
        &router,
        "GET",
        "/v1/agents?created_at[gte]=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future_agents}");
    assert_eq!(future_agents["data"], json!([]));
    let (status, invalid_agent_filter) = send(
        &router,
        "GET",
        "/v1/agents?created_at[lte]=not-a-timestamp",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid_agent_filter}");

    let mut valid_metadata = serde_json::Map::new();
    valid_metadata.insert("k".repeat(64), json!("é".repeat(512)));
    let (status, store) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "filtered", "metadata": Value::Object(valid_metadata)})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store}");
    let store_id = store["id"].as_str().expect("store id").to_owned();
    let mut bad_key = serde_json::Map::new();
    bad_key.insert("k".repeat(65), json!("v"));
    let (status, too_long_key) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "bad-key", "metadata": Value::Object(bad_key)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{too_long_key}");
    let mut bad_value = serde_json::Map::new();
    bad_value.insert("k".to_owned(), json!("é".repeat(513)));
    let (status, too_long_value) = send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "bad-value", "metadata": Value::Object(bad_value)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{too_long_value}");

    let (status, filtered_stores) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores?{window}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered_stores}");
    assert_eq!(filtered_stores["data"].as_array().expect("data").len(), 1);
    let (status, future_stores) = send(
        &router,
        "GET",
        "/v1/memory_stores?created_at[gte]=2999-01-01T00:00:00Z",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future_stores}");
    assert_eq!(future_stores["data"], json!([]));
    let (status, invalid_store_filter) = send(
        &router,
        "GET",
        "/v1/memory_stores?created_at[gte]=nope",
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid_store_filter}");

    let (status, memory) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/\u{200b}a.md", "content": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{memory}");
    let (status, decomposed) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/e\u{301}.md", "content": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{decomposed}");
    let (status, nfc_memory) = send(
        &router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &key,
        Some(json!({"path": "/notes/é.md", "content": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{nfc_memory}");

    for bad_prefix in ["/notes", "/notes//", "//"] {
        let (status, bad) = send(
            &router,
            "GET",
            &format!("/v1/memory_stores/{store_id}/memories?path_prefix={bad_prefix}"),
            &key,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad_prefix}: {bad}");
    }
    let (status, prefixed) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories?path_prefix=/notes/"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prefixed}");
    assert_eq!(prefixed["data"].as_array().expect("data").len(), 1);
    let (status, root_prefix) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memories?path_prefix=/"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{root_prefix}");

    let (status, filtered_versions) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions?{window}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered_versions}");
    assert_eq!(filtered_versions["data"].as_array().expect("data").len(), 1);
    let (status, future_versions) = send(
        &router,
        "GET",
        &format!(
            "/v1/memory_stores/{store_id}/memory_versions?created_at[gte]=2999-01-01T00:00:00Z"
        ),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{future_versions}");
    assert_eq!(future_versions["data"], json!([]));
    let (status, invalid_version_filter) = send(
        &router,
        "GET",
        &format!("/v1/memory_stores/{store_id}/memory_versions?created_at[lte]=bad"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid_version_filter}");

    let upload = |payload: &'static [u8]| {
        let router = router.clone();
        let key = key.clone();
        async move {
            let response = router
                .oneshot(multipart_request(
                    "/v1/files",
                    &key,
                    "auditboundary",
                    &[("file", Some("audit.txt"), "text/plain", payload)],
                ))
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .expect("body");
            let value: Value = serde_json::from_slice(&bytes).expect("json");
            value["id"].as_str().expect("id").to_owned()
        }
    };
    let first_file = upload(b"first").await;
    let second_file = upload(b"second").await;
    for uri in ["/v1/files?limit=0", "/v1/files?limit=1001"] {
        let (status, rejected) = send(&router, "GET", uri, &key, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {rejected}");
    }
    let (status, max_limit) = send(&router, "GET", "/v1/files?limit=1000", &key, None).await;
    assert_eq!(status, StatusCode::OK, "{max_limit}");

    let mut session_metadata = serde_json::Map::new();
    session_metadata.insert("k".repeat(64), json!("é".repeat(512)));
    let (status, session) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "title": "é".repeat(500),
            "metadata": Value::Object(session_metadata),
            "resources": [{"type": "file", "file_id": first_file}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, scoped_files) = send(
        &router,
        "GET",
        &format!("/v1/files?scope_id={session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{scoped_files}");
    let scoped = scoped_files["data"].as_array().expect("data");
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0]["id"], first_file);
    assert_ne!(first_file, second_file);

    let (status, long_title) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "title": "é".repeat(501)
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{long_title}");
    let mut long_session_key = serde_json::Map::new();
    long_session_key.insert("k".repeat(65), json!("v"));
    let (status, long_key) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "metadata": Value::Object(long_session_key)
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{long_key}");
    let mut long_session_value = serde_json::Map::new();
    long_session_value.insert("k".to_owned(), json!("é".repeat(513)));
    let (status, long_value) = send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "metadata": Value::Object(long_session_value)
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{long_value}");
}
