// SPDX-License-Identifier: Apache-2.0

//! Referenced-resource deletion semantics: deleting a resource that a session
//! (or another resource) refers to must never cascade session history. Mounted
//! file and memory-store references are cleared, the mount row itself remains so
//! hydration can report the missing mount, and credential stores stay addressable
//! by the session that named them.

use super::*;
use axum::body::Body;
use axum::http::Request;
use tower::ServiceExt;

/// Builds a `multipart/form-data` upload for the file routes.
fn file_request(uri: &str, key: &str, filename: &str, bytes: &[u8]) -> Request<Body> {
    multipart_request(
        uri,
        key,
        &mut [("file", Some(filename), "text/plain", bytes)],
    )
}

/// Builds a `multipart/form-data` request with the given file parts.
fn multipart_request(
    uri: &str,
    key: &str,
    parts: &mut [(&str, Option<&str>, &str, &[u8])],
) -> Request<Body> {
    let boundary = "referenceddeleteboundary";
    let mut body = String::new();
    for (name, filename, content_type, bytes) in parts.iter() {
        body.push_str(&format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\""
        ));
        if let Some(filename) = filename {
            body.push_str(&format!("; filename=\"{filename}\""));
        }
        body.push_str(&format!(
            "\r\nContent-Type: {content_type}\r\n\r\n{}\r\n",
            String::from_utf8_lossy(bytes)
        ));
    }
    body.push_str(&format!("--{boundary}--\r\n"));
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("x-api-key", key)
        .header("anthropic-beta", ma_api::MANAGED_AGENTS_BETA)
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("request")
}

async fn upload_file(server: &TestServer, filename: &str, bytes: &[u8]) -> String {
    let response = server
        .router
        .clone()
        .oneshot(file_request(
            "/v1/files",
            &server.admin_key,
            filename,
            bytes,
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let file: Value = serde_json::from_slice(&bytes).expect("json");
    file["id"].as_str().expect("file id").to_owned()
}

/// Credential writes need a workspace-admin credential, unlike the rest of this
/// suite's default key.
async fn setup_admin() -> TestServer {
    TestServer::connect(SetupOptions::new(true, 4 * 1024 * 1024)).await
}

async fn create_session(server: &TestServer, body: Value) -> Value {
    let (status, session) = key_send(
        &server.router,
        "POST",
        "/v1/sessions",
        &server.admin_key,
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    session
}

async fn list_resources(server: &TestServer, session_id: &str) -> Vec<Value> {
    let (status, listed) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    listed["data"].as_array().expect("data").to_vec()
}

async fn count(store: &ma_store::Store, table: &str, workspace_id: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {table} WHERE workspace_id = $1"
    ))
    .bind(workspace_id)
    .fetch_one(store.pool())
    .await
    .unwrap_or_else(|error| panic!("count {table}: {error}"))
}

#[tokio::test]
async fn deleting_a_mounted_memory_store_clears_the_reference_but_keeps_the_mount() {
    let server = setup().await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&server.router, &server.admin_key).await;
    let store_id = create_memory_store(&server.router, &server.admin_key, "cascade-store").await;
    let (status, memory) = key_send(
        &server.router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        &server.admin_key,
        Some(json!({"path": "/note.md", "content": "content"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let session = create_session(
        &server,
        json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": [{"type": "memory_store", "memory_store_id": store_id}]
        }),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    assert_eq!(session["resources"].as_array().expect("resources").len(), 1);

    let (status, deleted) = key_send(
        &server.router,
        "DELETE",
        &format!("/v1/memory_stores/{store_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "memory_store_deleted", "{deleted}");

    // The store and its memories are gone.
    let (status, gone) = key_send(
        &server.router,
        "GET",
        &format!("/v1/memory_stores/{store_id}"),
        &server.admin_key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &gone,
        "not_found_error",
        "resource not found",
    );
    assert_eq!(
        count(&server.store, "memories", &server.workspace_id).await,
        0,
        "memories cascade with their store"
    );
    assert_eq!(
        count(&server.store, "memory_versions", &server.workspace_id).await,
        0,
        "memory versions cascade with their store"
    );

    // The session keeps its history and the mount row, with a cleared reference.
    let resources = list_resources(&server, &session_id).await;
    assert_eq!(
        resources.len(),
        1,
        "the mount row must survive: {resources:?}"
    );
    assert_eq!(resources[0]["type"], "memory_store", "{resources:?}");
    assert_eq!(
        resources[0]["memory_store_id"],
        Value::Null,
        "the dangling reference must be cleared: {resources:?}"
    );
    assert!(
        resources[0]["mount_path"]
            .as_str()
            .is_some_and(|path| !path.is_empty()),
        "the mount path must remain reported: {resources:?}"
    );
    let (status, session) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["status"], "idle", "{session}");
}

#[tokio::test]
async fn deleting_a_mounted_file_loses_the_content_but_keeps_the_mount() {
    let server = setup().await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&server.router, &server.admin_key).await;
    let file_id = upload_file(&server, "mounted.txt", b"mounted bytes").await;
    let session = create_session(
        &server,
        json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": [{"type": "file", "file_id": file_id, "mount_path": "/workspace/mounted.txt"}]
        }),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let resources = list_resources(&server, &session_id).await;
    assert_eq!(resources[0]["file_id"], file_id, "{resources:?}");

    let (status, deleted) = key_send(
        &server.router,
        "DELETE",
        &format!("/v1/files/{file_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "file_deleted", "{deleted}");

    for uri in [
        format!("/v1/files/{file_id}"),
        format!("/v1/files/{file_id}/content"),
    ] {
        let (status, body) = key_send(&server.router, "GET", &uri, &server.admin_key, None).await;
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &body,
            "not_found_error",
            "not found",
        );
    }

    let resources = list_resources(&server, &session_id).await;
    assert_eq!(
        resources.len(),
        1,
        "the mount row must survive: {resources:?}"
    );
    assert_eq!(resources[0]["type"], "file", "{resources:?}");
    assert_eq!(resources[0]["file_id"], Value::Null, "{resources:?}");
    assert_eq!(
        resources[0]["mount_path"], "/workspace/mounted.txt",
        "{resources:?}"
    );
    assert_eq!(count(&server.store, "files", &server.workspace_id).await, 0);

    // The mount can be replaced through the documented delete/add cycle.
    let resource_id = resources[0]["id"].as_str().expect("resource id").to_owned();
    let (status, unmounted) = key_send(
        &server.router,
        "DELETE",
        &format!("/v1/sessions/{session_id}/resources/{resource_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unmounted}");
    assert!(list_resources(&server, &session_id).await.is_empty());
}

#[tokio::test]
async fn deleting_a_referenced_vault_never_cascades_session_history() {
    let server = setup_admin().await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&server.router, &server.admin_key).await;
    let (status, vault) = key_send(
        &server.router,
        "POST",
        "/v1/vaults",
        &server.admin_key,
        Some(json!({"display_name": "referenced-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (status, credential) = key_send(
        &server.router,
        "POST",
        &format!("/v1/vaults/{vault_id}/credentials"),
        &server.admin_key,
        Some(json!({
            "display_name": "referenced-cred",
            "auth": {
                "type": "static_bearer",
                "token": "vault_secret_value",
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");

    let session = create_session(
        &server,
        json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "vault_ids": [vault_id]
        }),
    )
    .await;
    let session_id = session["id"].as_str().expect("session id").to_owned();
    assert_eq!(session["vault_ids"], json!([vault_id]), "{session}");
    let (status, appended) = key_send(
        &server.router,
        "POST",
        &format!("/v1/sessions/{session_id}/events"),
        &server.admin_key,
        Some(json!({"events": [{"type": "user.interrupt"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{appended}");

    let (status, deleted) = key_send(
        &server.router,
        "DELETE",
        &format!("/v1/vaults/{vault_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "vault_deleted", "{deleted}");
    assert_eq!(
        count(&server.store, "credentials", &server.workspace_id).await,
        0,
        "credentials cascade with their vault"
    );

    // The session keeps its history; only the credential store is gone, so the
    // named vault id is left dangling rather than rewritten.
    let (status, session) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["vault_ids"], json!([vault_id]), "{session}");
    let (status, events) = key_send(
        &server.router,
        "GET",
        &format!("/v1/sessions/{session_id}/events"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{events}");
    assert_eq!(
        events["data"].as_array().expect("data").len(),
        1,
        "session events must survive the vault deletion: {events}"
    );
}

#[tokio::test]
async fn deleting_a_skill_referenced_by_an_agent_leaves_the_agent_readable() {
    let server = setup().await;
    // The skill surface is multipart, so seed it directly.
    let bundle = b"---\nname: referenced-skill\ndescription: referenced by an agent\n---\n\nbody\n";
    let response = server
        .router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills?beta=true",
            &server.admin_key,
            &mut [(
                "files[]",
                Some("referenced-skill/SKILL.md"),
                "text/markdown",
                bundle,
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
    let (status, agent) = key_send(
        &server.router,
        "POST",
        "/v1/agents",
        &server.admin_key,
        Some(json!({
            "name": "skill-consuming-agent",
            "model": "claude-sonnet-4-6",
            "skills": [{"type": "custom", "skill_id": skill_id, "version": "1"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();

    let (status, deleted) = key_send(
        &server.router,
        "DELETE",
        &format!("/v1/skills/{skill_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "skill_deleted", "{deleted}");
    let (status, gone) = key_send(
        &server.router,
        "GET",
        &format!("/v1/skills/{skill_id}"),
        &server.admin_key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &gone,
        "not_found_error",
        "resource not found",
    );

    // The agent snapshot still names the skill, and the agent stays readable:
    // skill deletion must not rewrite agent configuration or drop versions.
    let (status, fetched) = key_send(
        &server.router,
        "GET",
        &format!("/v1/agents/{agent_id}"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(
        fetched["skills"],
        json!([{"type": "custom", "skill_id": skill_id, "version": "1"}]),
        "{fetched}"
    );
    let (status, versions) = key_send(
        &server.router,
        "GET",
        &format!("/v1/agents/{agent_id}/versions"),
        &server.admin_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert_eq!(
        versions["data"].as_array().expect("data").len(),
        1,
        "{versions}"
    );
    assert_eq!(
        count(&server.store, "skill_versions", &server.workspace_id).await,
        0,
        "skill versions cascade with the skill"
    );
}
