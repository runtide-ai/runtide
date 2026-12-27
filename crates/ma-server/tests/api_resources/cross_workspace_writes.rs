// SPDX-License-Identifier: Apache-2.0

//! Cross-workspace write injection: every mutation that names another
//! workspace's resource id must be refused, and the refusal must leave the
//! source workspace byte-identical.

use super::*;

struct Seeded {
    router: Router,
    key: String,
    agent_id: String,
    environment_id: String,
    memory_store_id: String,
    memory_id: String,
    vault_id: String,
    credential_id: String,
    skill_id: String,
    file_id: String,
    session_id: String,
}

async fn seed_workspace() -> Seeded {
    let (router, _workspace, key) = setup().await;
    let post = |uri: String, body: Value| {
        let router = router.clone();
        let key = key.clone();
        async move { key_send(&router, "POST", &uri, &key, Some(body)).await }
    };

    let (status, agent) = post(
        "/v1/agents".to_owned(),
        json!({"name": "foreign-source-agent", "model": "claude-sonnet-4-6"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let agent_id = agent["id"].as_str().expect("agent id").to_owned();

    let (status, environment) = post(
        "/v1/environments".to_owned(),
        json!({"name": "foreign-source-env", "config": {"type": "self_hosted"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    let environment_id = environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned();

    let (status, store_body) = post(
        "/v1/memory_stores".to_owned(),
        json!({"name": "foreign-source-store"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store_body}");
    let memory_store_id = store_body["id"].as_str().expect("store id").to_owned();
    let (status, memory) = post(
        format!("/v1/memory_stores/{memory_store_id}/memories"),
        json!({"path": "/keep-me.md", "content": "do not overwrite"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    let memory_id = memory["id"].as_str().expect("memory id").to_owned();

    let (status, vault) = post(
        "/v1/vaults".to_owned(),
        json!({"display_name": "foreign-source-vault"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let vault_id = vault["id"].as_str().expect("vault id").to_owned();
    let (status, credential) = post(
        format!("/v1/vaults/{vault_id}/credentials"),
        json!({
            "display_name": "isolated-cred",
            "auth": {
                "type": "static_bearer",
                "token": "cross-ws-secret",
                "mcp_server_url": "https://mcp.example.com/mcp"
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    let credential_id = credential["id"].as_str().expect("credential id").to_owned();

    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/files",
            &key,
            "crosswssource",
            &[("file", Some("source.txt"), "text/plain", b"source bytes")],
        ))
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let file: Value = serde_json::from_slice(&bytes).expect("json");
    let file_id = file["id"].as_str().expect("file id").to_owned();

    let response = router
        .clone()
        .oneshot(multipart_request(
            "/v1/skills",
            &key,
            "crosswsskillsource",
            &[(
                "files",
                Some("source-skill/SKILL.md"),
                "text/markdown",
                b"# Source\n",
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

    let (status, session) = post(
        "/v1/sessions".to_owned(),
        json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": [{"type": "memory_store", "memory_store_id": memory_store_id}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    assert_eq!(
        session["resources"].as_array().expect("resources").len(),
        1,
        "{session}"
    );

    Seeded {
        router,
        key,
        agent_id,
        environment_id,
        memory_store_id,
        memory_id,
        vault_id,
        credential_id,
        skill_id,
        file_id,
        session_id,
    }
}

async fn get(source: &Seeded, uri: &str) -> (StatusCode, Value) {
    key_send(&source.router, "GET", uri, &source.key, None).await
}

#[tokio::test]
async fn cross_workspace_writes_are_refused_and_leave_the_source_untouched() {
    let source = seed_workspace().await;
    let (attacker_router, _attacker_workspace, attacker_key) = setup().await;

    let memory_child = format!("/v1/memory_stores/{}/memories", source.memory_store_id);
    let memory_update = format!(
        "/v1/memory_stores/{}/memories/{}",
        source.memory_store_id, source.memory_id
    );
    let credential_child = format!("/v1/vaults/{}/credentials", source.vault_id);
    let credential_update = format!(
        "/v1/vaults/{}/credentials/{}",
        source.vault_id, source.credential_id
    );

    let probes: Vec<(&str, String, Option<Value>)> = vec![
        (
            "POST",
            memory_child.clone(),
            Some(json!({"path": "/injected.md", "content": "injected"})),
        ),
        (
            "POST",
            memory_update,
            Some(json!({"content": "overwritten"})),
        ),
        (
            "DELETE",
            format!("{memory_child}/{}", source.memory_id),
            None,
        ),
        (
            "POST",
            format!("/v1/memory_stores/{}/archive", source.memory_store_id),
            None,
        ),
        (
            "DELETE",
            format!("/v1/memory_stores/{}", source.memory_store_id),
            None,
        ),
        (
            "POST",
            credential_child.clone(),
            Some(json!({
                "display_name": "injected",
                "auth": {"type": "static_bearer", "token": "injected-token", "mcp_server_url": "https://mcp.example.com/mcp"}
            })),
        ),
        ("POST", format!("{credential_update}/archive"), None),
        ("DELETE", credential_update.clone(), None),
        (
            "POST",
            format!("/v1/vaults/{}/archive", source.vault_id),
            None,
        ),
        ("DELETE", format!("/v1/vaults/{}", source.vault_id), None),
        ("DELETE", format!("/v1/skills/{}", source.skill_id), None),
        (
            "DELETE",
            format!("/v1/skills/{}/versions/1", source.skill_id),
            None,
        ),
        ("DELETE", format!("/v1/files/{}", source.file_id), None),
        ("GET", format!("/v1/files/{}/content", source.file_id), None),
        (
            "POST",
            format!("/v1/agents/{}/archive", source.agent_id),
            None,
        ),
        (
            "POST",
            format!("/v1/environments/{}/archive", source.environment_id),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{}/archive", source.session_id),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{}/events", source.session_id),
            Some(json!({"events": [{"type": "user.interrupt"}]})),
        ),
        (
            "POST",
            format!("/v1/sessions/{}/resources", source.session_id),
            Some(json!({"type": "memory_store", "memory_store_id": source.memory_store_id})),
        ),
        (
            "DELETE",
            format!("/v1/sessions/{}", source.session_id),
            None,
        ),
        (
            "POST",
            "/v1/sessions".to_owned(),
            Some(json!({"agent": source.agent_id, "environment_id": source.environment_id})),
        ),
    ];
    for (method, uri, body) in &probes {
        let (status, response) =
            key_send(&attacker_router, method, uri, &attacker_key, body.clone()).await;
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &response,
            "not_found_error",
            "resource not found",
        );
    }

    // A skill version upload against the foreign skill is refused too.
    let response = attacker_router
        .clone()
        .oneshot(multipart_request(
            &format!("/v1/skills/{}/versions", source.skill_id),
            &attacker_key,
            "crosswsversion",
            &[(
                "files",
                Some("source-skill/SKILL.md"),
                "text/markdown",
                b"# Injected version\n",
            )],
        ))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("json");
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &body,
        "not_found_error",
        "resource not found",
    );

    // Nothing in the source workspace changed.
    for uri in [
        format!("/v1/agents/{}", source.agent_id),
        format!("/v1/environments/{}", source.environment_id),
        format!("/v1/memory_stores/{}", source.memory_store_id),
        format!(
            "/v1/memory_stores/{}/memories/{}",
            source.memory_store_id, source.memory_id
        ),
        format!("/v1/vaults/{}", source.vault_id),
        format!(
            "/v1/vaults/{}/credentials/{}",
            source.vault_id, source.credential_id
        ),
        format!("/v1/skills/{}", source.skill_id),
        format!("/v1/skills/{}/versions", source.skill_id),
        format!("/v1/files/{}", source.file_id),
        format!("/v1/sessions/{}", source.session_id),
    ] {
        let (status, body) = get(&source, &uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    }
    let (status, memory) = get(
        &source,
        &format!(
            "/v1/memory_stores/{}/memories/{}",
            source.memory_store_id, source.memory_id
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory}");
    assert_eq!(memory["path"], "/keep-me.md", "{memory}");
    let (status, content) = key_send(
        &source.router,
        "GET",
        &format!("/v1/files/{}/content", source.file_id),
        &source.key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{content}");
    let (status, session) = get(&source, &format!("/v1/sessions/{}", source.session_id)).await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(
        session["resources"].as_array().expect("resources").len(),
        1,
        "the mount list must be unchanged: {session}"
    );
    assert_eq!(session["status"], "idle", "{session}");
    let (status, versions) =
        get(&source, &format!("/v1/skills/{}/versions", source.skill_id)).await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    assert_eq!(
        versions["data"].as_array().expect("data").len(),
        1,
        "no foreign version was added: {versions}"
    );
    // The injected secret never appears in any source resource.
    let (status, credential) = get(
        &source,
        &format!(
            "/v1/vaults/{}/credentials/{}",
            source.vault_id, source.credential_id
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    common::assert_no_secret_leak(&credential, &["cross-ws-secret", "injected-token"]);
}

#[tokio::test]
async fn session_creation_cannot_mount_foreign_workspace_references() {
    let source = seed_workspace().await;
    let (attacker_router, _attacker_workspace, attacker_key) = setup().await;

    // The attacker owns a valid agent and environment, so only the referenced
    // memory store belongs to another workspace.
    let (status, own_agent) = key_send(
        &attacker_router,
        "POST",
        "/v1/agents",
        &attacker_key,
        Some(json!({"name": "attacker-agent", "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{own_agent}");
    let (status, own_environment) = key_send(
        &attacker_router,
        "POST",
        "/v1/environments",
        &attacker_key,
        Some(json!({"name": "attacker-env", "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{own_environment}");

    let (status, response) = key_send(
        &attacker_router,
        "POST",
        "/v1/sessions",
        &attacker_key,
        Some(json!({
            "agent": own_agent["id"].as_str().expect("agent id"),
            "environment_id": own_environment["id"].as_str().expect("environment id"),
            "resources": [{"type": "memory_store", "memory_store_id": source.memory_store_id}]
        })),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &response,
        "not_found_error",
        "resource not found",
    );
    let (status, response) = key_send(
        &attacker_router,
        "POST",
        "/v1/sessions",
        &attacker_key,
        Some(json!({
            "agent": own_agent["id"].as_str().expect("agent id"),
            "environment_id": own_environment["id"].as_str().expect("environment id"),
            "vault_ids": [source.vault_id]
        })),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &response,
        "not_found_error",
        "resource not found",
    );

    // No session was created, and the victim's mount list is untouched.
    let (status, listed) = key_send(
        &attacker_router,
        "GET",
        "/v1/sessions?beta=true&include_archived=true",
        &attacker_key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(
        listed["data"].as_array().expect("data").is_empty(),
        "a refused create must leave no session: {listed}"
    );
    let (status, victim) = get(&source, &format!("/v1/sessions/{}", source.session_id)).await;
    assert_eq!(status, StatusCode::OK, "{victim}");
    assert_eq!(
        victim["resources"].as_array().expect("resources").len(),
        1,
        "{victim}"
    );
    assert_eq!(
        victim["resources"][0]["memory_store_id"], source.memory_store_id,
        "{victim}"
    );
}
