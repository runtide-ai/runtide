// SPDX-License-Identifier: Apache-2.0

//! Session dependency/reference validation, archived-session resource writes,
//! and the missing-id 404 matrix for session-scoped routes.

use super::*;

async fn create_agent(router: &Router, key: &str, name: &str) -> String {
    let (status, agent) = key_send(
        router,
        "POST",
        "/v1/agents",
        key,
        Some(json!({"name": name, "model": "claude-sonnet-4-6"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    agent["id"].as_str().expect("agent id").to_owned()
}

async fn create_environment(router: &Router, key: &str, name: &str) -> String {
    let (status, environment) = key_send(
        router,
        "POST",
        "/v1/environments",
        key,
        Some(json!({"name": name, "config": {"type": "self_hosted"}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    environment["id"]
        .as_str()
        .expect("environment id")
        .to_owned()
}

async fn archive(router: &Router, key: &str, path: &str) {
    let (status, body) = key_send(router, "POST", path, key, None).await;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
}

async fn session_count(router: &Router, key: &str) -> usize {
    let (status, listed) = key_send(
        router,
        "GET",
        "/v1/sessions?beta=true&include_archived=true",
        key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    listed["data"].as_array().expect("data").len()
}

#[tokio::test]
async fn session_create_rejects_unknown_archived_and_stale_references() {
    let (router, _store, _workspace, key) = setup().await;
    let agent_id = create_agent(&router, &key, "reference-agent").await;
    let environment_id = create_environment(&router, &key, "reference-env").await;

    let archived_agent = create_agent(&router, &key, "archived-agent").await;
    archive(
        &router,
        &key,
        &format!("/v1/agents/{archived_agent}/archive"),
    )
    .await;
    let archived_environment = create_environment(&router, &key, "archived-env").await;
    archive(
        &router,
        &key,
        &format!("/v1/environments/{archived_environment}/archive"),
    )
    .await;

    let (status, vault) = key_send(
        &router,
        "POST",
        "/v1/vaults",
        &key,
        Some(json!({"display_name": "reference-vault"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{vault}");
    let archived_vault = vault["id"].as_str().expect("vault id").to_owned();
    archive(
        &router,
        &key,
        &format!("/v1/vaults/{archived_vault}/archive"),
    )
    .await;

    let (status, store_body) = key_send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "archived-store"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store_body}");
    let archived_store = store_body["id"].as_str().expect("store id").to_owned();
    archive(
        &router,
        &key,
        &format!("/v1/memory_stores/{archived_store}/archive"),
    )
    .await;

    let unknown_agent = new_id(IdPrefix::Agent);
    let unknown_environment = new_id(IdPrefix::Environment);
    let unknown_vault = new_id(IdPrefix::Vault);
    let unknown_file = new_id(IdPrefix::File);
    let unknown_store = new_id(IdPrefix::MemoryStore);
    let unknown_version = 7;
    let cases: Vec<(Value, StatusCode, &str, &str)> = vec![
        (
            json!({"agent": unknown_agent, "environment_id": environment_id}),
            StatusCode::NOT_FOUND,
            "not_found_error",
            "resource not found",
        ),
        (
            json!({"agent": {"type": "agent", "id": agent_id.clone(), "version": unknown_version}, "environment_id": environment_id}),
            StatusCode::NOT_FOUND,
            "not_found_error",
            "resource not found",
        ),
        (
            json!({"agent": archived_agent, "environment_id": environment_id}),
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "agent is archived",
        ),
        (
            json!({"agent": agent_id, "environment_id": unknown_environment}),
            StatusCode::NOT_FOUND,
            "not_found_error",
            "resource not found",
        ),
        (
            json!({"agent": agent_id, "environment_id": archived_environment}),
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "environment is archived",
        ),
        (
            json!({
                "agent": agent_id,
                "environment_id": environment_id,
                "vault_ids": [unknown_vault]
            }),
            StatusCode::NOT_FOUND,
            "not_found_error",
            "resource not found",
        ),
        (
            json!({
                "agent": agent_id,
                "environment_id": environment_id,
                "vault_ids": [archived_vault]
            }),
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "is archived",
        ),
        (
            json!({
                "agent": agent_id,
                "environment_id": environment_id,
                "resources": [{"type": "file", "file_id": unknown_file}]
            }),
            StatusCode::NOT_FOUND,
            "not_found_error",
            "resource not found",
        ),
        (
            json!({
                "agent": agent_id,
                "environment_id": environment_id,
                "resources": [{"type": "memory_store", "memory_store_id": unknown_store}]
            }),
            StatusCode::NOT_FOUND,
            "not_found_error",
            "resource not found",
        ),
        (
            json!({
                "agent": agent_id,
                "environment_id": environment_id,
                "resources": [{"type": "memory_store", "memory_store_id": archived_store}]
            }),
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "memory store is archived",
        ),
    ];
    let baseline = session_count(&router, &key).await;
    for (body, expected_status, kind, message) in cases {
        let (status, response) = key_send(&router, "POST", "/v1/sessions", &key, Some(body)).await;
        common::assert_error(status, expected_status, &response, kind, message);
    }
    // A rejected create leaves no session row behind.
    assert_eq!(session_count(&router, &key).await, baseline);

    // The pinned-version form of a known agent is accepted for real versions.
    let (status, session) = key_send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({"agent": {"type": "agent", "id": agent_id.clone(), "version": 1}, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["agent"]["version"], 1, "{session}");
}

#[tokio::test]
async fn archived_session_rejects_every_resource_write() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let (status, session) = key_send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    let (status, store_body) = key_send(
        &router,
        "POST",
        "/v1/memory_stores",
        &key,
        Some(json!({"name": "archive-mount-store"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{store_body}");
    let memory_store_id = store_body["id"].as_str().expect("store id").to_owned();
    let (status, memory_resource) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        Some(json!({"type": "memory_store", "memory_store_id": memory_store_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{memory_resource}");

    let (status, github_resource) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        Some(json!({
            "type": "github_repository",
            "url": "https://github.com/example/archive-me.git",
            "authorization_token": "ghp_archive_secret",
            "mount_path": "/workspace/archive"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{github_resource}");
    let github_id = github_resource["id"]
        .as_str()
        .expect("resource id")
        .to_owned();

    archive(&router, &key, &format!("/v1/sessions/{session_id}/archive")).await;

    let (status, attach) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        Some(json!({
            "type": "github_repository",
            "url": "https://github.com/example/late.git",
            "authorization_token": "ghp_late_secret",
            "mount_path": "/workspace/late"
        })),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::CONFLICT,
        &attach,
        "conflict_error",
        "session is archived",
    );
    common::assert_no_secret_leak(&attach, &["ghp_late_secret"]);

    let (status, update) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources/{github_id}"),
        &key,
        Some(json!({"authorization_token": "ghp_rotated_secret"})),
    )
    .await;
    common::assert_error(
        status,
        StatusCode::CONFLICT,
        &update,
        "conflict_error",
        "session is archived",
    );
    common::assert_no_secret_leak(&update, &["ghp_rotated_secret"]);

    let (status, delete) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}/resources/{github_id}"),
        &key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::CONFLICT,
        &delete,
        "conflict_error",
        "session is archived",
    );

    // Reads still work and the mount list is unchanged by the rejected writes.
    let (status, listed) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"].as_array().expect("data").len(),
        2,
        "{listed}"
    );
    let (status, single) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources/{github_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{single}");
    assert_eq!(single["url"], "https://github.com/example/archive-me.git");
    common::assert_no_secret_leak(&single, &["ghp_archive_secret", "ghp_late_secret"]);
}

#[tokio::test]
async fn every_session_route_reports_missing_ids_as_not_found() {
    let (router, _store, _workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let session_id = create_session(&router, &key, &agent_id, &environment_id).await;
    let missing_session = new_id(IdPrefix::Session);
    let missing_thread = new_id(IdPrefix::Thread);
    let missing_resource = new_id(IdPrefix::SessionResource);

    let probes: Vec<(&str, String, Option<Value>)> = vec![
        ("GET", format!("/v1/sessions/{missing_session}"), None),
        (
            "POST",
            format!("/v1/sessions/{missing_session}"),
            Some(json!({"title": "ghost"})),
        ),
        (
            "POST",
            format!("/v1/sessions/{missing_session}/archive"),
            None,
        ),
        ("DELETE", format!("/v1/sessions/{missing_session}"), None),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/events"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{missing_session}/events"),
            Some(json!({"events": [{"type": "user.interrupt"}]})),
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/events/stream"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/resources"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{missing_session}/resources"),
            Some(json!({"type": "memory_store", "memory_store_id": new_id(IdPrefix::MemoryStore)})),
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/resources/{missing_resource}"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/threads"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/threads/{missing_thread}"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{missing_session}/threads/{missing_thread}/archive"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/threads/{missing_thread}/events"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{missing_session}/threads/{missing_thread}/stream"),
            None,
        ),
        // Existing session, missing children.
        (
            "GET",
            format!("/v1/sessions/{session_id}/resources/{missing_resource}"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{session_id}/resources/{missing_resource}"),
            Some(json!({"authorization_token": "ghp_missing"})),
        ),
        (
            "DELETE",
            format!("/v1/sessions/{session_id}/resources/{missing_resource}"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/threads/{missing_thread}"),
            None,
        ),
        (
            "POST",
            format!("/v1/sessions/{session_id}/threads/{missing_thread}/archive"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/threads/{missing_thread}/events"),
            None,
        ),
        (
            "GET",
            format!("/v1/sessions/{session_id}/threads/{missing_thread}/stream"),
            None,
        ),
    ];
    for (method, uri, body) in &probes {
        let (status, response) = key_send(&router, method, uri, &key, body.clone()).await;
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &response,
            "not_found_error",
            "resource not found",
        );
    }

    // A deleted session reports the same 404 for every probe shape.
    let (status, deleted) = key_send(
        &router,
        "DELETE",
        &format!("/v1/sessions/{session_id}"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["type"], "session_deleted", "{deleted}");
    for uri in [
        format!("/v1/sessions/{session_id}"),
        format!("/v1/sessions/{session_id}/events"),
        format!("/v1/sessions/{session_id}/events/stream"),
        format!("/v1/sessions/{session_id}/resources"),
        format!("/v1/sessions/{session_id}/threads"),
    ] {
        let (status, response) = key_send(&router, "GET", &uri, &key, None).await;
        common::assert_error(
            status,
            StatusCode::NOT_FOUND,
            &response,
            "not_found_error",
            "resource not found",
        );
    }
    // Event listing for the deleted session cannot replay its history either.
    let (status, replay) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?order=desc&limit=10"),
        &key,
        None,
    )
    .await;
    common::assert_error(
        status,
        StatusCode::NOT_FOUND,
        &replay,
        "not_found_error",
        "resource not found",
    );
}

async fn session_updated_events(router: &Router, key: &str, session_id: &str) -> Vec<Value> {
    let (status, listing) = key_send(
        router,
        "GET",
        &format!("/v1/sessions/{session_id}/events?types%5B%5D=session.updated&limit=100"),
        key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listing}");
    assert!(listing["next_page"].is_null(), "{listing}");
    listing["data"].as_array().expect("data").clone()
}

#[tokio::test]
async fn session_updates_emit_strict_updated_events_and_reject_noops() {
    let (router, store, workspace, key) = setup().await;
    let (agent_id, environment_id) = create_agent_and_environment(&router, &key).await;
    let (status, session) = key_send(
        &router,
        "POST",
        "/v1/sessions",
        &key,
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "title": "initial",
            "metadata": {"keep": "1"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();

    // Unauthorized callers cannot mutate the session or append an event.
    let unauthorized = key_raw_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        "invalid-key",
        Some(json!({"title": "hijacked"})),
        &[],
    )
    .await;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert!(
        session_updated_events(&router, &key, &session_id)
            .await
            .is_empty()
    );

    // Omitted fields, identical values, and empty agent patches are no-ops.
    for body in [
        json!({}),
        json!({"title": "initial"}),
        json!({"metadata": {"keep": "1"}}),
        json!({"agent": {"tools": []}}),
    ] {
        let (status, response) = key_send(
            &router,
            "POST",
            &format!("/v1/sessions/{session_id}"),
            &key,
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{response}");
    }
    assert!(
        session_updated_events(&router, &key, &session_id)
            .await
            .is_empty(),
        "no-op updates must not emit session.updated"
    );

    let (status, updated) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({
            "title": "renamed",
            "metadata": {"keep": "2", "added": "x"},
            "agent": {"tools": [{"type": "agent_toolset_20260401"}]}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["title"], "renamed");
    assert_eq!(updated["metadata"], json!({"keep": "2", "added": "x"}));
    assert_eq!(
        updated["agent"]["tools"],
        json!([{"type": "agent_toolset_20260401"}])
    );

    let events = session_updated_events(&router, &key, &session_id).await;
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    let keys: std::collections::BTreeSet<&str> = event
        .as_object()
        .expect("event object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from([
            "agent",
            "id",
            "metadata",
            "processed_at",
            "title",
            "type"
        ])
    );
    assert_eq!(event["type"], "session.updated");
    assert!(event["id"].as_str().expect("id").starts_with("sevt_"));
    assert!(event["processed_at"].as_str().is_some());
    assert_eq!(event["title"], "renamed");
    assert_eq!(event["metadata"], json!({"keep": "2", "added": "x"}));
    assert_eq!(event["agent"], updated["agent"]);
    assert_eq!(
        event["agent"]["tools"],
        json!([{"type": "agent_toolset_20260401"}])
    );
    assert_eq!(event["agent"]["id"], agent_id);
    assert!(event["agent"].get("multiagent").is_some());

    // The primary thread event view carries the same session-level event.
    let (status, threads) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{threads}");
    let primary_thread = threads["data"][0]["id"].as_str().expect("thread id");
    let (status, thread_events) = key_send(
        &router,
        "GET",
        &format!("/v1/sessions/{session_id}/threads/{primary_thread}/events"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{thread_events}");
    assert!(
        thread_events["data"]
            .as_array()
            .expect("thread events")
            .iter()
            .any(|listed| listed["id"] == event["id"]),
        "{thread_events}"
    );

    // Clearing metadata emits an event without a `metadata` field.
    let (status, cleared) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"metadata": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");
    assert_eq!(cleared["metadata"], json!({}));
    let events = session_updated_events(&router, &key, &session_id).await;
    assert_eq!(events.len(), 2, "{events:?}");
    let keys: std::collections::BTreeSet<&str> = events[1]
        .as_object()
        .expect("event object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from(["id", "processed_at", "type"])
    );

    // Clearing the title carries `title: null`.
    let (status, cleared) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"title": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{cleared}");
    assert!(cleared["title"].is_null());
    let events = session_updated_events(&router, &key, &session_id).await;
    assert_eq!(events.len(), 3, "{events:?}");
    let keys: std::collections::BTreeSet<&str> = events[2]
        .as_object()
        .expect("event object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        std::collections::BTreeSet::from(["id", "processed_at", "title", "type"])
    );
    assert!(events[2]["title"].is_null());

    // Invalid updates and running-session configuration conflicts emit nothing.
    let (status, invalid) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({
            "agent": {"tools": [{"type": "mcp_toolset", "mcp_server_name": "missing"}]}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
    assert_eq!(
        session_updated_events(&router, &key, &session_id)
            .await
            .len(),
        3
    );

    store
        .set_session_status(&workspace, &session_id, "running", None, "test")
        .await
        .expect("set running");
    let (status, busy) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"agent": {"tools": [{"type": "agent_toolset_20260401"}]}})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{busy}");
    assert_eq!(
        session_updated_events(&router, &key, &session_id)
            .await
            .len(),
        3
    );

    // Archived sessions reject updates and emit nothing.
    let (status, archived) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}/archive"),
        &key,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{archived}");
    let (status, conflict) = key_send(
        &router,
        "POST",
        &format!("/v1/sessions/{session_id}"),
        &key,
        Some(json!({"title": "archived"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    let events = session_updated_events(&router, &key, &session_id).await;
    assert_eq!(events.len(), 3, "{events:?}");
    let ids: std::collections::BTreeSet<&str> = events
        .iter()
        .map(|event| event["id"].as_str().expect("event id"))
        .collect();
    assert_eq!(ids.len(), events.len());
}
