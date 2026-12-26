// SPDX-License-Identifier: Apache-2.0

//! Worker, environment-key, and session-token invariants across all isolation
//! profiles, raw hydration semantics, and shared memory-store write ownership.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::support::{
    OPERATOR, VIEWER, create_memory_store, file_resource, fixture, github_resource,
    issue_environment_key, memory_resource, sessions_token, set_grant, upload_file,
};
use crate::common::{Auth, raw_send, send};

async fn raw_status(
    fixture: &super::support::Fixture,
    method: &str,
    uri: &str,
    auth: Auth<'_>,
    body: Option<Value>,
) -> StatusCode {
    raw_send(&fixture.router, method, uri, auth, body, &[])
        .await
        .status()
}

async fn store_owner_columns(
    fixture: &super::support::Fixture,
    store_id: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    sqlx::query_as(
        "SELECT owner_subject_type, owner_subject_id, created_by_principal_id \
         FROM memory_stores WHERE workspace_id = $1 AND id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(store_id)
    .fetch_one(fixture.context.store.pool())
    .await
    .expect("memory store owner")
}

async fn assert_worker_and_session_token_invariance(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let ws = fixture.context.workspace_id.clone();

    let attached_file = upload_file(&fixture.router, &fixture.owner.key, "worker.txt").await;
    let unattached_file = upload_file(&fixture.router, &fixture.owner.key, "other.txt").await;
    let read_store = create_memory_store(&fixture.router, &fixture.owner.key, "worker-read").await;
    let write_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "worker-write").await;
    let unattached_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "worker-other").await;
    let owner_columns = store_owner_columns(&fixture, &write_store).await;
    assert_eq!(
        owner_columns,
        (
            Some("principal".to_owned()),
            Some(fixture.owner.principal_id.clone()),
            Some(fixture.owner.principal_id.clone())
        )
    );

    let env_key = issue_environment_key(
        &fixture.router,
        &fixture.context.admin_key,
        &fixture.environment_id,
    )
    .await;
    let (status, created) = send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&fixture.owner.key),
        Some(json!({
            "agent": fixture.agent_id,
            "environment_id": fixture.environment_id,
            "resources": [
                file_resource(&attached_file),
                memory_resource(&read_store, Some("read_only")),
                memory_resource(&write_store, Some("read_write")),
                github_resource("https://github.com/example/worker.git", "ghp_worker_secret"),
            ],
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "run"}]
            }],
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let session_id = created["id"].as_str().expect("session id").to_owned();
    let created_resources = created["resources"].as_array().expect("resources");
    let github_resource_id = created_resources
        .iter()
        .find(|row| row["type"] == "github_repository")
        .and_then(|row| row["id"].as_str())
        .expect("github resource id")
        .to_owned();

    // Raw store hydration returns every attachment regardless of profile.
    let raw_resources = fixture
        .context
        .store
        .list_all_session_resources(&ws, &session_id)
        .await
        .expect("raw session resources");
    assert_eq!(raw_resources.len(), 4);

    // Environment key keeps its path-scoped work queue routes.
    let (status, claimed) = send(
        &fixture.router,
        "GET",
        &format!("/v1/environments/{}/work/poll", fixture.environment_id),
        Auth::Bearer(&env_key),
        None,
        &[("anthropic-worker-id", "invariant-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let work_id = claimed["id"].as_str().expect("work id").to_owned();
    assert_eq!(claimed["data"]["id"].as_str(), Some(session_id.as_str()));
    let token = sessions_token(&claimed);
    assert!(token.starts_with("ma_st_"));
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/environments/{}/work/stats", fixture.environment_id),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!(
            "/v1/environments/{}/work/{work_id}/ack",
            fixture.environment_id
        ),
        Auth::Bearer(&env_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        raw_status(
            &fixture,
            "GET",
            &format!("/v1/sessions/{session_id}"),
            Auth::Bearer(&env_key),
            None
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        raw_status(
            &fixture,
            "GET",
            &format!("/v1/files/{attached_file}/content"),
            Auth::Bearer(&env_key),
            None
        )
        .await,
        StatusCode::FORBIDDEN
    );

    // Session token heartbeat and claim-bound session hydration stay raw.
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!(
            "/v1/environments/{}/work/{work_id}/heartbeat",
            fixture.environment_id
        ),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, session) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session_id}"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(
        session["resources"].as_array().expect("resources").len(),
        4,
        "session token hydration must not be filtered: {session}"
    );
    assert!(!session.to_string().contains("ghp_worker_secret"));

    // Attached file content works; unattached files and creation routes do not.
    assert_eq!(
        raw_status(
            &fixture,
            "GET",
            &format!("/v1/files/{attached_file}/content"),
            Auth::Bearer(&token),
            None
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        raw_status(
            &fixture,
            "GET",
            &format!("/v1/files/{unattached_file}/content"),
            Auth::Bearer(&token),
            None
        )
        .await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        raw_status(
            &fixture,
            "POST",
            "/v1/files",
            Auth::Bearer(&token),
            Some(json!({}))
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        raw_status(
            &fixture,
            "POST",
            "/v1/memory_stores",
            Auth::Bearer(&token),
            Some(json!({"name": "denied"}))
        )
        .await,
        StatusCode::FORBIDDEN
    );
    for credential in [env_key.as_str(), token.as_str()] {
        for (method, uri, body) in [
            (
                "POST",
                format!("/v1/memory_stores/{write_store}"),
                Some(json!({"name": "denied"})),
            ),
            (
                "POST",
                format!("/v1/memory_stores/{write_store}/archive"),
                None,
            ),
            ("DELETE", format!("/v1/memory_stores/{write_store}"), None),
        ] {
            assert_eq!(
                raw_status(&fixture, method, &uri, Auth::Bearer(credential), body).await,
                StatusCode::FORBIDDEN,
                "capability credentials must not update, archive, or delete stores: {method} {uri}"
            );
        }
    }
    assert_eq!(
        raw_status(
            &fixture,
            "POST",
            &format!("/v1/sessions/{session_id}/resources"),
            Auth::Bearer(&token),
            Some(file_resource(&unattached_file))
        )
        .await,
        StatusCode::FORBIDDEN
    );

    // Mounted memory stores honor the claim's read_only/read_write access mode.
    for store_id in [&read_store, &write_store] {
        let (status, body) = send(
            &fixture.router,
            "GET",
            &format!("/v1/memory_stores/{store_id}/memories"),
            Auth::Bearer(&token),
            None,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK, "token read {store_id}: {body}");
    }
    let (status, versions) = send(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{read_store}/memory_versions"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{versions}");
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{write_store}/memories"),
        Auth::Bearer(&token),
        Some(json!({"path": "/worker/sync.md", "content": "synced"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        store_owner_columns(&fixture, &write_store).await,
        owner_columns,
        "session token writes must not change the shared store owner"
    );
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{read_store}/memories"),
        Auth::Bearer(&token),
        Some(json!({"path": "/worker/denied.md", "content": "no"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{unattached_store}/memories"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // Git credentials remain allowed only through the claim-bound token.
    let (status, credential) = send(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/session-resources/{github_resource_id}/git-credential"),
        Auth::Bearer(&token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{credential}");
    assert_eq!(credential["username"], "x-access-token");
    assert_eq!(credential["password"], "ghp_worker_secret");
    assert_eq!(
        raw_status(
            &fixture,
            "POST",
            &format!("/v1/runtide/session-resources/{github_resource_id}/git-credential"),
            Auth::ApiKey(&fixture.owner.key),
            None
        )
        .await,
        StatusCode::FORBIDDEN
    );

    // User-facing filtering differs while worker hydration stayed raw.
    set_grant(
        &fixture.context.store,
        &ws,
        "session",
        &session_id,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, peer_resources) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{peer_resources}");
    assert_eq!(
        peer_resources["data"].as_array().expect("data").len(),
        if shared { 4 } else { 1 },
        "user attachment list filtering: {peer_resources}"
    );

    // A collaborator with a memory-store `use` grant can write memories while
    // the store keeps its original owner.
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &write_store,
        "principal",
        &fixture.peer.principal_id,
        OPERATOR,
    )
    .await;
    let (status, body) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{write_store}/memories"),
        Auth::ApiKey(&fixture.peer.key),
        Some(json!({"path": "/shared/write.md", "content": "collaborator"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        store_owner_columns(&fixture, &write_store).await,
        owner_columns,
        "shared store writes must keep the store owner"
    );
    let (status, body) = send(
        &fixture.router,
        "GET",
        &format!("/v1/memory_stores/{write_store}/memories"),
        Auth::ApiKey(&fixture.peer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn worker_and_session_token_routes_are_invariant_across_profiles() {
    for profile in IsolationProfile::ALL {
        assert_worker_and_session_token_invariance(profile).await;
    }
}
