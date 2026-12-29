// SPDX-License-Identifier: Apache-2.0

//! Shared fixtures for authorization read-path integration tests.

use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use ma_api::MANAGED_AGENTS_BETA;
use ma_api::ids::{IdPrefix, new_id};
use ma_domain::Scope;
use ma_domain::authorization::IsolationProfile;
use ma_domain::identity::Role;
use ma_runtime::isolation::IsolationGuard;
use ma_server::build_router;
use ma_store::Store;
use ma_store::audit::{AuditQuery, AuditRecord};
use ma_store::authority::ActorAuthority;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::common::{Auth, TestContext, create_human_member, send};

pub(crate) const VIEWER: &str = "builtin:viewer";
pub(crate) const OPERATOR: &str = "builtin:operator";
pub(crate) const EDITOR: &str = "builtin:editor";
pub(crate) const MANAGER: &str = "builtin:manager";

/// A human Workspace member with an API key bound to its principal.
pub(crate) struct Member {
    pub(crate) principal_id: String,
    pub(crate) key: String,
}

/// A test workspace with a router for one isolation profile.
pub(crate) struct Fixture {
    pub(crate) context: TestContext,
    pub(crate) router: Router,
    pub(crate) owner: Member,
    pub(crate) peer: Member,
    pub(crate) viewer: Member,
    pub(crate) admin: Member,
    pub(crate) service_key: String,
    pub(crate) agent_id: String,
    pub(crate) environment_id: String,
}

pub(crate) fn router_for(context: &TestContext, profile: IsolationProfile) -> Router {
    let mut state = context.state();
    state.isolation_guard = Arc::new(IsolationGuard::matched(profile, Instant::now()));
    build_router(state)
}

pub(crate) async fn admin_authority(context: &TestContext) -> ActorAuthority {
    let auth = context
        .store
        .authenticate_api_key(&context.admin_key)
        .await
        .expect("authenticate admin key")
        .expect("admin key context")
        .context;
    ActorAuthority::from_context(&auth)
}

pub(crate) async fn issue_principal_key(
    context: &TestContext,
    principal_id: &str,
    role: Role,
) -> String {
    let authority = admin_authority(context).await;
    let key_id = new_id(IdPrefix::ApiKey);
    context
        .store
        .create_api_key_for_principal(
            &context.workspace_id,
            principal_id,
            &key_id,
            &role.scopes(),
            &authority,
        )
        .await
        .expect("issue principal key")
        .key
}

pub(crate) async fn create_member(context: &TestContext, label: &str, role: Role) -> Member {
    let issuer = format!(
        "https://issuer-{}.authz.test",
        uuid::Uuid::now_v7().simple()
    );
    let subject = format!("{label}-{}", uuid::Uuid::now_v7().simple());
    let principal_id = create_human_member(
        &context.store,
        &context.workspace_id,
        &issuer,
        &subject,
        label,
        role.as_str(),
    )
    .await;
    let key = issue_principal_key(context, &principal_id, role).await;
    Member { principal_id, key }
}

pub(crate) async fn create_service_key(context: &TestContext, role: Role) -> String {
    let authority = admin_authority(context).await;
    let scopes: Vec<Scope> = role.scopes();
    context
        .store
        .create_api_key(
            &context.workspace_id,
            &new_id(IdPrefix::ApiKey),
            &scopes,
            &authority,
        )
        .await
        .expect("create service key")
        .key
}

pub(crate) async fn create_agent_and_environment(
    router: &Router,
    admin_key: &str,
) -> (String, String) {
    let suffix = uuid::Uuid::now_v7().simple();
    let (status, agent) = send(
        router,
        "POST",
        "/v1/agents",
        Auth::ApiKey(admin_key),
        Some(json!({"name": format!("authz-agent-{suffix}"), "model": "claude-sonnet-4-6"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agent}");
    let (status, environment) = send(
        router,
        "POST",
        "/v1/environments",
        Auth::ApiKey(admin_key),
        Some(json!({
            "name": format!("authz-env-{suffix}"),
            "config": {"type": "self_hosted"}
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{environment}");
    (
        agent["id"].as_str().expect("agent id").to_owned(),
        environment["id"]
            .as_str()
            .expect("environment id")
            .to_owned(),
    )
}

pub(crate) async fn create_session(
    router: &Router,
    key: &str,
    agent_id: &str,
    environment_id: &str,
) -> String {
    let (status, body) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({"agent": agent_id, "environment_id": environment_id})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create session: {body}");
    body["id"].as_str().expect("session id").to_owned()
}

/// Creates a session carrying mount `resources`, sending `headers` alongside the
/// beta defaults.
pub(crate) async fn post_session(
    fixture: &Fixture,
    key: &str,
    resources: Vec<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": fixture.agent_id,
            "environment_id": fixture.environment_id,
            "resources": resources,
        })),
        headers,
    )
    .await
}

/// Sends a request with the break-glass headers and asserts the expected status,
/// returning the parsed body.
pub(crate) async fn send_with_break_glass(
    router: &Router,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    status: StatusCode,
) -> Value {
    let (actual, response) = send(router, method, uri, Auth::ApiKey(key), body, BREAK_GLASS).await;
    assert_eq!(actual, status, "{method} {uri}: {response}");
    response
}

pub(crate) async fn create_memory_store(router: &Router, key: &str, name: &str) -> String {
    let (status, body) = send(
        router,
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(key),
        Some(json!({"name": name})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create memory store: {body}");
    body["id"].as_str().expect("memory store id").to_owned()
}

pub(crate) async fn create_memory(
    router: &Router,
    key: &str,
    store_id: &str,
    path: &str,
    content: &str,
) -> String {
    let (status, body) = send(
        router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/memories"),
        Auth::ApiKey(key),
        Some(json!({"path": path, "content": content})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create memory: {body}");
    body["id"].as_str().expect("memory id").to_owned()
}

pub(crate) async fn create_dream(router: &Router, key: &str, memory_store_id: &str) -> String {
    let (status, body) = send(
        router,
        "POST",
        "/v1/dreams",
        Auth::ApiKey(key),
        Some(json!({
            "inputs": [{"type": "memory_store", "memory_store_id": memory_store_id}],
            "model": "claude-sonnet-4-6"
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create dream: {body}");
    body["id"].as_str().expect("dream id").to_owned()
}

pub(crate) async fn create_deployment(
    router: &Router,
    key: &str,
    agent_id: &str,
    environment_id: &str,
    name: &str,
) -> String {
    let (status, body) = send(
        router,
        "POST",
        "/v1/deployments",
        Auth::ApiKey(key),
        Some(json!({
            "name": name,
            "agent": agent_id,
            "environment_id": environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "start"}]
            }],
            "resources": []
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create deployment: {body}");
    body["id"].as_str().expect("deployment id").to_owned()
}

pub(crate) async fn collect_paged(
    router: &Router,
    key: &str,
    path: &str,
    limit: u32,
) -> Vec<String> {
    let mut page: Option<String> = None;
    let mut ids = Vec::new();
    loop {
        let uri = match &page {
            Some(cursor) => format!("{path}?limit={limit}&page={cursor}"),
            None => format!("{path}?limit={limit}"),
        };
        let (status, body) = send(router, "GET", &uri, Auth::ApiKey(key), None, &[]).await;
        assert_eq!(status, StatusCode::OK, "list {uri}: {body}");
        for row in body["data"].as_array().expect("data array") {
            ids.push(row["id"].as_str().expect("row id").to_owned());
        }
        match body["next_page"].as_str() {
            Some(next) => page = Some(next.to_owned()),
            None => break,
        }
    }
    ids
}

pub(crate) const BREAK_GLASS: &[(&str, &str)] = &[
    ("x-runtide-break-glass", "true"),
    ("x-runtide-break-glass-reason", "  incident-99  "),
];

pub(crate) async fn upload_file(router: &Router, key: &str, name: &str) -> String {
    let boundary = "----runtide-authz-boundary";
    let mut body = Vec::new();
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!("Content-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\n")
            .as_bytes(),
    );
    body.extend_from_slice(b"Content-Type: text/plain\r\n\r\n");
    body.extend_from_slice(b"authorization fixture content");
    body.extend_from_slice(b"\r\n");
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    let request = Request::builder()
        .method("POST")
        .uri("/v1/files")
        .header("x-api-key", key)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body))
        .expect("upload request");
    let response = router.clone().oneshot(request).await.expect("upload");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("upload body");
    let value: Value = serde_json::from_slice(&bytes).expect("upload json");
    assert_eq!(status, StatusCode::OK, "upload file: {value}");
    value["id"].as_str().expect("file id").to_owned()
}

pub(crate) async fn attach_file(
    router: &Router,
    key: &str,
    session_id: &str,
    file_id: &str,
) -> (StatusCode, Value) {
    send(
        router,
        "POST",
        &format!("/v1/sessions/{session_id}/resources"),
        Auth::ApiKey(key),
        Some(json!({"type": "file", "file_id": file_id})),
        &[],
    )
    .await
}

pub(crate) fn file_resource(file_id: &str) -> Value {
    json!({"type": "file", "file_id": file_id})
}

pub(crate) fn file_resource_at(file_id: &str, mount_path: &str) -> Value {
    json!({"type": "file", "file_id": file_id, "mount_path": mount_path})
}

pub(crate) fn memory_resource(store_id: &str, access: Option<&str>) -> Value {
    let mut value = json!({"type": "memory_store", "memory_store_id": store_id});
    if let Some(access) = access {
        value["access"] = json!(access);
    }
    value
}

pub(crate) fn github_resource(url: &str, token: &str) -> Value {
    json!({"type": "github_repository", "url": url, "authorization_token": token})
}

pub(crate) async fn create_session_with_resources(
    router: &Router,
    key: &str,
    agent_id: &str,
    environment_id: &str,
    resources: Vec<Value>,
) -> Value {
    let (status, body) = send(
        router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(key),
        Some(json!({
            "agent": agent_id,
            "environment_id": environment_id,
            "resources": resources,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "create session: {body}");
    body
}

pub(crate) async fn session_rows(store: &Store, workspace_id: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM sessions WHERE workspace_id = $1")
        .bind(workspace_id)
        .fetch_one(store.pool())
        .await
        .expect("session count")
}

pub(crate) async fn session_resource_rows(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM session_resources \
         WHERE workspace_id = $1 AND session_id = $2",
    )
    .bind(workspace_id)
    .bind(session_id)
    .fetch_one(store.pool())
    .await
    .expect("session resource count")
}

pub(crate) async fn issue_environment_key(
    router: &Router,
    admin_key: &str,
    environment_id: &str,
) -> String {
    let (status, issued) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/environments/{environment_id}/keys"),
        Auth::ApiKey(admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    issued["key"].as_str().expect("environment key").to_owned()
}

pub(crate) fn sessions_token(work: &Value) -> String {
    use base64::Engine as _;
    let secret = work["secret"].as_str().expect("secret string");
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .expect("base64url secret");
    let parsed: Value = serde_json::from_slice(&decoded).expect("secret json");
    parsed["sessions_token"]
        .as_str()
        .expect("sessions_token")
        .to_owned()
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn set_grant(
    store: &Store,
    workspace_id: &str,
    resource_type: &str,
    resource_id: &str,
    grantee_type: &str,
    grantee_id: &str,
    role_ref: &str,
) {
    sqlx::query(
        "DELETE FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND grantee_type = $4 AND grantee_id = $5 AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .bind(grantee_type)
    .bind(grantee_id)
    .execute(store.pool())
    .await
    .expect("clear active grant");
    sqlx::query(
        "INSERT INTO resource_grants \
         (id, workspace_id, resource_type, resource_id, grantee_type, grantee_id, role_ref, \
          created_by_principal_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'prin_test_owner')",
    )
    .bind(new_id(IdPrefix::Grant))
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .bind(grantee_type)
    .bind(grantee_id)
    .bind(role_ref)
    .execute(store.pool())
    .await
    .expect("insert grant");
}

pub(crate) async fn revoke_grants(
    store: &Store,
    workspace_id: &str,
    resource_type: &str,
    resource_id: &str,
) {
    sqlx::query(
        "UPDATE resource_grants SET revoked_at = now() \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .execute(store.pool())
    .await
    .expect("revoke grants");
}

pub(crate) async fn active_grants(
    store: &Store,
    workspace_id: &str,
    resource_type: &str,
    resource_id: &str,
) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM resource_grants \
         WHERE workspace_id = $1 AND resource_type = $2 AND resource_id = $3 \
           AND revoked_at IS NULL",
    )
    .bind(workspace_id)
    .bind(resource_type)
    .bind(resource_id)
    .fetch_one(store.pool())
    .await
    .expect("active grants")
}

pub(crate) async fn audit_rows(
    store: &Store,
    workspace_id: &str,
    action: &str,
    resource_id: Option<&str>,
) -> Vec<AuditRecord> {
    store
        .list_audit_log(&AuditQuery {
            workspace_id: workspace_id.to_owned(),
            action: Some(action.to_owned()),
            resource_type: None,
            resource_id: resource_id.map(str::to_owned),
            actor: None,
            outcome: None,
            from: None,
            to: None,
            before_id: None,
            limit: 100,
        })
        .await
        .expect("audit rows")
}

pub(crate) async fn primary_thread_id(
    store: &Store,
    workspace_id: &str,
    session_id: &str,
) -> String {
    store
        .session_primary_thread_id(workspace_id, session_id)
        .await
        .expect("primary thread")
}

pub(crate) async fn fixture(profile: IsolationProfile) -> Fixture {
    let context =
        TestContext::connect(crate::common::SetupOptions::new(true, 4 * 1024 * 1024)).await;
    let router = router_for(&context, profile);
    let owner = create_member(&context, "owner", Role::Developer).await;
    let peer = create_member(&context, "peer", Role::Developer).await;
    let viewer = create_member(&context, "viewer", Role::Viewer).await;
    let admin = create_member(&context, "admin", Role::Admin).await;
    let service_key = create_service_key(&context, Role::Developer).await;
    let (agent_id, environment_id) =
        create_agent_and_environment(&router, &context.admin_key).await;
    Fixture {
        context,
        router,
        owner,
        peer,
        viewer,
        admin,
        service_key,
        agent_id,
        environment_id,
    }
}
