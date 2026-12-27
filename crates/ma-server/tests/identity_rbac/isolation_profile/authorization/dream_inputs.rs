// SPDX-License-Identifier: Apache-2.0

//! Dream creation validates `view` on every referenced input before it persists a
//! Dream: invisible inputs are 404, insufficient access is refused, and a rejected
//! request creates no Dream row and no execution work.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use serde_json::{Value, json};

use super::support::{
    BREAK_GLASS, EDITOR, Fixture, MANAGER, OPERATOR, VIEWER, audit_rows, create_memory_store,
    create_session, fixture, revoke_grants, router_for, set_grant,
};
use crate::common::{Auth, SetupOptions, TestContext, send};

async fn dream_count(context: &TestContext) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM dreams WHERE workspace_id = $1")
        .bind(&context.workspace_id)
        .fetch_one(context.store.pool())
        .await
        .expect("dream count")
}

async fn create_dream(
    fixture: &Fixture,
    key: &str,
    body: Value,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    send(
        &fixture.router,
        "POST",
        "/v1/dreams",
        Auth::ApiKey(key),
        Some(body),
        headers,
    )
    .await
}

fn store_input(store_id: &str) -> Value {
    json!({
        "inputs": [{"type": "memory_store", "memory_store_id": store_id}],
        "model": "claude-sonnet-4-6"
    })
}

fn session_input(session_id: &str) -> Value {
    json!({
        "inputs": [{"type": "sessions", "session_ids": [session_id]}],
        "model": "claude-sonnet-4-6"
    })
}

/// A store that exists in a different Workspace is never a usable input here.
async fn foreign_store() -> String {
    let other = TestContext::connect(SetupOptions::default()).await;
    let (status, body) = send(
        &router_for(&other, IsolationProfile::OwnerScoped),
        "POST",
        "/v1/memory_stores",
        Auth::ApiKey(&other.admin_key),
        Some(json!({"name": "foreign-store"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["id"].as_str().expect("memory store id").to_owned()
}

/// A caller may only build a Dream from inputs it can already see: every
/// invisibility shape returns 404 and writes nothing.
async fn assert_invisible_inputs(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let owner_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "hidden-store").await;
    let owner_session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let foreign_store = foreign_store().await;
    let shared = profile == IsolationProfile::WorkspaceShared;

    let mut cases = vec![
        (
            "missing memory store",
            store_input("memstore_does_not_exist"),
        ),
        ("missing session", session_input("session_does_not_exist")),
        ("cross-workspace memory store", store_input(&foreign_store)),
    ];
    if !shared {
        cases.push(("peer-owned memory store", store_input(&owner_store)));
        cases.push(("peer-owned session", session_input(&owner_session)));
    }
    for (label, body) in cases {
        let before = dream_count(&fixture.context).await;
        let (status, response) = create_dream(&fixture, &fixture.peer.key, body, &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{label}: {response}");
        assert_eq!(response["error"]["type"], "not_found_error", "{label}");
        assert_eq!(
            dream_count(&fixture.context).await,
            before,
            "{label} must not create a Dream row"
        );
    }

    // A Dream naming several inputs fails on the invisible one and persists
    // nothing, not even a row for the reference the caller may use.
    let before = dream_count(&fixture.context).await;
    let combined = json!({
        "inputs": [
            {"type": "sessions", "session_ids": [owner_session]},
            {"type": "memory_store", "memory_store_id": "memstore_does_not_exist"},
        ],
        "model": "claude-sonnet-4-6"
    });
    let (status, response) = create_dream(&fixture, &fixture.owner.key, combined, &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "mixed inputs: {response}");
    assert_eq!(
        dream_count(&fixture.context).await,
        before,
        "a partially invisible Dream must not create a Dream row"
    );
}

/// Inputs the creator can view — through ownership, a role grant, the Workspace
/// members grant, or an administrator override — let the Dream be created.
async fn assert_visible_inputs(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let shared = profile == IsolationProfile::WorkspaceShared;
    let strict = profile == IsolationProfile::OwnerScopedStrict;
    let workspace_id = fixture.context.workspace_id.clone();
    let owner_store =
        create_memory_store(&fixture.router, &fixture.owner.key, "granted-store").await;
    let owner_session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let null_store = create_memory_store(&fixture.router, &fixture.service_key, "null-store").await;

    // Owner-null inputs stay usable by every member that may create in every profile.
    for key in [&fixture.peer.key, &fixture.service_key] {
        let (status, response) = create_dream(&fixture, key, store_input(&null_store), &[]).await;
        assert_eq!(status, StatusCode::OK, "owner-null input: {response}");
    }

    // The owner can always build a Dream from its own input.
    let (status, response) =
        create_dream(&fixture, &fixture.owner.key, store_input(&owner_store), &[]).await;
    assert_eq!(status, StatusCode::OK, "owner input: {response}");

    // A peer with no relationship to the input cannot use it outside the shared profile.
    if !shared {
        let (status, response) =
            create_dream(&fixture, &fixture.peer.key, store_input(&owner_store), &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "no relationship: {response}");
        let (status, response) = create_dream(
            &fixture,
            &fixture.peer.key,
            session_input(&owner_session),
            &[],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "session without grant: {response}"
        );
    }

    // A service-account caller follows the same visibility rule: no implicit
    // access outside the shared profile, an explicit grant unlocks the input,
    // and revoking it removes access again.
    let service_auth = fixture
        .context
        .store
        .authenticate_api_key(&fixture.service_key)
        .await
        .expect("authenticate service key")
        .expect("service key context")
        .context;
    let service_principal = match service_auth.principal {
        ma_domain::Principal::ApiKey {
            principal_id: Some(principal_id),
            ..
        } => principal_id,
        other => panic!("expected a principal service key, got {other:?}"),
    };
    if !shared {
        let (status, response) = create_dream(
            &fixture,
            &fixture.service_key,
            store_input(&owner_store),
            &[],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "service without grant: {response}"
        );
    }
    set_grant(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &owner_store,
        "principal",
        &service_principal,
        VIEWER,
    )
    .await;
    let (status, response) = create_dream(
        &fixture,
        &fixture.service_key,
        store_input(&owner_store),
        &[],
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "service with grant in {profile:?}: {response}"
    );
    revoke_grants(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &owner_store,
    )
    .await;
    if !shared {
        let (status, response) = create_dream(
            &fixture,
            &fixture.service_key,
            store_input(&owner_store),
            &[],
        )
        .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "service after revoke: {response}"
        );
    }

    // Every built-in resource role grants view, so each one unlocks the input.
    for role_ref in [VIEWER, OPERATOR, EDITOR, MANAGER] {
        set_grant(
            &fixture.context.store,
            &workspace_id,
            "memory_store",
            &owner_store,
            "principal",
            &fixture.peer.principal_id,
            role_ref,
        )
        .await;
        let (status, response) =
            create_dream(&fixture, &fixture.peer.key, store_input(&owner_store), &[]).await;
        assert_eq!(status, StatusCode::OK, "{role_ref} grant: {response}");
        revoke_grants(
            &fixture.context.store,
            &workspace_id,
            "memory_store",
            &owner_store,
        )
        .await;
    }

    // Session inputs follow the same rule, including revocation afterwards.
    set_grant(
        &fixture.context.store,
        &workspace_id,
        "session",
        &owner_session,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let (status, response) = create_dream(
        &fixture,
        &fixture.peer.key,
        session_input(&owner_session),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "session grant: {response}");
    revoke_grants(
        &fixture.context.store,
        &workspace_id,
        "session",
        &owner_session,
    )
    .await;
    if !shared {
        let (status, _) = create_dream(
            &fixture,
            &fixture.peer.key,
            session_input(&owner_session),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "revoked session grant");
    }

    // `workspace_members` covers a member who may create in the two non-strict
    // profiles.
    set_grant(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &owner_store,
        "workspace_members",
        &workspace_id,
        VIEWER,
    )
    .await;
    let (status, response) =
        create_dream(&fixture, &fixture.peer.key, store_input(&owner_store), &[]).await;
    let expected = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    assert_eq!(
        status, expected,
        "workspace_members grant in {profile:?}: {response}"
    );
    revoke_grants(
        &fixture.context.store,
        &workspace_id,
        "memory_store",
        &owner_store,
    )
    .await;

    // Administrators see everything in `owner_scoped`; the strict profile needs
    // break-glass before the same input becomes usable.
    let (status, response) =
        create_dream(&fixture, &fixture.admin.key, store_input(&owner_store), &[]).await;
    let expected = if strict {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    assert_eq!(
        status, expected,
        "admin override in {profile:?}: {response}"
    );
    if strict {
        let (status, response) = create_dream(
            &fixture,
            &fixture.admin.key,
            store_input(&owner_store),
            BREAK_GLASS,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "break-glass: {response}");
    }
}

/// Insufficient access is refused: a Workspace viewer cannot create at all, and a
/// removed membership cannot create with a credential it used to be able to use.
async fn assert_insufficient_access(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let owner_store = create_memory_store(&fixture.router, &fixture.owner.key, "role-store").await;

    let (status, response) = create_dream(
        &fixture,
        &fixture.viewer.key,
        store_input(&owner_store),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "viewer create: {response}");
    assert_eq!(response["error"]["type"], "permission_error");

    sqlx::query(
        "UPDATE workspace_memberships SET removed_at = now() \
         WHERE workspace_id = $1 AND principal_id = $2",
    )
    .bind(&fixture.context.workspace_id)
    .bind(&fixture.peer.principal_id)
    .execute(fixture.context.store.pool())
    .await
    .expect("remove peer membership");
    let (status, response) =
        create_dream(&fixture, &fixture.peer.key, store_input(&owner_store), &[]).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "removed membership in {profile:?}: {response}"
    );
    assert_eq!(response["error"]["type"], "permission_error");
}

/// Archived inputs keep their existing rejection shape once visibility is settled.
async fn assert_archived_input(profile: IsolationProfile) {
    let fixture = fixture(profile).await;
    let store_id = create_memory_store(&fixture.router, &fixture.owner.key, "archived-store").await;
    let (status, response) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{store_id}/archive"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "archive: {response}");
    let (status, response) =
        create_dream(&fixture, &fixture.owner.key, store_input(&store_id), &[]).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "archived input: {response}"
    );
    assert_eq!(response["error"]["type"], "invalid_request_error");
    if profile != IsolationProfile::WorkspaceShared {
        let (status, _) =
            create_dream(&fixture, &fixture.peer.key, store_input(&store_id), &[]).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "archived input, non-owner");
    }
}

#[tokio::test]
async fn invisible_dream_inputs_are_rejected_in_every_profile() {
    for profile in [
        IsolationProfile::WorkspaceShared,
        IsolationProfile::OwnerScoped,
        IsolationProfile::OwnerScopedStrict,
    ] {
        assert_invisible_inputs(profile).await;
    }
}

#[tokio::test]
async fn visible_dream_inputs_are_accepted_in_every_profile() {
    for profile in [
        IsolationProfile::WorkspaceShared,
        IsolationProfile::OwnerScoped,
        IsolationProfile::OwnerScopedStrict,
    ] {
        assert_visible_inputs(profile).await;
    }
}

#[tokio::test]
async fn insufficient_dream_input_access_is_refused() {
    for profile in [
        IsolationProfile::WorkspaceShared,
        IsolationProfile::OwnerScoped,
        IsolationProfile::OwnerScopedStrict,
    ] {
        assert_insufficient_access(profile).await;
    }
}

#[tokio::test]
async fn archived_dream_inputs_keep_their_rejection_shape() {
    for profile in [
        IsolationProfile::WorkspaceShared,
        IsolationProfile::OwnerScoped,
        IsolationProfile::OwnerScopedStrict,
    ] {
        assert_archived_input(profile).await;
    }
}

#[tokio::test]
async fn dream_input_allow_audits_survive_later_validation_failure() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let ws = fixture.context.workspace_id.clone();
    let allowed = create_memory_store(&fixture.router, &fixture.owner.key, "allowed").await;
    let archived = create_memory_store(&fixture.router, &fixture.owner.key, "archived").await;
    let (status, response) = send(
        &fixture.router,
        "POST",
        &format!("/v1/memory_stores/{archived}/archive"),
        Auth::ApiKey(&fixture.owner.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "archive: {response}");
    for store in [&allowed, &archived] {
        set_grant(
            &fixture.context.store,
            &ws,
            "memory_store",
            store,
            "principal",
            &fixture.peer.principal_id,
            VIEWER,
        )
        .await;
    }

    let before = dream_count(&fixture.context).await;
    let body = json!({
        "inputs": [
            {"type": "memory_store", "memory_store_id": allowed},
            {"type": "memory_store", "memory_store_id": archived},
        ],
        "model": "claude-sonnet-4-6"
    });
    let (status, response) = create_dream(&fixture, &fixture.peer.key, body, &[]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    assert_eq!(dream_count(&fixture.context).await, before);
    for store in [&allowed, &archived] {
        let rows = audit_rows(
            &fixture.context.store,
            &ws,
            "memory_store.view",
            Some(store),
        )
        .await;
        assert!(
            rows.iter().any(|row| row.principal_id.as_deref()
                == Some(fixture.peer.principal_id.as_str())
                && row.outcome == "allow"),
            "archived input must not roll back earlier or peer-visible allow audits for {store}: {rows:?}"
        );
    }

    let visible = create_memory_store(&fixture.router, &fixture.owner.key, "visible").await;
    set_grant(
        &fixture.context.store,
        &ws,
        "memory_store",
        &visible,
        "principal",
        &fixture.peer.principal_id,
        VIEWER,
    )
    .await;
    let body = json!({
        "inputs": [
            {"type": "memory_store", "memory_store_id": visible},
            {"type": "memory_store", "memory_store_id": "memstore_does_not_exist"},
        ],
        "model": "claude-sonnet-4-6"
    });
    let (status, response) = create_dream(&fixture, &fixture.peer.key, body, &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{response}");
    assert_eq!(dream_count(&fixture.context).await, before);
    let rows = audit_rows(
        &fixture.context.store,
        &ws,
        "memory_store.view",
        Some(&visible),
    )
    .await;
    assert!(
        rows.iter().any(|row| row.principal_id.as_deref()
            == Some(fixture.peer.principal_id.as_str())
            && row.outcome == "allow"),
        "a later missing input must not roll back earlier allow audits: {rows:?}"
    );
}
