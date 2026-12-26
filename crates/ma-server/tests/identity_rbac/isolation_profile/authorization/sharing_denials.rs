// SPDX-License-Identifier: Apache-2.0

//! Denial, validation, and administrator-override behavior for the sharing,
//! transfer, and claim extension routes.

use axum::http::StatusCode;
use ma_domain::authorization::IsolationProfile;
use ma_domain::identity::Role;
use serde_json::{Value, json};

use super::matrix::{expect, expect_error, expect_ok};
use super::support::{
    BREAK_GLASS, EDITOR, MANAGER, OPERATOR, VIEWER, active_grants, audit_rows, create_member,
    create_session, fixture,
};
use crate::common::{Auth, SetupOptions, TestContext, send};

/// Extracts the claim-bound session token from a polled work item.
fn sessions_token(work: &Value) -> String {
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

async fn issue_environment_key(fixture: &super::support::Fixture) -> String {
    let (status, issued) = send(
        &fixture.router,
        "POST",
        &format!(
            "/v1/runtide/admin/environments/{}/keys",
            fixture.environment_id
        ),
        Auth::ApiKey(&fixture.context.admin_key),
        Some(json!({})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    issued["key"].as_str().expect("environment key").to_owned()
}

/// A queued session yields a claim-bound session token for the worker.
async fn claim_session_token(
    fixture: &super::support::Fixture,
    env_key: &str,
    body: Value,
) -> (String, String) {
    let (status, session) = send(
        &fixture.router,
        "POST",
        "/v1/sessions",
        Auth::ApiKey(&fixture.owner.key),
        Some(body),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    let session_id = session["id"].as_str().expect("session id").to_owned();
    let (status, claimed) = send(
        &fixture.router,
        "GET",
        &format!("/v1/environments/{}/work/poll", fixture.environment_id),
        Auth::Bearer(env_key),
        None,
        &[("anthropic-worker-id", "share-guard-worker")],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    (session_id, sessions_token(&claimed))
}

/// Environment keys and claim-bound session tokens are capability credentials:
/// every sharing, transfer, and claim route rejects them without revealing
/// anything about the resource.
#[tokio::test]
async fn capability_credentials_never_reach_sharing_routes() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let env_key = issue_environment_key(&fixture).await;
    let (worker_session, session_token) = claim_session_token(
        &fixture,
        &env_key,
        json!({
            "agent": fixture.agent_id,
            "environment_id": fixture.environment_id,
            "initial_events": [{
                "type": "user.message",
                "content": [{"type": "text", "text": "claim me"}],
            }],
        }),
    )
    .await;

    for credential in [env_key.as_str(), session_token.as_str()] {
        for (method, uri, body) in [
            (
                "GET",
                format!("/v1/runtide/sessions/{session}/shares"),
                None,
            ),
            (
                "PUT",
                format!("/v1/runtide/sessions/{session}/shares"),
                Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
            ),
            (
                "DELETE",
                format!("/v1/runtide/sessions/{session}/shares/grnt_absent"),
                None,
            ),
            (
                "POST",
                format!("/v1/runtide/sessions/{session}/transfer"),
                Some(json!({"target_principal_id": fixture.viewer.principal_id})),
            ),
            (
                "POST",
                format!("/v1/runtide/sessions/{session}/claim"),
                Some(json!({})),
            ),
            // The token's own bound session is not an exception.
            (
                "GET",
                format!("/v1/runtide/sessions/{worker_session}/shares"),
                None,
            ),
        ] {
            let response = expect_error(
                &fixture.router,
                method,
                &uri,
                credential,
                body,
                StatusCode::FORBIDDEN,
                "permission_error",
            )
            .await;
            assert_eq!(
                response["error"]["message"], "credential is not allowed on this route",
                "{method} {uri}"
            );
            assert!(
                response["error"]["details"]["error_code"].is_null(),
                "no resource-specific code is disclosed: {response}"
            );
            assert!(
                !response.to_string().contains(&session)
                    && !response.to_string().contains(&worker_session),
                "the denial must not disclose the resource: {response}"
            );
        }
    }
}

fn principal_grant(grantee_id: &str, role_ref: &str) -> Value {
    json!({
        "grantee_type": "principal",
        "grantee_id": grantee_id,
        "role_ref": role_ref
    })
}

async fn expect_code(
    fixture: &super::support::Fixture,
    method: &str,
    uri: &str,
    key: &str,
    body: Option<Value>,
    status: StatusCode,
    code: &str,
) {
    let kind = match status {
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::NOT_FOUND => "not_found_error",
        StatusCode::CONFLICT => "conflict_error",
        _ => "invalid_request_error",
    };
    let response = expect_error(&fixture.router, method, uri, key, body, status, kind).await;
    assert_eq!(
        response["error"]["details"]["error_code"], code,
        "{method} {uri}: {response}"
    );
}

#[tokio::test]
async fn share_routes_never_leak_invisible_or_foreign_resources() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let mine = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let theirs = create_session(
        &fixture.router,
        &fixture.peer.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let foreign = TestContext::connect(SetupOptions::default()).await;

    for key in [fixture.owner.key.as_str(), foreign.admin_key.as_str()] {
        expect_error(
            &fixture.router,
            "GET",
            &format!("/v1/runtide/sessions/{theirs}/shares"),
            key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        expect_error(
            &fixture.router,
            "PUT",
            &format!("/v1/runtide/sessions/{theirs}/shares"),
            key,
            Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        expect_error(
            &fixture.router,
            "POST",
            &format!("/v1/runtide/sessions/{theirs}/claim"),
            key,
            Some(json!({})),
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        expect_error(
            &fixture.router,
            "POST",
            &format!("/v1/runtide/sessions/{theirs}/transfer"),
            key,
            Some(json!({"target_principal_id": fixture.viewer.principal_id})),
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
        expect_error(
            &fixture.router,
            "DELETE",
            &format!("/v1/runtide/sessions/{theirs}/shares/grnt_missing"),
            key,
            None,
            StatusCode::NOT_FOUND,
            "not_found_error",
        )
        .await;
    }

    // Unknown resource ids and foreign workspaces are indistinguishable.
    expect_error(
        &fixture.router,
        "GET",
        "/v1/runtide/sessions/sesn_absent/shares",
        &foreign.admin_key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    expect_error(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{mine}/shares"),
        &foreign.admin_key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    // The workspace that owns the resource still sees it.
    expect_ok(
        &fixture.router,
        "GET",
        &format!("/v1/runtide/sessions/{mine}/shares"),
        &fixture.owner.key,
        None,
    )
    .await;
}

#[tokio::test]
async fn visible_share_denials_report_resource_not_shared() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let shares = format!("/v1/runtide/sessions/{session}/shares");
    let grant = expect_ok(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.owner.key,
        Some(principal_grant(&fixture.peer.principal_id, VIEWER)),
    )
    .await;
    let grant_id = grant["id"].as_str().expect("grant id").to_owned();

    expect_code(
        &fixture,
        "GET",
        &shares,
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "resource_not_shared",
    )
    .await;
    expect_code(
        &fixture,
        "PUT",
        &shares,
        &fixture.peer.key,
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
        StatusCode::FORBIDDEN,
        "resource_not_shared",
    )
    .await;
    expect_code(
        &fixture,
        "DELETE",
        &format!("{shares}/{grant_id}"),
        &fixture.peer.key,
        None,
        StatusCode::FORBIDDEN,
        "resource_not_shared",
    )
    .await;
    expect_code(
        &fixture,
        "POST",
        &format!("/v1/runtide/sessions/{session}/transfer"),
        &fixture.peer.key,
        Some(json!({"target_principal_id": fixture.viewer.principal_id})),
        StatusCode::FORBIDDEN,
        "resource_not_shared",
    )
    .await;
    expect_code(
        &fixture,
        "POST",
        &format!("/v1/runtide/sessions/{session}/claim"),
        &fixture.peer.key,
        Some(json!({})),
        StatusCode::CONFLICT,
        "resource_already_owned",
    )
    .await;

    // A workspace role without resource writes is rejected before policy runs.
    let role_denied = expect_error(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.viewer.key,
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    assert!(
        role_denied["error"]["details"].is_null(),
        "role gate keeps the existing envelope: {role_denied}"
    );

    // A manager grantee inherits the share action and may transfer ownership.
    expect_ok(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.owner.key,
        Some(principal_grant(&fixture.peer.principal_id, MANAGER)),
    )
    .await;
    expect_ok(&fixture.router, "GET", &shares, &fixture.peer.key, None).await;
    let delegated = expect_ok(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.peer.key,
        Some(principal_grant(&fixture.viewer.principal_id, EDITOR)),
    )
    .await;
    assert_eq!(delegated["role_ref"], EDITOR);
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/transfer"),
        &fixture.peer.key,
        Some(json!({"target_principal_id": fixture.viewer.principal_id})),
    )
    .await;
    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "grant.created",
        Some(&session),
    )
    .await;
    assert_eq!(
        audit
            .iter()
            .filter(|row| row.reason.as_deref() == Some("grant"))
            .count(),
        1,
        "manager-grantee share mutation is audited with reason grant: {audit:?}"
    );
}

#[tokio::test]
async fn ordinary_members_cannot_claim_owned_or_orphaned_resources() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    // Owner-null resource created by the workspace service principal.
    let session = create_session(
        &fixture.router,
        &fixture.service_key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    expect_code(
        &fixture,
        "POST",
        &format!("/v1/runtide/sessions/{session}/claim"),
        &fixture.peer.key,
        Some(json!({})),
        StatusCode::FORBIDDEN,
        "claim_not_allowed",
    )
    .await;
    // The viewer-role member is refused by the role gate instead.
    let role_denied = expect_error(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/claim"),
        &fixture.viewer.key,
        Some(json!({})),
        StatusCode::FORBIDDEN,
        "permission_error",
    )
    .await;
    assert!(role_denied["error"]["details"].is_null(), "{role_denied}");
    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "session.claim",
        Some(&session),
    )
    .await;
    assert!(
        audit.iter().any(|row| row.outcome == "deny"
            && row.principal_id.as_deref() == Some(fixture.peer.principal_id.as_str())),
        "visible claim denial is audited: {audit:?}"
    );
}

#[tokio::test]
async fn grant_and_transfer_validation_errors_leave_no_state() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let shares = format!("/v1/runtide/sessions/{session}/shares");
    let unknown_field = expect_error(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.owner.key,
        Some(json!({
            "grantee_type": "principal",
            "grantee_id": fixture.peer.principal_id,
            "role_ref": VIEWER,
            "scope": "workspace"
        })),
        StatusCode::BAD_REQUEST,
        "invalid_request_error",
    )
    .await;
    assert!(
        unknown_field["error"]["details"].is_null(),
        "{unknown_field}"
    );

    for (body, code) in [
        (
            json!({"grantee_type": "session", "grantee_id": session, "role_ref": VIEWER}),
            "invalid_grantee",
        ),
        (
            json!({"grantee_type": "principal", "grantee_id": "prin_absent", "role_ref": VIEWER}),
            "invalid_grantee",
        ),
        (
            json!({"grantee_type": "principal", "grantee_id": "  ", "role_ref": VIEWER}),
            "invalid_grantee",
        ),
        (
            json!({
                "grantee_type": "workspace_members",
                "grantee_id": "ws_someone_else",
                "role_ref": VIEWER
            }),
            "invalid_grantee",
        ),
        (
            json!({
                "grantee_type": "principal",
                "grantee_id": fixture.viewer.principal_id,
                "role_ref": "builtin:observer"
            }),
            "invalid_role_ref",
        ),
        (
            json!({
                "grantee_type": "workspace_members",
                "grantee_id": fixture.context.workspace_id,
                "role_ref": EDITOR
            }),
            "invalid_role_ref",
        ),
        (
            json!({
                "grantee_type": "principal",
                "grantee_id": fixture.viewer.principal_id,
                "role_ref": VIEWER,
                "expires_at": "2001-01-01T00:00:00Z"
            }),
            "invalid_expires_at",
        ),
        (
            json!({
                "grantee_type": "principal",
                "grantee_id": fixture.viewer.principal_id,
                "role_ref": VIEWER,
                "expires_at": "tomorrow"
            }),
            "invalid_expires_at",
        ),
    ] {
        expect_code(
            &fixture,
            "PUT",
            &shares,
            &fixture.owner.key,
            Some(body),
            StatusCode::BAD_REQUEST,
            code,
        )
        .await;
    }
    for target in ["prin_absent", "  ", fixture.context.workspace_id.as_str()] {
        expect_code(
            &fixture,
            "POST",
            &format!("/v1/runtide/sessions/{session}/transfer"),
            &fixture.owner.key,
            Some(json!({"target_principal_id": target})),
            StatusCode::BAD_REQUEST,
            "invalid_transfer_target",
        )
        .await;
    }
    assert_eq!(
        active_grants(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "session",
            &session
        )
        .await,
        0
    );
    assert!(
        audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "grant.created",
            Some(&session)
        )
        .await
        .is_empty()
    );
    assert!(
        audit_rows(
            &fixture.context.store,
            &fixture.context.workspace_id,
            "owner.transferred",
            Some(&session)
        )
        .await
        .is_empty()
    );
    // The resource is untouched and the grantee gains no access.
    let (status, _) = send(
        &fixture.router,
        "GET",
        &format!("/v1/sessions/{session}"),
        Auth::ApiKey(&fixture.viewer.key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn strict_profile_rejects_workspace_members_grants() {
    let fixture = fixture(IsolationProfile::OwnerScopedStrict).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let shares = format!("/v1/runtide/sessions/{session}/shares");
    expect_code(
        &fixture,
        "PUT",
        &shares,
        &fixture.owner.key,
        Some(json!({
            "grantee_type": "workspace_members",
            "grantee_id": fixture.context.workspace_id,
            "role_ref": OPERATOR
        })),
        StatusCode::BAD_REQUEST,
        "workspace_members_grant_forbidden",
    )
    .await;
    expect_ok(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.owner.key,
        Some(principal_grant(&fixture.peer.principal_id, VIEWER)),
    )
    .await;
    // Ordinary members cannot see the resource at all in the strict profile.
    expect_error(
        &fixture.router,
        "GET",
        &shares,
        &fixture.viewer.key,
        None,
        StatusCode::NOT_FOUND,
        "not_found_error",
    )
    .await;
    // Administrators need an explicit break-glass context.
    let (status, body) = send(
        &fixture.router,
        "PUT",
        &shares,
        Auth::ApiKey(&fixture.admin.key),
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let granted = expect(
        &fixture.router,
        "PUT",
        &shares,
        &fixture.admin.key,
        Some(principal_grant(&fixture.viewer.principal_id, VIEWER)),
        StatusCode::OK,
        BREAK_GLASS,
    )
    .await;
    assert_eq!(granted["role_ref"], VIEWER);
    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "grant.created",
        Some(&session),
    )
    .await;
    let break_glass_row = audit
        .iter()
        .find(|row| row.reason.as_deref() == Some("break_glass"))
        .expect("break-glass grant audit");
    assert_eq!(
        break_glass_row.isolation_action.as_deref(),
        Some("grant.created")
    );
    assert_eq!(
        break_glass_row.principal_id.as_deref(),
        Some(fixture.admin.principal_id.as_str())
    );
}

#[tokio::test]
async fn owner_scoped_admin_override_is_audited_without_break_glass() {
    let fixture = fixture(IsolationProfile::OwnerScoped).await;
    let session = create_session(
        &fixture.router,
        &fixture.owner.key,
        &fixture.agent_id,
        &fixture.environment_id,
    )
    .await;
    let shares = format!("/v1/runtide/sessions/{session}/shares");
    let view = expect_ok(&fixture.router, "GET", &shares, &fixture.admin.key, None).await;
    assert_eq!(view["capabilities"]["share"], true);
    expect_ok(
        &fixture.router,
        "POST",
        &format!("/v1/runtide/sessions/{session}/transfer"),
        &fixture.admin.key,
        Some(json!({"target_principal_id": fixture.admin.principal_id})),
    )
    .await;
    let audit = audit_rows(
        &fixture.context.store,
        &fixture.context.workspace_id,
        "owner.transferred",
        Some(&session),
    )
    .await;
    assert_eq!(audit.len(), 1, "{audit:?}");
    assert_eq!(audit[0].reason.as_deref(), Some("admin_override"));
    assert_eq!(audit[0].outcome, "allow");
    // A removed member cannot be added as a grantee.
    let extra = create_member(&fixture.context, "temp", Role::Developer).await;
    expect_ok(
        &fixture.router,
        "DELETE",
        &format!("/v1/runtide/admin/members/{}", extra.principal_id),
        &fixture.context.admin_key,
        None,
    )
    .await;
    expect_code(
        &fixture,
        "PUT",
        &shares,
        &fixture.admin.key,
        Some(principal_grant(&extra.principal_id, VIEWER)),
        StatusCode::BAD_REQUEST,
        "invalid_grantee",
    )
    .await;
}
