// SPDX-License-Identifier: Apache-2.0

//! HTTP/DB coverage for user-level OIDC routes, context, member/invitation
//! admin routes, coded errors, idempotency rejection, and per-user limits.
//! OIDC cutover coverage lives in `workspace_identity/oidc_cutover.rs` and reuses this
//! module's OIDC harness.

use std::sync::Arc;

use axum::Router;
use axum::http::StatusCode;
use ma_server::config::OidcConfig;
use ma_server::{OidcVerifier, build_router_with_oidc};
use serde_json::{Value, json};
use time::OffsetDateTime;
use tokio::task::JoinHandle;

use super::{sign_oidc_token, start_jwks_server};
use crate::common::{Auth, SetupOptions, TestContext, send};
use crate::support::db::unique;

#[path = "workspace_identity/admin_flow.rs"]
mod admin_flow;
#[path = "workspace_archive.rs"]
mod archive;
#[path = "workspace_identity/archive_races.rs"]
mod archive_races;
#[path = "workspace_credential_invalidation.rs"]
mod credential_invalidation;
#[path = "isolation_profile.rs"]
mod isolation_profile;
#[path = "workspace_identity/oidc_cutover.rs"]
mod oidc_cutover;
#[path = "workspace_identity/rate_limit.rs"]
mod rate_limit;

pub(super) struct OidcHarness {
    pub(super) router: Router,
    pub(super) context: TestContext,
    pub(super) issuer: String,
    pub(super) audience: String,
    pub(super) kid: String,
    jwks_task: JoinHandle<()>,
}

impl OidcHarness {
    pub(super) async fn new(workspace_admin: bool) -> Self {
        let context =
            TestContext::connect(SetupOptions::new(workspace_admin, 4 * 1024 * 1024)).await;
        let issuer = format!("https://issuer-{}.identity.test", unique("identity"));
        let audience = "runtide-identity";
        let kid = "identity-key";
        let (jwks_uri, _hits, jwks_task) = start_jwks_server(kid).await;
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
        Self {
            router,
            context,
            issuer,
            audience: audience.to_owned(),
            kid: kid.to_owned(),
            jwks_task,
        }
    }

    pub(super) fn token(&self, subject: &str, display: &str) -> String {
        let now = OffsetDateTime::now_utc().unix_timestamp();
        sign_oidc_token(
            &json!({
                "iss": self.issuer,
                "aud": self.audience,
                "sub": subject,
                "name": display,
                "email": format!("{subject}@example.test"),
                "exp": now + 300,
                "nbf": now - 10,
            }),
            Some(&self.kid),
        )
    }

    pub(super) async fn stop(self) {
        self.jwks_task.abort();
        let _ = self.jwks_task.await;
    }
}

fn error_code(body: &Value) -> Option<&str> {
    body["error"]["details"]["error_code"].as_str()
}

pub(super) fn assert_coded(status: StatusCode, body: &Value, expected: StatusCode, code: &str) {
    assert_eq!(status, expected, "{body}");
    assert_eq!(body["type"], "error", "{body}");
    assert_eq!(error_code(body), Some(code), "{body}");
}

#[tokio::test]
async fn user_level_workspaces_context_and_credential_lanes() {
    let harness = OidcHarness::new(true).await;
    let router = &harness.router;
    let admin_key = &harness.context.admin_key;
    let alice_token = harness.token("identity-alice", "Alice Identity");
    let bob_token = harness.token("identity-bob", "Bob Identity");

    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&alice_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));

    // Workspace API keys are not human credentials on user-level routes.
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "human_identity_required",
    );
    let env_fake = format!("ma_env_{}", "A".repeat(43));
    let (status, body) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&env_fake),
        None,
        &[],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::FORBIDDEN,
        "human_identity_required",
    );

    // User-level routes reject Idempotency-Key with the coded error.
    let (status, body) = send(
        router,
        "POST",
        "/v1/runtide/workspaces",
        Auth::Bearer(&alice_token),
        Some(json!({"name": unique("Idem Workspace")})),
        &[("idempotency-key", "identity-create-1")],
    )
    .await;
    assert_coded(
        status,
        &body,
        StatusCode::BAD_REQUEST,
        "idempotency_not_supported",
    );

    let workspace_name = unique("Identity Workspace");
    let (status, created) = send(
        router,
        "POST",
        "/v1/runtide/workspaces",
        Auth::Bearer(&alice_token),
        Some(json!({"name": workspace_name})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["name"], workspace_name);
    assert!(created["archived_at"].is_null());
    let workspace_id = created["id"].as_str().expect("workspace id").to_owned();

    let (status, listed) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&alice_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let rows = listed["data"].as_array().expect("workspace list");
    assert!(
        rows.iter()
            .any(|row| row["id"] == workspace_id.as_str() && row["role"] == "owner")
    );
    let (status, bob_listed) = send(
        router,
        "GET",
        "/v1/runtide/workspaces",
        Auth::Bearer(&bob_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{bob_listed}");
    assert!(
        !bob_listed["data"]
            .as_array()
            .expect("bob list")
            .iter()
            .any(|row| row["id"] == workspace_id.as_str())
    );

    // Duplicate name returns the coded conflict without revealing the holder.
    let (status, conflict) = send(
        router,
        "POST",
        "/v1/runtide/workspaces",
        Auth::Bearer(&bob_token),
        Some(json!({"name": workspace_name})),
        &[],
    )
    .await;
    assert_coded(
        status,
        &conflict,
        StatusCode::CONFLICT,
        "workspace_name_conflict",
    );
    assert!(!conflict.to_string().contains(&workspace_id));

    // Context: no selection, selection checks, assertion mismatch, members.
    let (status, no_selection) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&alice_token),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{no_selection}");
    assert_eq!(no_selection["auth_source"], "oidc");
    assert_eq!(no_selection["user"]["display_name"], "Alice Identity");
    assert!(no_selection["workspace"].is_null());
    assert!(no_selection["principal"].is_null());
    assert_eq!(no_selection["capabilities"]["manage_members"], false);

    let (status, unknown) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&alice_token),
        None,
        &[("x-runtide-workspace-id", "ws_missing_identity")],
    )
    .await;
    assert_coded(
        status,
        &unknown,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let (status, non_member) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&bob_token),
        None,
        &[("x-runtide-workspace-id", workspace_id.as_str())],
    )
    .await;
    assert_coded(
        status,
        &non_member,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let (status, selected) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&alice_token),
        None,
        &[("x-runtide-workspace-id", workspace_id.as_str())],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(selected["workspace"]["id"], workspace_id.as_str());
    assert_eq!(selected["principal"]["kind"], "user");
    assert_eq!(selected["principal"]["roles"], json!(["owner"]));
    assert_eq!(selected["capabilities"]["manage_members"], true);
    assert_eq!(selected["capabilities"]["manage_workspace"], true);
    let (status, mismatch) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&alice_token),
        None,
        &[
            ("x-runtide-workspace-id", workspace_id.as_str()),
            ("anthropic-workspace-id", "ws_other_assertion"),
        ],
    )
    .await;
    assert_coded(
        status,
        &mismatch,
        StatusCode::FORBIDDEN,
        "workspace_not_accessible",
    );
    let (status, assertion_without_selection) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::Bearer(&alice_token),
        None,
        &[("anthropic-workspace-id", workspace_id.as_str())],
    )
    .await;
    assert_coded(
        status,
        &assertion_without_selection,
        StatusCode::BAD_REQUEST,
        "workspace_selection_required",
    );

    // Workspace API key context and capabilities intersection.
    let (status, key_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(admin_key),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{key_context}");
    assert_eq!(key_context["auth_source"], "workspace_api_key");
    assert!(key_context["user"].is_null());
    assert_eq!(key_context["principal"]["kind"], "service_account");
    assert_eq!(key_context["principal"]["roles"], json!(["owner"]));
    assert_eq!(key_context["capabilities"]["manage_members"], true);

    let (status, viewer) = send(
        router,
        "POST",
        "/v1/runtide/admin/principals",
        Auth::ApiKey(admin_key),
        Some(json!({"kind": "service_account", "display_name": "Read Only", "role": "viewer"})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{viewer}");
    let viewer_id = viewer["id"].as_str().expect("viewer id").to_owned();
    let (status, viewer_key) = send(
        router,
        "POST",
        &format!("/v1/runtide/admin/principals/{viewer_id}/api_keys"),
        Auth::ApiKey(admin_key),
        Some(json!({"scopes": ["workspace_read"]})),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{viewer_key}");
    let viewer_secret = viewer_key["key"].as_str().expect("viewer key").to_owned();
    let (status, viewer_context) = send(
        router,
        "GET",
        "/v1/runtide/context",
        Auth::ApiKey(&viewer_secret),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{viewer_context}");
    assert_eq!(viewer_context["principal"]["id"], viewer_id.as_str());
    assert_eq!(viewer_context["principal"]["roles"], json!(["viewer"]));
    assert_eq!(viewer_context["capabilities"]["manage_members"], false);
    assert_eq!(viewer_context["capabilities"]["manage_workspace"], false);

    // Environment and session tokens are denied on context with the coded error.
    for prefix in ["ma_env_", "ma_st_"] {
        let fake = format!("{prefix}{}", "B".repeat(43));
        let (status, denied) = send(
            router,
            "GET",
            "/v1/runtide/context",
            Auth::Bearer(&fake),
            None,
            &[],
        )
        .await;
        assert_coded(
            status,
            &denied,
            StatusCode::FORBIDDEN,
            "context_credential_required",
        );
    }

    // Beta header validation precedes authentication on the new route.
    let request = axum::http::Request::builder()
        .method("GET")
        .uri("/v1/runtide/workspaces")
        .body(axum::body::Body::empty())
        .expect("request");
    let response = tower::ServiceExt::oneshot(router.clone(), request)
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    harness.stop().await;
}
