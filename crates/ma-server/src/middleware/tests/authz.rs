// SPDX-License-Identifier: Apache-2.0

//! Offline request-entry authorization context tests.

use axum::http::HeaderMap;
use ma_domain::authorization::{CredentialKind, Subject};
use ma_domain::identity::Role;
use ma_domain::{AuthContext, Binding, Principal, Scope, WorkspaceId};
use ma_store::resource_access::ApiKeySubjectFacts;

use crate::authz::{RequestAccess, for_request};

fn lazy_state() -> crate::state::AppState {
    let store = ma_store::Store::connect_lazy("postgres://runtide:runtide@127.0.0.1:1/runtide")
        .expect("lazy store");
    crate::test_state(store)
}

fn api_key_auth() -> AuthContext {
    AuthContext {
        workspace_id: WorkspaceId::new("ws_api_key"),
        principal: Principal::ApiKey {
            id: "key_api".to_owned(),
            principal_id: Some("prin_api".to_owned()),
            role: Role::Developer,
        },
        scopes: vec![Scope::WorkspaceRead],
        binding: Binding::Workspace,
    }
}

fn active_human_service_facts(kind: &str, user_id: Option<&str>) -> ApiKeySubjectFacts {
    ApiKeySubjectFacts {
        principal_id: "prin_api".to_owned(),
        kind: kind.to_owned(),
        user_id: user_id.map(str::to_owned),
        active_human_member: kind == "user" && user_id.is_some(),
        principal_workspace_matched: true,
    }
}

#[tokio::test]
async fn oidc_request_access_reuses_authenticated_membership_without_database_query() {
    let state = lazy_state();
    let auth = AuthContext {
        workspace_id: WorkspaceId::new("ws_oidc"),
        principal: Principal::Oidc {
            id: "prin_oidc".to_owned(),
            identity_provider: "https://issuer.example".to_owned(),
            external_subject: "alice".to_owned(),
            role: Role::Owner,
        },
        scopes: vec![Scope::WorkspaceRead, Scope::WorkspaceWrite],
        binding: Binding::Workspace,
    };
    let access =
        for_request(&state, &auth, &HeaderMap::new(), false, None).expect("request access");
    let RequestAccess::Privacy(privacy) = access else {
        panic!("OIDC request must build privacy access");
    };
    assert_eq!(privacy.subject.workspace_id, "ws_oidc");
    assert_eq!(privacy.subject.primary, Subject::principal("prin_oidc"));
    assert_eq!(
        privacy.subject.effective_subjects,
        vec![
            Subject::principal("prin_oidc"),
            Subject::workspace_members("ws_oidc"),
        ]
    );
    assert_eq!(privacy.context.credential, CredentialKind::HumanOidc);
    assert_eq!(privacy.actor, "oidc:prin_oidc:https://issuer.example");
    assert_eq!(
        privacy.user_id.as_deref(),
        Some("usr_171b1260116d06f96598af10d2304e26")
    );
    assert_eq!(privacy.bound_principal_id.as_deref(), Some("prin_oidc"));
    assert!(privacy.is_human_owner);
}

#[tokio::test]
async fn api_key_request_access_reuses_authenticated_facts_without_database_query() {
    let state = lazy_state();
    let auth = api_key_auth();
    let user_id = "usr_0123456789abcdef0123456789abcdef";
    let access = for_request(
        &state,
        &auth,
        &HeaderMap::new(),
        false,
        Some(active_human_service_facts("user", Some(user_id))),
    )
    .expect("request access");
    let RequestAccess::Privacy(privacy) = access else {
        panic!("API-key request must build privacy access");
    };
    assert_eq!(privacy.subject.workspace_id, "ws_api_key");
    assert_eq!(privacy.subject.primary, Subject::principal("prin_api"));
    assert_eq!(
        privacy.subject.effective_subjects,
        vec![
            Subject::principal("prin_api"),
            Subject::workspace_members("ws_api_key"),
        ]
    );
    assert_eq!(privacy.context.credential, CredentialKind::HumanBoundKey);
    assert_eq!(privacy.user_id.as_deref(), Some(user_id));
    assert_eq!(privacy.bound_principal_id.as_deref(), Some("prin_api"));
    assert!(privacy.is_human_owner);
}

#[tokio::test]
async fn api_key_request_access_keeps_service_account_without_workspace_members_subject() {
    let state = lazy_state();
    let access = for_request(
        &state,
        &api_key_auth(),
        &HeaderMap::new(),
        false,
        Some(active_human_service_facts("service_account", None)),
    )
    .expect("request access");
    let RequestAccess::Privacy(privacy) = access else {
        panic!("API-key request must build privacy access");
    };
    assert_eq!(
        privacy.subject.effective_subjects,
        vec![Subject::principal("prin_api")]
    );
    assert_eq!(privacy.context.credential, CredentialKind::ServiceKey);
    assert_eq!(privacy.user_id, None);
    assert!(!privacy.is_human_owner);
}

#[tokio::test]
async fn api_key_request_access_rejects_removed_membership_and_cross_workspace_principal() {
    let state = lazy_state();
    let removed = ApiKeySubjectFacts {
        active_human_member: false,
        ..active_human_service_facts("user", Some("usr_removed"))
    };
    let error = for_request(
        &state,
        &api_key_auth(),
        &HeaderMap::new(),
        false,
        Some(removed),
    )
    .expect_err("removed membership must be rejected");
    assert_eq!(error.status_code(), 403);
    assert_eq!(
        error.envelope().error.message,
        "workspace membership is not active"
    );

    let mismatched = ApiKeySubjectFacts {
        principal_workspace_matched: false,
        ..active_human_service_facts("service_account", None)
    };
    let error = for_request(
        &state,
        &api_key_auth(),
        &HeaderMap::new(),
        false,
        Some(mismatched),
    )
    .expect_err("cross-workspace principal must be rejected");
    assert_eq!(error.status_code(), 403);
    assert_eq!(
        error.envelope().error.message,
        "credential principal is no longer active"
    );

    let error = for_request(&state, &api_key_auth(), &HeaderMap::new(), false, None)
        .expect_err("missing facts must fail closed");
    assert_eq!(error.status_code(), 401);
}

#[tokio::test]
async fn admin_api_key_request_access_skips_privacy_facts() {
    let state = lazy_state();
    let access = for_request(&state, &api_key_auth(), &HeaderMap::new(), true, None)
        .expect("capability access");
    assert!(matches!(access, RequestAccess::Capability));
}
